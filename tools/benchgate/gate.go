package main

import (
	"math"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/aclements/go-moremath/stats"
	"golang.org/x/perf/benchfmt"
	"golang.org/x/perf/benchmath"
)

// key identifies one measured quantity: a benchmark of a package in a unit.
// The two sides are paired by key, so a benchmark name that two packages use
// never mixes. A key with an empty unit names the benchmark itself (see
// benchmarkOf); report.added and report.removed hold such keys for the
// benchmarks one side lacks, and keys with a unit for the metrics one side
// lacks of a benchmark both measured.
type key struct {
	pkg, name, unit string
}

// results holds the values one file measured for each key.
//
// Invariants: keys lists every key of values once, in the order the file
// first measured it, and values[k] holds at least one value, in file order.
// Why a slice beside the map: the reports follow keys, so the same two files
// always give the same reports, byte for byte; a map alone would shuffle
// them.
// Concurrency: load builds it; afterwards it is only read.
type results struct {
	keys   []key
	values map[key][]float64
}

// load reads a file of Go benchmark output as `go test -bench` prints it
// (any number of runs, of any packages) and gathers its values by key.
//
// benchfmt parses it: a config line such as "pkg: ..." applies to the
// result lines after it, a line that is no result (PASS, ok, a log line) is
// skipped, and units are tidied, ns/op to sec/op and MB/s to B/s, with the
// values scaled to match. The name in a key has no GOMAXPROCS suffix (see
// displayName).
//
// Errors, returned as they are, since each names the file and what failed
// and run prints it after "benchgate: ": the open's ("open <path>: ..."),
// the first malformed result line as a *benchfmt.SyntaxError
// ("<path>:<line>: ..."), and a read error. Closing a file that was only
// read cannot lose data, so the close's error is dropped.
// Concurrency: shares nothing; one call per file.
//
// Time: O(b) | Space: O(n), where b is the size of the file and n the
// number of values it holds (one per result line and unit).
func load(path string) (*results, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	res := &results{values: map[key][]float64{}}
	r := benchfmt.NewReader(f, path)
	for r.Scan() {
		switch rec := r.Result().(type) {
		case *benchfmt.SyntaxError:
			return nil, rec
		case *benchfmt.Result:
			pkg, name := rec.GetConfig("pkg"), displayName(rec.Name)
			for _, v := range rec.Values {
				k := key{pkg: pkg, name: name, unit: v.Unit}
				if _, seen := res.values[k]; !seen {
					res.keys = append(res.keys, k)
				}
				res.values[k] = append(res.values[k], v.Value)
			}
		}
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

// displayName returns the name of a benchmark without its GOMAXPROCS suffix
// ("-8") and with its sub-benchmark parts ("/size=1KB"); benchfmt puts the
// suffix, and nothing else, in a part that starts with '-'. Both sides of a
// comparison run on one machine, so the suffix tells nothing, and without it
// results that ran with different GOMAXPROCS still pair. The string is a
// copy: benchfmt reuses the bytes of a name for the next result.
//
// Time: O(m) | Space: O(m), where m is the length of the name.
func displayName(n benchfmt.Name) string {
	base, parts := n.Parts()
	var sb strings.Builder
	sb.Write(base)
	for _, p := range parts {
		if len(p) == 0 || p[0] != '-' {
			sb.Write(p)
		}
	}
	return sb.String()
}

// class says how a unit is judged, and so which threshold of the policy
// applies to it.
type class int

// The classes of units. classIgnored is the zero value: a unit benchgate
// does not recognize is never judged, so a new metric cannot fail the gate
// by surprise.
const (
	classIgnored class = iota // no row: throughput, tail percentiles, -ignore, unknown units
	classTime                 // sec/op, p50-ms and other *-ms or *-sec units: -time
	classCount                // B/op, allocs/op and other per-op counters: -alloc
)

// percentile matches a latency percentile unit such as p90-ms and captures
// the percentile. classify ignores every percentile but the median (p50):
// the tail of one run is too noisy on a shared runner to judge. Read-only.
var percentile = regexp.MustCompile(`^p([0-9.]+)-`)

// classify returns the class of unit, given the units -ignore lists.
//
// The rules, in order: a unit in ignore and a percentile other than the
// median are ignored; sec/op and the units ending in -ms or -sec are time
// (p50-ms among them); the other units ending in /op are counters; anything
// else is ignored, such as B/s, a throughput that mirrors sec/op.
// Concurrency: only reads ignore; safe from any goroutine.
//
// Time: O(u) | Space: O(1), where u is the length of unit.
func classify(unit string, ignore map[string]bool) class {
	if ignore[unit] {
		return classIgnored
	}
	if m := percentile.FindStringSubmatch(unit); m != nil && m[1] != "50" {
		return classIgnored
	}
	switch {
	case unit == "sec/op", strings.HasSuffix(unit, "-ms"), strings.HasSuffix(unit, "-sec"):
		return classTime
	case strings.HasSuffix(unit, "/op"):
		return classCount
	}
	return classIgnored
}

// policy is what the command line decides: the significance level, the
// thresholds, the fewest samples a result needs and the units never judged.
//
// Invariants: alpha is above 0 and below 1, the three thresholds are finite
// and not negative, and minSamples is at least 1; parseFlags refuses any
// other value.
// Concurrency: parseFlags builds it; afterwards it is only read.
type policy struct {
	// alpha is the significance level of both U tests: the two-sided one
	// that says whether the sides differ and the one-sided one of beyond.
	alpha float64
	// time, alloc and geomean are the largest accepted growths, as
	// fractions (0.10 for 10%): of a time metric, of a counter, and of the
	// geometric mean of the time per operation.
	time, alloc, geomean float64
	// minSamples is the fewest values per side a result needs to be judged.
	// With fewer, two noisy rounds move a median, and the U test cannot
	// tell anything but complete separation.
	minSamples int
	// ignore holds the units -ignore lists: they get no row.
	ignore map[string]bool
}

// threshold returns the largest accepted growth of a unit of class c: time
// for time, alloc for the counters (compare asks for no other class).
func (p policy) threshold(c class) float64 {
	if c == classTime {
		return p.time
	}
	return p.alloc
}

// verdict is the outcome of one comparison. Only regression fails the gate;
// the others are reported.
type verdict int

// The verdicts, in no particular order: judge says which applies, and the
// values index verdicts (report.go), so a new verdict needs a row there.
const (
	unchanged  verdict = iota // no significant difference
	improved                  // significantly better
	slower                    // significantly worse, within the threshold
	suspect                   // significantly worse, the median beyond the threshold, but not confidently
	regression                // confidently worse by more than the threshold
	tooFew                    // fewer than policy.minSamples values on a side
)

// row is the comparison of one key measured on both sides.
//
// Invariants: base and head summarize nBase and nHead values, at least one
// each; delta is change(base.Center, head.Center); verdict follows from the
// other fields and the policy (see judge).
type row struct {
	key
	class      class             // how the unit is judged
	base, head benchmath.Summary // median of each side and its 95% confidence interval
	nBase      int               // values on the base
	nHead      int               // values on the head
	p          float64           // p-value of the two-sided U test
	delta      float64           // head/base - 1, of the medians
	verdict    verdict
}

// report is the outcome of a comparison: the rows, the benchmarks measured
// on one side only, and the change of the geometric mean of the time per
// operation.
//
// Invariants: rows follow the order of the head's keys, added that order
// and removed the base's, so the same files always give the same report;
// added and removed hold each entry once: a benchmark only one side
// measured, with an empty unit, or one metric, with its unit, of a
// benchmark both sides measured (see appendOneSided).
// Concurrency: compare builds it; afterwards it is only read.
type report struct {
	rows    []row
	added   []key // what the base lacks, of the units that are not ignored: new benchmarks, and new metrics of benchmarks it has
	removed []key // what the head lacks, of the units that are not ignored: benchmarks, and metrics of benchmarks it has
	// geomean is the change of the geometric mean of the time per operation
	// (p50-ms where a benchmark reports it, sec/op otherwise) over the geoN
	// judged benchmarks measured on both sides (head/base - 1), and
	// geoRegressed says it grew by more than policy.geomean.
	geomean      float64
	geoN         int
	geoRegressed bool
}

// regressions returns the rows whose verdict is regression, in report order.
//
// Time: O(r) | Space: O(g), where r is the number of rows and g the number
// of regressions.
func (r report) regressions() []row {
	var out []row
	for _, row := range r.rows {
		if row.verdict == regression {
			out = append(out, row)
		}
	}
	return out
}

// failed reports whether the comparison fails the gate: a regression, or a
// geometric mean grown past its limit.
//
// Time: O(r) | Space: O(g), those of regressions.
func (r report) failed() bool {
	return r.geoRegressed || len(r.regressions()) > 0
}

// judged returns how many rows had enough samples to be judged.
//
// Time: O(r) | Space: O(1), where r is the number of rows.
func (r report) judged() int {
	n := 0
	for _, row := range r.rows {
		if row.verdict != tooFew {
			n++
		}
	}
	return n
}

// benchmarkOf returns the key of the benchmark k measures, whatever its
// unit: k with an empty unit.
func benchmarkOf(k key) key {
	k.unit = ""
	return k
}

// timedByMedian returns the benchmarks whose time is judged on the median
// latency of their operations (p50-ms) rather than on the mean (sec/op):
// those that report p50-ms on both sides, unless ignore lists p50-ms. A few
// stalled writes on a shared disk swing the mean of a write benchmark by
// tens of percent; its median holds.
//
// Why ignore counts: compare gives an ignored p50-ms no row, so a benchmark
// that gave its sec/op way to it would have no time row at all; with p50-ms
// ignored, its time is judged on sec/op.
//
// Time: O(k) | Space: O(m), where k is the number of keys of the head and m
// the number of benchmarks that report p50-ms.
func timedByMedian(base, head *results, ignore map[string]bool) map[key]bool {
	byMedian := map[key]bool{}
	for _, k := range head.keys {
		if k.unit == "p50-ms" && !ignore[k.unit] && len(base.values[k]) > 0 {
			byMedian[benchmarkOf(k)] = true
		}
	}
	return byMedian
}

// compare judges every result of the head against the same key on the base,
// lists what was measured on one side only (whole benchmarks, and single
// metrics of benchmarks both sides measured) and computes the change of the
// geometric mean of the time per operation.
//
// A key gets no row when its unit is ignored (see classify), nor does the
// sec/op of a benchmark timed by its median (see timedByMedian). So each
// benchmark has at most one time row, p50-ms or sec/op, and the geometric
// mean counts it once, unless it had too few samples or a median of zero on
// a side (a ratio with zero has no logarithm).
//
// Guarantees: neither input is modified, and the report keeps their order.
// Concurrency: only reads base and head; safe to call concurrently.
//
// Time: O(k·j + k² + k_b²) | Space: O(k + s), where k and k_b are the
// numbers of keys of the head and of the base, s the most values a key has
// on one side and j the cost of judge for s values; the squares are
// appendOneSided's scans, over the few entries measured on one side only.
func compare(base, head *results, pol policy) report {
	th := benchmath.DefaultThresholds
	th.CompareAlpha = pol.alpha
	byMedian := timedByMedian(base, head, pol.ignore)
	both := map[key]bool{} // the benchmarks both sides measured, in any unit
	for _, k := range head.keys {
		if _, ok := base.values[k]; ok {
			both[benchmarkOf(k)] = true
		}
	}
	var rep report
	var logSum float64 // sum of log(head/base) over the time rows the geometric mean counts
	for _, k := range head.keys {
		c := classify(k.unit, pol.ignore)
		if c == classIgnored || k.unit == "sec/op" && byMedian[benchmarkOf(k)] {
			continue
		}
		baseValues, ok := base.values[k]
		if !ok {
			rep.added = appendOneSided(rep.added, k, both)
			continue
		}
		r := judge(k, c, baseValues, head.values[k], pol, &th)
		rep.rows = append(rep.rows, r)
		if (k.unit == "sec/op" || k.unit == "p50-ms") && r.verdict != tooFew && r.base.Center > 0 && r.head.Center > 0 {
			logSum += math.Log(r.head.Center / r.base.Center)
			rep.geoN++
		}
	}
	for _, k := range base.keys {
		if _, ok := head.values[k]; !ok && classify(k.unit, pol.ignore) != classIgnored {
			rep.removed = appendOneSided(rep.removed, k, both)
		}
	}
	if rep.geoN > 0 {
		rep.geomean = math.Exp(logSum/float64(rep.geoN)) - 1
		rep.geoRegressed = rep.geomean > pol.geomean
	}
	return rep
}

// judge compares the values of key k, of class c, on the base and on the
// head, and decides the verdict.
//
// The summaries are benchstat's: the median of each side and its 95%
// confidence interval. The sides differ when a two-sided Mann-Whitney U test
// gives p < pol.alpha; a test that cannot run, as when every value is
// equal, gives p = 1. The verdicts, in the order they are tried: tooFew
// under pol.minSamples values on a side; unchanged when the sides do not
// differ or have equal medians; improved when the head's median is lower;
// regression when the head is confidently worse than the base grown by the
// threshold of c (see beyond); suspect when only its median is past that
// threshold; slower otherwise.
//
// Requires: base and head are non-empty, and th carries pol.alpha.
// Guarantees: base and head are left as they are: the samples sort copies.
// Concurrency: shares nothing but th, which it only reads.
//
// Time: O(u(s)) | Space: O(u(s)), where s is the larger of len(base) and
// len(head), and u(s) bounds the time and the memory of one U test on two
// samples of s values (go-moremath): O(s log s) to rank them, plus O(s⁴) for
// the exact distribution of U while both have at most 50 values (25 with
// ties). A gate's rounds give s = 6 to 8.
func judge(k key, c class, base, head []float64, pol policy, th *benchmath.Thresholds) row {
	bs := benchmath.NewSample(append([]float64(nil), base...), th)
	hs := benchmath.NewSample(append([]float64(nil), head...), th)
	cmp := benchmath.AssumeNothing.Compare(bs, hs)
	r := row{
		key:   k,
		class: c,
		base:  benchmath.AssumeNothing.Summary(bs, 0.95),
		head:  benchmath.AssumeNothing.Summary(hs, 0.95),
		nBase: len(bs.Values),
		nHead: len(hs.Values),
		p:     cmp.P,
	}
	r.delta = change(r.base.Center, r.head.Center)
	limit := pol.threshold(c)
	switch {
	case r.nBase < pol.minSamples || r.nHead < pol.minSamples:
		r.verdict = tooFew
	case r.p >= pol.alpha || r.delta == 0:
		r.verdict = unchanged
	case r.delta < 0:
		r.verdict = improved
	case beyond(bs.Values, hs.Values, limit, pol.alpha):
		r.verdict = regression
	case r.delta > limit:
		r.verdict = suspect
	default:
		r.verdict = slower
	}
	return r
}

// beyond reports whether head is confidently worse than base by more than
// threshold: a one-sided Mann-Whitney U test, at level alpha, of the base
// values grown by the threshold against the head values. A noisy result
// whose median merely lands past the threshold, as a tail latency on a
// shared disk can, does not pass it; a real slowdown well past the
// threshold does.
//
// Errors: none returned. A test that cannot run (every value equal, or a
// side without values, which judge never passes) means not worse.
// Concurrency: shares nothing.
//
// Time: O(u(s)) | Space: O(u(s)), where s is the larger of len(base) and
// len(head) and u(s) bounds the time and the memory of the U test (see
// judge).
func beyond(base, head []float64, threshold, alpha float64) bool {
	grown := make([]float64, len(base))
	for i, v := range base {
		grown[i] = v * (1 + threshold)
	}
	res, err := stats.MannWhitneyUTest(grown, head, stats.LocationLess)
	if err != nil {
		return false
	}
	return res.P < alpha
}

// change returns head/base - 1, the relative change from base to head: 0
// when they are equal, zero included, and +Inf for growth from zero.
func change(base, head float64) float64 {
	if base == head {
		return 0
	}
	if base == 0 {
		return math.Inf(1)
	}
	return head/base - 1
}

// appendOneSided appends to keys what k, a key only one side measured,
// stands for, unless keys holds it already: the benchmark of k, with an
// empty unit, when that side alone measured the benchmark, so that it is
// listed once whatever the number of its units; k itself, with its unit,
// when both holds its benchmark, that is when the other side measured the
// benchmark too and lacks this metric only.
//
// Why the two differ: "removed: ServeDocGet" for a benchmark that stopped
// reporting its allocations, or "new: CLIDocPut" for one that gained a
// metric, would say that a benchmark still compared in its other units left
// or entered the comparison.
//
// Time: O(a) | Space: O(1) amortized, where a is len(keys).
func appendOneSided(keys []key, k key, both map[key]bool) []key {
	if !both[benchmarkOf(k)] {
		k = benchmarkOf(k)
	}
	if slices.Contains(keys, k) {
		return keys
	}
	return append(keys, k)
}

// String names k in the reports: the last element of its package path and
// its benchmark name ("gitrepo PutTx"), or the name alone for a result with
// no pkg line before it. The unit is left out: both reports show it in a
// column of its own.
//
// Time: O(l) | Space: O(l), where l is the length of the name returned.
func (k key) String() string {
	pkg := k.pkg[strings.LastIndexByte(k.pkg, '/')+1:]
	if pkg == "" {
		return k.name
	}
	return pkg + " " + k.name
}

// oneSided names an entry of report.added or report.removed: the benchmark
// as String names it, and after it the unit when the entry is one metric of
// a benchmark both sides measured ("bench CLIDocPut merge-put-ms").
//
// Time: O(l) | Space: O(l), where l is the length of the name returned.
func (k key) oneSided() string {
	if k.unit == "" {
		return k.String()
	}
	return k.String() + " " + k.unit
}
