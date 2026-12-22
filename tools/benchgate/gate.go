package main

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"strings"

	"github.com/aclements/go-moremath/stats"
	"golang.org/x/perf/benchfmt"
	"golang.org/x/perf/benchmath"
)

// key identifies one measured quantity: a benchmark of a package in a unit.
type key struct {
	pkg, name, unit string
}

// results holds every value measured for each key, in first-seen order.
type results struct {
	keys   []key
	values map[key][]float64
}

// load reads Go benchmark output (any number of runs, of any packages).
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
			name := displayName(rec.Name)
			for _, v := range rec.Values {
				k := key{pkg: rec.GetConfig("pkg"), name: name, unit: v.Unit}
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

// displayName drops the GOMAXPROCS suffix ("-8") from a benchmark name. Both
// sides of a comparison run on one machine, so it carries no information.
func displayName(n benchfmt.Name) string {
	base, parts := n.Parts()
	var sb strings.Builder
	sb.Write(base)
	for _, p := range parts {
		if len(p) > 0 && p[0] == '-' {
			continue
		}
		sb.Write(p)
	}
	return sb.String()
}

// class says how a unit is judged.
type class int

const (
	classIgnored class = iota
	classTime          // sec/op and latency percentiles: -time
	classCount         // B/op, allocs/op and other per-op counters: -alloc
)

// tailPercentile matches latency percentiles other than the median, such as
// p90-ms: a tail of one run is too noisy on a shared runner to judge.
var tailPercentile = regexp.MustCompile(`^p([0-9.]+)-`)

func isTail(unit string) bool {
	m := tailPercentile.FindStringSubmatch(unit)
	return m != nil && m[1] != "50"
}

func classify(unit string, ignore map[string]bool) class {
	switch {
	case ignore[unit], isTail(unit):
		return classIgnored
	case unit == "sec/op", strings.HasSuffix(unit, "-ms"), strings.HasSuffix(unit, "-sec"):
		return classTime // p50-ms included; tails were excluded above
	case strings.HasSuffix(unit, "/op"):
		return classCount
	}
	return classIgnored
}

// policy holds the thresholds, as fractions (0.1 for 10%).
type policy struct {
	alpha, time, alloc, geomean float64
	// minSamples is the fewest values per side a result needs to be judged.
	// With fewer, two noisy rounds move a median, and the U test cannot
	// tell anything but complete separation.
	minSamples int
	ignore     map[string]bool
}

func (p policy) threshold(c class) float64 {
	if c == classTime {
		return p.time
	}
	return p.alloc
}

type verdict int

const (
	unchanged  verdict = iota // no significant difference
	improved                  // significantly better
	slower                    // significantly worse, within the threshold
	suspect                   // significantly worse, the median beyond the threshold, but not confidently
	regression                // confidently worse by more than the threshold
	tooFew                    // fewer than policy.minSamples values on a side
)

// row is the comparison of one key present on both sides.
type row struct {
	key
	class      class
	base, head benchmath.Summary
	nBase      int
	nHead      int
	p          float64
	delta      float64 // head/base - 1
	verdict    verdict
	warnings   []error
}

type report struct {
	rows    []row
	added   []key // measured only on the head
	removed []key // measured only on the base
	// geomean is the change of the geometric mean of the time per operation
	// (p50-ms where a benchmark reports it, sec/op otherwise) over geoN
	// benchmarks measured on both sides (head/base - 1).
	geomean      float64
	geoN         int
	geoRegressed bool
}

func (r report) regressions() []row {
	var out []row
	for _, row := range r.rows {
		if row.verdict == regression {
			out = append(out, row)
		}
	}
	return out
}

func (r report) failed() bool {
	return r.geoRegressed || len(r.regressions()) > 0
}

// judged reports how many results had enough samples to be judged.
func (r report) judged() int {
	n := 0
	for _, row := range r.rows {
		if row.verdict != tooFew {
			n++
		}
	}
	return n
}

// benchmarkOf identifies the benchmark a key measures, whatever its unit.
func benchmarkOf(k key) key {
	k.unit = ""
	return k
}

// primaryTime returns, for each benchmark, the unit its time is judged in: the
// median latency of its operations (p50-ms) when it reports one on both
// sides, otherwise the mean (sec/op). A few stalled writes on a shared disk
// swing the mean of a write benchmark by tens of percent; its median holds.
func primaryTime(base, head *results) map[key]string {
	primary := map[key]string{}
	for _, k := range head.keys {
		if k.unit != "p50-ms" {
			continue
		}
		if _, ok := base.values[k]; ok {
			primary[benchmarkOf(k)] = "p50-ms"
		}
	}
	return primary
}

func compare(base, head *results, pol policy) report {
	thresholds := benchmath.DefaultThresholds
	thresholds.CompareAlpha = pol.alpha
	primary := primaryTime(base, head)
	var rep report
	var logSum float64
	for _, k := range head.keys {
		c := classify(k.unit, pol.ignore)
		if c == classTime && k.unit == "sec/op" && primary[benchmarkOf(k)] == "p50-ms" {
			c = classIgnored // judged on its median instead
		}
		if c == classIgnored {
			continue
		}
		baseValues, ok := base.values[k]
		if !ok {
			rep.added = appendName(rep.added, k)
			continue
		}
		bs := benchmath.NewSample(append([]float64(nil), baseValues...), &thresholds)
		hs := benchmath.NewSample(append([]float64(nil), head.values[k]...), &thresholds)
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
		r.warnings = append(r.warnings, cmp.Warnings...)
		r.delta = change(r.base.Center, r.head.Center)
		switch {
		case r.nBase < pol.minSamples || r.nHead < pol.minSamples:
			r.verdict = tooFew
		case cmp.P >= pol.alpha || r.delta == 0:
			r.verdict = unchanged
		case r.delta < 0:
			r.verdict = improved
		case beyond(bs.Values, hs.Values, pol.threshold(c), pol.alpha):
			r.verdict = regression
		case r.delta > pol.threshold(c):
			r.verdict = suspect
		default:
			r.verdict = slower
		}
		rep.rows = append(rep.rows, r)
		if isPrimaryTime(k, primary) && r.verdict != tooFew && r.base.Center > 0 && r.head.Center > 0 {
			logSum += math.Log(r.head.Center / r.base.Center)
			rep.geoN++
		}
	}
	for _, k := range base.keys {
		if classify(k.unit, pol.ignore) == classIgnored {
			continue
		}
		if _, ok := head.values[k]; !ok {
			rep.removed = appendName(rep.removed, k)
		}
	}
	if rep.geoN > 0 {
		rep.geomean = math.Exp(logSum/float64(rep.geoN)) - 1
		rep.geoRegressed = rep.geomean > pol.geomean
	}
	return rep
}

// beyond reports whether the head is confidently worse than the base by more
// than threshold: a one-sided U test of the head against the base values
// grown by the threshold. A noisy result whose median merely lands past the
// threshold, as a tail latency on a shared disk can, does not pass it; a
// real slowdown well past the threshold does.
func beyond(base, head []float64, threshold, alpha float64) bool {
	grown := make([]float64, len(base))
	for i, v := range base {
		grown[i] = v * (1 + threshold)
	}
	res, err := stats.MannWhitneyUTest(grown, head, stats.LocationLess)
	if err != nil { // every value equal: not worse
		return false
	}
	return res.P < alpha
}

// isPrimaryTime reports whether k is the time a benchmark is judged in, so the
// geometric mean counts every benchmark once.
func isPrimaryTime(k key, primary map[key]string) bool {
	want := primary[benchmarkOf(k)]
	if want == "" {
		want = "sec/op"
	}
	return k.unit == want
}

// change returns head/base - 1, treating growth from zero as infinite.
func change(base, head float64) float64 {
	if base == head {
		return 0
	}
	if base == 0 {
		return math.Inf(1)
	}
	return head/base - 1
}

// appendName records a benchmark once, whatever the number of its units.
func appendName(keys []key, k key) []key {
	k.unit = ""
	for _, have := range keys {
		if have == k {
			return keys
		}
	}
	return append(keys, k)
}

func (k key) String() string {
	pkg := k.pkg
	if i := strings.LastIndexByte(pkg, '/'); i >= 0 {
		pkg = pkg[i+1:]
	}
	if pkg == "" {
		return k.name
	}
	return fmt.Sprintf("%s %s", pkg, k.name)
}
