package main

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testPolicy is the policy run builds from the default flags (-alpha 0.05,
// -time 10, -alloc 10, -geomean 5, -min-samples 6, -ignore cas_retries), so
// that the tests judge as the gate in CI does. Shared by the tests; nothing
// writes it or its ignore set.
var testPolicy = policy{alpha: 0.05, time: 0.10, alloc: 0.10, geomean: 0.05, minSamples: 6, ignore: map[string]bool{"cas_retries": true}}

// series returns n values around center, spread by ±0.5% in a fixed cycle of
// five (-0.5%, -0.25%, 0, +0.25%, +0.5%): tight enough that two sides more
// than about 1% apart do not overlap, which the U test calls significant
// with 8 values a side, and the same on every run, so that no test depends
// on chance.
//
// Time: O(n) | Space: O(n).
func series(center float64, n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = center * (1 + 0.005*float64(i%5-2)/2)
	}
	return out
}

// bench renders the result lines of benchmark name as `go test -bench`
// prints them, one per value of nsPerOp, each with GOMAXPROCS 8, 100
// iterations and extra appended: the further metrics of the line, such as
// "\t 64 B/op\t 2 allocs/op".
//
// Time: O(n·l) | Space: O(n·l), where n is len(nsPerOp) and l the length of
// a line.
func bench(name string, nsPerOp []float64, extra string) string {
	var sb strings.Builder
	for _, v := range nsPerOp {
		fmt.Fprintf(&sb, "Benchmark%s-8 \t 100\t %.1f ns/op%s\n", name, v, extra)
	}
	return sb.String()
}

// writeResults writes a Go benchmark output to a file in a fresh temporary
// directory of t and returns its path: goos and goarch lines, then a block
// per package of pkgs (a pkg and a cpu line, its result lines, PASS), as
// `go test -bench` prints a run of several packages. The blocks follow map
// order, which varies from run to run; load keys every value by package, so
// no test depends on it. It fails the test when the file cannot be written.
//
// Time: O(L) | Space: O(L), where L is the size of the output.
func writeResults(t *testing.T, pkgs map[string]string) string {
	t.Helper()
	var sb strings.Builder
	sb.WriteString("goos: linux\ngoarch: amd64\n")
	for pkg, lines := range pkgs {
		fmt.Fprintf(&sb, "pkg: %s\ncpu: test\n%sPASS\n", pkg, lines)
	}
	path := filepath.Join(t.TempDir(), "results.txt")
	if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// writeInput writes lines, result lines of package m/bench, to the file name
// in dir after a single pkg line, and returns its path: the smallest input
// run accepts, which the tests of run feed it. It fails the test when the
// file cannot be written.
//
// Time: O(L) | Space: O(L), where L is the size of lines.
func writeInput(t *testing.T, dir, name, lines string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("pkg: m/bench\n"+lines), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// mustLoad writes pkgs with writeResults and loads the file, failing the test
// on any error: the results a test of compare starts from.
//
// Time: O(L) | Space: O(L), where L is the size of the output.
func mustLoad(t *testing.T, pkgs map[string]string) *results {
	t.Helper()
	res, err := load(writeResults(t, pkgs))
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// find returns the row of rep for benchmark name in unit, whatever its
// package, and fails the test, listing the rows, when rep has none.
//
// Time: O(r) | Space: O(1), where r is the number of rows.
func find(t *testing.T, rep report, name, unit string) row {
	t.Helper()
	for _, r := range rep.rows {
		if r.name == name && r.unit == unit {
			return r
		}
	}
	t.Fatalf("no row for %s %s in %+v", name, unit, rep.rows)
	return row{}
}

// TestLoadStripsGomaxprocsAndKeepsPackages checks that load keys each value
// by package, by name without the GOMAXPROCS suffix and by tidied unit:
// three lines give three values in sec/op, ns/op scaled to seconds; the same
// benchmark name in another package stays apart; every metric of a line is
// kept (allocs/op beside B/op and the time). The gate pairs the two sides by
// these keys: a suffix left in the name, or two packages merged, would
// compare the wrong results or none.
func TestLoadStripsGomaxprocsAndKeepsPackages(t *testing.T) {
	res := mustLoad(t, map[string]string{
		"example.com/m/bench": bench("Get/sharded", series(1000, 3), "\t 64 B/op\t 2 allocs/op"),
		"example.com/m/chain": bench("Get/sharded", series(500, 3), ""),
	})
	k := key{pkg: "example.com/m/bench", name: "Get/sharded", unit: "sec/op"}
	if got := len(res.values[k]); got != 3 {
		t.Fatalf("values for %v = %d, want 3 (keys %v)", k, got, res.keys)
	}
	if got := res.values[k][0]; math.Abs(got-1000e-9) > 10e-9 {
		t.Fatalf("ns/op was not tidied to seconds: %v", got)
	}
	if _, ok := res.values[key{pkg: "example.com/m/chain", name: "Get/sharded", unit: "sec/op"}]; !ok {
		t.Fatal("the same benchmark name in another package was merged")
	}
	if _, ok := res.values[key{pkg: "example.com/m/bench", name: "Get/sharded", unit: "allocs/op"}]; !ok {
		t.Fatal("allocs/op missing")
	}
}

// TestSignificantSlowdownBeyondThresholdIsARegression checks the case the
// gate exists for: a head 20% slower on every value, with each side within
// ±0.5%, is a regression that fails the gate, and the change it reports is
// +20%. Without it, the gate could let a real slowdown through.
func TestSignificantSlowdownBeyondThresholdIsARegression(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1200, 8), "")})
	rep := compare(base, head, testPolicy)
	r := find(t, rep, "Get", "sec/op")
	if r.verdict != regression || !rep.failed() {
		t.Fatalf("verdict = %v (delta %.3f, p %.4f), want regression", r.verdict, r.delta, r.p)
	}
	if math.Abs(r.delta-0.2) > 0.01 {
		t.Fatalf("delta = %.3f, want about 0.2", r.delta)
	}
}

// TestSlowdownWithinThresholdPasses checks that a significant slowdown of 6%,
// within the 10% threshold of time, is only slower; and, since a single
// benchmark is also the whole geometric mean, that the 5% limit of the mean
// flags it. The threshold of a result and the limit of the geometric mean
// are separate checks, and neither may hide the other.
func TestSlowdownWithinThresholdPasses(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1060, 8), "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Get", "sec/op"); r.verdict != slower {
		t.Fatalf("verdict = %v, want slower", r.verdict)
	}
	// A single benchmark 6% slower is also the geomean: above its 5% limit.
	if !rep.geoRegressed {
		t.Fatalf("geomean %.3f not flagged", rep.geomean)
	}
}

// TestNoisyDifferenceIsNotSignificant checks that two noisy sides whose
// values overlap (from 900 to 1300 on both, medians 2% apart) are unchanged
// and pass the gate. Noise like this is routine on a shared runner; a gate
// that failed on it would fail pull requests by chance.
func TestNoisyDifferenceIsNotSignificant(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", []float64{1000, 1300, 900, 1250, 950, 1200, 1000, 1150}, "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", []float64{1250, 950, 1300, 1000, 1200, 900, 1150, 1050}, "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Get", "sec/op"); r.verdict != unchanged || rep.failed() {
		t.Fatalf("verdict = %v (p %.3f), want unchanged", r.verdict, r.p)
	}
}

// TestImprovementPasses checks that a head 30% faster is improved and passes
// the gate: a faster change must never be blocked, and the report must show
// the gain.
func TestImprovementPasses(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", series(700, 8), "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Get", "sec/op"); r.verdict != improved || rep.failed() {
		t.Fatalf("verdict = %v, want improved", r.verdict)
	}
}

// TestAllocationGrowthUsesItsOwnThreshold checks that counters answer to
// -alloc, apart from time: with the time unchanged, allocs/op grown by 20%
// is a regression and B/op grown by 5% only slower. An allocation added to a
// hot path must fail the gate even when the time is too noisy to show it.
func TestAllocationGrowthUsesItsOwnThreshold(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Put", series(1000, 8), "\t 1000 B/op\t 10 allocs/op")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Put", series(1000, 8), "\t 1050 B/op\t 12 allocs/op")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Put", "allocs/op"); r.verdict != regression {
		t.Fatalf("allocs/op verdict = %v (p %.4f), want regression", r.verdict, r.p)
	}
	if r := find(t, rep, "Put", "B/op"); r.verdict != slower {
		t.Fatalf("B/op verdict = %v, want slower (+5%% is within +10%%)", r.verdict)
	}
}

// TestCustomUnits checks how the units of LedgerDB's benchmarks are
// classified: p50-ms is time and blobs-read/op a counter, and both, grown by
// 50% and more, are regressions; cas_retries (in -ignore), MB/s (tidied to
// B/s, a throughput) and sec/op (which gives way to p50-ms) get no row. The
// class decides which threshold a metric answers to, or whether it can fail
// the gate at all.
func TestCustomUnits(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/gitrepo": bench("PutTx", series(1000, 8), "\t 2.0 p50-ms\t 7 cas_retries\t 11 blobs-read/op\t 5.0 MB/s")})
	head := mustLoad(t, map[string]string{"m/gitrepo": bench("PutTx", series(1000, 8), "\t 3.0 p50-ms\t 70 cas_retries\t 1001 blobs-read/op\t 3.0 MB/s")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "PutTx", "p50-ms"); r.class != classTime || r.verdict != regression {
		t.Fatalf("p50-ms: class %v verdict %v, want time regression", r.class, r.verdict)
	}
	if r := find(t, rep, "PutTx", "blobs-read/op"); r.class != classCount || r.verdict != regression {
		t.Fatalf("blobs-read/op: class %v verdict %v, want counter regression", r.class, r.verdict)
	}
	for _, r := range rep.rows {
		if r.unit == "cas_retries" || r.unit == "B/s" || r.unit == "sec/op" {
			t.Fatalf("unit %s should not be judged (sec/op gives way to p50-ms)", r.unit)
		}
	}
}

// TestMedianReplacesTheMeanAndTailsAreNotJudged checks the judging of write
// benchmarks on a shared runner, where stalls double the mean and the tail
// of the head while its median stays put. Nothing of that is a regression:
// p50-ms is unchanged, sec/op and p90-ms get no row, and the geometric mean
// follows the median (0% over one benchmark). A real slowdown moves the
// median too, and is then a regression. Judged on its mean, a write
// benchmark would fail the gate at random; judged on nothing, a slower
// write would pass it.
func TestMedianReplacesTheMeanAndTailsAreNotJudged(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Put", series(1000, 8), "\t 1.00 p50-ms\t 2.0 p90-ms")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Put", series(2000, 8), "\t 1.00 p50-ms\t 4.0 p90-ms")})
	rep := compare(base, head, testPolicy)
	if rep.failed() {
		t.Fatalf("stalls in the mean or the tail failed the gate: %+v", rep.regressions())
	}
	if r := find(t, rep, "Put", "p50-ms"); r.verdict != unchanged {
		t.Fatalf("p50-ms verdict = %v, want unchanged", r.verdict)
	}
	for _, r := range rep.rows {
		if r.unit == "sec/op" || r.unit == "p90-ms" {
			t.Fatalf("%s should not be judged", r.unit)
		}
	}
	if rep.geoN != 1 || rep.geomean != 0 {
		t.Fatalf("geomean %.3f over %d benchmarks, want 0 over 1 (the median)", rep.geomean, rep.geoN)
	}

	// A real slowdown moves the median too.
	slow := mustLoad(t, map[string]string{"m/bench": bench("Put", series(2000, 8), "\t 1.50 p50-ms\t 4.0 p90-ms")})
	if r := find(t, compare(base, slow, testPolicy), "Put", "p50-ms"); r.verdict != regression {
		t.Fatalf("p50-ms +50%%: verdict = %v, want regression", r.verdict)
	}
}

// TestGeomeanCatchesSmallSlowdownsEverywhere checks that ten benchmarks each
// 7% slower, none past the 10% threshold, fail the gate through the
// geometric mean (+7% over 10 benchmarks, limit 5%). A slowdown spread
// thinly over every benchmark passes each result's check; only the mean
// catches it.
func TestGeomeanCatchesSmallSlowdownsEverywhere(t *testing.T) {
	baseLines, headLines := "", ""
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("B%d", i)
		baseLines += bench(name, series(1000, 8), "")
		headLines += bench(name, series(1070, 8), "")
	}
	rep := compare(mustLoad(t, map[string]string{"m/bench": baseLines}), mustLoad(t, map[string]string{"m/bench": headLines}), testPolicy)
	if len(rep.regressions()) != 0 {
		t.Fatalf("no single benchmark crossed +10%%: %v", rep.regressions())
	}
	if !rep.geoRegressed || !rep.failed() || rep.geoN != 10 {
		t.Fatalf("geomean %.3f over %d benchmarks: regressed=%v", rep.geomean, rep.geoN, rep.geoRegressed)
	}
}

// TestAddedAndRemovedBenchmarksAreReportedNotJudged checks that a benchmark
// measured only on the head is listed as added and one measured only on the
// base as removed, each once although it has two units, and that neither
// fails the gate. Adding or renaming a benchmark must not block a change,
// but the report must show what has no baseline.
func TestAddedAndRemovedBenchmarksAreReportedNotJudged(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Old", series(1000, 8), "\t 1 allocs/op") + bench("Kept", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("New", series(1000, 8), "\t 1 allocs/op") + bench("Kept", series(1000, 8), "")})
	rep := compare(base, head, testPolicy)
	if len(rep.added) != 1 || rep.added[0].name != "New" || len(rep.removed) != 1 || rep.removed[0].name != "Old" {
		t.Fatalf("added %v removed %v", rep.added, rep.removed)
	}
	if rep.failed() {
		t.Fatal("added or removed benchmarks must not fail the gate")
	}
}

// TestAMetricOnOneSideIsListedWithItsUnit checks what the reports say when
// both sides measured a benchmark and one of them lacks a metric of it: the
// metric is listed with its unit, as new when the base lacks it and as
// removed when the head does, each unit once; the benchmark is still
// compared in the units both have, and nothing fails. "removed: bench
// Serve" for a benchmark that only stopped reporting its allocations, or
// "new: bench Put" for one that gained a metric, read as if the benchmark
// had left or entered the comparison; a benchmark one side lacks whole is
// still listed by its name alone
// (TestAddedAndRemovedBenchmarksAreReportedNotJudged).
func TestAMetricOnOneSideIsListedWithItsUnit(t *testing.T) {
	dir := t.TempDir()
	base := writeInput(t, dir, "base.txt", bench("Serve", series(1000, 8), "\t 64 B/op\t 2 allocs/op")+
		bench("Put", series(2000, 8), "\t 1.00 p50-ms")+bench("Old", series(1000, 8), "\t 1 allocs/op"))
	head := writeInput(t, dir, "head.txt", bench("Serve", series(1000, 8), "")+
		bench("Put", series(2000, 8), "\t 1.00 p50-ms\t 9.00 merge-put-ms")+bench("New", series(1000, 8), "\t 1 allocs/op"))
	summary := filepath.Join(dir, "summary.md")

	var out, errOut bytes.Buffer
	if code := run([]string{"-summary", summary, base, head}, &out, &errOut); code != 0 || errOut.Len() != 0 {
		t.Fatalf("exit %d, stderr %q; want 0 and nothing", code, errOut.String())
	}
	wantText := "benchmark    unit    base         head         delta                 verdict\n" +
		"bench Serve  sec/op  998.7n ± 0%  998.7n ± 0%  ~      p=1.000 n=8+8  \n" +
		"bench Put    p50-ms  1.000 ± 0%   1.000 ± 0%   ~      p=1.000 n=8+8  \n" +
		"\n" +
		"geomean of the time per operation over 2 benchmarks: +0.00%\n" +
		"new (no baseline): bench Put merge-put-ms\n" +
		"new (no baseline): bench New\n" +
		"removed: bench Serve B/op\n" +
		"removed: bench Serve allocs/op\n" +
		"removed: bench Old\n" +
		"\n" +
		"verdict: no significant regression\n"
	if got := out.String(); got != wantText {
		t.Errorf("text report =\n%s\nwant\n%s", got, wantText)
	}
	md, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"New, without a baseline: `bench Put merge-put-ms`, `bench New`.\n",
		"Measured on the base only: `bench Serve B/op`, `bench Serve allocs/op`, `bench Old`.\n",
	} {
		if !strings.Contains(string(md), want) {
			t.Errorf("Markdown report lacks %q:\n%s", want, md)
		}
	}
}

// TestRunExitCodesAndReports checks run end to end, on files: identical
// results exit 0; a head 50% slower exits 1, its text report shows
// REGRESSION, and the Markdown report of -summary and -context carries the
// failed heading, the context line, the regression's row and its change; a
// missing argument and two files without a benchmark in common exit 2.
// bench-gate.sh and CI act on the exit status and publish both reports.
func TestRunExitCodesAndReports(t *testing.T) {
	dir := t.TempDir()
	base := writeInput(t, dir, "base.txt", bench("Get", series(1000, 8), ""))
	same := writeInput(t, dir, "same.txt", bench("Get", series(1000, 8), ""))
	slow := writeInput(t, dir, "slow.txt", bench("Get", series(1500, 8), ""))
	summary := filepath.Join(dir, "summary.md")

	var out, errOut bytes.Buffer
	if code := run([]string{base, same}, &out, &errOut); code != 0 {
		t.Fatalf("identical results: exit %d\n%s%s", code, out.String(), errOut.String())
	}
	out.Reset()
	if code := run([]string{"-summary", summary, "-context", "base `main` vs head `pr`", base, slow}, &out, &errOut); code != 1 {
		t.Fatalf("slower head: exit %d\n%s%s", code, out.String(), errOut.String())
	}
	if !strings.Contains(out.String(), "REGRESSION") {
		t.Fatalf("text report lacks the regression:\n%s", out.String())
	}
	md, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"## Performance gate: ❌", "base `main` vs head `pr`", "| ❌ | `bench Get` | sec/op |", "+50.00%"} {
		if !strings.Contains(string(md), want) {
			t.Fatalf("Markdown report lacks %q:\n%s", want, md)
		}
	}
	if code := run([]string{base}, &out, &errOut); code != 2 {
		t.Fatalf("missing argument: exit %d, want 2", code)
	}
	other := writeInput(t, dir, "other.txt", bench("Unrelated", series(1000, 8), ""))
	if code := run([]string{base, other}, &out, &errOut); code != 2 {
		t.Fatalf("nothing in common: exit %d, want 2", code)
	}
}

// TestTooFewSamplesAreNotJudged checks that a result with 4 values a side,
// under -min-samples 6, is tooFew: it fails nothing and the geometric mean
// skips it; and that when no result can be judged, run exits 2 and asks for
// more rounds. Two noisy rounds out of four move the median of every
// benchmark they hit, and a gate that judged nothing must not pass in
// silence.
func TestTooFewSamplesAreNotJudged(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("A", []float64{1000, 1000, 1000, 1000}, "") + bench("B", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("A", []float64{2000, 2000, 1000, 1000}, "") + bench("B", series(1000, 8), "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "A", "sec/op"); r.verdict != tooFew {
		t.Fatalf("verdict = %v, want tooFew", r.verdict)
	}
	if rep.failed() || rep.geoN != 1 {
		t.Fatalf("failed=%v geoN=%d: unjudged results must not count", rep.failed(), rep.geoN)
	}

	few := writeInput(t, t.TempDir(), "few.txt", bench("A", series(1000, 4), ""))
	var out, errOut bytes.Buffer
	if code := run([]string{few, few}, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "run more rounds") {
		t.Fatalf("only unjudged results: exit %d, stderr %q", code, errOut.String())
	}
}

// TestNoisySlowdownJustPastTheLimitIsOnlySuspect checks that a noisy metric
// whose median lands just past the limit (+11%, as a tail latency on a
// shared disk may) is suspect, reported without failing the gate: the head
// is significantly worse, but not confidently worse than the base grown by
// 10%. The test first checks that its fixture is significant and past the
// limit, so that it cannot pass for a weaker reason.
func TestNoisySlowdownJustPastTheLimitIsOnlySuspect(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/gitrepo": bench("PutTx", []float64{900, 950, 1000, 1000, 1050, 1100, 950, 1050}, "")})
	head := mustLoad(t, map[string]string{"m/gitrepo": bench("PutTx", []float64{1000, 1060, 1110, 1110, 1170, 1220, 1050, 1150}, "")})
	rep := compare(base, head, testPolicy)
	r := find(t, rep, "PutTx", "sec/op")
	if r.p >= testPolicy.alpha || r.delta <= testPolicy.time {
		t.Fatalf("fixture should be significant and past the limit: p=%.3f delta=%.3f", r.p, r.delta)
	}
	if r.verdict != suspect || len(rep.regressions()) != 0 {
		t.Fatalf("verdict = %v, want suspect", r.verdict)
	}
}

// TestRunReportsArePinned pins both reports of run, byte for byte, for
// files that give every kind of row and line: a regression in time and one
// in allocations, an unchanged counter, a slower median latency whose p90-ms
// and cas_retries go unjudged, a result with too few samples, a benchmark on
// each side only, and a geometric mean past its limit. The text goes to the
// job log and the Markdown to the summary of pull requests, so they are the
// tool's contract; the expected texts are what the tool printed before its
// flags were validated (review C35), with the default flags.
func TestRunReportsArePinned(t *testing.T) {
	dir := t.TempDir()
	base := writeInput(t, dir, "base.txt", bench("Get", series(1000, 8), "\t 64 B/op\t 2 allocs/op")+
		bench("Put", series(2000, 8), "\t 1.00 p50-ms\t 2.0 p90-ms\t 3 cas_retries")+
		bench("Few", []float64{1000, 1000, 1000, 1000}, "")+bench("Old", series(1000, 8), ""))
	head := writeInput(t, dir, "head.txt", bench("Get", series(1200, 8), "\t 64 B/op\t 3 allocs/op")+
		bench("Put", series(2100, 8), "\t 1.02 p50-ms\t 2.5 p90-ms\t 4 cas_retries")+
		bench("Few", []float64{2000, 2000, 1000, 1000}, "")+bench("New", series(1000, 8), ""))
	summary := filepath.Join(dir, "summary.md")

	var out, errOut bytes.Buffer
	if code := run([]string{"-summary", summary, "-title", "Gate", "-context", "ctx", base, head}, &out, &errOut); code != 1 || errOut.Len() != 0 {
		t.Fatalf("exit %d, stderr %q; want 1 and nothing", code, errOut.String())
	}
	wantText := "benchmark  unit       base         head         delta                   verdict\n" +
		"bench Get  sec/op     998.7n ± 0%  1.199µ ± 0%  +20.00%  p=0.000 n=8+8  REGRESSION\n" +
		"bench Get  B/op       64.00 ± 0%   64.00 ± 0%   ~        p=1.000 n=8+8  \n" +
		"bench Get  allocs/op  2.000 ± 0%   3.000 ± 0%   +50.00%  p=0.000 n=8+8  REGRESSION\n" +
		"bench Put  p50-ms     1.000 ± 0%   1.020 ± 0%   +2.00%   p=0.000 n=8+8  slower\n" +
		"bench Few  sec/op     1.000µ ± ∞   1.500µ ± ∞   ~        p=0.429 n=4+4  too few samples\n" +
		"\n" +
		"geomean of the time per operation over 2 benchmarks: +10.63%\n" +
		"not judged: 1 results with fewer than 6 samples on a side\n" +
		"new (no baseline): bench New\n" +
		"removed: bench Old\n" +
		"\n" +
		"verdict: 2 regression(s), and the geometric mean of the time per operation grew +10.63% (limit +5%)\n"
	if got := out.String(); got != wantText {
		t.Errorf("text report =\n%s\nwant\n%s", got, wantText)
	}
	wantMarkdown := "## Gate: ❌ 2 regression(s), and the geometric mean of the time per operation grew +10.63% (limit +5%)\n" +
		"\n" +
		"ctx\n" +
		"\n" +
		"A regression is a result confidently worse (one-sided U test, p < 0.05) than the base grown by 10% in time or 10% in allocations and per-op counters (B/op, allocs/op, */op), or a geometric mean of the time per operation more than 5% above the base's. Time is the median latency (p50-ms) of benchmarks that report it, else the mean (sec/op); tail percentiles are not judged. 🟠 marks a significant slowdown whose median is past the limit without that confidence; it does not fail the gate.\n" +
		"\n" +
		"Significant differences:\n" +
		"\n" +
		"| | benchmark | unit | base | head | delta | p |\n" +
		"|---|---|---|--:|--:|--:|---|\n" +
		"| ❌ | `bench Get` | sec/op | 998.7n ± 0% | 1.199µ ± 0% | +20.00% | p=0.000 n=8+8 |\n" +
		"| ❌ | `bench Get` | allocs/op | 2.000 ± 0% | 3.000 ± 0% | +50.00% | p=0.000 n=8+8 |\n" +
		"| 🟡 | `bench Put` | p50-ms | 1.000 ± 0% | 1.020 ± 0% | +2.00% | p=0.000 n=8+8 |\n" +
		"\n" +
		"Geometric mean of the time per operation over 2 benchmarks: +10.63%.\n" +
		"\n" +
		"Not judged: 1 results with fewer than 6 samples on a side.\n" +
		"\n" +
		"New, without a baseline: `bench New`.\n" +
		"\n" +
		"Measured on the base only: `bench Old`.\n" +
		"\n" +
		"<details><summary>All 5 results</summary>\n" +
		"\n" +
		"| | benchmark | unit | base | head | delta | p |\n" +
		"|---|---|---|--:|--:|--:|---|\n" +
		"| ❌ | `bench Get` | sec/op | 998.7n ± 0% | 1.199µ ± 0% | +20.00% | p=0.000 n=8+8 |\n" +
		"|  | `bench Get` | B/op | 64.00 ± 0% | 64.00 ± 0% | ~ | p=1.000 n=8+8 |\n" +
		"| ❌ | `bench Get` | allocs/op | 2.000 ± 0% | 3.000 ± 0% | +50.00% | p=0.000 n=8+8 |\n" +
		"| 🟡 | `bench Put` | p50-ms | 1.000 ± 0% | 1.020 ± 0% | +2.00% | p=0.000 n=8+8 |\n" +
		"| ⚪ | `bench Few` | sec/op | 1.000µ ± ∞ | 1.500µ ± ∞ | ~ | p=0.429 n=4+4 |\n" +
		"\n" +
		"</details>\n" +
		"\n"
	md, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	if string(md) != wantMarkdown {
		t.Errorf("Markdown report =\n%s\nwant\n%s", md, wantMarkdown)
	}
}

// TestRunRefusesFlagsOutOfRange checks the ranges of the numeric flags
// (review C35): -alpha above 0 and below 1, -time, -alloc and -geomean
// finite percents of 0 or more, -min-samples 1 or more. A value outside
// ends run with status 2, nothing on stdout, and on stderr the flag
// package's form of a bad value, then the usage. The flag package checks
// only that a number is one: -alpha 5 called every difference significant,
// a negative threshold failed results that did not move, and -min-samples 0
// judged results of one value. The ends of each range pass.
func TestRunRefusesFlagsOutOfRange(t *testing.T) {
	base := writeInput(t, t.TempDir(), "base.txt", bench("Get", series(1000, 8), ""))
	for _, tc := range []struct {
		flag, value, shown, want string
	}{
		{"alpha", "0", "0", "above 0 and below 1"},
		{"alpha", "1", "1", "above 0 and below 1"},
		{"alpha", "5", "5", "above 0 and below 1"},
		{"alpha", "-0.05", "-0.05", "above 0 and below 1"},
		{"alpha", "NaN", "NaN", "above 0 and below 1"},
		{"time", "-1", "-1", "a finite percent, 0 or more"},
		{"time", "inf", "+Inf", "a finite percent, 0 or more"},
		{"alloc", "-0.5", "-0.5", "a finite percent, 0 or more"},
		{"geomean", "NaN", "NaN", "a finite percent, 0 or more"},
		{"min-samples", "0", "0", "1 or more"},
		{"min-samples", "-3", "-3", "1 or more"},
	} {
		var out, errOut bytes.Buffer
		code := run([]string{"-" + tc.flag, tc.value, base, base}, &out, &errOut)
		want := fmt.Sprintf("invalid value %q for flag -%s: must be %s\nusage: benchgate [flags] base.txt head.txt\n", tc.shown, tc.flag, tc.want)
		if code != 2 || out.Len() != 0 || !strings.HasPrefix(errOut.String(), want) {
			t.Errorf("-%s %s: exit %d, stdout %q, stderr %q; want 2, nothing and %q", tc.flag, tc.value, code, out.String(), errOut.String(), want)
		}
	}
	for _, args := range [][]string{{"-alpha", "0.999"}, {"-alpha", "1e-9"}, {"-time", "0"}, {"-alloc", "0"}, {"-geomean", "0"}, {"-min-samples", "1"}} {
		var out, errOut bytes.Buffer
		if code := run(append(args, base, base), &out, &errOut); code != 0 {
			t.Errorf("%v: exit %d, want 0\n%s", args, code, errOut.String())
		}
	}
}

// TestIgnoredMedianLeavesTheTimeToTheMean checks that a benchmark reporting
// p50-ms is judged on its mean when -ignore lists p50-ms (review C35): its
// sec/op row is back, a slowdown in it is a regression, and the geometric
// mean counts it. timedByMedian used to drop the sec/op row although the
// p50-ms row it gave way to was ignored, which left the benchmark with no
// time row at all, so no slowdown of it could fail the gate.
func TestIgnoredMedianLeavesTheTimeToTheMean(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Put", series(1000, 8), "\t 1.00 p50-ms")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Put", series(1500, 8), "\t 1.00 p50-ms")})
	pol := testPolicy
	pol.ignore = map[string]bool{"cas_retries": true, "p50-ms": true}
	rep := compare(base, head, pol)
	if r := find(t, rep, "Put", "sec/op"); r.verdict != regression || !rep.failed() {
		t.Fatalf("sec/op verdict = %v, want regression", r.verdict)
	}
	for _, r := range rep.rows {
		if r.unit == "p50-ms" {
			t.Fatal("the ignored p50-ms has a row")
		}
	}
	if rep.geoN != 1 || math.Abs(rep.geomean-0.5) > 0.01 {
		t.Fatalf("geomean %.3f over %d benchmarks, want +0.5 over 1 (the mean)", rep.geomean, rep.geoN)
	}
}
