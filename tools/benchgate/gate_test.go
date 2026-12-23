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

var testPolicy = policy{alpha: 0.05, time: 0.10, alloc: 0.10, geomean: 0.05, minSamples: 6, ignore: map[string]bool{"cas_retries": true}}

// series returns n values around center, spread by ±0.5%, in a fixed order.
func series(center float64, n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = center * (1 + 0.005*float64(i%5-2)/2)
	}
	return out
}

// bench renders benchmark lines for name with one line per value.
func bench(name string, nsPerOp []float64, extra string) string {
	var sb strings.Builder
	for _, v := range nsPerOp {
		fmt.Fprintf(&sb, "Benchmark%s-8 \t 100\t %.1f ns/op%s\n", name, v, extra)
	}
	return sb.String()
}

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

func mustLoad(t *testing.T, pkgs map[string]string) *results {
	t.Helper()
	res, err := load(writeResults(t, pkgs))
	if err != nil {
		t.Fatal(err)
	}
	return res
}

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

func TestNoisyDifferenceIsNotSignificant(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", []float64{1000, 1300, 900, 1250, 950, 1200, 1000, 1150}, "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", []float64{1250, 950, 1300, 1000, 1200, 900, 1150, 1050}, "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Get", "sec/op"); r.verdict != unchanged || rep.failed() {
		t.Fatalf("verdict = %v (p %.3f), want unchanged", r.verdict, r.p)
	}
}

func TestImprovementPasses(t *testing.T) {
	base := mustLoad(t, map[string]string{"m/bench": bench("Get", series(1000, 8), "")})
	head := mustLoad(t, map[string]string{"m/bench": bench("Get", series(700, 8), "")})
	rep := compare(base, head, testPolicy)
	if r := find(t, rep, "Get", "sec/op"); r.verdict != improved || rep.failed() {
		t.Fatalf("verdict = %v, want improved", r.verdict)
	}
}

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

// Write benchmarks on a shared runner: stalls double the mean and the tail
// of the head while its median stays put. Nothing of that is a regression,
// and the geomean follows the median.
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

func TestRunExitCodesAndReports(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("pkg: m/bench\n"+content), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	base := write("base.txt", bench("Get", series(1000, 8), ""))
	same := write("same.txt", bench("Get", series(1000, 8), ""))
	slow := write("slow.txt", bench("Get", series(1500, 8), ""))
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
	other := write("other.txt", bench("Unrelated", series(1000, 8), ""))
	if code := run([]string{base, other}, &out, &errOut); code != 2 {
		t.Fatalf("nothing in common: exit %d, want 2", code)
	}
}

// Two noisy rounds out of four move the median of every benchmark they hit:
// with too few samples nothing is judged, and the geomean ignores them.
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

	dir := t.TempDir()
	few := filepath.Join(dir, "few.txt")
	if err := os.WriteFile(few, []byte("pkg: m/bench\n"+bench("A", series(1000, 4), "")), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{few, few}, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "run more rounds") {
		t.Fatalf("only unjudged results: exit %d, stderr %q", code, errOut.String())
	}
}

// A noisy metric whose median lands just past the limit (a tail latency on a
// shared disk, say) is reported but does not fail: the head is not
// confidently worse than the base grown by 10%.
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
