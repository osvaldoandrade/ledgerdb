// Command benchgate compares two sets of Go benchmark results, such as the
// base and the head of a pull request measured in interleaved rounds on one
// machine, and fails when the head is significantly slower.
//
// It uses the statistics of benchstat (golang.org/x/perf): the median of each
// benchmark on each side and Mann-Whitney U tests between the sides. A result
// is a regression when the head is confidently worse than the base grown by
// the threshold of its unit (a one-sided U test, p < -alpha): -time for time,
// -alloc for B/op, allocs/op and every other per-op counter. A significant
// slowdown whose median merely lands past the threshold is reported without
// failing, so a noisy metric does not fail the gate by chance. The geometric
// mean of the time per operation over all benchmarks must not grow by more
// than -geomean either, which catches a slowdown spread thinly over many
// benchmarks.
//
// The time of a benchmark is the median latency of its operations (p50-ms)
// when it reports one, and its mean (sec/op) otherwise: on a shared runner a
// few stalled disk writes swing the mean of a write benchmark by tens of
// percent while the median holds. Tail percentiles (p90-ms and the like) are
// not judged. Units that are neither (throughput such as B/s, which mirrors
// sec/op, and the units listed in -ignore) are not judged, and neither is a
// result with fewer than -min-samples values on a side: with fewer, two noisy
// rounds are enough to move a median.
//
// Usage:
//
//	benchgate [flags] base.txt head.txt
//
// The exit status is 0 without regressions, 1 with regressions and 2 on
// errors.
package main

import (
	"flag"
	"io"
	"os"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("benchgate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	alpha := fs.Float64("alpha", 0.05, "significance level of the U test")
	timeThreshold := fs.Float64("time", 10, "largest accepted significant slowdown of a time metric, in percent")
	allocThreshold := fs.Float64("alloc", 10, "largest accepted significant growth of an allocation or per-op counter, in percent")
	geomeanThreshold := fs.Float64("geomean", 5, "largest accepted growth of the geometric mean of the time per operation, in percent")
	minSamples := fs.Int("min-samples", 6, "fewest values per side a result needs to be judged")
	ignore := fs.String("ignore", "cas_retries", "comma-separated units that are reported but never judged")
	summary := fs.String("summary", "", "append the Markdown report to this file (for example $GITHUB_STEP_SUMMARY)")
	title := fs.String("title", "Performance gate", "heading of the Markdown report")
	context := fs.String("context", "", "line describing what was compared, shown under the heading")
	errs := &printer{w: stderr}
	fs.Usage = func() {
		errs.printf("usage: benchgate [flags] base.txt head.txt\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return 2
	}

	base, err := load(fs.Arg(0))
	if err != nil {
		errs.printf("benchgate: %v\n", err)
		return 2
	}
	head, err := load(fs.Arg(1))
	if err != nil {
		errs.printf("benchgate: %v\n", err)
		return 2
	}
	pol := policy{
		alpha:      *alpha,
		time:       *timeThreshold / 100,
		alloc:      *allocThreshold / 100,
		geomean:    *geomeanThreshold / 100,
		minSamples: *minSamples,
		ignore:     map[string]bool{},
	}
	for _, unit := range strings.Split(*ignore, ",") {
		if unit = strings.TrimSpace(unit); unit != "" {
			pol.ignore[unit] = true
		}
	}

	rep := compare(base, head, pol)
	if len(rep.rows) == 0 {
		errs.printf("benchgate: the two result sets have no benchmark in common\n")
		return 2
	}
	if rep.judged() == 0 {
		errs.printf("benchgate: no result has %d samples on each side; run more rounds\n", pol.minSamples)
		return 2
	}
	if err := writeText(stdout, rep, pol); err != nil {
		errs.printf("benchgate: %v\n", err)
		return 2
	}
	if *summary != "" {
		if err := appendMarkdown(*summary, rep, pol, *title, *context); err != nil {
			errs.printf("benchgate: %v\n", err)
			return 2
		}
	}
	if rep.failed() {
		return 1
	}
	return 0
}

func appendMarkdown(path string, rep report, pol policy, title, context string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := writeMarkdown(f, rep, pol, title, context); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
