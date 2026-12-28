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
//
// scripts/bench-gate.sh builds and runs it, on a developer's machine and in
// the performance gate of bench.yml, which runs its tests first. The text
// report goes to the job log and the Markdown report of -summary to the job
// summary, where pull requests show it: their text is part of the tool's
// contract, with the flags, the exit status and the verdicts. main.go holds
// the command line, gate.go the reading and the statistics, report.go the
// two reports.
//
// Errors: a file that cannot be read or parsed, two files without a
// benchmark in common or without a result to judge, and a report that cannot
// be written end the command with status 2, after "benchgate: <error>" on
// standard error; a bad flag, a value out of its range (-alpha above 0 and
// below 1, the thresholds finite percents of 0 or more, -min-samples 1 or
// more) or a count of files other than two prints the usage instead.
// Concurrency: one goroutine; the only package-level values, a compiled
// pattern and a table, are read-only.
// Why a module of its own: golang.org/x/perf and go-moremath stay out of the
// requirements of the main module, which are LedgerDB's. Why no
// context.Context: the command reads two local files once and exits, so
// there is nothing to cancel but the process.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
)

// main runs the command with the arguments of the process and exits with the
// status run returns.
func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is the command line: it reads the flags in args, judges the head file
// against the base file, writes the text report to stdout and, with
// -summary, appends the Markdown report to a file. It returns the exit
// status: 0 without a regression, 1 with one, 2 on any error, even after a
// report was written.
//
// Errors go to stderr, not to the caller: for the command line, what
// parseFlags prints; otherwise "benchgate: " and the error of load,
// writeText or appendMarkdown as it is, or the refusal of two files without
// a benchmark in common or without a result with enough samples, which would
// pass the gate without measuring anything.
// Concurrency: one goroutine; nothing shared but the writers.
//
// Time: O(b + c + R) | Space: O(n + R), where b is the size of the two
// files, n the number of values they hold, c the cost of compare and R the
// size of the reports.
func run(args []string, stdout, stderr io.Writer) int {
	pol, opts, ok := parseFlags(args, stderr)
	if !ok {
		return 2
	}
	fail := func(err error) int {
		_, _ = fmt.Fprintf(stderr, "benchgate: %v\n", err)
		return 2
	}
	base, err := load(opts.base)
	if err != nil {
		return fail(err)
	}
	head, err := load(opts.head)
	if err != nil {
		return fail(err)
	}
	rep := compare(base, head, pol)
	switch {
	case len(rep.rows) == 0:
		return fail(errors.New("the two result sets have no benchmark in common"))
	case rep.judged() == 0:
		return fail(fmt.Errorf("no result has %d samples on each side; run more rounds", pol.minSamples))
	}
	if err := writeText(stdout, rep, pol); err != nil {
		return fail(err)
	}
	if opts.summary != "" {
		if err := appendMarkdown(opts.summary, rep, pol, opts.title, opts.context); err != nil {
			return fail(err)
		}
	}
	if rep.failed() {
		return 1
	}
	return 0
}

// options is what the command line names besides the policy: the two
// result files, and the file, heading and context line of the Markdown
// report (-summary, -title, -context; no file means no Markdown report).
//
// Concurrency: parseFlags fills it; afterwards it is only read.
type options struct {
	base, head              string
	summary, title, context string
}

// parseFlags reads the command line in args into the policy and the
// options, and reports false when the command must end with status 2.
//
// The thresholds are percents on the command line (-time 10) and fractions
// in the policy (0.10), the form of the relative changes they bound.
//
// Guarantees: with true, the policy holds what policy documents: an alpha
// above 0 and below 1, finite thresholds of 0 or more and a positive
// minSamples; the flag package checks only that a number is one, and a value
// out of range would pass or fail every result without measuring anything
// (-alpha 5 calls every difference significant, -min-samples 0 judges a
// single value, a negative -time fails results that did not move).
// Errors go to stderr, and false comes back: for a flag the flag package
// rejects, its message and the usage; for a value out of its range, a
// message of the same form ("invalid value \"5\" for flag -alpha: must be
// above 0 and below 1") and the usage; the usage alone for -h and for a
// count of files other than two.
// Concurrency: one goroutine; nothing shared but stderr.
//
// Time: O(a) | Space: O(a), where a is the size of args.
func parseFlags(args []string, stderr io.Writer) (policy, options, bool) {
	fs := flag.NewFlagSet("benchgate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	alpha := fs.Float64("alpha", 0.05, "significance level of the U test")
	timeThreshold := fs.Float64("time", 10, "largest accepted significant slowdown of a time metric, in percent")
	allocThreshold := fs.Float64("alloc", 10, "largest accepted significant growth of an allocation or per-op counter, in percent")
	geomeanThreshold := fs.Float64("geomean", 5, "largest accepted growth of the geometric mean of the time per operation, in percent")
	minSamples := fs.Int("min-samples", 6, "fewest values per side a result needs to be judged")
	ignore := fs.String("ignore", "cas_retries", "comma-separated units that are left out of the report and never judged")
	var opts options
	fs.StringVar(&opts.summary, "summary", "", "append the Markdown report to this file (for example $GITHUB_STEP_SUMMARY)")
	fs.StringVar(&opts.title, "title", "Performance gate", "heading of the Markdown report")
	fs.StringVar(&opts.context, "context", "", "line describing what was compared, shown under the heading")
	errs := &printer{w: stderr}
	fs.Usage = func() {
		errs.printf("usage: benchgate [flags] base.txt head.txt\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return policy{}, opts, false // the flag package has printed the usage, after the error of a bad flag
	}
	percent := func(v float64) bool { return v >= 0 && v <= math.MaxFloat64 } // false for NaN and ±Inf too
	for _, c := range [...]struct {
		flag string
		ok   bool
		want string
	}{
		{"alpha", *alpha > 0 && *alpha < 1, "above 0 and below 1"},
		{"time", percent(*timeThreshold), "a finite percent, 0 or more"},
		{"alloc", percent(*allocThreshold), "a finite percent, 0 or more"},
		{"geomean", percent(*geomeanThreshold), "a finite percent, 0 or more"},
		{"min-samples", *minSamples >= 1, "1 or more"},
	} {
		if !c.ok {
			errs.printf("invalid value %q for flag -%s: must be %s\n", fs.Lookup(c.flag).Value, c.flag, c.want)
			fs.Usage()
			return policy{}, opts, false
		}
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return policy{}, opts, false
	}
	opts.base, opts.head = fs.Arg(0), fs.Arg(1)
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
	return pol, opts, true
}

// appendMarkdown appends the Markdown report to the file at path, creating
// it (mode 0644, less the umask) when it does not exist. Why append: the
// file is usually $GITHUB_STEP_SUMMARY, which gathers the summaries of a
// whole job, and bench-gate.sh and bench.yml add their notes after the
// report.
//
// Guarantees: the file is closed on every path; what it held is kept.
// Errors: the open's (it names the path), the write's or the close's, as
// they are; when the write fails, its error wins over the close's.
// Concurrency: one goroutine; two processes appending to one file at once
// may interleave their reports.
//
// Time: O(R) | Space: O(r), those of writeMarkdown, where R is the size of
// the report and r the number of rows.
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
