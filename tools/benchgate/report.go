package main

import (
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"

	"golang.org/x/perf/benchmath"
	"golang.org/x/perf/benchunit"
)

// verdicts gives each verdict its mark in the last column of the text report
// and its emoji in the first column of the Markdown tables; unchanged has
// neither, so a row without news stays blank. Indexed by verdict. Read-only.
var verdicts = [...]struct{ mark, emoji string }{
	unchanged:  {"", ""},
	improved:   {"faster", "🟢"},
	slower:     {"slower", "🟡"},
	suspect:    {"slower, maybe beyond the limit", "🟠"},
	regression: {"REGRESSION", "❌"},
	tooFew:     {"too few samples", "⚪"},
}

// formatSummary formats one side of a row as benchstat does: the median,
// scaled with an SI prefix, or a binary one for bytes ("1.199µ", "1.025Ki"),
// then "±" and how far the farther bound of its confidence interval lies
// from it, in percent ("± 3%", or "± ∞" with too few values for an
// interval).
func formatSummary(s benchmath.Summary, unit string) string {
	return fmt.Sprintf("%s ± %s", benchunit.Scale(s.Center, benchunit.ClassOf(unit)), s.PctRangeString())
}

// formatDelta formats the change of a row: "~" when it is not significant or
// not judged, "+∞" for growth from zero, else the signed percentage with two
// decimals ("+20.00%").
func formatDelta(r row) string {
	switch {
	case r.verdict == unchanged || r.verdict == tooFew:
		return "~"
	case math.IsInf(r.delta, 1):
		return "+∞"
	}
	return fmt.Sprintf("%+.2f%%", 100*r.delta)
}

// formatP formats the evidence behind a row: the p-value of the two-sided U
// test and the number of values on each side ("p=0.000 n=8+8").
func formatP(r row) string {
	return fmt.Sprintf("p=%.3f n=%d+%d", r.p, r.nBase, r.nHead)
}

// verdictLine says in one line what fails the gate, or that nothing does:
// the text report ends with it and the heading of the Markdown report
// carries it.
//
// Time: O(r) | Space: O(g), where r is the number of rows and g the number
// of regressions.
func verdictLine(rep report, pol policy) string {
	regs := len(rep.regressions())
	geo := fmt.Sprintf("the geometric mean of the time per operation grew %+.2f%% (limit +%g%%)", 100*rep.geomean, 100*pol.geomean)
	switch {
	case regs == 0 && !rep.geoRegressed:
		return "no significant regression"
	case regs == 0:
		return geo
	case rep.geoRegressed:
		return fmt.Sprintf("%d regression(s), and %s", regs, geo)
	}
	return fmt.Sprintf("%d regression(s)", regs)
}

// printer writes formatted text and keeps the first error, so that a
// function writing many lines checks once, at the end. After an error it
// writes nothing more.
//
// Concurrency: for one goroutine; each writer of a report makes its own.
type printer struct {
	w   io.Writer
	err error // the first write error; nil while every write succeeded
}

// printf writes to p.w as fmt.Fprintf does, unless a write already failed.
//
// Time: O(n) | Space: O(n), where n is the size of the formatted text: one
// write to p.w.
func (p *printer) printf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

// writeText writes the text report: a table aligned in columns (benchmark,
// unit, base, head, delta, evidence, verdict) with a line per row, then the
// geometric mean, the count of results not judged, the benchmarks and the
// metrics measured on one side only and the verdict line.
//
// Errors: the first error of a write, as it is.
// Concurrency: one goroutine.
//
// Time: O(R) | Space: O(T), where R is the size of the report and T that of
// its table, which the tabwriter holds until it can align the columns.
func writeText(w io.Writer, rep report, pol policy) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	p := &printer{w: tw}
	p.printf("benchmark\tunit\tbase\thead\tdelta\t\tverdict\n")
	for _, r := range rep.rows {
		p.printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n", r.key, r.unit, formatSummary(r.base, r.unit), formatSummary(r.head, r.unit),
			formatDelta(r), formatP(r), verdicts[r.verdict].mark)
	}
	if p.err != nil {
		return p.err
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	p = &printer{w: w}
	if rep.geoN > 0 {
		p.printf("\ngeomean of the time per operation over %d benchmarks: %+.2f%%\n", rep.geoN, 100*rep.geomean)
	}
	if n := len(rep.rows) - rep.judged(); n > 0 {
		p.printf("not judged: %d results with fewer than %d samples on a side\n", n, pol.minSamples)
	}
	for _, k := range rep.added {
		p.printf("new (no baseline): %s\n", k.oneSided())
	}
	for _, k := range rep.removed {
		p.printf("removed: %s\n", k.oneSided())
	}
	p.printf("\nverdict: %s\n", verdictLine(rep, pol))
	return p.err
}

// writeMarkdown writes the Markdown report: a heading with the status and
// the verdict line, the context line when there is one, the policy in words,
// a table of the significant differences, the geometric mean, the results
// not judged, the benchmarks and the metrics measured on one side only, and
// every row in a collapsed table.
//
// Errors: the first error of a write, as it is.
// Concurrency: one goroutine.
//
// Time: O(R) | Space: O(r + l), where R is the size of the report, r the
// number of rows, for the list of the significant ones, and l the length of
// the longer of the two lists joinKeys builds.
func writeMarkdown(w io.Writer, rep report, pol policy, title, context string) error {
	p := &printer{w: w}
	status := "✅"
	if rep.failed() {
		status = "❌"
	}
	p.printf("## %s: %s %s\n\n", title, status, verdictLine(rep, pol))
	if context != "" {
		p.printf("%s\n\n", context)
	}
	p.printf("A regression is a result confidently worse (one-sided U test, p < %g) than the base grown by "+
		"%g%% in time or %g%% in allocations and per-op counters (B/op, allocs/op, */op), "+
		"or a geometric mean of the time per operation more than %g%% above the base's. "+
		"Time is the median latency (p50-ms) of benchmarks that report it, else the mean (sec/op); tail percentiles are not judged. "+
		"🟠 marks a significant slowdown whose median is past the limit without that confidence; it does not fail the gate.\n\n",
		pol.alpha, 100*pol.time, 100*pol.alloc, 100*pol.geomean)

	var notable []row
	for _, r := range rep.rows {
		if r.verdict != unchanged && r.verdict != tooFew {
			notable = append(notable, r)
		}
	}
	if len(notable) > 0 {
		p.printf("Significant differences:\n\n")
		markdownTable(p, notable)
		p.printf("\n")
	}
	if rep.geoN > 0 {
		p.printf("Geometric mean of the time per operation over %d benchmarks: %+.2f%%.\n\n", rep.geoN, 100*rep.geomean)
	}
	if n := len(rep.rows) - rep.judged(); n > 0 {
		p.printf("Not judged: %d results with fewer than %d samples on a side.\n\n", n, pol.minSamples)
	}
	if len(rep.added) > 0 {
		p.printf("New, without a baseline: %s.\n\n", joinKeys(rep.added))
	}
	if len(rep.removed) > 0 {
		p.printf("Measured on the base only: %s.\n\n", joinKeys(rep.removed))
	}
	p.printf("<details><summary>All %d results</summary>\n\n", len(rep.rows))
	markdownTable(p, rep.rows)
	p.printf("\n</details>\n\n")
	return p.err
}

// markdownTable writes rows through p as a Markdown table: the verdict's
// emoji, the benchmark in code quotes, the unit, both sides, the change and
// the evidence.
//
// Time: O(T) | Space: O(1) beyond a line, where T is the size of the table.
func markdownTable(p *printer, rows []row) {
	p.printf("| | benchmark | unit | base | head | delta | p |\n")
	p.printf("|---|---|---|--:|--:|--:|---|\n")
	for _, r := range rows {
		p.printf("| %s | `%s` | %s | %s | %s | %s | %s |\n", verdicts[r.verdict].emoji, r.key, r.unit,
			formatSummary(r.base, r.unit), formatSummary(r.head, r.unit), formatDelta(r), formatP(r))
	}
}

// joinKeys lists keys, entries of report.added or report.removed, for a
// sentence of the Markdown report: each in code quotes as oneSided names
// it, separated by commas.
//
// Time: O(L) | Space: O(L), where L is the length of the list.
func joinKeys(keys []key) string {
	names := make([]string, len(keys))
	for i, k := range keys {
		names[i] = "`" + k.oneSided() + "`"
	}
	return strings.Join(names, ", ")
}
