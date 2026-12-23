package main

import (
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"

	"golang.org/x/perf/benchunit"
)

func (v verdict) mark() string {
	switch v {
	case improved:
		return "faster"
	case slower:
		return "slower"
	case suspect:
		return "slower, maybe beyond the limit"
	case regression:
		return "REGRESSION"
	case tooFew:
		return "too few samples"
	}
	return ""
}

func (v verdict) emoji() string {
	switch v {
	case improved:
		return "🟢"
	case slower:
		return "🟡"
	case suspect:
		return "🟠"
	case regression:
		return "❌"
	case tooFew:
		return "⚪"
	}
	return ""
}

func formatValue(s float64, unit string) string {
	return benchunit.Scale(s, benchunit.ClassOf(unit))
}

func formatSummary(r row, side string) string {
	s := r.base
	if side == "head" {
		s = r.head
	}
	return fmt.Sprintf("%s ± %s", formatValue(s.Center, r.unit), s.PctRangeString())
}

func formatDelta(r row) string {
	switch {
	case r.verdict == unchanged || r.verdict == tooFew:
		return "~"
	case math.IsInf(r.delta, 1):
		return "+∞"
	}
	return fmt.Sprintf("%+.2f%%", 100*r.delta)
}

func formatP(r row) string {
	return fmt.Sprintf("p=%.3f n=%d+%d", r.p, r.nBase, r.nHead)
}

func verdictLine(rep report, pol policy) string {
	regs := rep.regressions()
	switch {
	case len(regs) == 0 && !rep.geoRegressed:
		return "no significant regression"
	case len(regs) == 0:
		return fmt.Sprintf("the geometric mean of the time per operation grew %+.2f%% (limit +%g%%)", 100*rep.geomean, 100*pol.geomean)
	case rep.geoRegressed:
		return fmt.Sprintf("%d regression(s), and the geometric mean of the time per operation grew %+.2f%% (limit +%g%%)",
			len(regs), 100*rep.geomean, 100*pol.geomean)
	}
	return fmt.Sprintf("%d regression(s)", len(regs))
}

func policyLine(pol policy) string {
	return fmt.Sprintf("A regression is a result confidently worse (one-sided U test, p < %g) than the base grown by "+
		"%g%% in time or %g%% in allocations and per-op counters (B/op, allocs/op, */op), "+
		"or a geometric mean of the time per operation more than %g%% above the base's. "+
		"Time is the median latency (p50-ms) of benchmarks that report it, else the mean (sec/op); tail percentiles are not judged. "+
		"🟠 marks a significant slowdown whose median is past the limit without that confidence; it does not fail the gate.",
		pol.alpha, 100*pol.time, 100*pol.alloc, 100*pol.geomean)
}

// printer writes formatted text and keeps the first error.
type printer struct {
	w   io.Writer
	err error
}

func (p *printer) printf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

func writeText(w io.Writer, rep report, pol policy) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	p := &printer{w: tw}
	p.printf("benchmark\tunit\tbase\thead\tdelta\t\tverdict\n")
	for _, r := range rep.rows {
		p.printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n", r.key, r.unit, formatSummary(r, "base"), formatSummary(r, "head"),
			formatDelta(r), formatP(r), r.verdict.mark())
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
		p.printf("new (no baseline): %s\n", k)
	}
	for _, k := range rep.removed {
		p.printf("removed: %s\n", k)
	}
	p.printf("\nverdict: %s\n", verdictLine(rep, pol))
	return p.err
}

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
	p.printf("%s\n\n", policyLine(pol))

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

func markdownTable(p *printer, rows []row) {
	p.printf("| | benchmark | unit | base | head | delta | p |\n")
	p.printf("|---|---|---|--:|--:|--:|---|\n")
	for _, r := range rows {
		p.printf("| %s | `%s` | %s | %s | %s | %s | %s |\n", r.verdict.emoji(), r.key, r.unit,
			formatSummary(r, "base"), formatSummary(r, "head"), formatDelta(r), formatP(r))
	}
}

func joinKeys(keys []key) string {
	names := make([]string, len(keys))
	for i, k := range keys {
		names[i] = "`" + k.String() + "`"
	}
	return strings.Join(names, ", ")
}
