package cli

import (
	"fmt"
	"io"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/spf13/cobra"
)

// This file holds the steps that several commands share: how a command that
// only groups others is built, how a long step runs behind the spinner, and
// how results are printed (the lines of a text report, "key: value" rows,
// per-stream issues and sizes; JSON goes through writeJSON). A change to a
// step shows in every command that runs it, which is the point: clients
// expect the commands to print alike.
//
// The output types of the commands (the *Output structs) are plain values
// that one call builds and encodes; none is shared between goroutines.

// groupCmd returns a command that only groups subcommands, such as doc or
// index: called alone it prints its help on its stdout, and an argument
// fails like an unknown command of the root (groupArgs), exit 2.
//
// Guarantees: a new command on every call, without flags of its own and
// without Long, so its help shows short.
// Errors: of the command it returns, called alone: none; cobra reports a
// failed write of the help on stderr and returns nil.
// Concurrency: builds a value its caller owns.
//
// Time: O(1) | Space: O(1) to build. RunE: O(h + n·log n) | O(h), where h
// is the size of the help it writes and n the number of subcommands and
// flags the help lists, which cobra sorts.
func groupCmd(use, short string) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: groupArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		return cmd.Help()
	}}
}

// spin runs step, the use case of a long command or an exchange with origin,
// behind a spinner on the stderr of cmd, a command of the tree of opts, its
// label drawn in style (renderer.accent for the step of the command itself,
// renderer.dim for the automatic sync around it). The spinner draws only on
// a terminal and never with --json (spinnerEnabled), so stdout carries
// nothing but the result.
//
// Guarantees: step has returned when spin returns, and the spinner line is
// erased (withSpinner).
// Errors: step's, as it is.
// Concurrency: with the spinner on, step runs on a goroutine of its own
// while this one draws; step may read the options of the command, which
// nothing else touches meanwhile, but must not write to stderr.
// Why index watch calls withSpinner itself: --quiet also turns its spinner
// off, and it draws one per sync of its loop.
// Why a command keeps the result of its step in a variable of its own, and
// no generic variant of spin returns it: one instance per result type puts
// 36 KiB of types, dictionaries and tables into the binary, and every
// process pays for the size of the binary when it starts.
//
// Time: O(1) | Space: O(1), plus step's and two stat system calls of stderr.
func spin(cmd *cobra.Command, opts *RootOptions, style func(renderer, string) string, label string, step func() error) error {
	stderr := cmd.ErrOrStderr()
	return withSpinner(stderr, spinnerEnabled(stderr, opts.JSONOutput, opts.env), style(newRenderer(stderr, opts.JSONOutput, opts.env), label), step)
}

// lineWriter writes the text report of a command line by line and keeps the
// first error of its stream: once a write failed, the calls after it write
// nothing, so a command prints its lines without checking each one and
// returns end once.
//
// Invariants: ui is the renderer of the stream the lines go to; err is the
// first error of out, nil while every write succeeded.
// Concurrency: not safe for concurrent use: one per report, on the
// goroutine that prints it.
// Why it does not buffer: a line is one write, and a report costs no
// allocation of its own; a report that must reach its stream in fewer
// writes hands it a buffered writer (writeStatsResult).
type lineWriter struct {
	out io.Writer
	ui  renderer
	err error
}

// newLineWriter returns the lineWriter of a report on out, styled as out
// is: in colour on a terminal, in the environment env reads (newRenderer).
//
// Time: O(1) | Space: O(1), plus one stat system call when out is a file.
func newLineWriter(out io.Writer, env func(string) string) *lineWriter {
	return &lineWriter{out: out, ui: newRenderer(out, false, env)}
}

// printf writes the text format and args make (fmt.Fprintf), newlines
// included, in one write.
//
// Time: O(n) | Space: O(1), where n is the length of the text.
func (w *lineWriter) printf(format string, args ...any) {
	if w.err == nil {
		_, w.err = fmt.Fprintf(w.out, format, args...)
	}
}

// line writes text and a newline, in one write.
//
// Time: O(n) | Space: O(1), where n is len(text).
func (w *lineWriter) line(text string) {
	if w.err == nil {
		_, w.err = fmt.Fprintln(w.out, text)
	}
}

// rows writes rows as "key: value" lines, the keys styled (writeRows).
//
// Time: see writeRows.
func (w *lineWriter) rows(rows [][2]string) {
	if w.err == nil {
		w.err = writeRows(w.out, w.ui, rows)
	}
}

// issues writes one line per issue, the codes styled by ui (writeIssues),
// which is the renderer of the report or renderer{} for plain codes.
//
// Time: O(n) | Space: O(1), where n is the length of the issues.
func (w *lineWriter) issues(ui renderer, issues []chain.Issue) {
	if w.err == nil {
		w.err = writeIssues(w.out, ui, issues)
	}
}

// end returns the first error of the stream, nil when every line was
// written.
func (w *lineWriter) end() error {
	return w.err
}

// writeRows writes rows, pairs of key and value, as "key: value" lines in
// their order, the key styled by ui (writeKV).
//
// Errors: the first error of the writer; no row is written after it.
// Concurrency: as safe as out; rows is only read.
//
// Time: O(r) | Space: O(m), where r is the total length of the rows and m
// that of the longest, which writeKV builds as one string.
func writeRows(out io.Writer, ui renderer, rows [][2]string) error {
	for _, row := range rows {
		if err := writeKV(out, ui, row[0], row[1]); err != nil {
			return err
		}
	}
	return nil
}

// issueOutput is one per-stream problem in the JSON of integrity verify,
// backup verify and maintenance snapshot.
//
// Invariants: it has the fields of chain.Issue, which every one of them
// reports, in their order, so it converts from it; a field added to
// chain.Issue breaks the conversion at compile time.
type issueOutput struct {
	StreamPath string `json:"stream_path"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

// issueOutputs returns the JSON form of issues, in order.
//
// Guarantees: never nil; empty when there is no issue, which the
// "issues,omitempty" of every output leaves out, like nil.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(issues).
func issueOutputs(issues []chain.Issue) []issueOutput {
	out := make([]issueOutput, len(issues))
	for i, issue := range issues {
		out[i] = issueOutput(issue)
	}
	return out
}

// writeIssues writes one line per issue, "- <stream> [<code>] <message>",
// with the code styled as an error by ui.
//
// Errors: the first error of the writer; no line is written after it.
// Concurrency: as safe as out.
//
// Time: O(n) | Space: O(1), where n is the length of the issues.
func writeIssues(out io.Writer, ui renderer, issues []chain.Issue) error {
	for _, issue := range issues {
		if _, err := fmt.Fprintf(out, "- %s [%s] %s\n", issue.StreamPath, ui.err(issue.Code), issue.Message); err != nil {
			return err
		}
	}
	return nil
}

// humanBytes returns size in binary units with one decimal ("15.5 KiB"),
// in bytes below 1 KiB ("512 B"), and "0 B" for zero or less.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(log size) | Space: O(1), where size is the argument; an int64
// takes at most five turns of the loop.
func humanBytes(size int64) string {
	if size <= 0 {
		return "0 B"
	}
	const unit = 1024
	if size < unit {
		return fmt.Sprintf("%d B", size)
	}
	div := int64(unit)
	exp := 0
	for n := size / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(size)/float64(div), "KMGTPE"[exp])
}

// orEmpty returns s, or an empty slice when s is nil, so that the JSON of a
// list that is always present reads [] and never null.
//
// Concurrency: pure; safe from any goroutine.
func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
