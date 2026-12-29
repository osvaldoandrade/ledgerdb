package cli

import (
	"fmt"
	"io"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/spf13/cobra"
)

// This file holds the steps that several commands share: how a command that
// only groups others is built, how a long step runs behind the spinner, and
// how results are printed ("key: value" rows, per-stream issues, sizes and
// hashes; JSON goes through writeJSON). A change to a step shows in every
// command that runs it, which is the point: clients expect the commands to
// print alike.
//
// The output types of the commands (the *Output structs) are plain values
// that one call builds and encodes; none is shared between goroutines.

// groupCmd returns a command that only groups subcommands, such as doc or
// index: called alone it prints its help on its stdout, and an argument
// fails like an unknown command of the root (groupArgs), exit 2.
//
// Guarantees: a new command on every call, without flags of its own and
// without Long, so its help shows short.
// Errors: of the command it returns, called alone: the writer's.
// Concurrency: builds a value its caller owns.
//
// Time: O(1) | Space: O(1).
func groupCmd(use, short string) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: groupArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		return cmd.Help()
	}}
}

// spin runs step, the use case of a long command or an exchange with origin,
// behind a spinner on the stderr of cmd, its label drawn in style
// (renderer.accent for the step of the command itself, renderer.dim for the
// automatic sync around it). The spinner draws only on a terminal and never
// with --json (spinnerEnabled), so stdout carries nothing but the result.
//
// Guarantees: step has returned when spin returns, and the spinner line is
// erased (withSpinner).
// Errors: step's, as it is.
// Concurrency: with the spinner on, step runs on a goroutine of its own
// while this one draws; step may read the options of the command, which
// nothing else touches meanwhile, but must not write to stderr.
// Why asJSON and not the options: the spinner depends on the output mode
// alone. index watch calls withSpinner itself: --quiet also turns its
// spinner off, and it draws one per sync of its loop.
//
// Time: O(1) | Space: O(1), plus step's and two stat system calls of stderr.
func spin(cmd *cobra.Command, asJSON bool, style func(renderer, string) string, label string, step func() error) error {
	stderr := cmd.ErrOrStderr()
	return withSpinner(stderr, spinnerEnabled(stderr, asJSON), style(newRenderer(stderr, asJSON), label), step)
}

// writeRows writes rows, pairs of key and value, as "key: value" lines in
// their order, the key styled by ui (writeKV).
//
// Errors: the first error of the writer; no row is written after it.
// Concurrency: as safe as out; rows is only read.
//
// Time: O(r) | Space: O(1), where r is the length of the rows.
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

// shortHash returns the first 12 characters of hash, the abbreviation the
// text output prints for commits and transaction hashes, or hash itself
// when it is shorter ("" stays "").
//
// Concurrency: pure; safe from any goroutine.
func shortHash(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

// humanBytes returns size in binary units with one decimal ("15.5 KiB"),
// in bytes below 1 KiB ("512 B"), and "0 B" for zero or less.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(log size) | Space: O(1), where size is the argument; an int64
// takes at most five divisions.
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
