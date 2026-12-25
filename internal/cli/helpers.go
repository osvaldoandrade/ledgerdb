package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

// writeKV writes one line "<key>: <value>" of the text output of a command,
// the key in the key style of ui.
//
// Errors: the writer's.
// Why one string: a single write per line, with no format to parse.
//
// Time: O(k + v) | Space: O(k + v), where k and v are the lengths of key and
// value.
func writeKV(out io.Writer, ui renderer, key, value string) error {
	_, err := io.WriteString(out, ui.key(key)+": "+value+"\n")
	return err
}

// colorOp returns op, the operation of a transaction as doc log and inspect
// blob print it, in the style of its kind: a put succeeds (ok), a patch
// changes part of a document (warn), a merge joins two histories (accent), a
// delete removes it (err); any other operation is dim.
func colorOp(ui renderer, op string) string {
	switch op {
	case "put":
		return ui.ok(op)
	case "patch":
		return ui.warn(op)
	case "merge":
		return ui.accent(op)
	case "delete":
		return ui.err(op)
	default:
		return ui.dim(op)
	}
}

// rawJSON returns data, a JSON value, to embed in the JSON output as it is,
// or nil, which encodes as null, when there is none (a delete carries no
// payload).
//
// Requires: data is empty or valid JSON; encoding/json rejects anything else
// when it encodes the output.
func rawJSON(data []byte) json.RawMessage {
	if len(data) == 0 {
		return nil
	}
	return json.RawMessage(data)
}

// configureLogger sets up logging from --log-level and --log-format, on the
// stderr of cmd, and keeps the logger in opts for the commands that log
// (serve). platform.ConfigureLogger also installs it as the default logger
// of the process (see there why).
//
// Errors: a level or format platform.ConfigureLogger does not know, marked
// as a usage error (exit 2) like any flag value that does not parse.
// Concurrency: see RootOptions; the default logger is the process's, so the
// command that configures it last wins.
//
// Time: O(1) | Space: O(1).
func configureLogger(cmd *cobra.Command, opts *RootOptions) error {
	logger, err := platform.ConfigureLogger(opts.LogLevel, opts.LogFormat, cmd.ErrOrStderr())
	if err != nil {
		return usageError{err: err}
	}
	opts.log = logger
	return nil
}

// readJSONInput returns the JSON input of a command, given inline (--payload,
// --ops: label names the flag) or in --file. Both values are trimmed first,
// and a blank one counts as not given.
//
// Guarantees: the input is returned as given, unparsed; the use case checks
// that it is JSON.
// Errors: a usage error (exit 2), like a missing required flag, when both or
// neither are given; "read <label> file: " with the cause when --file cannot
// be read.
// Why no context: the read of a local file cannot be cancelled (the os
// package takes no context), so one would change nothing.
//
// Time: O(f) | Space: O(f), where f is the size of the input.
func readJSONInput(label, inline, filePath string) ([]byte, error) {
	inline = strings.TrimSpace(inline)
	filePath = strings.TrimSpace(filePath)
	if inline != "" && filePath != "" {
		return nil, usageError{err: fmt.Errorf("use either --%s or --file, not both", label)}
	}
	if inline == "" && filePath == "" {
		return nil, usageError{err: fmt.Errorf("%s is required (use --%s or --file)", label, label)}
	}
	if inline != "" {
		return []byte(inline), nil
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("read %s file: %w", label, err)
	}
	return data, nil
}

// runHelp is the RunE of a command that only groups subcommands, such as doc
// or index: it prints the help of cmd on its stdout. groupArgs has already
// rejected any argument.
//
// Errors: the writer's.
func runHelp(cmd *cobra.Command, _ []string) error {
	return cmd.Help()
}

// groupArgs is the Args of a command that only groups subcommands. An
// argument there is a subcommand that does not exist, so it fails the way an
// unknown command of the root does: the same text, the same "Did you mean
// this?" suggestions, a usage error (exit 2). Like noArgs, it accepts empty
// arguments.
//
// Errors: "unknown command <arg> for <command path>", with the suggestions
// of cmd for arg when it has some.
// Concurrency: sets the suggestion distance of cmd when it has none, as cobra
// does; a tree belongs to one goroutine.
// Why: without it, `ledgerdb doc gte` printed the help of doc and exited 0,
// as if it had worked. cobra checks Args before the root's pre-run, so the
// mistake is reported even where db.yaml cannot be loaded.
//
// Time: O(c·l·k) | Space: O(l·k), where c is the number of subcommands of
// cmd, l the length of the argument and k that of the longest subcommand
// name: cobra computes the edit distance between the argument and each name.
func groupArgs(cmd *cobra.Command, args []string) error {
	arg, ok := firstArg(args)
	if !ok {
		return nil
	}
	msg := fmt.Sprintf("unknown command %q for %q", arg, cmd.CommandPath())
	// The wording and the distance are cobra's, from Command.findSuggestions.
	if cmd.SuggestionsMinimumDistance <= 0 {
		cmd.SuggestionsMinimumDistance = 2
	}
	if suggestions := cmd.SuggestionsFor(arg); len(suggestions) > 0 {
		msg += "\n\nDid you mean this?\n\t" + strings.Join(suggestions, "\n\t") + "\n"
	}
	return errors.New(msg)
}

// noArgs is the Args of a command that takes no arguments. It rejects one
// with the error of cobra.NoArgs, a usage error, so that `ledgerdb init
// ./data` fails instead of initializing --repo.
//
// Errors: "unknown command <arg> for <command path>" for the first argument
// that is not empty.
// Why empty arguments pass: an empty argument is what a shell passes for an
// empty variable or array, as "${flags[@]:-}" does in bash 3.2 (macOS's
// /bin/bash) under set -u, and most commands accepted it before they checked
// their arguments.
//
// Time: O(n) | Space: O(1) when args are empty, where n is len(args).
func noArgs(cmd *cobra.Command, args []string) error {
	if arg, ok := firstArg(args); ok {
		return fmt.Errorf("unknown command %q for %q", arg, cmd.CommandPath())
	}
	return nil
}

// firstArg returns the first argument of args that is not empty, and whether
// there is one.
//
// Time: O(n) | Space: O(1), where n is len(args).
func firstArg(args []string) (string, bool) {
	for _, arg := range args {
		if arg != "" {
			return arg, true
		}
	}
	return "", false
}
