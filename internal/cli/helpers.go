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

func writeKV(out io.Writer, ui renderer, key, value string) error {
	_, err := fmt.Fprintf(out, "%s: %s\n", ui.key(key), value)
	return err
}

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

func rawJSON(data []byte) json.RawMessage {
	if len(data) == 0 {
		return nil
	}
	return json.RawMessage(data)
}

// configureLogger sets up logging from --log-level and --log-format, on the
// command's stderr, and keeps the logger in opts for the commands that log
// (serve). platform.ConfigureLogger also installs it as the default logger
// of the process (see there why).
//
// Errors: a value it does not know is a usage error (exit 2), like any flag
// value that does not parse; it exited 1 (internal).
// Concurrency: see RootOptions; the default logger is the process's.
func configureLogger(cmd *cobra.Command, opts *RootOptions) error {
	logger, err := platform.ConfigureLogger(opts.LogLevel, opts.LogFormat, cmd.ErrOrStderr())
	if err != nil {
		return usageError{err: err}
	}
	opts.log = logger
	return nil
}

// readJSONInput returns the JSON a command was given inline (--payload, --ops)
// or in --file. Giving both, or neither, is a usage error (exit 2), like a
// missing required flag.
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

// runHelp runs a command that only groups subcommands, such as doc or index:
// it prints the command's help. groupArgs has already rejected any argument.
func runHelp(cmd *cobra.Command, _ []string) error {
	return cmd.Help()
}

// groupArgs is the Args of a command that only groups subcommands. An argument
// there is a subcommand that does not exist, so it fails the way an unknown
// command of the root does, with the same suggestions, and exits 2. Without
// it, `ledgerdb doc gte` printed the help of doc and exited 0, as if it had
// worked. cobra checks Args before the root's pre-run, so the mistake is
// reported even where db.yaml cannot be loaded. Like noArgs, it accepts an
// empty argument.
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
		var sb strings.Builder
		sb.WriteString(msg)
		sb.WriteString("\n\nDid you mean this?\n")
		for _, s := range suggestions {
			fmt.Fprintf(&sb, "\t%v\n", s)
		}
		msg = sb.String()
	}
	return errors.New(msg)
}

// noArgs is the Args of a command that takes no arguments. It rejects one with
// the error of cobra.NoArgs, a usage error, so that `ledgerdb init ./data`
// fails instead of initializing --repo. An empty argument is accepted: it is
// what a shell passes for an empty variable or array, as "${flags[@]:-}"
// does in bash 3.2 (macOS's /bin/bash) under set -u, and most commands
// accepted it before they checked their arguments.
func noArgs(cmd *cobra.Command, args []string) error {
	if arg, ok := firstArg(args); ok {
		return fmt.Errorf("unknown command %q for %q", arg, cmd.CommandPath())
	}
	return nil
}

// firstArg returns the first argument that is not empty.
func firstArg(args []string) (string, bool) {
	for _, arg := range args {
		if arg != "" {
			return arg, true
		}
	}
	return "", false
}
