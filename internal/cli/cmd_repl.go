package cli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

// The texts of the interactive REPL: the banner it starts with and the help
// of \h.
const (
	replBanner = "LedgerDB REPL. Type \\h for help, \\q or exit to quit.\n"
	replHelp   = "Commands:\n" +
		"  Any ledgerdb subcommand, e.g. 'doc put users u1 --payload {...}'\n" +
		"  \\h, help   Show this help\n" +
		"  \\q, exit   Quit the REPL\n"
)

// newReplCmd builds `ledgerdb repl`, which runs ledgerdb commands line by
// line in its own process: the lines of the standard input of the process,
// interactively, or those of --script.
//
// Errors: "open script: " with the cause when --script cannot be opened (an
// internal error); those of runRepl.
// Why the process's standard input and not the command's: it is what the
// interactive REPL always read, pinned by a characterization test; serve,
// whose command input carries its requests, refuses repl for that reason.
//
// Time: O(1) | Space: O(1) to build; see runRepl to run.
func newReplCmd(opts *RootOptions) *cobra.Command {
	var scriptPath string
	cmd := &cobra.Command{
		Use:   "repl",
		Short: "Start an interactive REPL",
		Long: `Read ledgerdb commands line by line and run each one: the line
"doc get tasks t-1" runs "ledgerdb doc get tasks t-1". --repo and --json,
given to repl, apply to every line that does not set them. Words can be
quoted with double or single quotes. Type \h for help, and \q or exit to
quit. With --script the lines come from a file, and the REPL ends at its
end.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(scriptPath) == "" {
				return runRepl(cmd, opts, os.Stdin, true)
			}
			file, err := os.Open(scriptPath)
			if err != nil {
				return fmt.Errorf("open script: %w", err)
			}
			defer func() { _ = file.Close() }()
			return runRepl(cmd, opts, file, false)
		},
	}
	cmd.Flags().StringVar(&scriptPath, "script", "", "Read commands from a file non-interactively")
	return cmd
}

// runRepl reads input line by line and runs each line as a ledgerdb command
// (dispatchReplCommand), until the end of input or a line "\q", "exit" or
// "quit". A blank line is skipped, "\h" and "help" print the help. When
// interactive, it prints a banner first and a prompt (the --repo value, or
// "ledgerdb" for the current directory) before every line, and once more
// before the end of input.
//
// Guarantees: a line that does not split, or whose command fails, is
// reported on stderr (the error as the CLI renders it, as JSON with the
// --json of repl) and the REPL goes on.
// Errors: the writer's for the banner or a prompt; "read input: " with the
// cause when input fails, a line longer than 1 MiB included.
// Concurrency: lines run one after the other, on the goroutine of the repl
// command.
//
// Time: O(n) | Space: O(l), plus the commands, where n is the size of input
// and l that of its longest line.
func runRepl(cmd *cobra.Command, opts *RootOptions, input io.Reader, interactive bool) error {
	out, errOut := cmd.OutOrStdout(), cmd.ErrOrStderr()
	prompt := "ledgerdb> "
	if repo := strings.TrimSpace(opts.RepoFlag); repo != "" && repo != "." {
		prompt = repo + "> "
	}
	if interactive {
		if _, err := io.WriteString(out, replBanner); err != nil {
			return err
		}
	}

	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
lines:
	for {
		if interactive {
			if _, err := io.WriteString(out, prompt); err != nil {
				return err
			}
		}
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		switch line {
		case "":
			continue
		case `\q`, "exit", "quit":
			break lines
		case `\h`, "help":
			_, _ = io.WriteString(out, replHelp)
			continue
		}
		args, err := splitReplLine(line)
		if err != nil {
			_, _ = fmt.Fprintf(errOut, "parse error: %v\n", err)
			continue
		}
		if len(args) == 0 {
			continue
		}
		if err := dispatchReplCommand(cmd, opts, args); err != nil {
			_ = writeCLIError(errOut, NormalizeError(err), opts.JSONOutput)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read input: %w", err)
	}
	return nil
}

// dispatchReplCommand runs one REPL line, args, on a fresh command tree built
// on the dependencies of the repl command, so that every line runs in the
// process of the REPL, with the output streams and the context of the repl
// command. The --repo and --json of the REPL apply unless the line sets its
// own.
//
// Errors: the command's, as cobra returns it; the REPL renders it.
// Concurrency: lines run one after the other, on the REPL's goroutine.
// Why a fresh tree per line: a tree keeps the flags it parsed, so a line
// must not see those of the line before.
// Why the --repo of the REPL as given, not the path its pre-run resolved:
// the tree of the line resolves it in its own pre-run, and what derives from
// the flag (the advice of a damaged db.yaml) quotes it as the user wrote it.
//
// Time: O(c + n) | Space: O(c + n), plus the command, where c is the size of
// the command tree and n is len(args).
func dispatchReplCommand(parent *cobra.Command, opts *RootOptions, args []string) error {
	line := make([]string, 0, len(args)+3)
	if !lineSetsFlag(args, "--repo") && strings.TrimSpace(opts.RepoFlag) != "" {
		line = append(line, "--repo", opts.RepoFlag)
	}
	if opts.JSONOutput && !lineSetsFlag(args, "--json") {
		line = append(line, "--json")
	}
	root := newRootCmd(opts.deps)
	root.SetOut(parent.OutOrStdout())
	root.SetErr(parent.ErrOrStderr())
	root.SetArgs(append(line, args...))
	return root.ExecuteContext(parent.Context())
}

// lineSetsFlag reports whether args, the words of a REPL line, set the long
// flag name ("--repo"), as "name" or "name=value".
//
// Time: O(n) | Space: O(1), where n is len(args).
func lineSetsFlag(args []string, name string) bool {
	for _, arg := range args {
		if rest, ok := strings.CutPrefix(arg, name); ok && (rest == "" || rest[0] == '=') {
			return true
		}
	}
	return false
}

// splitReplLine splits a REPL line into words the way a shell would, without
// expansions: blanks (spaces, tabs) separate words; single quotes keep what
// they enclose as it is; double quotes too, but for \" and \\, which stand
// for " and \; outside quotes a backslash keeps the next byte as it is (a
// trailing one is dropped). Quotes join the word they touch, and an empty
// pair is an empty word.
//
// Errors: "unterminated quoted string" when a quote is left open.
//
// Time: O(n) | Space: O(n), where n is len(line).
func splitReplLine(line string) ([]string, error) {
	var args []string
	var word strings.Builder
	var quote byte // the quote of the quoted string open at i, 0 outside one
	inWord := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case quote != 0 && c == quote:
			quote = 0
		case quote == '"' && c == '\\' && i+1 < len(line) && (line[i+1] == '"' || line[i+1] == '\\'):
			i++
			word.WriteByte(line[i])
		case quote != 0:
			word.WriteByte(c)
		case c == '\'' || c == '"':
			quote, inWord = c, true
		case c == '\\':
			if i+1 < len(line) {
				i++
				word.WriteByte(line[i])
				inWord = true
			}
		case c == ' ' || c == '\t':
			if inWord {
				args = append(args, word.String())
				word.Reset()
				inWord = false
			}
		default:
			word.WriteByte(c)
			inWord = true
		}
	}
	if quote != 0 {
		return nil, errors.New("unterminated quoted string")
	}
	if inWord {
		args = append(args, word.String())
	}
	return args, nil
}
