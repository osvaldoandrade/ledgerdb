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
// Errors: the cause, wrapped, when --script cannot be opened (an internal
// error that names the failed step); those of runRepl.
// Why the process's standard input and not the command's: it is what the
// interactive REPL reads, pinned by a characterization test; serve,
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
end: a line that fails does not stop the ones after it, and the command then
exits with the code of the first line that failed.`,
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
// (runReplLine), until the end of input or a line "\q", "exit" or "quit". A
// blank line is skipped, "\h" and "help" print the help. When interactive,
// it prints a banner first and a prompt (the --repo value, or "ledgerdb" for
// the current directory) before every line, and once more before the end of
// input.
//
// Guarantees: a line that does not split is reported on stderr, a line
// whose command fails renders its error as the CLI does (runReplLine), and
// the REPL goes on.
// Errors: the writer's for the banner or a prompt, as it is; the cause,
// wrapped, when input fails, a line longer than 1 MiB included, in an error
// that names the failed step; else, when not interactive, an exitStatusError
// with the code of the first line that failed (ExitInvalid for one that does
// not split), whose error is printed already.
// Why an interactive REPL ends with 0 whatever its lines did: who typed them
// has seen them fail; a script is run by something that reads the exit code.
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
	given := passedOn(cmd)
	failed := 0 // the exit code of the first line that failed
	ended := func(code int) {
		if failed == 0 {
			failed = code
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
			ended(ExitInvalid)
			continue
		}
		if len(args) == 0 {
			continue
		}
		ended(runReplLine(cmd, opts, given, args))
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read input: %w", err)
	}
	if failed != 0 && !interactive {
		return exitStatusError{code: failed, reason: "repl: a line of the script failed"}
	}
	return nil
}

// runReplLine runs one REPL line, args, as an invocation of its own
// (runInvocation): a fresh command tree on the dependencies of the repl
// command, the tree of opts, so that every line runs in the process of the
// REPL, with its output streams, its environment and its context. given are
// the global flags the REPL itself was started with (passedOn): each
// applies to the line unless the line sets its own. It returns the exit code
// of the line.
//
// Guarantees: the line ends as the same command does outside the REPL: its
// error is rendered on stderr, as JSON when the line asks for it, with
// --json of its own or the REPL's; a command that ends with an exit status
// after printing its report (doctor) prints nothing more.
// Concurrency: lines run one after the other, on the REPL's goroutine.
// Why a fresh tree per line: a tree keeps the flags it parsed, so a line
// must not see those of the line before.
// Why the --repo of the REPL as given, not the path its pre-run resolved:
// the tree of the line resolves it in its own pre-run, and what derives from
// the flag (the advice of a damaged db.yaml) quotes it as the user wrote it.
// Why the standard input is left to cobra's default, the process's: it is
// what the REPL itself reads (see newReplCmd).
//
// Time: O(c + g·a) | Space: O(c + g + a), plus the command, where c is the
// size of the command tree, g is len(given) and a is len(args): every flag
// of given is looked for in args (lineSetsFlag).
func runReplLine(parent *cobra.Command, opts *RootOptions, given, args []string) int {
	line := make([]string, 0, len(given)+len(args))
	for _, flag := range given {
		if name, _, _ := strings.Cut(flag, "="); !lineSetsFlag(args, name) {
			line = append(line, flag)
		}
	}
	return runInvocation(parent.Context(), invocation{
		Args:   append(line, args...),
		Stdout: parent.OutOrStdout(),
		Stderr: parent.ErrOrStderr(),
		Env:    opts.env,
		Deps:   opts.deps,
	}).Code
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
// Errors: one that no sentinel matches, when a quote is left open.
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
