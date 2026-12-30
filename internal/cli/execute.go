// Package cli is the driving adapter of LedgerDB: the ledgerdb command line,
// built on cobra. It turns the arguments of an invocation into calls of the
// use cases of internal/app, and their results into the text or JSON a
// command prints and the exit code it ends with.
//
// An invocation (Execute) builds a fresh command tree on the Deps it is
// given, from the table of commands of newTree. The pre-run of the root
// configures logging, resolves --repo once into the Config of the tree and
// loads the manifest of that repository into it; the command asks Deps for
// its use case, bound to that repository and configured with that Config,
// runs it and writes its output: text, styled on a terminal (renderer), or
// JSON with --json. An error is classified by NormalizeError into an exit
// code and a kind, and written to stderr as a line of text or a JSON object.
//
// Two commands run other commands in their own process: serve answers
// requests sent as JSON Lines on stdin, and repl runs one line of commands at
// a time. Each request or line is an invocation of its own (runInvocation):
// a fresh command tree on the Deps of the process, so all of them share its
// repository handles, compaction and schema cache, and every root flag the
// process was started with applies to each of them unless it sets its own.
//
// Layering: the package names no driven adapter. It imports the domain, the
// use cases, buildinfo, cobra and pflag; the composition root, internal/wire,
// implements Deps, and pkg/ledgerdb hands it to Execute. internal/archtest
// enforces the rule.
//
// Errors: what a caller sees is pinned by the characterization tests and the
// CLI reference: the exit codes (ExitInternal, ExitInvalid, ExitNotFound,
// ExitConflict), the kinds, and the texts and JSON of every error.
//
// Concurrency: one Execute at a time per process: the invocation it runs
// installs the default logger of the process, once (RootOptions.logging).
// The invocations a command runs inside it (the requests of serve, the lines
// of a REPL) get their logger and their streams explicitly, and touch
// neither the default logger nor the standard streams of the process. A
// command tree belongs to the goroutine that runs it, and so does every
// function that takes one of its commands or its RootOptions; a function
// that takes neither shares no state, unless its comment says what it
// shares.
package cli

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

// Execute runs one CLI invocation with the arguments and the standard
// streams of the process on deps, and returns the exit code the process ends
// with. Errors are rendered as the CLI renders them (exitCodeFor).
//
// Requires: deps implements every family (pkg/ledgerdb passes those of
// internal/wire); the caller owns what deps holds and closes it afterwards.
// Guarantees: the logger of the invocation becomes the default logger of
// the process (invocation.Process).
// Concurrency: one invocation at a time per process (see the package
// comment).
// Why the context of the invocation never ends on SIGINT or SIGTERM: to be
// told of a signal, a Go process starts the runtime's signal thread and a
// goroutine, which every invocation would pay at start-up (about 1.5% of
// the instructions of `ledgerdb version`, and 0.3 MiB of its memory),
// whether or not a signal ever comes. A signal therefore ends a one-shot
// command as the operating system ends it, and what the command was writing
// is left as a crash leaves it, which every write is built to survive;
// serve and index watch, which outlive many operations, handle their own.
//
// Time: see runInvocation.
func Execute(deps Deps) int {
	return runInvocation(context.Background(), invocation{Args: os.Args[1:], Deps: deps, Process: true}).Code
}

// invocation is one in-process CLI run: its arguments, its streams (nil keeps
// cobra's defaults, the process stdin, stdout and stderr), and the
// dependencies of its commands.
type invocation struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// Prepare may adjust the fresh command tree before it runs args; serve
	// uses it to refuse the commands that cannot run inside the resident
	// process.
	Prepare func(root *cobra.Command, args []string)
	// Deps is what the commands of the invocation share with the rest of
	// the process: serve gives each request its own, so that they share
	// repository handles, compaction and the schema cache.
	Deps Deps
	// Process marks the invocation a process was started for (Execute): its
	// logger becomes the default logger of the process. The invocations a
	// command runs (a request of serve, a line of the REPL) leave it false
	// and never replace that default.
	Process bool
	// Marks are the annotations the commands of the tree get that serve
	// treats apart; serve gives its requests its own, and every other
	// invocation has none (see serveMarks).
	Marks serveMarks
}

// invocationResult describes how an invocation ended: its exit code and,
// for serve, which decides from them whether the sidecar may be behind,
// whether the command that ran changes what an index reads, and its
// repository.
type invocationResult struct {
	Code int // the exit code of the invocation
	// Command is the path of the command that ran without the root name
	// ("doc put"); empty when no subcommand was resolved. Only tests read
	// it: TestRunInvocationReportsCommandAndRepo pins it.
	Command string
	// RepoFlag is the effective --repo value, as given (the last one), not
	// resolved: serve compares it with its own repository (sameDir).
	RepoFlag string
	// Mutating reports that the command that ran is marked as one that
	// changes what an index reads (roleMutating).
	Mutating bool
}

// runInvocation runs inv on a fresh command tree built on inv.Deps, renders
// its error like the CLI does, and reports how it ended.
//
// Guarantees: a nil inv.Args runs the root without arguments, never with the
// arguments of the process. An error cobra raised itself before the command
// ran is a usage error (refusedByCobra), like the ones the CLI marks where
// they arise.
// Concurrency: see Execute.
//
// Time: O(c + a) | Space: O(c + a), plus what the command does, where c is
// the size of the command tree and a that of the arguments.
func runInvocation(ctx context.Context, inv invocation) invocationResult {
	root := newTree(inv.Deps, inv.Process, inv.Marks)
	root.SetIn(inv.Stdin)
	root.SetOut(inv.Stdout)
	root.SetErr(inv.Stderr)
	args := inv.Args
	if args == nil {
		// A nil slice would make cobra fall back to os.Args.
		args = []string{}
	}
	root.SetArgs(args)
	if inv.Prepare != nil {
		inv.Prepare(root, args)
	}

	cmd, err := root.ExecuteContextC(ctx)
	if err != nil && refusedByCobra(cmd, err) {
		err = usageError{err: err}
	}
	result := invocationResult{
		Code: exitCodeFor(root, cmd, args, err),
		// newTree defines --repo, so the flag is always there.
		RepoFlag: root.PersistentFlags().Lookup("repo").Value.String(),
		Mutating: cmd.Annotations[serveAnnotation] == serveRoles[roleMutating],
	}
	if cmd != root {
		result.Command = strings.TrimPrefix(cmd.CommandPath(), root.Name()+" ")
	}
	return result
}

// exitCodeFor renders err, the error cobra returned for cmd, like the CLI
// does, on the stderr of root, and returns the exit code: 0 for no error,
// the code of an exitStatusError without printing anything, else the code of
// NormalizeError, with the error written as JSON when --json was asked for,
// even when cobra stopped before it parsed the flag.
//
// Requires: cmd is the command cobra returned, never nil: root itself when
// no subcommand was resolved. cobra answers a help request with the help and
// a nil error.
//
// Time: O(a) | Space: O(1), plus NormalizeError and writeCLIError, where a
// is len(args).
func exitCodeFor(root, cmd *cobra.Command, args []string, err error) int {
	if err == nil {
		return 0
	}
	var status exitStatusError
	if errors.As(err, &status) {
		return status.code
	}
	asJSON := flagBool(root, "json")
	if !asJSON && (!cmd.Flags().Parsed() || isUsageError(err)) {
		// cobra stopped before it could set --json (an unknown command, or a
		// flag error ahead of --json): read it from the arguments.
		asJSON = argsRequestJSON(args)
	}
	exitErr := NormalizeError(err)
	_ = writeCLIError(root.ErrOrStderr(), exitErr, asJSON)
	return exitErr.Code
}

// exitStatusError ends a command with a given exit code, code, after the
// command already rendered its outcome on stdout (doctor: 1 = warn, 2 =
// critical); reason is its text. The executor prints nothing else for it.
type exitStatusError struct {
	code   int
	reason string
}

// Error returns the reason of the exit status, for a caller that runs a
// command tree without the executor, which still sees an error.
func (e exitStatusError) Error() string {
	return e.reason
}

// flagBool returns the value of the boolean flag name of cmd, looked up in
// its local, persistent and inherited flags in that order; false when none
// of them has it or it is not a boolean.
//
// Why in that order, and lazily: the inherited flags are a set cobra builds
// when asked, so they are asked last, and only when cmd has no flag of its
// own by that name.
//
// Time: O(1) | Space: O(1), unless cobra builds the inherited flags: O(f),
// where f is the number of flags of the parents of cmd.
func flagBool(cmd *cobra.Command, name string) bool {
	flags := cmd.Flags()
	if flags.Lookup(name) == nil {
		if flags = cmd.PersistentFlags(); flags.Lookup(name) == nil {
			flags = cmd.InheritedFlags()
		}
	}
	value, err := flags.GetBool(name)
	return err == nil && value
}
