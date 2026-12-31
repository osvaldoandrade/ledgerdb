package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime/debug"

	"github.com/spf13/cobra"
)

// Execute runs one CLI invocation with the arguments, the standard streams
// and the environment of the process on deps, and returns the exit code the
// process ends with. Errors are rendered as the CLI renders them
// (exitCodeFor).
//
// Requires: deps implements every family (pkg/ledgerdb passes those of
// internal/wire); the caller owns what deps holds and closes it afterwards.
// Guarantees: the logger of the invocation becomes the default logger of
// the process (invocation.Process). A command that panics on the goroutine
// of the invocation ends as the fault of LedgerDB it is: the panic is
// logged as an error with its stack, through the default logger of
// log/slog (the logger of the invocation, once its pre-run installed it),
// and reported as an internal error (exit 1), as JSON when the arguments
// ask for it (writePanic). Before, the runtime printed the panic and ended
// the process with 2, the exit code of a mistake of the caller.
// Concurrency: one invocation at a time per process (see the package
// comment).
// Why the context of the invocation never ends on SIGINT or SIGTERM here:
// to be told of a signal, a Go process starts the runtime's signal thread
// and a goroutine, which every invocation would pay at start-up (about 2%
// of the instructions of `ledgerdb version`, and 0.3 MiB of its memory),
// whether or not a signal ever comes. serve and index watch ask for the
// signals themselves, for the time they run (untilSignal); any other
// command a signal ends as the operating system ends it, and what the
// command was writing is left as a crash leaves it, which every write is
// built to survive.
// Why the panic of a command is recovered here and not in runInvocation: a
// request of serve is recovered by serve, which logs it under its own
// message and goes on (server.invoke), and the tests of the commands rely
// on a panic that reaches them.
//
// Time: see runInvocation.
func Execute(deps Deps) (code int) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("command panicked", "panic", recovered, "stack", string(debug.Stack()))
			code = writePanic(os.Stderr, recovered, os.Args[1:], os.Getenv)
		}
	}()
	return runInvocation(context.Background(), invocation{Args: os.Args[1:], Env: os.Getenv, Deps: deps, Process: true}).Code
}

// writePanic reports recovered, the value of a panic of the command args
// ran, on stderr, as the internal error "internal error: <value>": as JSON
// when args ask for it (argsRequestJSON), else as text, coloured as env
// allows. It returns the exit code of the invocation, ExitInternal.
//
// Time: O(a + m) | Space: O(m), where a is len(args) and m the length of the
// value as text.
func writePanic(stderr io.Writer, recovered any, args []string, env func(string) string) int {
	exitErr := ExitError{Code: ExitInternal, Kind: KindInternal, Err: fmt.Errorf("internal error: %v", recovered)}
	_ = writeCLIError(stderr, exitErr, argsRequestJSON(args), env)
	return ExitInternal
}

// invocation is one in-process CLI run: its arguments, its streams (nil keeps
// cobra's defaults, the process stdin, stdout and stderr), its environment,
// and the dependencies of its commands.
type invocation struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// Env reads a variable of the environment of the invocation, "" for one
	// that is not set: os.Getenv for the invocation of a process (Execute),
	// which a request of serve and a line of the REPL inherit from the
	// invocation that runs them. The defaults of the global flags
	// (LEDGERDB_*) and the colour of the output (NO_COLOR, TERM) are read
	// through it, and nothing of the CLI reads the environment of the
	// process past it. Never nil.
	Env func(string) string
	// Prepare may adjust the fresh command tree before it runs args; serve
	// uses it to refuse the commands that cannot run inside the resident
	// process.
	Prepare func(root *cobra.Command, args []string)
	// Deps is what the commands of the invocation share with the rest of
	// the process: serve gives each request its own, so that they share
	// repository handles, compaction and the schema cache.
	Deps Deps
	// Process marks the invocation a process was started for (Execute): its
	// logger becomes the logger of the process (Deps.Log) and the default
	// logger of log/slog. The invocations a command runs (a request of
	// serve, a line of the REPL) leave it false and never replace either.
	Process bool
}

// invocationResult describes how an invocation ended: its exit code and,
// for serve, which decides from them whether the sidecar may be behind, the
// command that ran and the options of its tree.
type invocationResult struct {
	Code int // the exit code of the invocation
	// Cmd is the command that ran: the one cobra resolved the arguments to,
	// the root itself when it resolved no subcommand. serve reads from it
	// whether the command changes what an index reads (serveRoleOf). Its
	// path is put together only by who asks for it: an invocation of a
	// process, which nobody asks, pays nothing for it.
	Cmd *cobra.Command
	// Options are the options of the tree that ran, as its pre-run and its
	// command left them. serve reads the --repo of the request from them, as
	// given (RepoFlag, the last one, which it compares with its own
	// repository: sameDir), and the format of that repository when the
	// pre-run loaded its manifest (RootOptions.manifest).
	Options *RootOptions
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
	root, opts := commandTree(inv.Deps, inv.Env, inv.Process)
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
	return invocationResult{Code: exitCodeFor(root, cmd, args, err, inv.Env), Cmd: cmd, Options: opts}
}

// exitCodeFor renders err, the error cobra returned for cmd, like the CLI
// does, on the stderr of root, coloured as env allows (colorEnabled), and
// returns the exit code: 0 for no error, the code of an exitStatusError
// without printing anything, else the code of NormalizeError, with the
// error written as JSON when --json was asked for, even when cobra stopped
// before it parsed the flag.
//
// Requires: cmd is the command cobra returned, never nil: root itself when
// no subcommand was resolved. cobra answers a help request with the help and
// a nil error.
//
// Time: O(a) | Space: O(1), plus NormalizeError and writeCLIError, where a
// is len(args).
func exitCodeFor(root, cmd *cobra.Command, args []string, err error, env func(string) string) int {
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
	_ = writeCLIError(root.ErrOrStderr(), exitErr, asJSON, env)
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
