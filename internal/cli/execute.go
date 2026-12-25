package cli

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Execute runs one CLI invocation with the process arguments and standard
// streams on deps, and returns the exit code the process ends with. Errors
// are rendered as the CLI renders them (JSON on stderr with --json).
//
// Requires: deps implements every family (pkg/ledgerdb passes those of
// internal/wire). The caller owns what deps holds and closes it afterwards.
// Concurrency: one invocation at a time per process: commands write the
// default logger and serve swaps the process streams.
func Execute(deps Deps) int {
	return runInvocation(context.Background(), invocation{Args: os.Args[1:], Deps: deps}).Code
}

// invocation is one in-process CLI run: its arguments, its streams (nil keeps
// cobra's defaults, the process stdin, stdout and stderr), and the
// dependencies of its commands.
type invocation struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// Prepare may adjust the fresh command tree before it runs; serve uses it
	// to disable commands that cannot run inside the resident process.
	Prepare func(root *cobra.Command)
	// Deps is what the commands of the invocation share with the rest of
	// the process: serve gives each request its own, so that they share
	// repository handles, compaction and the schema cache.
	Deps Deps
}

// invocationResult describes how an invocation ended.
type invocationResult struct {
	Code int
	// Command is the path of the command that ran without the root name
	// ("doc put"); empty when no subcommand was resolved.
	Command string
	// RepoPath is the effective --repo value.
	RepoPath string
}

// runInvocation runs inv on a fresh command tree built on inv.Deps, renders
// its error like the CLI does, and reports how it ended.
//
// Guarantees: a nil inv.Args runs the root without arguments, never with the
// arguments of the process.
// Concurrency: see Execute.
//
// Time: O(c + a) | Space: O(c + a), plus what the command does, where c is
// the size of the command tree and a that of the arguments.
func runInvocation(ctx context.Context, inv invocation) invocationResult {
	root := newRootCmd(inv.Deps)
	if inv.Stdin != nil {
		root.SetIn(inv.Stdin)
	}
	if inv.Stdout != nil {
		root.SetOut(inv.Stdout)
	}
	if inv.Stderr != nil {
		root.SetErr(inv.Stderr)
	}
	args := inv.Args
	if args == nil {
		// A nil slice would make cobra fall back to os.Args.
		args = []string{}
	}
	root.SetArgs(args)
	if inv.Prepare != nil {
		inv.Prepare(root)
	}

	cmd, err := root.ExecuteContextC(ctx)
	return invocationResult{
		Code:     exitCodeFor(root, cmd, args, err),
		Command:  commandPathBelowRoot(root, cmd),
		RepoPath: flagString(root, "repo"),
	}
}

// exitCodeFor renders err like the CLI does, on the stderr of root, and
// returns the exit code: 0 for no error and for --help, the code of an
// exitStatusError without printing anything, else the code of NormalizeError
// with the error written as JSON when --json was asked for, even when cobra
// stopped before it parsed the flag.
//
// Time: O(a) | Space: O(1), plus writing the error, where a is len(args).
func exitCodeFor(root, cmd *cobra.Command, args []string, err error) int {
	if err == nil || errors.Is(err, pflag.ErrHelp) {
		return 0
	}
	var status exitStatusError
	if errors.As(err, &status) {
		return status.code
	}
	asJSON := flagBool(root, "json")
	if !asJSON && (cmd == nil || !cmd.Flags().Parsed() || isUsageError(err)) {
		// cobra stopped before it could set --json (an unknown command, or a
		// flag error ahead of --json): read it from the arguments.
		asJSON = argsRequestJSON(args)
	}
	exitErr := NormalizeError(err)
	_ = writeCLIError(root.ErrOrStderr(), exitErr, asJSON)
	return exitErr.Code
}

// exitStatusError ends a command with a specific exit code after the command
// already rendered its outcome on stdout (doctor: 1 = warn, 2 = critical).
// The executor prints nothing else for it.
type exitStatusError struct {
	code   int
	reason string
}

// Error returns the reason of the exit status, for callers outside the
// executor, which still see an error.
func (e exitStatusError) Error() string {
	return e.reason
}

// commandPathBelowRoot returns the path of cmd without the name of root
// ("doc put"), or "" when no subcommand was resolved.
func commandPathBelowRoot(root, cmd *cobra.Command) string {
	if cmd == nil || cmd == root {
		return ""
	}
	return strings.TrimPrefix(cmd.CommandPath(), root.Name()+" ")
}

// flagString returns the value of the flag name of cmd, persistent or local,
// as text; "" when cmd has no such flag.
func flagString(cmd *cobra.Command, name string) string {
	flag := cmd.PersistentFlags().Lookup(name)
	if flag == nil {
		flag = cmd.Flags().Lookup(name)
	}
	if flag == nil {
		return ""
	}
	return flag.Value.String()
}

// flagBool returns the value of the boolean flag name of cmd, looked up in
// its local, persistent and inherited flags in that order; false when none
// of them has it or it does not parse.
func flagBool(cmd interface {
	Flags() *pflag.FlagSet
	PersistentFlags() *pflag.FlagSet
	InheritedFlags() *pflag.FlagSet
}, name string) bool {
	if value, ok := getBool(cmd.Flags(), name); ok {
		return value
	}
	if value, ok := getBool(cmd.PersistentFlags(), name); ok {
		return value
	}
	if value, ok := getBool(cmd.InheritedFlags(), name); ok {
		return value
	}
	return false
}

// getBool returns the value of the boolean flag name of flags and whether
// flags has it as a boolean; a nil flags has none.
func getBool(flags *pflag.FlagSet, name string) (bool, bool) {
	if flags == nil {
		return false, false
	}
	if flags.Lookup(name) == nil {
		return false, false
	}
	value, err := flags.GetBool(name)
	if err != nil {
		return false, false
	}
	return value, true
}
