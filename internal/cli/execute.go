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

// Execute runs the CLI with the process arguments and standard streams and
// returns the process exit code.
func Execute() int {
	return executeArgs(context.Background(), os.Args[1:], nil, nil, nil)
}

// executeArgs runs one CLI invocation in-process on a fresh command tree and
// returns its exit code. Errors are normalized and rendered exactly like the
// CLI does (JSON on stderr with --json). Nil streams keep cobra's defaults,
// i.e. the process stdin, stdout and stderr.
//
// The invocation runs in a process of its own (newProcess), as a ledgerdb
// command does, and closes its runtime when it ends: a caller that runs
// several invocations, such as a test, keeps no file open in between, which
// Windows needs to delete a repository.
func executeArgs(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	proc := newProcess()
	defer proc.git.Close()
	return runInvocation(ctx, invocation{Args: args, Stdin: stdin, Stdout: stdout, Stderr: stderr, Process: proc}).Code
}

// invocation is one in-process CLI run.
type invocation struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// Prepare may adjust the fresh command tree before it runs; serve uses it
	// to disable commands that cannot run inside the resident process.
	Prepare func(root *cobra.Command)
	// Process is what the commands share with the rest of the process (see
	// process); nil leaves the tree to make a process of its own.
	Process *process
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

func runInvocation(ctx context.Context, inv invocation) invocationResult {
	root := newRootCmd()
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
	if inv.Process != nil {
		// The commands find it there (RootOptions.process), and so do the
		// trees the REPL builds for its lines.
		ctx = context.WithValue(ctx, processKey{}, inv.Process)
	}

	cmd, err := root.ExecuteContextC(ctx)
	return invocationResult{
		Code:     exitCodeFor(root, cmd, args, err),
		Command:  commandPathBelowRoot(root, cmd),
		RepoPath: flagString(root, "repo"),
	}
}

// exitCodeFor renders err like the CLI does and returns the exit code.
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

func (e exitStatusError) Error() string {
	return e.reason
}

func commandPathBelowRoot(root, cmd *cobra.Command) string {
	if cmd == nil || cmd == root {
		return ""
	}
	return strings.TrimPrefix(cmd.CommandPath(), root.Name()+" ")
}

// preRunWithoutManifest replaces the root pre-run for commands that must work
// even when db.yaml is missing, ambiguous or invalid (doctor reports it,
// maintenance does not need it) or that do not target a single repository
// (serve). It only configures logging.
func preRunWithoutManifest(opts *RootOptions) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(opts.SignKey) != "" {
			opts.SignCommits = true
		}
		return configureLogger(cmd, opts)
	}
}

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
