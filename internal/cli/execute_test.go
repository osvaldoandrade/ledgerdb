package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// This file holds the one way the tests of the package run the CLI
// in-process, invoke, which runs an invocation through the executor
// (runInvocation), the path the ledgerdb binary takes, and the helpers that
// test files of several commands share. The other runners are views of
// invoke for the call shapes the tests use most; pick one by the process the
// invocation runs in and by what the test observes:
//
//   - cliInvokeForTest: on testDeps, the one process the whole test binary
//     shares: the exit code and the two streams;
//   - runCLI and mustRunCLI: on a process of its own: stdout and the error
//     the command returned, as it is (cliRun.Err);
//   - invokeOwn and mustInvokeOwn: on a process of its own: everything invoke
//     reports;
//   - executeArgs: as the one invocation of a process of its own, closed
//     when it ends (Execute), with the caller's context and streams.
//
// An invocation carries its environment (invocation.Env), and these runners
// give it the one of a user who set no variable (noEnv), so a test passes
// the variables it is about (testEnv) and sets none in the test process.
// Two kinds of runner read the environment of the test process instead, as
// the binary reads its own: those that run an invocation as Execute does
// (executeArgs, startServeOn), and charInvoke, the runner of the
// characterization tests, which set that environment for the git processes
// their commands start anyway (charIsolate).
//
// A test that calls runInvocation itself tests the executor, and
// charProcess (characterization_ui_test.go) runs Execute on the streams, the
// arguments and the environment of the test process.

// testCloseIdle makes the process of testDeps close its pack files whenever
// an operation releases them. Windows needs it to remove the repository of a
// test (idle_close_windows_test.go); elsewhere the files stay open between
// operations, as in production.
//
// Invariants: false unless the init function of idle_close_windows_test.go
// sets it, before any test runs; only read after, by the first call of
// testDeps.
var testCloseIdle bool

// testDeps returns the dependencies the invocations of cliInvokeForTest run
// on: those of one process for the whole test binary, made on first use,
// once TestMain installed newTestDeps, and never closed.
//
// Why one shared process: the invocations behave like the requests of a
// resident process (serve): a handle one invocation warms serves the next,
// which TestMaintenanceRunCommandPacksAndKeepsReadsWorking reads through
// after a repack.
// Concurrency: sync.OnceValue builds it on the first call; the Deps of a
// process of the composition root may be used from several goroutines at
// once (see internal/wire).
var testDeps = sync.OnceValue(func() Deps {
	deps, _ := newTestDeps(testCloseIdle)
	return deps
})

// ownTestDeps returns the dependencies of a new process, for a test that
// must not share testDeps: one that runs a command tree itself
// (newTestRootCmd) or builds an invocation by hand. Nobody closes that
// process, so its handles close their pack files whenever an operation
// releases them: nothing stays open once the test ends, which Windows needs
// to remove its repository.
func ownTestDeps() Deps {
	deps, _ := newTestDeps(true)
	return deps
}

// newTestRootCmd builds a command tree on ownTestDeps, for a test that runs
// the tree itself and reads the error its command returned, which the
// executor would render and turn into an exit code.
//
// Time: O(c) | Space: O(c), where c is the number of commands and flags of
// the tree (see CommandTree).
func newTestRootCmd() *cobra.Command {
	return CommandTree(ownTestDeps(), noEnv, false)
}

// cliRun is how an invocation a test ran through invoke ended: what the
// executor reports (its exit code, the command that ran, its --repo), what
// the invocation wrote, and the error behind the exit code.
type cliRun struct {
	invocationResult
	// Stdout and Stderr are what the invocation wrote to the streams invoke
	// captured; each stays empty when the test gave the invocation that
	// stream itself. Stderr ends with the error as the executor rendered it.
	Stdout string
	Stderr string
	// Err is the error the invocation failed with, as the code of the CLI
	// returned it to cobra, before the executor classified and rendered it:
	// the value errors.Is and errors.As match, and NormalizeError classifies.
	// nil when the invocation succeeded. For an invocation that failed
	// without a hook of the CLI returning an error (see cobraRefusal) it is
	// that refusal.
	Err error
	// Ran is the command cobra resolved and ran, with its flags parsed; nil
	// when no code of the tree ran.
	Ran *cobra.Command
	// logged is the length of Stderr when the last hook of the tree
	// returned: what the commands wrote themselves (see Logged).
	logged int
}

// Logged returns what the commands of the invocation wrote to the captured
// stderr themselves (the failures a watch retries, a warning), without the
// error the executor rendered after them.
func (r cliRun) Logged() string { return r.Stderr[:r.logged] }

// cobraRefusal is the Err of an invocation that failed without any hook of
// the CLI returning an error: cobra refused it itself (it found no command
// for the arguments, or one of its own commands refused them), where it
// calls nothing a test could watch. It carries what the executor made of
// the refusal, so that a test that expects an error still gets one, and one
// that expects none fails with what happened. Today only tests that read
// the exit code and the streams reach it.
type cobraRefusal struct {
	code   int    // the exit code of the invocation
	stderr string // the error as the executor rendered it
}

// Error returns the rendered error and the exit code.
func (e cobraRefusal) Error() string {
	return fmt.Sprintf("cobra refused the invocation (exit %d): %s", e.code, strings.TrimSpace(e.stderr))
}

// invoke runs inv through the executor (runInvocation), the path the
// ledgerdb binary takes, and returns how it ended. It is the one way the
// tests of the package run a command; the other runners of this file are
// views of it.
//
// A nil inv.Stdout or inv.Stderr is captured into the result; a nil
// inv.Stdin is an empty stdin, never cobra's default, the stdin of the test
// process, which is not the test's to read; a nil inv.Env is the
// environment of a user who set no variable (noEnv), never that of the test
// process. inv.Prepare still runs first.
//
// Guarantees: the invocation runs exactly as runInvocation runs it. To
// report Err, Ran and Logged, which the executor does not return, invoke
// watches the hooks of the command through inv.Prepare (observeRun): each
// still runs, with the arguments and the result it had.
// Concurrency: the captured streams have no lock: a test whose command
// writes a stream from several goroutines gives it one that has.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func invoke(ctx context.Context, inv invocation) cliRun {
	var run cliRun
	var stdout, stderr bytes.Buffer
	if inv.Stdin == nil {
		inv.Stdin = strings.NewReader("")
	}
	if inv.Stdout == nil {
		inv.Stdout = &stdout
	}
	if inv.Stderr == nil {
		inv.Stderr = &stderr
	}
	if inv.Env == nil {
		inv.Env = noEnv
	}
	prepare := inv.Prepare
	inv.Prepare = func(root *cobra.Command, args []string) {
		if prepare != nil {
			prepare(root, args)
		}
		observeRun(root, args, func(cmd *cobra.Command, err error) {
			run.Ran, run.logged = cmd, stderr.Len()
			if run.Err == nil {
				run.Err = err
			}
		})
	}
	run.invocationResult = runInvocation(ctx, inv)
	run.Stdout, run.Stderr = stdout.String(), stderr.String()
	switch {
	case run.Code == 0:
		// A request for help passes the flag hook as pflag.ErrHelp, which
		// cobra then answers with the help and no error.
		run.Err = nil
	case run.Err == nil:
		run.Err = cobraRefusal{code: run.Code, stderr: run.Stderr}
	}
	return run
}

// observeRun makes every hook that can fail the invocation of args on the
// tree of root report to note when it returns: the pre-runs, the argument
// check, the command and the post-runs of the command cobra will run for
// args, the persistent hooks of its parents, and the hook cobra passes a
// flag error through. note gets the command the hook ran for and the error
// it returned, nil included.
//
// Guarantees: a hook that was nil stays nil (cobra reads that as "no hook"),
// and every other one returns what it returned before. Only the command
// cobra will run and its parents are looked at, found as cobra finds it
// (and as refuseUnsupported does for serve); the tree is otherwise left as
// it was built, and the children of no command are listed, which would sort
// them and change the order of cobra's suggestions for a mistyped command.
// When no command of the tree is found for args, only the persistent hooks
// of the root and the flag error's are watched: either cobra refuses the
// invocation, and no code of the CLI runs, or it runs one of the commands
// it adds itself after this (help, completion), below the root.
// Why the hooks: cobra hands their errors to the executor, which renders
// them and returns only an exit code; a test that matches the error value
// has no other place to see it on the path the binary takes.
//
// Time: O(a + d) | Space: O(a + d), where a is len(args) and d the depth of
// the command.
func observeRun(root *cobra.Command, args []string, note func(cmd *cobra.Command, err error)) {
	type hook = func(*cobra.Command, []string) error
	watch := func(run hook) hook {
		if run == nil {
			return nil
		}
		return func(cmd *cobra.Command, args []string) error {
			err := run(cmd, args)
			note(cmd, err)
			return err
		}
	}
	onFlagError := root.FlagErrorFunc()
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		err = onFlagError(cmd, err)
		note(cmd, err)
		return err
	})
	cmd, _, err := root.Find(args)
	if err != nil {
		cmd = root
	} else {
		cmd.PreRunE, cmd.RunE, cmd.PostRunE = watch(cmd.PreRunE), watch(cmd.RunE), watch(cmd.PostRunE)
		cmd.Args = cobra.PositionalArgs(watch(hook(cmd.Args)))
	}
	for ; cmd != nil; cmd = cmd.Parent() {
		cmd.PersistentPreRunE, cmd.PersistentPostRunE = watch(cmd.PersistentPreRunE), watch(cmd.PersistentPostRunE)
	}
}

// invokeOwn runs one invocation through invoke on a process of its own
// (ownTestDeps), with an empty stdin, and returns everything invoke reports.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func invokeOwn(t *testing.T, args ...string) cliRun {
	t.Helper()
	return invoke(context.Background(), invocation{Args: args, Deps: ownTestDeps()})
}

// mustInvokeOwn is invokeOwn for an invocation that must succeed: it fails
// the test, with both streams, when the exit code is not 0.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func mustInvokeOwn(t *testing.T, args ...string) cliRun {
	t.Helper()
	res := invokeOwn(t, args...)
	if res.Code != 0 {
		t.Fatalf("ledgerdb %s: exit %d\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.Code, res.Stdout, res.Stderr)
	}
	return res
}

// runCLI runs one invocation through invoke on a process of its own
// (invokeOwn) and returns what the command wrote to stdout and the error it
// returned, as it is: neither rendered nor turned into an exit code (a test
// that wants the classification calls NormalizeError). What the invocation
// wrote to stderr is dropped.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	run := invokeOwn(t, args...)
	return run.Stdout, run.Err
}

// mustRunCLI is runCLI for an invocation that must succeed: it fails the
// test, naming the arguments, when the command returns an error, and returns
// stdout.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func mustRunCLI(t *testing.T, args ...string) string {
	t.Helper()
	out, err := runCLI(t, args...)
	if err != nil {
		t.Fatalf("ledgerdb %v: %v", args, err)
	}
	return out
}

// executeArgs runs one CLI invocation through invoke the way the ledgerdb
// binary does (pkg/ledgerdb.Execute), on a process of its own that it closes
// when the invocation ends, so that a test that runs several keeps no file
// open in between, which Windows needs to delete a repository. Like Execute,
// it runs the invocation as the one of its process, whose logger becomes the
// default logger, in the environment of the test process.
//
// Requires: stdout and stderr are the caller's streams, never nil (invoke
// would capture them, and this view returns the exit code alone).
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func executeArgs(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	deps, closeProcess := newTestDeps(false)
	defer closeProcess()
	return invoke(ctx, invocation{Args: args, Stdin: stdin, Stdout: stdout, Stderr: stderr, Env: os.Getenv, Deps: deps, Process: true}).Code
}

// cliInvokeForTest runs one invocation through invoke on testDeps, with an
// empty stdin, and returns its exit code, stdout and stderr: an error is
// rendered on stderr as the binary renders it, as text or, with --json, as
// JSON.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func cliInvokeForTest(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	run := invoke(context.Background(), invocation{Args: args, Deps: testDeps()})
	return run.Code, run.Stdout, run.Stderr
}

// cliInitRepoForTest creates a sharded, append-mode repository named "test"
// with ledgerdb init, through cliInvokeForTest, in a new temporary directory
// of t, and returns its path. It fails the test when init fails.
//
// Time: O(1) | Space: O(1): one init, which writes a fixed set of files.
func cliInitRepoForTest(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "test", "--layout", "sharded", "--history-mode", "append"); code != 0 {
		t.Fatalf("init failed (%d): %s", code, stderr)
	}
	return repo
}

// cliPutDocForTest writes payload as the document id of collection in repo
// with doc put, through cliInvokeForTest, without the automatic sync and
// with relaxed durability, and returns the commit the put reports. It fails
// the test when the put fails or reports no commit.
//
// Time: O(w) | Space: O(p), where w is the cost of one write and p the size
// of payload.
func cliPutDocForTest(t *testing.T, repo, collection, id, payload string) string {
	t.Helper()
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "--sync=false", "--durability", "relaxed",
		"doc", "put", collection, id, "--payload", payload)
	if code != 0 {
		t.Fatalf("doc put failed (%d): %s", code, stderr)
	}
	var out struct {
		Commit string `json:"commit"`
	}
	if err := json.Unmarshal([]byte(stdout), &out); err != nil || out.Commit == "" {
		t.Fatalf("unexpected put output %q: %v", stdout, err)
	}
	return out.Commit
}

// noEnv is the environment of a user who set no variable: the Env invoke
// gives an invocation that names none, and the one a test that runs the
// executor or builds a tree itself passes, so that what a developer's shell
// sets (signing keys, auto-sync, log format, durability, NO_COLOR) cannot
// change what a test observes.
func noEnv(string) string { return "" }

// testEnv is an environment a test writes out, for the Env of an invocation
// (testEnv{...}.get): the variables it holds are set, and no other is.
//
// Concurrency: only read once built, so one may serve tests that run in
// parallel.
type testEnv map[string]string

// get returns the value of the variable key, "" when it is not set.
func (e testEnv) get(key string) string { return e[key] }

// decodeJSON decodes data, the JSON output of a command, into a T, and fails
// the test, quoting data, when it is not one.
//
// Time: O(n) | Space: O(n), where n is len(data).
func decodeJSON[T any](t *testing.T, data string) T {
	t.Helper()
	var out T
	if err := json.Unmarshal([]byte(data), &out); err != nil {
		t.Fatalf("decode %T from %q: %v", out, data, err)
	}
	return out
}

// TestRunInvocationRendersErrorsLikeTheCLI checks how the executor
// (runInvocation, which Execute and executeArgs run too) ends an invocation:
// a usage error is a validation error (exit 2), written to stderr as JSON
// with --json, even for an unknown command, where cobra fails before it
// parses the flag; --version and --help print to the stdout of the
// invocation and exit 0. Clients parse that stderr, and the help must not
// count as a failure.
func TestRunInvocationRendersErrorsLikeTheCLI(t *testing.T) {
	code, stdout, stderr := cliInvokeForTest(t, "--json", "doc", "get")
	if code != ExitInvalid || stdout != "" {
		t.Fatalf("unexpected result %d %q", code, stdout)
	}
	var payload struct {
		Code    int    `json:"code"`
		Kind    string `json:"kind"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal([]byte(stderr), &payload); err != nil || payload.Kind != string(KindValidation) || !strings.Contains(payload.Message, "accepts 2 arg") {
		t.Fatalf("expected a JSON error on stderr, got %q (%v)", stderr, err)
	}

	// Unknown commands fail before flags are parsed; --json is still honoured.
	code, _, stderr = cliInvokeForTest(t, "--json", "no-such-command")
	if code != ExitInvalid {
		t.Fatalf("unexpected unknown-command result %d %q", code, stderr)
	}
	if kind, msg := cliDecodeErrorForTest(t, stderr); kind != string(KindValidation) || !strings.Contains(msg, `unknown command "no-such-command"`) {
		t.Fatalf("unexpected unknown-command error %s %q", kind, msg)
	}

	code, stdout, _ = cliInvokeForTest(t, "--version")
	if code != 0 || strings.TrimSpace(stdout) == "" {
		t.Fatalf("--version must print to the provided stdout, got %d %q", code, stdout)
	}
	code, stdout, _ = cliInvokeForTest(t, "doc", "--help")
	if code != 0 || !strings.Contains(stdout, "Operate on documents") {
		t.Fatalf("help must exit 0 on stdout, got %d %q", code, stdout)
	}
}

// TestRunInvocationReportsCommandAndRepo checks what runInvocation reports
// besides the exit code: the command that ran, whose path below the root is
// "doc get", and the effective --repo, the last one given, from which serve
// decides whether a request may have left its sidecar behind main.
func TestRunInvocationReportsCommandAndRepo(t *testing.T) {
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "users", "u1", `{"a":1}`)

	var stdout, stderr bytes.Buffer
	result := runInvocation(context.Background(), invocation{
		Env: noEnv, Args: []string{"--repo", "/elsewhere", "--json", "doc", "get", "users", "u1", "--repo", repo},
		Stdout: &stdout,
		Stderr: &stderr,
		Deps:   ownTestDeps(),
	})
	if result.Code != 0 || result.Cmd == nil || strings.TrimPrefix(result.Cmd.CommandPath(), "ledgerdb ") != "doc get" || result.Options.RepoFlag != repo {
		t.Fatalf("unexpected result %+v (stderr %q)", result, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"a": 1`) {
		t.Fatalf("unexpected stdout %q", stdout.String())
	}
}

// TestExitStatusErrorSetsCodeWithoutOutput checks the error doctor ends with
// after it printed its report (exit 1 for warn, 2 for critical): the
// executor exits with its code and prints nothing more, while outside the
// executor it still reads as an error (NormalizeError gives it a non-zero
// code, which a test that runs the bare tree reads) and errors.As finds it.
func TestExitStatusErrorSetsCodeWithoutOutput(t *testing.T) {
	var stderr bytes.Buffer
	result := runInvocation(context.Background(), invocation{
		Env: noEnv, Args: []string{"probe"},
		Stdout: &bytes.Buffer{},
		Stderr: &stderr,
		Deps:   ownTestDeps(),
		Prepare: func(root *cobra.Command, _ []string) {
			root.AddCommand(&cobra.Command{Use: "probe", RunE: func(*cobra.Command, []string) error {
				return exitStatusError{code: 7, reason: "probe"}
			}})
		},
	})
	if result.Code != 7 || stderr.Len() != 0 {
		t.Fatalf("expected silent exit 7, got %d %q", result.Code, stderr.String())
	}
	if NormalizeError(exitStatusError{code: 1, reason: "x"}).Code == 0 {
		t.Fatal("outside the executor the error must still be an error")
	}
	if !errors.As(error(exitStatusError{code: 2}), new(exitStatusError)) {
		t.Fatal("exitStatusError must be matchable")
	}
}

// explodingRepo is a Repository whose manifest cannot be loaded without a
// panic: the pre-run of every command that works on --repo reaches it.
//
// Invariants: the embedded Repository is nil, so anything else panics too.
type explodingRepo struct {
	Repository // nil: only LoadManifest is called
}

// LoadManifest panics.
func (explodingRepo) LoadManifest(context.Context, Config, string) (domain.Manifest, error) {
	panic("the manifest exploded")
}

// TestExecuteReportsAPanicOfACommandAsAnInternalError checks how the one
// invocation of a process ends when its command panics: as the fault of
// LedgerDB it is, exit 1, with the error "internal error: <value>" on
// stderr, as JSON with --json, after the panic was logged as an error with
// its stack through the logger of the invocation. Before, the Go runtime
// printed the panic and ended the process with 2, the exit code of a mistake
// of the caller, and nothing on stderr was the JSON a client reads.
//
// It runs Execute on the arguments and the standard error of the process,
// swapped for the run, so it does not run in parallel with another test.
func TestExecuteReportsAPanicOfACommandAsAnInternalError(t *testing.T) {
	keepDefaultLogger(t)
	for _, asJSON := range []bool{false, true} {
		dir := t.TempDir()
		stderr, err := os.Create(filepath.Join(dir, "stderr"))
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"ledgerdb", "--repo", dir, "status"}
		if asJSON {
			args = append(args, "--json")
		}
		savedArgs, savedErr := os.Args, os.Stderr
		os.Args, os.Stderr = args, stderr
		code := func() int {
			defer func() { os.Args, os.Stderr = savedArgs, savedErr }()
			return Execute(Deps{Repo: explodingRepo{}, Log: &keptLogger{}})
		}()
		if err := stderr.Close(); err != nil {
			t.Fatal(err)
		}
		written, err := os.ReadFile(stderr.Name())
		if err != nil {
			t.Fatal(err)
		}
		logged, reported, _ := strings.Cut(string(written), "\n")
		if code != ExitInternal {
			t.Errorf("--json=%v: a command that panics exits %d, want %d (internal)", asJSON, code, ExitInternal)
		}
		for _, want := range []string{`level=ERROR msg="command panicked" panic="the manifest exploded" stack="goroutine `, `explodingRepo.LoadManifest`} {
			if !strings.Contains(logged, want) {
				t.Errorf("--json=%v: the log line lacks %s:\n%s", asJSON, want, logged)
			}
		}
		if asJSON {
			if kind, message := cliDecodeErrorForTest(t, reported); kind != string(KindInternal) || message != "internal error: the manifest exploded" {
				t.Errorf("the JSON error of a command that panics: kind %q, message %q", kind, message)
			}
		} else if reported != "Error (internal): internal error: the manifest exploded\n" {
			t.Errorf("the error of a command that panics: %q", reported)
		}
	}
}
