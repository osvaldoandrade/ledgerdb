package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/cobra"
)

// This file holds the ways the tests of the package run the CLI in-process,
// and the helpers that test files of several commands share. Pick the
// runner by what the test observes:
//
//   - cliInvokeForTest: the executor (runInvocation), as the binary runs it:
//     an exit code, and errors rendered on stderr; on testDeps, the one
//     process the whole test binary shares;
//   - executeArgs: the same executor on a process of its own, closed when
//     the invocation ends, with the caller's context and streams;
//   - runCLI and mustRunCLI: the bare command tree of a process of its own
//     (newTestRootCmd), without the executor: the error the command
//     returned, neither rendered nor turned into an exit code;
//   - invokeCLI (contract_test.go) and runBackupCLI (cmd_backup_test.go):
//     the bare tree, with a rendering of the error of their own.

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
// the tree (see newRootCmd).
func newTestRootCmd() *cobra.Command {
	return newRootCmd(ownTestDeps())
}

// runCLI runs one invocation on a fresh command tree of a process of its own
// (newTestRootCmd), without the executor, and returns what the command wrote
// to stdout and the error it returned, as it is: neither rendered nor turned
// into an exit code (a test that wants the classification calls
// NormalizeError). stderr is discarded; stdin is cobra's default, the
// process stdin.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return stdout.String(), err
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

// executeArgs runs one CLI invocation in-process the way the ledgerdb binary
// does (pkg/ledgerdb.Execute), on a process of its own that it closes when the
// invocation ends, so that a test that runs several keeps no file open in
// between, which Windows needs to delete a repository. Like Execute, it
// runs the invocation as the one of its process, whose logger becomes the
// default logger. Nil streams keep cobra's defaults, the process stdin,
// stdout and stderr.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func executeArgs(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	deps, closeProcess := newTestDeps(false)
	defer closeProcess()
	return runInvocation(ctx, invocation{Args: args, Stdin: stdin, Stdout: stdout, Stderr: stderr, Deps: deps, Process: true}).Code
}

// cliInvokeForTest runs one invocation through the executor (runInvocation)
// on testDeps, with an empty stdin, and returns its exit code, stdout and
// stderr: an error is rendered on stderr as the binary renders it, as text
// or, with --json, as JSON.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func cliInvokeForTest(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runInvocation(context.Background(), invocation{
		Args: args, Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr, Deps: testDeps(),
	}).Code
	return code, stdout.String(), stderr.String()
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

// plainLogging is the Logging family of the tests that run commands on fake
// families: a text handler on the stream it is given, whatever the level and
// the format asked for, and no error. The tests of --log-level and
// --log-format run on the real family (testDeps).
type plainLogging struct{}

// LogHandler returns a text handler at the default level on out.
func (plainLogging) LogHandler(_, _ string, out io.Writer) (slog.Handler, error) {
	return slog.NewTextHandler(out, nil), nil
}

// requireGitForCLITest skips the test when no git binary is on PATH: the
// commands that shell out to git (stats, backup, gc, maintenance run,
// truncate --yes, and every transport to a local remote) cannot run without
// it.
//
// Why not charRequireGit: that one also skips an old git, because the
// output a characterization test pins names what newer versions do; nothing
// these tests assert depends on the version, and they keep running on any.
//
// Time: O(p) | Space: O(1), where p is the number of directories of PATH,
// which exec.LookPath searches.
func requireGitForCLITest(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
}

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
// besides the exit code: the path of the command that ran below the root
// ("doc get") and the effective --repo, the last one given, from which serve
// decides whether a request may have left its sidecar behind main.
func TestRunInvocationReportsCommandAndRepo(t *testing.T) {
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "users", "u1", `{"a":1}`)

	var stdout, stderr bytes.Buffer
	result := runInvocation(context.Background(), invocation{
		Args:   []string{"--repo", "/elsewhere", "--json", "doc", "get", "users", "u1", "--repo", repo},
		Stdout: &stdout,
		Stderr: &stderr,
		Deps:   ownTestDeps(),
	})
	if result.Code != 0 || result.Command != "doc get" || result.RepoFlag != repo {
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
		Args:   []string{"probe"},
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
