package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// testProcess is the process the invocations of cliInvokeForTest run in. They
// share it as they shared the package variables it replaces, so a handle one
// invocation warms serves the next, as in a resident process.
var testProcess = newProcess()

// cliInvokeForTest runs the CLI in-process, in testProcess, and returns exit
// code and output.
func cliInvokeForTest(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runInvocation(context.Background(), invocation{
		Args: args, Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr, Process: testProcess,
	}).Code
	return code, stdout.String(), stderr.String()
}

// cliInitRepoForTest creates a sharded/append repository through the CLI.
func cliInitRepoForTest(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "init", "--name", "test", "--layout", "sharded", "--history-mode", "append"); code != 0 {
		t.Fatalf("init failed (%d): %s", code, stderr)
	}
	return repo
}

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

func TestExecuteArgsRendersErrorsLikeTheCLI(t *testing.T) {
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

func TestRunInvocationReportsCommandAndRepo(t *testing.T) {
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "users", "u1", `{"a":1}`)

	var stdout, stderr bytes.Buffer
	result := runInvocation(context.Background(), invocation{
		Args:   []string{"--repo", "/elsewhere", "--json", "doc", "get", "users", "u1", "--repo", repo},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if result.Code != 0 || result.Command != "doc get" || result.RepoPath != repo {
		t.Fatalf("unexpected result %+v (stderr %q)", result, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"a": 1`) {
		t.Fatalf("unexpected stdout %q", stdout.String())
	}
}

func TestExitStatusErrorSetsCodeWithoutOutput(t *testing.T) {
	var stderr bytes.Buffer
	result := runInvocation(context.Background(), invocation{
		Args:   []string{"probe"},
		Stdout: &bytes.Buffer{},
		Stderr: &stderr,
		Prepare: func(root *cobra.Command) {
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
