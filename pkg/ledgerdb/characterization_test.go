package ledgerdb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
)

// charExecute runs Execute in this process the way cmd/ledgerdb does: the
// arguments come from os.Args and the output goes to the process's stdout and
// stderr, which are redirected to files for the duration of the call. It
// returns the exit code and what was written to each stream, and fails the
// test with t.Fatalf when a file cannot be made or read back.
//
// Concurrency: it swaps os.Args, os.Stdout and os.Stderr, which the whole
// process shares, and restores them before it returns, so no test of this
// package may run in parallel with another.
// Why files and not pipes: a command that writes more than a pipe buffers
// would block with nobody reading.
//
// Time: O(o) | Space: O(o), where o is the size of the output, besides the
// cost of the command.
func charExecute(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	dir := t.TempDir()
	outFile, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatalf("create stdout file: %v", err)
	}
	errFile, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		_ = outFile.Close()
		t.Fatalf("create stderr file: %v", err)
	}

	oldArgs, oldStdout, oldStderr := os.Args, os.Stdout, os.Stderr
	os.Args = append([]string{"ledgerdb"}, args...)
	os.Stdout, os.Stderr = outFile, errFile
	func() {
		defer func() { os.Args, os.Stdout, os.Stderr = oldArgs, oldStdout, oldStderr }()
		code = Execute()
	}()

	if err := outFile.Close(); err != nil {
		t.Fatalf("close stdout file: %v", err)
	}
	if err := errFile.Close(); err != nil {
		t.Fatalf("close stderr file: %v", err)
	}
	outBytes, err := os.ReadFile(outFile.Name())
	if err != nil {
		t.Fatalf("read stdout file: %v", err)
	}
	errBytes, err := os.ReadFile(errFile.Name())
	if err != nil {
		t.Fatalf("read stderr file: %v", err)
	}
	return code, string(outBytes), string(errBytes)
}

// charDefaultEnvironment clears the variables the CLI reads its defaults
// from, so the developer's shell does not change what the tests see. It
// sets them with t.Setenv, which restores them when the test ends and
// panics in a parallel test.
//
// Time: O(1) | Space: O(1): six variables.
func charDefaultEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"LEDGERDB_LOG_LEVEL", "LEDGERDB_LOG_FORMAT", "LEDGERDB_GIT_SIGN",
		"LEDGERDB_GIT_SIGN_KEY", "LEDGERDB_AUTO_SYNC", "LEDGERDB_DURABILITY",
	} {
		t.Setenv(name, "")
	}
}

// TestExecutePrintsTheVersionAndReturnsZero pins the simplest run of the
// public entry: `ledgerdb --version` prints the resolved build version and a
// line break on stdout, nothing on stderr, and Execute returns 0.
//
// Execute makes the composition root of the process (internal/wire) and
// hands its dependencies to the CLI, whose root command takes its version
// from buildinfo; this run fails if the tree is not built or the version is
// not the one of buildinfo.
func TestExecutePrintsTheVersionAndReturnsZero(t *testing.T) {
	charDefaultEnvironment(t)
	code, stdout, stderr := charExecute(t, "--version")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", code, stderr)
	}
	if want := buildinfo.ResolvedVersion() + "\n"; stdout != want {
		t.Fatalf("stdout = %q, want %q", stdout, want)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want it empty", stderr)
	}
}

// TestExecuteWithoutArgumentsPrintsHelpAndReturnsZero pins that Execute
// reads os.Args[1:] and nothing else: with no argument the root command
// prints its help on stdout, starting with the product line, and returns 0.
//
// A composition root that passes a nil argument list to cobra would make it
// read os.Args[1:] of the test binary instead; one that passes its own
// streams would leave stdout empty.
func TestExecuteWithoutArgumentsPrintsHelpAndReturnsZero(t *testing.T) {
	charDefaultEnvironment(t)
	code, stdout, stderr := charExecute(t)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", code, stderr)
	}
	const wantStart = "LedgerDB CLI\n\nUsage:\n  ledgerdb [command]\n"
	if len(stdout) < len(wantStart) || stdout[:len(wantStart)] != wantStart {
		t.Fatalf("stdout starts with %q, want %q", stdout[:min(len(stdout), len(wantStart))], wantStart)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want it empty", stderr)
	}
}

// TestExecuteRunsCommandsEndToEndWithTheirExitCodes pins the public entry on
// a real repository: init, put and get succeed with exit code 0 and write
// their result on stdout; a missing document is exit code 3, an unknown
// command exit code 2 and a missing repository exit code 1, each with its
// error line on stderr and nothing on stdout.
//
// These are the commands and codes scripts depend on. internal/cli pins every
// command in detail through its own entry point; this test goes through
// pkg/ledgerdb.Execute, which builds the git store, the codecs and the use
// cases in internal/wire and hands them to the CLI (cli.Deps), so a command
// wired to the wrong adapter or an error that lost its class shows up here
// as a wrong output or exit code.
func TestExecuteRunsCommandsEndToEndWithTheirExitCodes(t *testing.T) {
	charDefaultEnvironment(t)
	repo := filepath.Join(t.TempDir(), "repo")

	code, stdout, stderr := charExecute(t, "--repo", repo, "init", "--name", "demo")
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("init: code=%d stdout=%q stderr=%q, want 0 and no output", code, stdout, stderr)
	}
	manifest, err := os.ReadFile(filepath.Join(repo, "db.yaml"))
	if err != nil {
		t.Fatalf("init must write db.yaml: %v", err)
	}
	if !regexp.MustCompile(`\Aversion: 2\nname: demo\nstream_layout: sharded\nhistory_mode: append\ncreated_at: [0-9T:.Z-]+\n\z`).Match(manifest) {
		t.Fatalf("unexpected db.yaml:\n%s", manifest)
	}

	code, stdout, stderr = charExecute(t, "--repo", repo, "--sync=false", "--json", "doc", "put", "users", "u1", "--payload", `{"b":2,"a":1}`)
	if code != 0 || stderr != "" {
		t.Fatalf("doc put: code=%d stderr=%q, want 0 and no error output", code, stderr)
	}
	var put map[string]string
	if err := json.Unmarshal([]byte(stdout), &put); err != nil {
		t.Fatalf("doc put --json output %q: %v", stdout, err)
	}
	if len(put) != 3 ||
		!regexp.MustCompile(`\A[0-9a-f]{40}\z`).MatchString(put["commit"]) ||
		!regexp.MustCompile(`\A[0-9a-f]{64}\z`).MatchString(put["tx_hash"]) ||
		!regexp.MustCompile(`\A[0-9A-HJKMNP-TV-Z]{26}\z`).MatchString(put["tx_id"]) {
		t.Fatalf("doc put --json = %v, want commit (40 hex), tx_hash (64 hex) and tx_id (ULID)", put)
	}

	code, stdout, stderr = charExecute(t, "--repo", repo, "doc", "get", "users", "u1")
	if code != 0 || stdout != "{\"a\":1,\"b\":2}\n" || stderr != "" {
		t.Fatalf("doc get: code=%d stdout=%q stderr=%q, want the canonical document on stdout", code, stdout, stderr)
	}

	code, stdout, stderr = charExecute(t, "--repo", repo, "doc", "get", "users", "missing")
	if code != 3 || stdout != "" || stderr != "Error (not_found): document not found\n" {
		t.Fatalf("doc get of a missing document: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = charExecute(t, "--repo", repo, "--json", "doc", "get", "users", "missing")
	const wantJSONError = "{\n  \"code\": 3,\n  \"kind\": \"not_found\",\n  \"message\": \"document not found\",\n  \"retryable\": false\n}\n"
	if code != 3 || stdout != "" || stderr != wantJSONError {
		t.Fatalf("doc get --json of a missing document: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = charExecute(t, "nope")
	if code != 2 || stdout != "" || stderr != "Error (validation): unknown command \"nope\" for \"ledgerdb\"\n" {
		t.Fatalf("unknown command: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	missing := filepath.Join(t.TempDir(), "missing")
	code, stdout, stderr = charExecute(t, "--repo", missing, "doc", "get", "users", "u1")
	if code != 1 || stdout != "" || stderr != "Error (internal): open git repo: repository does not exist\n" {
		t.Fatalf("missing repository: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}
