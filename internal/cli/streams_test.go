package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/spf13/cobra"
)

// Tests of what an invocation shares with its process: the logger, which
// only the invocation of the process hands to its process and installs as
// the default, and the standard output of the process, which no command
// writes to behind the stream it was given.

// keptLogger is the LogSink of a test: it keeps the logger the invocation
// of the process hands over.
type keptLogger struct{ logger *slog.Logger }

// SetLogger keeps logger.
func (k *keptLogger) SetLogger(logger *slog.Logger) { k.logger = logger }

// keepDefaultLogger puts the default logger of the process back when the
// test ends.
func keepDefaultLogger(t *testing.T) {
	t.Helper()
	saved := slog.Default()
	t.Cleanup(func() { slog.SetDefault(saved) })
}

// TestOnlyTheInvocationOfTheProcessInstallsTheDefaultLogger checks who
// writes the default logger of the process: the invocation the process was
// started for (Execute, invocation.Process) installs its logger, on its
// stderr, so that what logs through log/slog and the standard log package
// follows its flags; an invocation a command runs (a request of serve, a
// line of the REPL) builds a logger of its own and leaves the default
// alone. Before, every invocation replaced it.
//
// The same holds for the logger the process itself logs through (Deps.Log):
// the invocation of the process hands its logger over, the one it installs
// as the default, and an invocation inside a process hands over nothing.
func TestOnlyTheInvocationOfTheProcessInstallsTheDefaultLogger(t *testing.T) {
	keepDefaultLogger(t)
	sentinel := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	slog.SetDefault(sentinel)
	repo := filepath.Join(t.TempDir(), "repo")
	sink := &keptLogger{}
	run := func(process bool) string {
		var stderr bytes.Buffer
		code := runInvocation(context.Background(), invocation{
			Env: noEnv, Args: []string{"--repo", repo, "--log-format", "json", "doc", "get", "users", "u1"},
			Stdout: &bytes.Buffer{}, Stderr: &stderr, Deps: Deps{Repo: portsRepo{}, Docs: &passedDocs{}, Log: sink},
			Process: process,
		}).Code
		if code != 0 {
			t.Fatalf("doc get: exit %d, stderr %q", code, stderr.String())
		}
		slog.Warn("after the command")
		return stderr.String()
	}

	if logged := run(false); slog.Default() != sentinel || logged != "" {
		t.Fatalf("an invocation inside a process: default logger replaced = %v, its stderr got %q; want the default left alone", slog.Default() != sentinel, logged)
	}
	if sink.logger != nil {
		t.Fatal("an invocation inside a process handed its logger to the process")
	}
	logged := run(true)
	if slog.Default() == sentinel {
		t.Fatal("the invocation of the process did not install its logger as the default")
	}
	if sink.logger == nil || sink.logger != slog.Default() {
		t.Fatalf("the invocation of the process handed the logger %p to its process; want the one it installed as the default, %p", sink.logger, slog.Default())
	}
	if !strings.Contains(logged, `"level":"WARN","msg":"after the command"`) {
		t.Errorf("the default logger wrote %q; want a JSON record on the stderr of the invocation, as --log-format json says", logged)
	}
}

// loggingDocs is a Documents whose `doc get` logs through the default logger
// of the process, as a library does (net/http, the hook of a failed pack
// compaction), and returns an empty document.
type loggingDocs struct {
	Documents // nil: only GetService is called
}

// GetService returns d as the use case of `doc get`.
func (d loggingDocs) GetService(Config) DocGetter { return d }

// Get logs a warning on the default logger.
func (loggingDocs) Get(context.Context, string, string) (docapp.GetResult, error) {
	slog.Warn("from a library")
	return docapp.GetResult{Payload: []byte(`{}`), Op: domain.TxOpPut}, nil
}

// TestServeKeepsItsLoggerWhileARequestRuns checks where a record of the
// default logger goes while serve runs a request: to the stderr of serve,
// in the format of serve, never into the stderr of the response. Before,
// the pre-run of every request made a logger on the stderr of that request
// the default logger of the process until the request ended.
func TestServeKeepsItsLoggerWhileARequestRuns(t *testing.T) {
	keepDefaultLogger(t)
	repo := filepath.Join(t.TempDir(), "repo")
	deps := Deps{Repo: portsRepo{}, Docs: loggingDocs{}, Resident: &probeDeps{}, Compaction: &probeDeps{}, Log: &keptLogger{}}
	var stdout, stderr bytes.Buffer
	code := runInvocation(context.Background(), invocation{
		Env: noEnv, Args: []string{"--repo", repo, "--log-format", "json", "serve", "--stdio", "--auto-maintenance=false"},
		Stdin:  strings.NewReader(`{"id":1,"args":["--log-format","text","doc","get","users","u1"]}` + "\n"),
		Stdout: &stdout, Stderr: &stderr, Deps: deps, Process: true,
	}).Code
	responses := passedResponses(t, stdout.String())
	if code != 0 || len(responses) != 1 || responses[0].ExitCode != 0 {
		t.Fatalf("serve: exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
	if responses[0].Stderr != "" {
		t.Errorf("the stderr of the response holds %q; want nothing of what the process logs", responses[0].Stderr)
	}
	if !strings.Contains(stderr.String(), `"level":"WARN","msg":"from a library"`) {
		t.Errorf("the stderr of serve holds %q; want the record of the default logger, in the format of serve", stderr.String())
	}
}

// TestServeCommandsWriteOnlyToTheirStreams runs every command serve can run
// with the standard output of the process replaced by a file, and fails if
// one of them writes a byte to it: serve answers on the standard output of
// its process and no longer swaps it while it runs, so a command that
// printed there, behind the stream it was given, would break the protocol.
// A command added to the tree must be added to the session below, or the
// test fails for it.
func TestServeCommandsWriteOnlyToTheirStreams(t *testing.T) {
	testutil.RequireGitOnPath(t)
	charIsolate(t)
	dir := t.TempDir()
	stray, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stdout
	os.Stdout = stray
	t.Cleanup(func() {
		os.Stdout = saved
		_ = stray.Close()
	})

	repo, db := filepath.Join(dir, "repo"), filepath.Join(dir, "index.db")
	schema := charWriteFile(t, filepath.Join(dir, "schema.json"), `{"type":"object"}`)
	archive := filepath.Join(dir, "backup.tar.gz")
	ran := map[string]bool{}
	run := func(want int, args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		// The environment of the test process: the one charIsolate set.
		result := runInvocation(context.Background(), invocation{
			Env: os.Getenv, Args: args, Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr, Deps: testDeps(),
		})
		if result.Code != want {
			t.Fatalf("ledgerdb %s: exit %d, want %d; stderr %s", strings.Join(args, " "), result.Code, want, stderr.String())
		}
		ran[strings.TrimPrefix(result.Cmd.CommandPath(), "ledgerdb ")] = true
		return stdout.String()
	}
	g := func(args ...string) []string { return append([]string{"--repo", repo, "--sync=false"}, args...) }

	run(0, "version")
	run(0, g("init", "--name", "demo")...)
	run(0, g("status")...)
	run(0, g("collection", "apply", "users", "--schema", schema, "--indexes", "name")...)
	run(0, "schema", "scaffold", "users", "--output", "-")
	charWriteFile(t, filepath.Join(repo, "migrations", "0001_tasks.json"), `{"collection":"tasks","schema":{"type":"object"}}`)
	run(0, g("migrate", "status")...)
	run(0, g("migrate", "apply")...)
	put := run(0, g("--json", "doc", "put", "users", "u1", "--payload", `{"name":"ada"}`)...)
	run(0, g("doc", "patch", "users", "u1", "--ops", `[{"op":"replace","path":"/name","value":"bob"}]`)...)
	run(0, g("doc", "get", "users", "u1")...)
	run(0, g("doc", "log", "users", "u1")...)
	run(0, g("doc", "revert", "users", "u1", "--tx-id", decodeJSON[putOutput](t, put).TxID)...)
	run(0, g("doc", "put", "users", "u2", "--payload", `{"name":"eve"}`)...)
	run(0, g("doc", "delete", "users", "u2")...)
	sum := sha256.Sum256([]byte("users/u1"))
	hash := hex.EncodeToString(sum[:])
	tree, _ := contractMainTree(t, repo)
	state, err := tree.File("state/users/" + hash[0:2] + "/" + hash[2:4] + "/DOC_" + hash + "/tx/current.txpb")
	if err != nil {
		t.Fatalf("state entry of users/u1: %v", err)
	}
	run(0, g("inspect", "blob", state.Hash.String())...)
	run(0, g("index", "sync", "--db", db, "--fetch=false")...)
	run(0, g("query", "explain", "SELECT doc_id FROM collection_users", "--db", db)...)
	run(0, g("integrity", "verify", "--deep")...)
	run(0, g("stats")...)
	run(0, g("diff", "main", "main")...)
	run(0, g("doctor")...)
	run(0, g("repair", "manifest")...)
	run(0, g("maintenance", "snapshot", "--threshold", "1")...)
	run(0, g("maintenance", "gc")...)
	run(0, g("maintenance", "run")...)
	run(0, g("truncate", "--before", "2000-01-01T00:00:00Z", "--dry-run")...)
	run(0, g("backup", "-o", archive)...)
	run(0, "backup", "verify", archive)
	run(0, "restore", "-i", archive, "--target", filepath.Join(dir, "restored"))
	run(0, "clone", repo, filepath.Join(dir, "clone"))
	run(0, g("sync")...)
	run(0, g("push")...)
	// A group prints its help, and a failure its error, on the streams of
	// the invocation too.
	run(0, g("doc")...)
	run(ExitNotFound, g("doc", "get", "users", "missing")...)
	run(ExitInvalid, "nosuchcmd")

	var missing []string
	var walk func(cmd *cobra.Command, path string)
	walk = func(cmd *cobra.Command, path string) {
		subs := cmd.Commands()
		if len(subs) == 0 && serveRoleOf(cmd) != roleUnsupported && !ran[path] {
			missing = append(missing, path)
		}
		for _, sub := range subs {
			walk(sub, strings.TrimSpace(path+" "+sub.Name()))
		}
	}
	walk(CommandTree(Deps{}, noEnv, false), "")
	slices.Sort(missing)
	if len(missing) > 0 {
		t.Errorf("commands serve can run that this test did not run: %q", missing)
	}

	if err := stray.Sync(); err != nil {
		t.Fatal(err)
	}
	if written, err := os.ReadFile(stray.Name()); err != nil || len(written) != 0 {
		t.Fatalf("the commands wrote %q to the standard output of the process (%v); want everything on the stdout of their invocation", written, err)
	}
}
