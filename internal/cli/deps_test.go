package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// initCLIRepo creates a sharded, append-mode repository with ledgerdb init
// (runCLI, a process of its own) in a new temporary directory of t, and
// returns its path. It fails the test when init fails.
//
// The invocations of runCLI carry the environment of a user who set no
// variable, so the developer's shell cannot change what the later writes of
// the test do: TestDurabilityFlagIsValidatedOnWrite checks the durability
// they get, and gives the one invocation that reads a variable its own
// environment.
//
// Time: O(1) | Space: O(1): one init, which writes a fixed set of files.
func initCLIRepo(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	if _, err := runCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--layout", "sharded", "--history-mode", "append"); err != nil {
		t.Fatalf("init: %v", err)
	}
	return repo
}

// probeDeps stands for the dependencies of one process. It records the
// repository of every manifest a command loads, and fails every load but the
// one of a repository named "repl", so that a command run on it says so.
//
// Invariants: the embedded families are nil; a command that called any of
// their other methods would panic, which the test relies on to prove that
// nothing else is reached.
// Concurrency: mu guards repos, so the probe may be shared by goroutines.
type probeDeps struct {
	Repository // nil: only LoadManifest is called
	Resident   // nil: only DuePolicy is called

	mu    sync.Mutex
	repos []string // the base names of the repositories loaded, in order
}

// LoadManifest records the base name of the repository of cfg, the path the
// pre-run resolved, and returns the zero manifest for a repository named
// "repl", else an error that names it.
//
// Time: O(l) | Space: O(l), where l is the length of cfg.RepoPath.
func (p *probeDeps) LoadManifest(_ context.Context, cfg Config, _ string) (domain.Manifest, error) {
	name := filepath.Base(cfg.RepoPath)
	p.mu.Lock()
	p.repos = append(p.repos, name)
	p.mu.Unlock()
	if name == "repl" {
		return domain.Manifest{}, nil
	}
	return domain.Manifest{}, fmt.Errorf("probe deps loaded %s", name)
}

// DuePolicy returns a policy that never runs maintenance; serve asks for it
// when it starts.
func (*probeDeps) DuePolicy(bool, int64) maintenanceapp.DuePolicy { return maintenanceapp.DuePolicy{} }

// SetBackgroundCompaction does nothing; serve calls it when it starts.
func (*probeDeps) SetBackgroundCompaction(bool) {}

// WaitBackgroundCompaction does nothing; serve calls it when it ends.
func (*probeDeps) WaitBackgroundCompaction() {}

// TestCommandsRunInTheProcessOfTheirInvocation pins how the dependencies of
// the composition root reach the commands: runInvocation hands the Deps of
// the invocation to its command tree, the REPL hands its own to the tree of
// every line, and serve its own to every request it runs in-process, so
// that all of them run in the process of their invocation. Nothing builds
// dependencies of its own on the way.
func TestCommandsRunInTheProcessOfTheirInvocation(t *testing.T) {
	dir := t.TempDir()
	probe := &probeDeps{}
	deps := Deps{Repo: probe, Resident: probe, Compaction: probe}
	run := func(stdin string, args ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := runInvocation(context.Background(), invocation{
			Env: noEnv, Args: args, Stdin: strings.NewReader(stdin), Stdout: &stdout, Stderr: &stderr, Deps: deps,
		}).Code
		return code, stdout.String(), stderr.String()
	}

	code, _, stderr := run("", "--repo", filepath.Join(dir, "direct"), "status")
	if code != ExitInternal || !strings.Contains(stderr, "probe deps loaded direct") {
		t.Fatalf("a command of the invocation: exit %d, stderr %q; want it to run on the Deps of the invocation", code, stderr)
	}

	script := charWriteFile(t, filepath.Join(dir, "script"), "--repo '"+filepath.Join(dir, "line")+"' status\n")
	code, _, stderr = run("", "--repo", filepath.Join(dir, "repl"), "repl", "--script", script)
	if code != ExitInternal || !strings.Contains(stderr, "probe deps loaded line") {
		t.Fatalf("a line of the REPL: exit %d, stderr %q; want it to run on the Deps of the REPL", code, stderr)
	}

	request, err := json.Marshal(map[string]any{"id": 1, "args": []string{"--repo", filepath.Join(dir, "request"), "status"}})
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := run(string(request)+"\n", "--repo", filepath.Join(dir, "serve"), "serve", "--stdio", "--auto-maintenance=false")
	if code != 0 || !strings.Contains(stdout, "probe deps loaded request") {
		t.Fatalf("a request of serve: exit %d, stdout %q, stderr %q; want it to run on the Deps of serve", code, stdout, stderr)
	}

	if got, want := strings.Join(probe.repos, " "), "direct repl line request"; got != want {
		t.Fatalf("manifests loaded through the Deps of the invocations: %q, want %q", got, want)
	}
}

// TestDurabilityFlagIsValidatedOnWrite checks where --durability is
// checked: a write with a value that does not exist fails with
// domain.ErrInvalidDurability, naming the value and the accepted ones, and
// stores nothing; the accepted values pass whatever their letter case, and
// so does a value from LEDGERDB_DURABILITY. A durability nobody checked
// would write with a guarantee the caller did not ask for.
func TestDurabilityFlagIsValidatedOnWrite(t *testing.T) {
	repo := initCLIRepo(t)

	_, err := runCLI(t, "--repo", repo, "--sync=false", "--durability", "fsync-always",
		"doc", "put", "users", "u1", "--payload", `{"a":1}`)
	if !errors.Is(err, domain.ErrInvalidDurability) {
		t.Fatalf("expected ErrInvalidDurability, got %v", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "fsync-always") || !strings.Contains(msg, `"full"`) || !strings.Contains(msg, `"relaxed"`) {
		t.Fatalf("error should name the bad value and the accepted ones: %q", msg)
	}
	if _, err := runCLI(t, "--repo", repo, "--json", "doc", "get", "users", "u1"); err == nil {
		t.Fatal("a write with an invalid durability must not store anything")
	}

	for i, durability := range []string{"relaxed", "full", "FULL"} {
		payload := `{"n":` + string(rune('0'+i)) + `}`
		if _, err := runCLI(t, "--repo", repo, "--sync=false", "--durability", durability,
			"doc", "put", "users", "u1", "--payload", payload); err != nil {
			t.Fatalf("--durability %s: %v", durability, err)
		}
	}

	fromEnv := invoke(context.Background(), invocation{
		Args: []string{"--repo", repo, "--sync=false", "doc", "put", "users", "u2", "--payload", `{"b":1}`},
		Env:  testEnv{"LEDGERDB_DURABILITY": "relaxed"}.get, Deps: ownTestDeps(),
	})
	if fromEnv.Err != nil {
		t.Fatalf("LEDGERDB_DURABILITY=relaxed: %v", fromEnv.Err)
	}
}

// TestStateReadersAcceptDedupedStateTxs drives puts through the CLI (the
// second one carries a ParentHash, now also stored in the state entry) and
// checks doc get and the state-mode index see the same tx hash the put
// returned.
func TestStateReadersAcceptDedupedStateTxs(t *testing.T) {
	repo := initCLIRepo(t)
	var putResult struct {
		TxHash string `json:"tx_hash"`
	}
	for _, payload := range []string{`{"v":1}`, `{"v":2}`} {
		out, err := runCLI(t, "--repo", repo, "--sync=false", "--json", "doc", "put", "users", "d1", "--payload", payload)
		if err != nil {
			t.Fatalf("doc put: %v", err)
		}
		if err := json.Unmarshal([]byte(out), &putResult); err != nil || putResult.TxHash == "" {
			t.Fatalf("doc put output %q: %v", out, err)
		}
	}

	out, err := runCLI(t, "--repo", repo, "--json", "doc", "get", "users", "d1")
	if err != nil {
		t.Fatalf("doc get: %v", err)
	}
	var got struct {
		Doc    json.RawMessage `json:"doc"`
		TxHash string          `json:"tx_hash"`
		Op     string          `json:"op"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("doc get output %q: %v", out, err)
	}
	var doc bytes.Buffer
	if err := json.Compact(&doc, got.Doc); err != nil {
		t.Fatal(err)
	}
	if doc.String() != `{"v":2}` || got.TxHash != putResult.TxHash || got.Op != "put" {
		t.Fatalf("doc get = %s (tx %s, op %s), want {\"v\":2} with tx %s", doc.String(), got.TxHash, got.Op, putResult.TxHash)
	}

	dbPath := filepath.Join(t.TempDir(), "index.db")
	if _, err := runCLI(t, "--repo", repo, "--json", "index", "sync", "--db", dbPath, "--mode", "state", "--fetch=false"); err != nil {
		t.Fatalf("index sync: %v", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var txHash, payload string
	if err := db.QueryRow(`SELECT tx_hash, CAST(payload AS TEXT) FROM collection_users WHERE doc_id = ?`, "d1").Scan(&txHash, &payload); err != nil {
		t.Fatalf("query sidecar: %v", err)
	}
	if txHash != putResult.TxHash || payload != `{"v":2}` {
		t.Fatalf("sidecar row = %s %s, want %s {\"v\":2}", txHash, payload, putResult.TxHash)
	}
}

// TestMaintenanceGCDefaultsToGitPruneExpiry checks that maintenance gc
// passes no --prune of its own by default, so git applies its own expiry
// (two weeks), which keeps the objects of in-flight writes from other tools,
// and that the help of the flag says so and offers "now".
func TestMaintenanceGCDefaultsToGitPruneExpiry(t *testing.T) {
	root := newTestRootCmd()
	gc, _, err := root.Find([]string{"maintenance", "gc"})
	if err != nil {
		t.Fatal(err)
	}
	flag := gc.Flags().Lookup("prune")
	if flag == nil || flag.DefValue != "" {
		t.Fatalf("--prune default = %+v, want empty (git default expiry)", flag)
	}
	if !strings.Contains(flag.Usage, "2 weeks") || !strings.Contains(flag.Usage, "now") {
		t.Fatalf("--prune help should explain the default and \"now\": %q", flag.Usage)
	}
}
