package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// runCLI executes the real command tree in-process.
func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := newRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return stdout.String(), err
}

func initCLIRepo(t *testing.T) string {
	t.Helper()
	t.Setenv("LEDGERDB_DURABILITY", "")
	t.Setenv("LEDGERDB_AUTO_SYNC", "false")
	repo := filepath.Join(t.TempDir(), "repo")
	if _, err := runCLI(t, "--repo", repo, "init", "--layout", "sharded", "--history-mode", "append"); err != nil {
		t.Fatalf("init: %v", err)
	}
	return repo
}

func TestDurabilityFlagIsValidatedOnWrite(t *testing.T) {
	repo := initCLIRepo(t)

	_, err := runCLI(t, "--repo", repo, "--sync=false", "--durability", "fsync-always",
		"doc", "put", "users", "u1", "--payload", `{"a":1}`)
	if !errors.Is(err, gitrepo.ErrInvalidDurability) {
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

	t.Setenv("LEDGERDB_DURABILITY", "relaxed")
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "u2", "--payload", `{"b":1}`); err != nil {
		t.Fatalf("LEDGERDB_DURABILITY=relaxed: %v", err)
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

func TestMaintenanceGCDefaultsToGitPruneExpiry(t *testing.T) {
	root := newRootCmd()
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
