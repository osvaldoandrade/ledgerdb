package ledgerdbsdk

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// newFormatTestRepo creates a bare LedgerDB repository in a temporary
// directory of the test, through a store of the process's git runtime, and
// returns its path. With a non-empty layout it also writes db.yaml (like
// `ledgerdb init`); otherwise db.yaml is absent (like a plain `git clone`).
// It fails the test with t.Fatalf when a step fails.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func newFormatTestRepo(t *testing.T, layout domain.StreamLayout, mode domain.HistoryMode) string {
	t.Helper()
	repoPath := filepath.Join(t.TempDir(), "repo")
	if err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{}).Init(context.Background()); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	if layout != "" {
		writeFormatTestManifest(t, repoPath, layout, mode)
	}
	return repoPath
}

// writeFormatTestManifest writes db.yaml into repoPath, replacing any, with
// layout and mode and a fixed name and creation time, so that a test can
// give a repository a format other than that of its documents. It fails the
// test with t.Fatalf when the write fails.
//
// Time: O(1) | Space: O(1).
func writeFormatTestManifest(t *testing.T, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode) {
	t.Helper()
	manifest := domain.NewManifest("test", time.Unix(1700000000, 0))
	manifest.StreamLayout = layout
	manifest.HistoryMode = mode
	if err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}).WriteManifest(context.Background(), manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

// removeFormatTestManifest deletes db.yaml from repoPath, leaving the
// repository as a plain `git clone` of it would be (db.yaml is not
// versioned), so that New must detect the format from the documents. It
// fails the test with t.Fatalf when there is no db.yaml to delete.
//
// Time: O(1) | Space: O(1).
func removeFormatTestManifest(t *testing.T, repoPath string) {
	t.Helper()
	if err := os.Remove(filepath.Join(repoPath, "db.yaml")); err != nil {
		t.Fatalf("remove db.yaml: %v", err)
	}
}

// offlineTestConfig returns DefaultConfig(repoPath) with everything that
// needs a remote disabled: no sync around writes, no fetch before an index
// sync.
func offlineTestConfig(repoPath string) Config {
	cfg := DefaultConfig(repoPath)
	cfg.AutoSync = false
	cfg.Index.Fetch = false
	return cfg
}

// newFormatTestClient returns New(cfg), closed when the test ends, and fails
// the test with t.Fatalf when New fails. sdkSyncClient and
// newMaintenanceTestClient make their clients with it.
//
// Time: O(m) | Space: O(m), as New, where m is the size of db.yaml (without
// it, the cost of detecting the format from the documents).
func newFormatTestClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// putFormatTestDocs writes the document {"id":"<id>"} under each of ids in
// collection, through client, and fails the test with t.Fatalf at the first
// write that fails.
//
// Time: O(n·w) | Space: O(1), where n is len(ids) and w the cost of one Put.
func putFormatTestDocs(t *testing.T, client *Client, collection string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := client.Put(context.Background(), collection, id, []byte(`{"id":"`+id+`"}`)); err != nil {
			t.Fatalf("Put %s/%s: %v", collection, id, err)
		}
	}
}
