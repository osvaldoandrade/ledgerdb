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

// newFormatTestRepo creates a bare LedgerDB repository. With a non-empty layout it
// also writes db.yaml (like `ledgerdb init`); otherwise db.yaml is absent
// (like a plain `git clone`).
func newFormatTestRepo(t *testing.T, layout domain.StreamLayout, mode domain.HistoryMode) string {
	t.Helper()
	repoPath := filepath.Join(t.TempDir(), "repo")
	if err := process.git.NewStore(gitrepo.StoreOptions{}).Init(context.Background(), repoPath); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	if layout != "" {
		writeFormatTestManifest(t, repoPath, layout, mode)
	}
	return repoPath
}

func writeFormatTestManifest(t *testing.T, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode) {
	t.Helper()
	manifest := domain.NewManifest("test", time.Unix(1700000000, 0))
	manifest.StreamLayout = layout
	manifest.HistoryMode = mode
	if err := process.git.NewStore(gitrepo.StoreOptions{}).WriteManifest(context.Background(), repoPath, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func removeFormatTestManifest(t *testing.T, repoPath string) {
	t.Helper()
	if err := os.Remove(filepath.Join(repoPath, "db.yaml")); err != nil {
		t.Fatalf("remove db.yaml: %v", err)
	}
}

// offlineTestConfig disables everything that needs a remote.
func offlineTestConfig(repoPath string) Config {
	cfg := DefaultConfig(repoPath)
	cfg.AutoSync = false
	cfg.Index.Fetch = false
	return cfg
}

func newFormatTestClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func putFormatTestDocs(t *testing.T, client *Client, collection string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := client.Put(context.Background(), collection, id, []byte(`{"id":"`+id+`"}`)); err != nil {
			t.Fatalf("Put %s/%s: %v", collection, id, err)
		}
	}
}
