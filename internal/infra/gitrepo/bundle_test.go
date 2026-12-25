package gitrepo

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// newBundleTestRepo creates a repository with store in a temporary
// directory and puts one document of the users collection per id of docs,
// in order: a single put transaction each, {"id":"<id>"}, with the
// timestamps 1, 2, ... It returns the path of the repository.
//
// It differs from newRepoWithDoc (gc_test.go) in the transactions it writes
// and in taking the caller's store: the bundle and truncate tests compare
// named documents across repositories, the gc tests need one document and
// the store that wrote it.
// Requires: a store of testRuntime; the test fails with t.Fatalf when Init
// or a write fails.
//
// Time: O(n·w) | Space: O(n) on disk, where n is len(docs) and w the cost of
// one write through the store (PutTx).
func newBundleTestRepo(t *testing.T, store *Store, docs ...string) string {
	t.Helper()
	ctx := context.Background()
	repoDir := t.TempDir()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	for i, docID := range docs {
		writeTx(t, ctx, store, repoDir, domain.Transaction{
			TxID:       "01HBACKUP" + docID,
			Timestamp:  int64(i + 1),
			Collection: "users",
			DocID:      docID,
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"id":"` + docID + `"}`),
		})
	}
	return repoDir
}

// TestBundleRestoreRoundTrip checks that a repository written to a bundle
// and restored from it is the same ledger: the same document streams, each
// with the same head, and a HEAD that names refs/heads/main. Backups are
// bundles (`ledgerdb backup`, restored by `ledgerdb restore`): a stream lost
// on the way, or a HEAD left on another branch, would hide documents after a
// restore.
func TestBundleRestoreRoundTrip(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	store := NewStore()
	src := newBundleTestRepo(t, store, "alice", "bob")

	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := store.Bundle(ctx, src, bundle); err != nil {
		t.Fatalf("Bundle: %v", err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err := store.RestoreBundle(ctx, bundle, dst); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}

	srcStreams, err := store.ListDocStreams(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	dstStreams, err := store.ListDocStreams(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(dstStreams) != 2 || !reflect.DeepEqual(srcStreams, dstStreams) {
		t.Fatalf("restored streams %v, want %v", dstStreams, srcStreams)
	}
	for _, stream := range srcStreams {
		want, _ := store.LoadStreamHead(ctx, src, stream)
		got, err := store.LoadStreamHead(ctx, dst, stream)
		if err != nil || got != want {
			t.Fatalf("stream %s head %q (%v), want %q", stream, got, err, want)
		}
	}
	head, err := os.ReadFile(filepath.Join(dst, "HEAD"))
	if err != nil || strings.TrimSpace(string(head)) != "ref: refs/heads/main" {
		t.Fatalf("HEAD = %q (%v)", head, err)
	}
}

// git resolves a relative bundle path against -C; Bundle must not drop the
// bundle inside the repository when the caller passes a relative path.
func TestBundleResolvesRelativePathAgainstWorkingDirectory(t *testing.T) {
	requireGitOnPath(t)
	store := NewStore()
	src := newBundleTestRepo(t, store, "alice")
	wd := t.TempDir()
	t.Chdir(wd)

	if err := store.Bundle(context.Background(), src, "relative.bundle"); err != nil {
		t.Fatalf("Bundle: %v", err)
	}
	if _, err := os.Stat(filepath.Join(wd, "relative.bundle")); err != nil {
		t.Fatalf("bundle not written to the working directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(src, "relative.bundle")); err == nil {
		t.Fatal("bundle was written inside the repository")
	}
}

// A long-lived process may hold a cached handle for the restore target (for
// example a repository that lived there before). RestoreBundle must drop it.
func TestRestoreBundleDropsCachedHandle(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	store := NewStore()
	src := newBundleTestRepo(t, store, "alice", "bob")
	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := store.Bundle(ctx, src, bundle); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(t.TempDir(), "target")
	if err := store.Init(ctx, target); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, target, domain.Transaction{
		TxID: "01HOLDREPO", Timestamp: 1, Collection: "old", DocID: "x", Op: domain.TxOpPut, Snapshot: []byte(`{}`),
	})
	if _, err := store.ListDocStreams(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(target); err != nil {
		t.Fatal(err)
	}

	if err := store.RestoreBundle(ctx, bundle, target); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	if bundleTestHandleOpen(t, target) {
		t.Fatal("RestoreBundle left a cached handle for the restored path")
	}
	streams, err := store.ListDocStreams(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	srcStreams, _ := store.ListDocStreams(ctx, src)
	if !reflect.DeepEqual(streams, srcStreams) {
		t.Fatalf("restored repository shows %v, want %v", streams, srcStreams)
	}

	store.ForgetRepo(target)
	if bundleTestHandleOpen(t, target) {
		t.Fatal("ForgetRepo did not drop the cached handle")
	}
}

// bundleTestHandleOpen reports whether testRuntime holds an open handle for
// repoPath: a cache entry whose repository is open. invalidateRepo (behind
// ForgetRepo and RestoreBundle) closes a handle but keeps its entry, so an
// entry alone does not count.
//
// Concurrency: takes the cache lock, then the handle's mutex, never both at
// once, like the runtime does; it waits for an operation that holds the
// handle. Fails the test when repoPath has no cache key.
//
// Time: O(l) | Space: O(l), where l is len(repoPath) (repoCacheKey).
func bundleTestHandleOpen(t *testing.T, repoPath string) bool {
	t.Helper()
	key, err := repoCacheKey(repoPath)
	if err != nil {
		t.Fatal(err)
	}
	testRuntime.handles.Lock()
	handle, ok := testRuntime.handles.byPath[key]
	testRuntime.handles.Unlock()
	if !ok {
		return false
	}
	handle.mu.Lock()
	defer handle.mu.Unlock()
	return handle.repo != nil
}

// TestRestoreBundleRejectsCorruptBundle checks that RestoreBundle fails on a
// file that has a bundle's header but no valid content (git bundle verify
// refuses it), instead of restoring an empty or partial repository that
// would look like a successful restore.
func TestRestoreBundleRejectsCorruptBundle(t *testing.T) {
	requireGitOnPath(t)
	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := os.WriteFile(bundle, []byte("# v2 git bundle\nnot really\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err := NewStore().RestoreBundle(context.Background(), bundle, dst); err == nil {
		t.Fatal("expected a corrupt bundle to be rejected")
	}
}
