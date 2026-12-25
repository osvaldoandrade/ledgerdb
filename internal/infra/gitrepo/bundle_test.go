package gitrepo

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func requireGitForBundle(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
}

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

func TestBundleRestoreRoundTrip(t *testing.T) {
	requireGitForBundle(t)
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
	requireGitForBundle(t)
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
	requireGitForBundle(t)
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

func TestRestoreBundleRejectsCorruptBundle(t *testing.T) {
	requireGitForBundle(t)
	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := os.WriteFile(bundle, []byte("# v2 git bundle\nnot really\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err := NewStore().RestoreBundle(context.Background(), bundle, dst); err == nil {
		t.Fatal("expected a corrupt bundle to be rejected")
	}
}
