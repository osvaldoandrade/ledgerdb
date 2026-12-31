package gitrepo

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// newBundleTestRepo creates a repository in a temporary directory, with a
// store of testRuntime bound to it, and puts one document of the users
// collection per id of docs, in order: a single put transaction each,
// {"id":"<id>"}, with the timestamps 1, 2, ... It returns the store and the
// path of the repository.
//
// It differs from newRepoWithDoc (gc_test.go) in the transactions it writes:
// the bundle and truncate tests compare named documents across
// repositories, the gc tests need one document.
// Requires: the test fails with t.Fatalf when Init or a write fails.
//
// Time: O(n·w) | Space: O(n) on disk, where n is len(docs) and w the cost of
// one write through the store (PutTx).
func newBundleTestRepo(t *testing.T, docs ...string) (*Store, string) {
	t.Helper()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	for i, docID := range docs {
		writeTx(t, ctx, store, domain.Transaction{
			TxID:       "01HBACKUP" + docID,
			Timestamp:  int64(i + 1),
			Collection: "users",
			DocID:      docID,
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"id":"` + docID + `"}`),
		})
	}
	return store, repoDir
}

// TestBundleRestoreRoundTrip checks that a repository written to a bundle
// and restored from it is the same ledger: the same document streams, each
// with the same head, and a HEAD that names refs/heads/main. Backups are
// bundles (`ledgerdb backup`, restored by `ledgerdb restore`): a stream lost
// on the way, or a HEAD left on another branch, would hide documents after a
// restore.
func TestBundleRestoreRoundTrip(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	store, _ := newBundleTestRepo(t, "alice", "bob")

	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := store.Bundle(ctx, bundle); err != nil {
		t.Fatalf("Bundle: %v", err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err := testRuntime.RestoreBundle(ctx, bundle, dst); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	restored := NewStore(dst)

	srcStreams, err := store.ListDocStreams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dstStreams, err := restored.ListDocStreams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(dstStreams) != 2 || !reflect.DeepEqual(srcStreams, dstStreams) {
		t.Fatalf("restored streams %v, want %v", dstStreams, srcStreams)
	}
	for _, stream := range srcStreams {
		want, _, _ := store.LoadStreamHead(ctx, stream)
		got, _, err := restored.LoadStreamHead(ctx, stream)
		if err != nil || got != want {
			t.Fatalf("stream %s head %q (%v), want %q", stream, got, err, want)
		}
	}
	head, err := os.ReadFile(filepath.Join(dst, "HEAD"))
	if err != nil || strings.TrimSpace(string(head)) != "ref: refs/heads/main" {
		t.Fatalf("HEAD = %q (%v)", head, err)
	}
}

// TestBundleOfARepositoryWithoutCommitsIsRefused pins what a backup of a
// repository nothing was written to meets: git makes no bundle of a
// repository without refs, and Bundle returns git's refusal as the runner
// words it, unchanged: "git bundle: exit status 128: " and git's own
// sentence, with the exit of git in the chain. The CLI prints that text, so
// it is pinned. Nothing is left where the bundle would be written.
//
// LedgerDB's part of the text is compared exactly: the label of the call,
// and the exit status, which git gives every fatal error and os/exec words.
// git's own sentence is not: the runner does not choose git's language, so
// the test gives its git the C locale, in which git translates nothing, and
// looks only for the two words that sentence has had in every release,
// "empty bundle", behind git's "fatal: ".
func TestBundleOfARepositoryWithoutCommitsIsRefused(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	gitSetenv(rt, "LC_ALL=C")
	out := t.TempDir()
	bundle := filepath.Join(out, "repo.bundle")
	err := rt.NewStore(gittest.NewBareRepo(t), StoreOptions{}).Bundle(context.Background(), bundle)
	const ours, gits = "git bundle: exit status 128: ", "fatal: "
	var exit *exec.ExitError
	if err == nil || !strings.HasPrefix(err.Error(), ours+gits) || !strings.Contains(err.Error(), "empty bundle") ||
		!errors.As(err, &exit) || exit.ExitCode() != 128 {
		t.Fatalf("Bundle of a repository without commits: %v; want %q, then git's refusal of an empty bundle, with git's exit in the chain", err, ours+gits)
	}
	if left, readErr := os.ReadDir(out); readErr != nil || len(left) != 0 {
		t.Fatalf("the refused bundle left %v (%v) in its directory, want nothing", left, readErr)
	}
}

// git resolves a relative bundle path against -C; Bundle must not drop the
// bundle inside the repository when the caller passes a relative path.
func TestBundleResolvesRelativePathAgainstWorkingDirectory(t *testing.T) {
	testutil.RequireGitOnPath(t)
	store, src := newBundleTestRepo(t, "alice")
	wd := t.TempDir()
	t.Chdir(wd)

	if err := store.Bundle(context.Background(), "relative.bundle"); err != nil {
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
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	source, _ := newBundleTestRepo(t, "alice", "bob")
	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := source.Bundle(ctx, bundle); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(t.TempDir(), "target")
	store := NewStore(target)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HOLDREPO", Timestamp: 1, Collection: "old", DocID: "x", Op: domain.TxOpPut, Snapshot: []byte(`{}`),
	})
	if _, err := store.ListDocStreams(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(target); err != nil {
		t.Fatal(err)
	}

	if err := testRuntime.RestoreBundle(ctx, bundle, target); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	if bundleTestHandleOpen(t, target) {
		t.Fatal("RestoreBundle left a cached handle for the restored path")
	}
	streams, err := store.ListDocStreams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srcStreams, _ := source.ListDocStreams(ctx)
	if !reflect.DeepEqual(streams, srcStreams) {
		t.Fatalf("restored repository shows %v, want %v", streams, srcStreams)
	}

	testRuntime.ForgetRepo(target)
	if bundleTestHandleOpen(t, target) {
		t.Fatal("ForgetRepo did not drop the cached handle")
	}
}

// bundleTestHandleOpen reports whether testRuntime holds an open handle for
// repoPath, spelled as the stores were given it: a cache entry whose
// repository is open. invalidateRepo (behind
// ForgetRepo and RestoreBundle) closes a handle but keeps its entry, so an
// entry alone does not count.
//
// Concurrency: takes the cache lock, then the handle's mutex, never both at
// once, like the runtime does; it waits for an operation that holds the
// handle. Fails the test when repoPath has no cache key.
//
// Time: O(l) | Space: O(1), where l is len(repoPath) (repoCacheKey).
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
	t.Parallel()
	testutil.RequireGitOnPath(t)
	bundle := filepath.Join(t.TempDir(), "repo.bundle")
	if err := os.WriteFile(bundle, []byte("# v2 git bundle\nnot really\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err := testRuntime.RestoreBundle(context.Background(), bundle, dst); err == nil {
		t.Fatal("expected a corrupt bundle to be rejected")
	}
}
