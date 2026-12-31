package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// shortenLockTimeout sets the lock timeout at target, a field of a runtime
// (gcLockTimeout, writeLockTimeout), to 100 ms for the rest of the test and
// restores it at cleanup, so a test that holds the repository lock sees
// domain.ErrRepoBusy at once instead of after minutes.
//
// Requires: no operation of that runtime runs while it changes the field (a
// plain field): the runtime is the test's own, or it is testRuntime and the
// test does not call t.Parallel (no parallel test runs beside a serial one).
func shortenLockTimeout(tb testing.TB, target *time.Duration) {
	tb.Helper()
	previous := *target
	*target = 100 * time.Millisecond
	tb.Cleanup(func() { *target = previous })
}

// newRepoWithDoc creates a repository in a temporary directory with a store
// of rt bound to it and puts one document, users/u ({"a":1}); it returns the
// store and the path. It differs from newBundleTestRepo (bundle_test.go) in
// the transaction it writes and in making the store itself. Fails the test
// with t.Fatalf when Init or the write fails.
//
// Time: O(w) | Space: O(1), where w is the cost of one write (PutTx).
func newRepoWithDoc(t *testing.T, rt *Runtime) (*Store, string) {
	t.Helper()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HGC", Timestamp: 1, Collection: "users", DocID: "u", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	return store, repoDir
}

// TestRunGCWaitsForInFlightWriters checks that gc does not run while a
// writer holds the repository lock shared: it fails with domain.ErrRepoBusy
// once its (shortened) wait runs out, and after the writer unlocks it runs
// and leaves the repository connected. A gc with --prune=now running beside
// a write could delete the objects the write is about to reference.
func TestRunGCWaitsForInFlightWriters(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	shortenLockTimeout(t, &rt.gcLockTimeout)
	ctx := context.Background()
	store, repoDir := newRepoWithDoc(t, rt)

	writer, err := objstore.LockRepoShared(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RunGC(ctx, "now"); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("expected ErrRepoBusy while a writer holds the lock, got %v", err)
	}
	if err := writer.Unlock(); err != nil {
		t.Fatal(err)
	}
	if err := store.RunGC(ctx, "now"); err != nil {
		t.Fatalf("RunGC after the writer finished: %v", err)
	}
	gitFsck(t, rt, repoDir, "--connectivity-only")
}

// TestRunGCDefaultPruneKeepsRecentUnreachableObjects checks the prune policy
// of RunGC: with no prune value git's own expiry (two weeks) applies and
// keeps a recent unreachable object, which a writer in another process may
// be about to reference, while "now" prunes it at once.
func TestRunGCDefaultPruneKeepsRecentUnreachableObjects(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	store, repoDir := newRepoWithDoc(t, rt)

	hashObject := gitCommand(rt, "-C", repoDir, "hash-object", "-w", "--stdin")
	hashObject.Stdin = strings.NewReader("unreachable but recent")
	out, err := hashObject.Output()
	if err != nil {
		t.Fatalf("hash-object: %v", err)
	}
	orphan := strings.TrimSpace(string(out))
	exists := func() bool {
		return gitCommand(rt, "-C", repoDir, "cat-file", "-e", orphan).Run() == nil
	}

	// Default: git's own expiry (2 weeks) applies, so an object a concurrent
	// writer may be about to reference survives.
	if err := store.RunGC(ctx, ""); err != nil {
		t.Fatalf("RunGC(default): %v", err)
	}
	if !exists() {
		t.Fatal("default gc pruned a recent unreachable object")
	}
	// Explicit "now" still prunes immediately (safe under the exclusive lock).
	if err := store.RunGC(ctx, "now"); err != nil {
		t.Fatalf("RunGC(now): %v", err)
	}
	if exists() {
		t.Fatal("gc --prune=now kept an unreachable object")
	}
	gitFsck(t, rt, repoDir, "--connectivity-only")
}

// TestRunGCOutsideRepositoryCreatesNoLockFile checks that gc on a directory
// that is not a repository fails without creating the repository lock file
// (domain.RepoLockFile) there: taking the lock first would leave a stray
// lock file in whatever directory a mistyped --repo names.
func TestRunGCOutsideRepositoryCreatesNoLockFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := NewStore(dir).RunGC(context.Background(), ""); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
	if _, err := os.Stat(filepath.Join(dir, domain.RepoLockFile)); !os.IsNotExist(err) {
		t.Fatalf("lock file created outside a repository: %v", err)
	}
}

// TestRunGCRejectsAPruneGitCannotRead: a mistyped --prune used to reach git
// gc, which failed with exit status 128 after gc had waited for the lock. It
// is now the caller's mistake, found before the lock is taken.
func TestRunGCRejectsAPruneGitCannotRead(t *testing.T) {
	testutil.RequireGitOnPath(t)
	store, repoDir := newRepoWithDoc(t, testRuntime)
	ctx := context.Background()

	// A writer holds the lock: a gc that validated late would wait for it and
	// report the repository as busy.
	shortenLockTimeout(t, &testRuntime.gcLockTimeout)
	held, err := objstore.LockRepoShared(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatalf("LockRepoShared: %v", err)
	}
	err = store.RunGC(ctx, "bogus")
	if unlockErr := held.Unlock(); unlockErr != nil {
		t.Fatalf("Unlock: %v", unlockErr)
	}
	if !errors.Is(err, domain.ErrInvalidPrune) || !strings.Contains(err.Error(), `"bogus"`) {
		t.Fatalf("RunGC with a bogus prune: %v, want ErrInvalidPrune naming the value", err)
	}

	for _, prune := range []string{"now", "never", "2.weeks.ago", "2026-01-01", " now "} {
		if err := store.RunGC(ctx, prune); err != nil {
			t.Fatalf("RunGC with prune %q: %v", prune, err)
		}
	}
	gitFsck(t, testRuntime, repoDir, "--connectivity-only")
}
