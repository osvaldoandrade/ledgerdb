package gitrepo

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func shortenLockTimeout(tb testing.TB, target *time.Duration) {
	tb.Helper()
	previous := *target
	*target = 100 * time.Millisecond
	tb.Cleanup(func() { *target = previous })
}

func newRepoWithDoc(t *testing.T) (*Store, string) {
	t.Helper()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	writeTx(t, ctx, store, repoDir, domain.Transaction{
		TxID: "01HGC", Timestamp: 1, Collection: "users", DocID: "u", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	return store, repoDir
}

func TestRunGCWaitsForInFlightWriters(t *testing.T) {
	requireGit(t)
	shortenLockTimeout(t, &gcLockTimeout)
	ctx := context.Background()
	store, repoDir := newRepoWithDoc(t)

	writer, err := LockRepoShared(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RunGC(ctx, repoDir, "now"); !errors.Is(err, ErrRepoBusy) {
		t.Fatalf("expected ErrRepoBusy while a writer holds the lock, got %v", err)
	}
	if err := writer.Unlock(); err != nil {
		t.Fatal(err)
	}
	if err := store.RunGC(ctx, repoDir, "now"); err != nil {
		t.Fatalf("RunGC after the writer finished: %v", err)
	}
	gitFsck(t, repoDir, "--connectivity-only")
}

func TestRunGCDefaultPruneKeepsRecentUnreachableObjects(t *testing.T) {
	requireGit(t)
	ctx := context.Background()
	store, repoDir := newRepoWithDoc(t)

	hashObject := exec.Command("git", "-C", repoDir, "hash-object", "-w", "--stdin")
	hashObject.Stdin = strings.NewReader("unreachable but recent")
	out, err := hashObject.Output()
	if err != nil {
		t.Fatalf("hash-object: %v", err)
	}
	orphan := strings.TrimSpace(string(out))
	exists := func() bool {
		return exec.Command("git", "-C", repoDir, "cat-file", "-e", orphan).Run() == nil
	}

	// Default: git's own expiry (2 weeks) applies, so an object a concurrent
	// writer may be about to reference survives.
	if err := store.RunGC(ctx, repoDir, ""); err != nil {
		t.Fatalf("RunGC(default): %v", err)
	}
	if !exists() {
		t.Fatal("default gc pruned a recent unreachable object")
	}
	// Explicit "now" still prunes immediately (safe under the exclusive lock).
	if err := store.RunGC(ctx, repoDir, "now"); err != nil {
		t.Fatalf("RunGC(now): %v", err)
	}
	if exists() {
		t.Fatal("gc --prune=now kept an unreachable object")
	}
	gitFsck(t, repoDir, "--connectivity-only")
}

func TestRunGCOutsideRepositoryCreatesNoLockFile(t *testing.T) {
	dir := t.TempDir()
	if err := NewStore().RunGC(context.Background(), dir, ""); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
	if _, err := os.Stat(filepath.Join(dir, RepoLockFile)); !os.IsNotExist(err) {
		t.Fatalf("lock file created outside a repository: %v", err)
	}
}
