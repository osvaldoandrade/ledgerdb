package objstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestRepoLockSharedAndExclusive checks the repository lock between writers
// and maintenance: shared locks coexist; an exclusive lock waits for the
// shared holders and times out with domain.ErrRepoBusy; while it is held a
// shared lock times out the same way; Unlock releases it, and Unlock of a
// nil lock is a no-op. Writers take it shared and maintenance and gc
// exclusively, so maintenance never repacks under a write in flight.
func TestRepoLockSharedAndExclusive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := gittest.NewBareRepo(t)

	a, err := LockRepoShared(ctx, dir, time.Second)
	if err != nil {
		t.Fatalf("shared a: %v", err)
	}
	b, err := LockRepoShared(ctx, dir, time.Second)
	if err != nil {
		t.Fatalf("shared b must coexist with a: %v", err)
	}
	if _, err := LockRepoExclusive(ctx, dir, 50*time.Millisecond); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("exclusive must wait for shared holders, got %v", err)
	}
	_ = a.Unlock()
	_ = b.Unlock()

	x, err := LockRepoExclusive(ctx, dir, time.Second)
	if err != nil {
		t.Fatalf("exclusive after release: %v", err)
	}
	if _, err := LockRepoShared(ctx, dir, 50*time.Millisecond); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("shared must wait for exclusive holder, got %v", err)
	}
	if err := x.Unlock(); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	var nilLock *RepoLock
	if err := nilLock.Unlock(); err != nil {
		t.Fatalf("nil unlock: %v", err)
	}
}

// TestLockGitDirSharedIsTheRepositoryLock checks the entry a write takes the
// repository lock through, with the git directory it already resolved: it
// is the lock LockRepoShared and LockRepoExclusive take through the path of
// the repository, whichever way the directory is spelled, so a write and
// maintenance still exclude each other.
func TestLockGitDirSharedIsTheRepositoryLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := gittest.NewBareRepo(t)
	// The same directory under another name, where a link can be made
	// without a privilege.
	spelled := dir
	if runtime.GOOS != "windows" {
		spelled = filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(dir, spelled); err != nil {
			t.Fatal(err)
		}
	}

	writer, err := LockGitDirShared(ctx, spelled, time.Second)
	if err != nil {
		t.Fatalf("LockGitDirShared: %v", err)
	}
	other, err := LockRepoShared(ctx, dir, time.Second)
	if err != nil {
		t.Fatalf("a shared lock through the path must coexist with one through the directory: %v", err)
	}
	_ = other.Unlock()
	if _, err := LockRepoExclusive(ctx, dir, 50*time.Millisecond); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("maintenance while a write holds the lock through the directory: %v; want ErrRepoBusy", err)
	}
	if err := writer.Unlock(); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if err := writer.Unlock(); err != nil {
		t.Fatalf("a second unlock: %v; want nothing done", err)
	}

	maintenance, err := LockRepoExclusive(ctx, dir, time.Second)
	if err != nil {
		t.Fatalf("exclusive after release: %v", err)
	}
	if _, err := LockGitDirShared(ctx, spelled, 0); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("a write that does not wait, while maintenance holds the lock: %v; want ErrRepoBusy", err)
	}
	_ = maintenance.Unlock()

	if _, err := LockGitDirShared(ctx, filepath.Join(dir, "missing"), 0); err == nil || !strings.HasPrefix(err.Error(), "open repository lock: ") || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the lock of a directory that does not exist: %v; want the error of opening it", err)
	}
}
