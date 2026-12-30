package objstore

import (
	"context"
	"errors"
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
