package gitrepo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func TestRepoLockSharedAndExclusive(t *testing.T) {
	ctx := context.Background()
	dir := newBareRepo(t)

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
