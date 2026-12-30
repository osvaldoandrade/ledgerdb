package remote

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestFetchLockEndsWithItsContext checks the lock that puts the fetches of
// one repository in line: a fetch that waits behind another one returns the
// error of its context when that ends, instead of waiting for a transfer
// nobody can interrupt; the lock is per repository, and free again once its
// holder released it.
func TestFetchLockEndsWithItsContext(t *testing.T) {
	t.Parallel()
	var origin Origin
	ctx := context.Background()
	release, err := origin.lockFetch(ctx, "/repos/a")
	if err != nil {
		t.Fatal(err)
	}
	waiting, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := origin.lockFetch(waiting, "/repos/a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a fetch waiting behind another one: %v; want the error of its context", err)
	}
	if waited := time.Since(started); waited > 5*time.Second {
		t.Fatalf("the waiting fetch returned after %v", waited)
	}
	other, err := origin.lockFetch(ctx, "/repos/b")
	if err != nil {
		t.Fatalf("the lock of another repository: %v", err)
	}
	other()
	release()
	again, err := origin.lockFetch(ctx, "/repos/a")
	if err != nil {
		t.Fatalf("the lock once released: %v", err)
	}
	again()
}
