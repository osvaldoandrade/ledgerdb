package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestWriteReleasesTheHandleWhileItWaitsToRetry makes a write lose its first
// attempt (another writer holds the lock of main) and reads the repository,
// through the same runtime, while the write waits to retry. The write used
// to keep the handle of the repository through its waits, so that one lost
// compare-and-swap stalled every read of the process on that repository for
// up to 375 ms; the read must be answered while the write waits. Then the
// other writer lets go of the lock, and the write, which waits for exactly
// that, goes through at its second attempt.
func TestWriteReleasesTheHandleWhileItWaitsToRetry(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	lock := filepath.Join(repo, "refs", "heads", "main.lock")
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	var attempts []int
	readAnswered := false
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
	rt.hooks.casRetry = func(attempt int) {
		attempts = append(attempts, attempt)
		if attempt > 0 {
			return
		}
		// The write lost attempt 0 and is about to wait. A read must not
		// have to wait for it.
		readAnswered = returnsWithin(5*time.Second, func() { _, _, _ = store.LoadStreamHead(context.Background(), stream) })
		// The other writer finishes: its lock goes.
		if err := os.Remove(lock); err != nil {
			t.Errorf("remove the lock of the other writer: %v", err)
		}
	}

	started := time.Now()
	written := charPut(t, store, "b", 2)
	if !readAnswered {
		t.Fatal("a read of the repository waited for a write that was waiting to retry")
	}
	if len(attempts) != 1 || attempts[0] != 0 {
		t.Fatalf("the write lost attempts %v, want only the first, made while main was locked", attempts)
	}
	if got := charHead(t, store, "b"); got != written {
		t.Fatalf("head of the document written = %q, want %q", got, written)
	}
	// It waited for the lock, which was gone before the wait began, and not
	// for a time drawn at random; the bound is far above either.
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the write took %v", elapsed)
	}
}

// TestAwaitRetryWaitsForTheRefLock pins the wait between two attempts of a
// write. Whatever the attempt lost to, the wait ends when the lock of main
// is gone, and when the write has no time left to wait at the latest: all
// its waits come out of one budget of 375 ms. After an attempt that found
// main moved, a random time below the bound of the attempt comes first; and
// the end of the context ends any wait.
//
// With waits drawn at random whatever the reason, a writer in a loop took
// the lock again within its own turnaround while the others slept, and they
// found it locked at every attempt: under a slow disk, where a lock is held
// for long, TestCompactionRunsAlongsideWriters lost a write after a hundred
// attempts ("ref is locked by another writer").
func TestAwaitRetryWaitsForTheRefLock(t *testing.T) {
	t.Parallel()
	if casWaitBudget != 375*time.Millisecond {
		t.Fatalf("a write may wait %v in all; the documentation says 375 ms", casWaitBudget)
	}
	gitDir := gittest.NewBareRepo(t)
	lock := filepath.Join(gitDir, "refs", "heads", "main.lock")
	hold := func() {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(lock), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(lock, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()

	// A lock that stays: the write waits until its budget is spent, whatever
	// the attempt, and then no more.
	hold()
	budget := 60 * time.Millisecond
	started := time.Now()
	if err := awaitRetry(ctx, gitDir, 0, true, &budget); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed < 60*time.Millisecond || budget > 0 {
		t.Fatalf("a wait for a lock that stayed returned after %v with %v left of 60 ms", elapsed, budget)
	}
	started = time.Now()
	for _, locked := range []bool{true, false} {
		if err := awaitRetry(ctx, gitDir, 3, locked, &budget); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(started); elapsed > 30*time.Second {
		t.Fatalf("two waits of a write that has no time left took %v", elapsed)
	}

	// A lock that goes: the wait ends with it, long before a budget of
	// minutes is spent, and takes only what it waited.
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = os.Remove(lock)
	}()
	budget = 10 * time.Minute
	if err := awaitRetry(ctx, gitDir, 0, true, &budget); err != nil {
		t.Fatal(err)
	}
	if spent := 10*time.Minute - budget; spent <= 0 || spent > time.Minute {
		t.Fatalf("a wait for a lock that went after 20 ms took %v out of the budget", spent)
	}

	// No lock: after an attempt that found main locked, nothing to wait
	// for; after one that found main moved, the random wait of the attempt,
	// below its bound, and no more.
	budget = 10 * time.Minute
	if err := awaitRetry(ctx, gitDir, 0, true, &budget); err != nil || 10*time.Minute-budget > time.Minute {
		t.Fatalf("a wait for a lock that is not there: %v, %v spent", err, 10*time.Minute-budget)
	}
	budget = 10 * time.Minute
	if err := awaitRetry(ctx, gitDir, 0, false, &budget); err != nil || 10*time.Minute-budget > time.Minute {
		t.Fatalf("the wait after main moved: %v, %v spent", err, 10*time.Minute-budget)
	}

	// The context ends both kinds of wait.
	hold()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	for _, locked := range []bool{true, false} {
		budget = 10 * time.Minute
		if err := awaitRetry(cancelled, gitDir, 14, locked, &budget); !errors.Is(err, context.Canceled) {
			t.Fatalf("awaitRetry(locked=%v) under a cancelled context: %v", locked, err)
		}
	}
}

// TestLedgerRefsDoNotWaitForTheHandle reads and moves a refs/ledgerdb/* ref
// while another operation of the runtime holds the handle of the
// repository, as a scan of every stream does for its whole length. The two
// used to take the handle only to learn where the git directory is, and
// waited for it. A path that holds no repository still answers as the
// handle does.
func TestLedgerRefsDoNotWaitForTheHandle(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	ctx := context.Background()
	const ref = "refs/ledgerdb/verified"
	next := gittest.HashOf(7).String()

	_, release, err := rt.acquireRepo(repo)
	if err != nil {
		t.Fatal(err)
	}
	var moved bool
	var read string
	var moveErr, readErr error
	answered := returnsWithin(10*time.Second, func() {
		moved, moveErr = store.UpdateLedgerRef(ctx, ref, "", next)
		read, readErr = store.ReadLedgerRef(ctx, ref)
	})
	release()
	if !answered {
		t.Fatal("a ledger ref waited for the handle of its repository")
	}
	if !moved || moveErr != nil || read != next || readErr != nil {
		t.Fatalf("while the handle is held: UpdateLedgerRef = %v, %v; ReadLedgerRef = %q, %v; want the ref moved to %s", moved, moveErr, read, readErr, next)
	}

	// The directory is the one the handle names: links resolved.
	resolved, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rt.gitDirForPath(repo); err != nil || got != resolved {
		t.Fatalf("gitDirForPath = %q, %v; want %q", got, err, resolved)
	}
	for path, want := range map[string]string{
		"":                                    "open git repo: empty path",
		t.TempDir():                           "open git repo: repository does not exist",
		filepath.Join(t.TempDir(), "missing"): "open git repo: repository does not exist",
	} {
		_, err := rt.NewStore(path, StoreOptions{}).ReadLedgerRef(ctx, ref)
		if err == nil || err.Error() != want {
			t.Fatalf("ReadLedgerRef on %q: %v; want %q", path, err, want)
		}
	}
	if _, err := rt.NewStore(t.TempDir(), StoreOptions{Durability: domain.DurabilityRelaxed}).UpdateLedgerRef(ctx, ref, "", next); err == nil ||
		err.Error() != "open git repo: repository does not exist" {
		t.Fatalf("UpdateLedgerRef outside a repository: %v", err)
	}
}
