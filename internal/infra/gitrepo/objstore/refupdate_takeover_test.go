package objstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestStaleRefLockIsTakenOverByOneWriter leaves the lock of a crashed writer
// on main and lets eight writers compare-and-swap main at once, as the
// writers of a database do when they all retry after a crash: exactly one
// must win, and main must hold the winner's value.
//
// Taking a stale lock over used to be a stat, a remove and a create, which
// two writers could interleave: the second removed the lock the first had
// just created in its place, both passed their comparison, and the first
// then renamed the second's lock file over the ref. One of them reported
// success with a value main did not hold, and the other failed although its
// value was the one published. The interleaving needs the writers to meet
// within microseconds, so the scenario runs many times.
func TestStaleRefLockIsTakenOverByOneWriter(t *testing.T) {
	t.Parallel()
	const rounds, writers = 400, 8
	name := plumbing.ReferenceName(domain.MainRef)
	dir := gittest.NewBareRepo(t)
	lockPath := filepath.Join(dir, "refs", "heads", "main.lock")
	// The value writer i gives main in a round: no two are alike.
	next := func(round, i int) plumbing.Hash { return plumbing.NewHash(fmt.Sprintf("%039x%x", round+1, i+1)) }
	current := plumbing.ZeroHash
	for round := 0; round < rounds; round++ {
		if err := os.WriteFile(lockPath, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		crashed := time.Now().Add(-2 * staleRefLockAge)
		if err := os.Chtimes(lockPath, crashed, crashed); err != nil {
			t.Fatal(err)
		}

		start := make(chan struct{})
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = UpdateRef(dir, RefUpdate{Name: name, Expected: current, Next: next(round, i), NoSync: true}, PlatformOps())
			}()
		}
		close(start)
		testutil.WaitGroup(t, "the writers that found the stale lock", &wg)

		winner := -1
		for i, err := range errs {
			switch {
			case err == nil && winner >= 0:
				t.Fatalf("round %d: writers %d and %d both moved main", round, winner, i)
			case err == nil:
				winner = i
			case !errors.Is(err, ErrRefChanged):
				t.Fatalf("round %d: writer %d failed with an error it would not retry: %v", round, i, err)
			}
		}
		if winner < 0 {
			t.Fatalf("round %d: no writer moved main: %v", round, errs)
		}
		if got, err := ReadRef(dir, name); err != nil || got != next(round, winner) {
			t.Fatalf("round %d: main holds %s (%v), want %s, the value of the writer that won", round, got, err, next(round, winner))
		}
		if _, err := os.Stat(lockPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("round %d: a lock was left on main: %v", round, err)
		}
		current = next(round, winner)
	}
	// The lock that serializes takeovers is outside refs/, where git reads
	// every file as a ref; it stays, empty, like the repository lock.
	if info, err := os.Stat(filepath.Join(dir, refTakeoverLockFile)); err != nil || info.Size() != 0 {
		t.Fatalf("the takeover lock file: %v", err)
	}
}

// TestStaleRefLockTakeoverIsExclusive pins the two rules that make a
// takeover safe, each of which the race above depends on but meets only by
// chance:
//
//   - one taker at a time: while another writer holds the takeover lock, an
//     update that finds a stale ref lock does not remove it and reports the
//     ref as locked, to be retried;
//   - a taker removes the lock it found stale and no other: when that lock
//     was taken over and replaced by a live one since it looked, it removes
//     nothing.
func TestStaleRefLockTakeoverIsExclusive(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName(domain.MainRef)
	lockPath := filepath.Join(dir, "refs", "heads", "main.lock")
	if err := os.WriteFile(lockPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	crashed := time.Now().Add(-2 * staleRefLockAge)
	if err := os.Chtimes(lockPath, crashed, crashed); err != nil {
		t.Fatal(err)
	}
	stale, err := os.Stat(lockPath)
	if err != nil {
		t.Fatal(err)
	}

	// Another writer is taking a lock over.
	other, err := os.OpenFile(filepath.Join(dir, refTakeoverLockFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	if taken, err := tryLockFile(other, true); err != nil || !taken {
		t.Fatalf("take the takeover lock: %v, %v", taken, err)
	}
	if err := UpdateRef(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoSync: true}, PlatformOps()); !errors.Is(err, ErrRefLocked) {
		t.Fatalf("update while another writer takes the stale lock over: %v; want errRefLocked", err)
	}
	if now, err := os.Stat(lockPath); err != nil || !os.SameFile(stale, now) {
		t.Fatalf("the stale lock was removed while another writer held the takeover lock (%v)", err)
	}
	if err := unlockFile(other); err != nil {
		t.Fatal(err)
	}

	// The takeover is free again: one writer takes the stale lock over and
	// moves the ref, and the next one holds a lock of its own.
	if err := UpdateRef(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoSync: true}, PlatformOps()); err != nil {
		t.Fatalf("update over a stale lock: %v", err)
	}
	live, err := BeginRefUpdate(dir, RefUpdate{Name: name, Expected: gittest.HashOf(1), Next: gittest.HashOf(2), NoSync: true}, PlatformOps(), nil)
	if err != nil {
		t.Fatal(err)
	}
	// A writer that had found the first lock stale gets to its takeover
	// only now: the lock at the path is no longer the one it found.
	if takeOverRefLock(dir, lockPath, stale) {
		t.Fatal("a taker may create its lock although the lock it found stale was replaced by a live one")
	}
	if got, err := os.ReadFile(lockPath); err != nil || string(got) != gittest.HashOf(2).String()+"\n" {
		t.Fatalf("the live lock after the late takeover: %q, %v; want it untouched", got, err)
	}
	if err := live.Commit(); err != nil {
		t.Fatalf("commit of the writer whose lock was live: %v", err)
	}
}

// TestRefUpdateLeavesALockThatIsNoLongerItsOwn replays what follows a
// takeover of a writer that was slow, not dead: its lock went stale while
// it still ran, another writer took it over and moved the ref, and a third
// one now holds a lock of its own at the same path. The slow writer must
// then neither rename that file over the ref (publishing a value it never
// compared) nor remove it (letting a fourth writer in while the third still
// believes it holds the ref): its commit fails as a lost compare-and-swap,
// which its caller retries on the ref as it is now, and its abort leaves
// the file alone.
func TestRefUpdateLeavesALockThatIsNoLongerItsOwn(t *testing.T) {
	t.Parallel()
	name := plumbing.ReferenceName(domain.MainRef)
	for _, end := range []string{"commit", "abort"} {
		t.Run(end, func(t *testing.T) {
			t.Parallel()
			dir := gittest.NewBareRepo(t)
			lockPath := filepath.Join(dir, "refs", "heads", "main.lock")
			slow, err := BeginRefUpdate(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoSync: true}, PlatformOps(), nil)
			if err != nil {
				t.Fatal(err)
			}
			// The writer stalls for a minute: its lock looks abandoned.
			stalled := time.Now().Add(-time.Minute)
			if err := os.Chtimes(lockPath, stalled, stalled); err != nil {
				t.Fatal(err)
			}
			slow.begun = stalled.UnixNano()

			if err := UpdateRef(dir, RefUpdate{Name: name, Next: gittest.HashOf(2), NoSync: true}, PlatformOps()); err != nil {
				t.Fatalf("the writer that takes the stale lock over: %v", err)
			}
			live, err := BeginRefUpdate(dir, RefUpdate{Name: name, Expected: gittest.HashOf(2), Next: gittest.HashOf(3), NoSync: true}, PlatformOps(), nil)
			if err != nil {
				t.Fatalf("the writer that holds the ref now: %v", err)
			}

			if end == "commit" {
				err := slow.Commit()
				if !errors.Is(err, errRefLockLost) || !errors.Is(err, ErrRefChanged) {
					t.Fatalf("commit of the writer that lost its lock: %v; want errRefLockLost, which a writer retries", err)
				}
			}
			slow.Abort()
			if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(2) {
				t.Fatalf("main holds %s (%v) after the slow writer ended, want %s", got, err, gittest.HashOf(2))
			}
			if got, err := os.ReadFile(lockPath); err != nil || string(got) != gittest.HashOf(3).String()+"\n" {
				t.Fatalf("the lock of the writer that holds the ref: %q, %v; want it untouched", got, err)
			}
			if err := live.Commit(); err != nil {
				t.Fatalf("commit of the writer that holds the ref: %v", err)
			}
			if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(3) {
				t.Fatalf("main holds %s (%v), want %s", got, err, gittest.HashOf(3))
			}
		})
	}
}

// TestRefUpdateKnowsAClosedLockByItsContent checks the identity an update
// falls back on where it cannot hold its lock file open (Windows, see
// keepsRefLockOpen): the file at the lock's path is the update's own while
// it holds exactly the value the update wrote, and no longer once another
// writer's value, a lock not written yet, or nothing sits there.
func TestRefUpdateKnowsAClosedLockByItsContent(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName(domain.MainRef)
	lockPath := filepath.Join(dir, "refs", "heads", "main.lock")
	txn, err := BeginRefUpdate(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoSync: true}, PlatformOps(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Abort()
	if !txn.ownsLock(nil) {
		t.Fatal("the lock as the update wrote it does not pass for its own")
	}
	for what, content := range map[string]string{
		"another writer's value": gittest.HashOf(2).String() + "\n",
		"a lock not written yet": "",
	} {
		if err := os.WriteFile(lockPath, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if txn.ownsLock(nil) {
			t.Fatalf("a file that holds %s passes for the update's lock", what)
		}
	}
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	if txn.ownsLock(nil) {
		t.Fatal("a path that names nothing passes for the update's lock")
	}
}

// TestRefUpdateWithAnOldLockOfItsOwnStillCommits checks the other side of
// the identity check: an update that took long, but whose lock nobody
// touched, still moves the ref. The check compares files; it does not time
// the update out.
func TestRefUpdateWithAnOldLockOfItsOwnStillCommits(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName(domain.MainRef)
	txn, err := BeginRefUpdate(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoSync: true}, PlatformOps(), nil)
	if err != nil {
		t.Fatal(err)
	}
	txn.begun = time.Now().Add(-time.Hour).UnixNano()
	if err := txn.Commit(); err != nil {
		t.Fatalf("commit of a slow update whose lock is its own: %v", err)
	}
	if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(1) {
		t.Fatalf("main holds %s (%v), want %s", got, err, gittest.HashOf(1))
	}
}

// TestRefUpdateAsksForItsLockRightBeforeTheRename stalls a writer inside
// Commit, in the barrier that orders its lock before the rename, for longer
// than a lock may be held: meanwhile its lock is taken over as stale, the
// ref moves, and a third writer holds a lock of its own at the same path.
// When the barrier returns, the stalled writer must find that the lock at
// the path is no longer its own, and neither rename it over the ref nor
// remove it.
//
// The check used to be made when Commit began, and only for an update that
// was already old then: a writer that aged inside Commit (a flush that
// hangs, a process that was stopped) renamed the third writer's lock over
// the ref, published a value nobody had compared, and reported success.
// The stall is a barrier that does not return, the flush primitive every
// synced update calls between its check and its rename; the minute it
// lasts is the file's time set back, and the update's own start with it,
// which is what the update goes by where it cannot hold its lock open
// (keepsRefLockOpen).
func TestRefUpdateAsksForItsLockRightBeforeTheRename(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName(domain.MainRef)
	lockPath := filepath.Join(dir, "refs", "heads", "main.lock")

	var slow, live *RefTxn
	stalling := syncOps(&gittest.SyncCounter{})
	stalling.Barrier = func(string) error {
		stalled := time.Now().Add(-time.Minute)
		if err := os.Chtimes(lockPath, stalled, stalled); err != nil {
			t.Error(err)
		}
		slow.begun = stalled.UnixNano()
		if err := UpdateRef(dir, RefUpdate{Name: name, Next: gittest.HashOf(2), NoSync: true}, PlatformOps()); err != nil {
			t.Errorf("the writer that takes the stale lock over: %v", err)
		}
		var err error
		if live, err = BeginRefUpdate(dir, RefUpdate{Name: name, Expected: gittest.HashOf(2), Next: gittest.HashOf(3), NoSync: true}, PlatformOps(), nil); err != nil {
			t.Errorf("the writer that holds the ref now: %v", err)
		}
		return nil
	}
	slow, err := BeginRefUpdate(dir, RefUpdate{Name: name, Next: gittest.HashOf(1), NoFullFlush: true}, stalling, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Abort()

	err = slow.Commit()
	if live == nil {
		t.Fatalf("the barrier of the commit did not run: %v", err)
	}
	if !errors.Is(err, errRefLockLost) || !errors.Is(err, ErrRefChanged) {
		t.Fatalf("commit of the writer whose lock was taken over while it stalled: %v; want errRefLockLost, which a writer retries", err)
	}
	slow.Abort()
	if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(2) {
		t.Fatalf("main holds %s (%v) after the stalled writer ended, want %s, the value of the writer that took its lock over", got, err, gittest.HashOf(2))
	}
	if got, err := os.ReadFile(lockPath); err != nil || string(got) != gittest.HashOf(3).String()+"\n" {
		t.Fatalf("the lock of the writer that holds the ref: %q, %v; want it untouched", got, err)
	}
	if err := live.Commit(); err != nil {
		t.Fatalf("commit of the writer that holds the ref: %v", err)
	}
	if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(3) {
		t.Fatalf("main holds %s (%v), want %s", got, err, gittest.HashOf(3))
	}
}
