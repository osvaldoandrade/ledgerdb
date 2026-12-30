package objstore

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestUpdateRefCASCreateOnlyAndCompare checks the two modes of UpdateRef:
// with a zero expected value it creates the ref, and fails with
// storage.ErrReferenceHasChanged once the ref exists; with an expected value
// it fails when the ref holds another one and moves it when it matches. The
// lock file is gone afterwards and the reflog has one line per update that
// succeeded, with its message. Every write moves main through it: a
// mismatch it missed would let two writers both win.
func TestUpdateRefCASCreateOnlyAndCompare(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName("refs/heads/main")

	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: gittest.HashOf(1)}, PlatformOps()); err != nil {
		t.Fatalf("create: %v", err)
	}
	// A second create-only update must fail: the ref exists now.
	err := UpdateRef(dir, RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: gittest.HashOf(2)}, PlatformOps())
	if !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Fatalf("expected ErrReferenceHasChanged on create-only, got %v", err)
	}
	// Wrong expected value fails; right one succeeds.
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(3), Next: gittest.HashOf(2)}, PlatformOps()); !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Fatalf("expected mismatch error, got %v", err)
	}
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(1), Next: gittest.HashOf(2), Message: "ledgerdb tx X"}, PlatformOps()); err != nil {
		t.Fatalf("cas: %v", err)
	}
	got, err := ReadRef(dir, name)
	if err != nil || got != gittest.HashOf(2) {
		t.Fatalf("ref = %s, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "refs", "heads", "main.lock")); !os.IsNotExist(err) {
		t.Fatalf("lock file left behind: %v", err)
	}
	reflog, err := os.ReadFile(filepath.Join(dir, "logs", "refs", "heads", "main"))
	if err != nil || strings.Count(string(reflog), "\n") != 2 || !strings.Contains(string(reflog), "ledgerdb tx X") {
		t.Fatalf("unexpected reflog: %q %v", reflog, err)
	}
}

// TestUpdateRefCASHonoursGitLockAndPackedRefs checks UpdateRef beside
// git: a ref only packed-refs knows (after `git pack-refs --prune`) is
// compared and moved; a ref lock another process holds fails the update with
// ErrRefLocked, which writers retry, instead of being broken; and a lock
// older than staleRefLockAge, left by a writer that crashed, is recovered.
// git maintenance packs refs and git takes the same locks, so LedgerDB must
// honour both.
func TestUpdateRefCASHonoursGitLockAndPackedRefs(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName("refs/heads/main")

	// Only packed-refs knows the ref (state after `git pack-refs --prune`).
	packed := "# pack-refs with: peeled fully-peeled sorted \n" + gittest.HashOf(1).String() + " refs/heads/main\n"
	if err := os.WriteFile(filepath.Join(dir, "packed-refs"), []byte(packed), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(1), Next: gittest.HashOf(2)}, PlatformOps()); err != nil {
		t.Fatalf("cas over packed ref: %v", err)
	}

	// A lock held by another (git) process makes the update retryable.
	lockPath := filepath.Join(dir, "refs", "heads", "main.lock")
	if err := os.WriteFile(lockPath, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(2), Next: gittest.HashOf(3)}, PlatformOps()); !errors.Is(err, ErrRefLocked) {
		t.Fatalf("expected errRefLocked, got %v", err)
	}
	// A stale lock (crashed writer) is recovered.
	old := time.Now().Add(-2 * staleRefLockAge)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatal(err)
	}
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(2), Next: gittest.HashOf(3)}, PlatformOps()); err != nil {
		t.Fatalf("stale lock not recovered: %v", err)
	}
}

// TestUpdateRefCASConcurrentWritersExactlyOneWins checks that of eight
// goroutines that move the ref from the same expected value at once,
// exactly one wins. Concurrent writes rest on it, here without the handle
// that puts the writers of one process in line.
func TestUpdateRefCASConcurrentWritersExactlyOneWins(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName("refs/heads/main")
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: gittest.HashOf(0)}, PlatformOps()); err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 1; i <= 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if UpdateRef(dir, RefUpdate{Name: name, Expected: gittest.HashOf(0), Next: gittest.HashOf(i)}, PlatformOps()) == nil {
				wins.Add(1)
			}
		}(i)
	}
	testutil.WaitGroup(t, "the racing ref updates", &wg)
	if wins.Load() != 1 {
		t.Fatalf("expected exactly one winner, got %d", wins.Load())
	}
}

// TestUpdateRefCASInteroperatesWithGitCLI checks that a ref UpdateRef
// writes is what git reads (rev-parse), and that ReadRef still finds it
// in packed-refs once git packed and pruned the loose ref. A ledger is a
// plain git repository: git's tools and LedgerDB must agree on every ref.
func TestUpdateRefCASInteroperatesWithGitCLI(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	dir := gittest.NewBareRepo(t)
	empty, err := exec.Command("git", "-C", dir, "hash-object", "-t", "tree", "-w", "--stdin").Output()
	if err != nil {
		t.Fatalf("hash tree: %v", err)
	}
	commitCmd := exec.Command("git", "-C", dir, "commit-tree", strings.TrimSpace(string(empty)), "-m", "c1")
	commitCmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
	commit, err := commitCmd.Output()
	if err != nil {
		t.Fatalf("commit-tree: %v", err)
	}
	c1 := plumbing.NewHash(strings.TrimSpace(string(commit)))
	name := plumbing.ReferenceName("refs/heads/main")
	if err := UpdateRef(dir, RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: c1}, PlatformOps()); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("git", "-C", dir, "rev-parse", "refs/heads/main").Output()
	if err != nil || strings.TrimSpace(string(out)) != c1.String() {
		t.Fatalf("git sees %q (%v), want %s", out, err, c1)
	}
	if out, err := exec.Command("git", "-C", dir, "pack-refs", "--all", "--prune").CombinedOutput(); err != nil {
		t.Fatalf("pack-refs: %v %s", err, out)
	}
	got, err := ReadRef(dir, name)
	if err != nil || got != c1 {
		t.Fatalf("after pack-refs got %s %v", got, err)
	}
}

// TestReadIntactRefReportsATornRefWithoutReadingPastIt pins the read a
// write builds on: a loose ref that holds only blanks, which is what a ref
// write without git's lockfile protocol leaves after a power loss, is
// reported as torn and nothing else is read, while ReadRef reads past it to
// packed-refs. A write that took the value of packed-refs for main would
// build on a commit the torn write was replacing, and orphan the history
// since.
func TestReadIntactRefReportsATornRefWithoutReadingPastIt(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName("refs/heads/main")
	refPath := filepath.Join(dir, "refs", "heads", "main")
	packed := gittest.HashOf(7).String() + " refs/heads/main\n"
	if err := os.WriteFile(filepath.Join(dir, "packed-refs"), []byte("# pack-refs with: peeled fully-peeled sorted\n"+packed), 0o644); err != nil {
		t.Fatal(err)
	}

	// No loose ref: packed-refs answers, for both.
	if hash, torn, err := ReadIntactRef(dir, name); err != nil || torn || hash != gittest.HashOf(7) {
		t.Fatalf("ReadIntactRef without a loose ref = %s, %v, %v; want the value of packed-refs", hash, torn, err)
	}
	for _, blank := range []string{"", "\n", " \t\n"} {
		if err := os.WriteFile(refPath, []byte(blank), 0o644); err != nil {
			t.Fatal(err)
		}
		if hash, torn, err := ReadIntactRef(dir, name); err != nil || !torn || !hash.IsZero() {
			t.Fatalf("ReadIntactRef of a loose ref holding %q = %s, %v, %v; want it reported as torn", blank, hash, torn, err)
		}
		if hash, err := ReadRef(dir, name); err != nil || hash != gittest.HashOf(7) {
			t.Fatalf("ReadRef of a loose ref holding %q = %s, %v; want the value of packed-refs", blank, hash, err)
		}
	}
	if err := os.WriteFile(refPath, []byte(gittest.HashOf(9).String()+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if hash, torn, err := ReadIntactRef(dir, name); err != nil || torn || hash != gittest.HashOf(9) {
		t.Fatalf("ReadIntactRef of a loose ref = %s, %v, %v; want its value", hash, torn, err)
	}
	if err := os.WriteFile(refPath, []byte("ref: refs/heads/other\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, torn, err := ReadIntactRef(dir, name); err == nil || torn || err.Error() != "ref refs/heads/main is symbolic" {
		t.Fatalf("ReadIntactRef of a symbolic ref = %v, %v; want the error ReadRef gives", torn, err)
	}
}

// TestUpdateRefMakesTheDirectoriesItFindsMissing checks what a ref update
// does for a ref whose directories do not exist, now that it no longer
// asks for them before every update: the directory of the ref and that of
// its log are made on the first move, and the move is logged.
func TestUpdateRefMakesTheDirectoriesItFindsMissing(t *testing.T) {
	t.Parallel()
	dir := gittest.NewBareRepo(t)
	name := plumbing.ReferenceName("refs/ledgerdb/deep/down/ref")
	for round, next := range []plumbing.Hash{gittest.HashOf(1), gittest.HashOf(2)} {
		expected := plumbing.ZeroHash
		if round > 0 {
			expected = gittest.HashOf(1)
		}
		if err := UpdateRef(dir, RefUpdate{Name: name, Expected: expected, Next: next, Message: "move"}, PlatformOps()); err != nil {
			t.Fatalf("move %d of a ref whose directories were missing: %v", round+1, err)
		}
	}
	if got, err := ReadRef(dir, name); err != nil || got != gittest.HashOf(2) {
		t.Fatalf("the ref holds %s (%v), want %s", got, err, gittest.HashOf(2))
	}
	log, err := os.ReadFile(filepath.Join(dir, "logs", "refs", "ledgerdb", "deep", "down", "ref"))
	if err != nil || strings.Count(string(log), "\n") != 2 {
		t.Fatalf("the log of the ref: %q, %v; want one line for each move", log, err)
	}

	// A directory that cannot be made is still reported as that.
	if err := os.WriteFile(filepath.Join(dir, "refs", "blocked"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	err = UpdateRef(dir, RefUpdate{Name: "refs/blocked/ref", Next: gittest.HashOf(1)}, PlatformOps())
	if err == nil || !strings.HasPrefix(err.Error(), "create ref directory: ") {
		t.Fatalf("update of a ref below a file: %v; want the error of making its directory", err)
	}
}
