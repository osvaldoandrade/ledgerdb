package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage/memory"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// Regression tests of what the second review found in sync and fetch: flush
// errors of a directory that were dropped, what a sync that is refused left
// in the repository, the commit a write of the amend mode is read against,
// and the lookups of a replay. Like those of sync_fixes_test.go, each runs
// whole syncs against a bare remote and fails on the code before its fix.

// TestSyncStopsBeforeMainWhenADirectoryOfAReplayedObjectCannotBeFlushed
// checks that a replay under a durability that flushes fails, before local
// main moves, when the directory of an object it wrote cannot be written
// out: the entry that names the object is as much a part of it as its
// bytes. The error was dropped, and main moved onto objects whose names
// might not be on disk. Under relaxed durability nothing is flushed, and
// the same sync goes through.
func TestSyncStopsBeforeMainWhenADirectoryOfAReplayedObjectCannotBeFlushed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a sync flushes no object file on Windows")
	}
	ctx := context.Background()
	broken := errors.New("device gone")
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered} {
		t.Run(string(durability), func(t *testing.T) {
			rt := syncTestRequireGit(t)
			remote, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
			syncTestPut(t, b, "users", "from-b", `{"v":1}`)
			if err := b.Push(ctx); err != nil {
				t.Fatalf("push of the other clone: %v", err)
			}
			syncTestPut(t, a, "users", "from-a", `{"v":2}`)
			local, remoteTip := syncTestMain(t, a.repoPath), syncTestMain(t, remote)

			failing := newTestRuntime(t)
			writeout := failing.durability.Dir
			failing.durability.Dir = func(dir string) error {
				if strings.Contains(filepath.ToSlash(dir), "/objects") {
					return broken
				}
				return writeout(dir)
			}
			result, err := failing.NewStore(a.repoPath, StoreOptions{Durability: durability}).Sync(ctx, domain.SyncOptions{})
			if !errors.Is(err, broken) || err.Error() != "sync object directory: device gone" || result.Pushed {
				t.Fatalf("Sync whose object directories cannot be written out = %+v, %v; want \"sync object directory: device gone\"", result, err)
			}
			if got := syncTestMain(t, a.repoPath); got != local {
				t.Fatalf("local main moved to %s although the directories of its objects were not flushed", got)
			}
			if got := syncTestMain(t, remote); got != remoteTip {
				t.Fatalf("origin moved to %s", got)
			}
			if result, err := failing.NewStore(a.repoPath, StoreOptions{Durability: domain.DurabilityRelaxed}).Sync(ctx, domain.SyncOptions{}); err != nil || !result.Pushed {
				t.Fatalf("the same sync under relaxed durability = %+v, %v", result, err)
			}
		})
	}
}

// TestFetchStopsBeforeMainWhenTheDirectoryOfItsPacksCannotBeFlushed checks
// that a fetch fails, before local main is fast-forwarded into what it
// brought, when the directory of the packs it wrote cannot be flushed, at
// every durability (a fetched pack is flushed at each): the error was
// dropped, and main moved into a pack whose name might not be on disk.
func TestFetchStopsBeforeMainWhenTheDirectoryOfItsPacksCannotBeFlushed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a fetch flushes no pack on Windows")
	}
	ctx := context.Background()
	broken := errors.New("device gone")
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered, domain.DurabilityRelaxed} {
		t.Run(string(durability), func(t *testing.T) {
			rt := syncTestRequireGit(t)
			_, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
			syncTestPut(t, b, "users", "from-b", `{"v":1}`)
			if err := b.Push(ctx); err != nil {
				t.Fatalf("push of the other clone: %v", err)
			}
			local := syncTestMain(t, a.repoPath)

			failing := newTestRuntime(t)
			flushed := 0
			failing.durability.FullDir = func(dir string) error {
				if strings.HasSuffix(filepath.ToSlash(dir), "/objects/pack") {
					flushed++
					return broken
				}
				return nil
			}
			err := failing.NewStore(a.repoPath, StoreOptions{Durability: durability}).Fetch(ctx)
			if !errors.Is(err, broken) || err.Error() != "sync pack directory: device gone" || flushed != 1 {
				t.Fatalf("Fetch whose pack directory cannot be flushed: %v after %d flush(es) of it; want \"sync pack directory: device gone\" after one", err, flushed)
			}
			if got := syncTestMain(t, a.repoPath); got != local {
				t.Fatalf("local main moved to %s although the pack directory was not flushed", got)
			}
		})
	}
}

// TestFetchThroughGitFlushesThePacksGitKept pins the flushes of a fetch the
// git program makes when go-git could not (here: an origin only git's own
// configuration can find), as they are: what git stored as a pack is
// flushed to the device, with its directory, like a pack go-git wrote; what
// git unpacked into loose objects (its default for a transfer of fewer than
// a hundred objects) is flushed by nobody, at any durability. Whether the
// fallback should ask git for a pack (fetch.unpackLimit=1) costs a fetch
// time and is not decided here; until it is, this is what main is
// fast-forwarded into, and what the comment of remote.Origin.FetchMain
// says.
func TestFetchThroughGitFlushesThePacksGitKept(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a fetch flushes no pack on Windows")
	}
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		git       []string // settings of the git that fetches
		wantLoose bool
	}{
		// git's default, spelled out: the machine's configuration may say
		// otherwise.
		{"fetch.unpackLimit=100: a small fetch is unpacked", []string{"GIT_CONFIG_KEY_1=fetch.unpackLimit", "GIT_CONFIG_VALUE_1=100"}, true},
		{"fetch.unpackLimit=1: the pack is kept", []string{"GIT_CONFIG_KEY_1=fetch.unpackLimit", "GIT_CONFIG_VALUE_1=1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := syncTestRequireGit(t)
			origin, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
			syncTestPut(t, b, "users", "from-b", `{"v":1}`)
			if err := b.Push(ctx); err != nil {
				t.Fatalf("push of the other clone: %v", err)
			}
			tip := syncTestMain(t, b.repoPath)
			// An origin go-git cannot find, and git finds through its own
			// configuration (url.<real>.insteadOf), which go-git does not read
			// from the environment.
			fake := "file://" + filepath.ToSlash(filepath.Join(t.TempDir(), "missing.git"))
			if err := a.SetRemote(ctx, "origin", fake); err != nil {
				t.Fatal(err)
			}
			if err := a.Fetch(ctx); err == nil || !strings.Contains(err.Error(), "git fetch fallback: git fetch:") {
				t.Fatalf("Fetch from an origin neither go-git nor git finds: %v; want both failures", err)
			}
			env := append([]string{
				"GIT_CONFIG_COUNT=" + fmt.Sprint(1+len(tc.git)/2),
				"GIT_CONFIG_KEY_0=url.file://" + filepath.ToSlash(origin) + ".insteadOf", "GIT_CONFIG_VALUE_0=" + fake,
			}, tc.git...)
			watched := newTestRuntime(t, env...)
			log := &flushLog{}
			log.install(watched)
			if err := watched.NewStore(a.repoPath, StoreOptions{}).Fetch(ctx); err != nil {
				t.Fatalf("Fetch through git: %v", err)
			}
			if got := syncTestMain(t, a.repoPath); got != tip {
				t.Fatalf("main = %s after the fetch, want origin's %s", got, tip)
			}
			counts := syncTestFlushCounts(log.take(a.repoPath))
			loose := charLooseObjects(t, a.repoPath)
			if tc.wantLoose {
				if len(loose) == 0 {
					t.Fatalf("git kept the transfer as a pack; this case needs a git that unpacks a small fetch (%v)", counts)
				}
				for key, n := range counts {
					if strings.HasSuffix(key, " object") || strings.HasSuffix(key, " pack") {
						t.Errorf("%s = %d: a fetch git unpacked is not flushed, as things are (%v)", key, n, counts)
					}
				}
				return
			}
			if len(loose) != 0 || counts["device pack"] < 2 || counts["fullDir pack"] != 1 {
				t.Fatalf("a fetch git kept as a pack: %d loose object(s), %d file(s) flushed to the device, %d flush(es) of the directory; want the pack, its index and one flush of the directory (%v)",
					len(loose), counts["device pack"], counts["fullDir pack"], counts)
			}
		})
	}
}

// TestARefusedSyncLeavesNothingBehind checks what a sync that stops on a
// conflict, under the fail policy, leaves in the repository: the ref that
// keeps local main, and nothing else. It replayed the local commits that
// did not conflict first, so every attempt wrote that chain again, as loose
// objects under new hashes that no ref named; and each attempt made after
// another local write added a conflicts ref. Now what a replay builds is
// written when main moves, and the ref of the first attempt is moved up to
// the local main of the later ones, which is built on what it held.
func TestARefusedSyncLeavesNothingBehind(t *testing.T) {
	rt := syncTestRequireGit(t)
	started := time.Now()
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync of the other clone: %v", err)
	}
	remoteTip := syncTestMain(t, remote)
	// One local commit a replay takes, then the one that conflicts.
	syncTestPut(t, a, "users", "only-local", `{"v":1}`)
	syncTestPut(t, a, "users", "seed", `{"v":"local"}`)

	refused := func(local plumbing.Hash, replayed int) *domain.SyncConflictError {
		t.Helper()
		result, err := a.Sync(ctx, domain.SyncOptions{})
		conflict := syncTestRequireConflict(t, err)
		if got := syncTestConflictLabels(conflict.Conflicts); !slices.Equal(got, []string{"users/seed"}) || result.Replayed != replayed {
			t.Fatalf("Sync = %+v with conflicts %v; want %d commit(s) replayed and users/seed in conflict", result, got, replayed)
		}
		if loose := charLooseObjects(t, a.repoPath); len(loose) != 0 {
			t.Fatalf("the refused sync left %d loose object(s): %v", len(loose), loose)
		}
		gittest.EqualStrings(t, "refs after the refused sync", charRefs(t, a.repoPath), []string{
			"HEAD -> refs/heads/main",
			"refs/heads/main " + local.String(),
			conflict.Ref + " " + local.String(),
			"refs/remotes/origin/main " + remoteTip.String(),
		})
		return conflict
	}
	first := syncTestMain(t, a.repoPath)
	conflict := refused(first, 1)
	listing := charListing(t, a.repoPath)
	if again := refused(first, 1); again.Ref != conflict.Ref {
		t.Fatalf("the same sync again names %s, want the ref of the first, %s", again.Ref, conflict.Ref)
	}
	gittest.EqualStrings(t, "repository directory after the sync was refused again", charListing(t, a.repoPath), listing)

	// Another local write, as a program that publishes its writes makes one
	// after the other while the conflict stands: the ref of the first
	// attempt follows local main, which is built on the commit it held.
	syncTestPut(t, a, "users", "later", `{"v":2}`)
	second := syncTestMain(t, a.repoPath)
	if again := refused(second, 2); again.Ref != conflict.Ref || again.LocalHead != second.String() {
		t.Fatalf("the sync after another local write names %s for %s, want the ref of the first, %s, for %s", again.Ref, again.LocalHead, conflict.Ref, second)
	}
	wantMoves := []charRefMove{
		{from: charZeroHash, to: first.String(), message: "ledgerdb sync: preserve local main before conflict resolution"},
		{from: first.String(), to: second.String(), message: "ledgerdb sync: preserve local main before conflict resolution"},
	}
	if moves := charReflog(t, a.repoPath, conflict.Ref, started); !slices.Equal(moves, wantMoves) {
		t.Fatalf("reflog of the conflicts ref = %+v, want %+v", moves, wantMoves)
	}

	// The resolution writes what the refused syncs held back, and main moves.
	result, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs})
	if err != nil || result.Replayed != 2 || !result.Pushed || result.ConflictsRef != conflict.Ref {
		t.Fatalf("Sync keeping ours = %+v, %v; want two commits replayed and pushed, the local tip under %s", result, err, conflict.Ref)
	}
	if loose := charLooseObjects(t, a.repoPath); len(loose) == 0 {
		t.Fatal("the sync that moved main wrote no object")
	}
	if got := syncTestRef(t, a.repoPath, conflict.Ref); got != second {
		t.Fatalf("the conflicts ref is at %s after the resolution, want the local tip %s", got, second)
	}
	for id, want := range map[string]string{"seed": `{"v":"local"}`, "only-local": `{"v":1}`, "later": `{"v":2}`} {
		if got := string(syncTestSnapshot(t, a, "users", id)); got != want {
			t.Fatalf("users/%s = %s after the resolution, want %s", id, got, want)
		}
	}
	syncTestVerifyChains(t, remote)
}

// TestSyncAmendBaseIsWhatMainWasBuiltOn is the probe of a stale "ours" in
// the amend mode. A write of that mode is a commit without parent, read
// against the last commit of origin local main was built on; when the
// reflog of main no longer told which (maintenance cuts it after 90 days),
// the sync took the tracking ref as it was before its fetch. A fetch that
// could not fast-forward, or a sync that was refused, had moved that ref
// past what main was built on by then, so every document origin changed in
// between read as a local change, a conflict, and "ours" wrote the stale
// local copy over origin's version and pushed it.
//
// A fetch or a sync that leaves such a main where it is now keeps the
// commit the reflog tells it (ledgerdb-built-on, in the git directory), and
// that record answers when the reflog no longer does; the next move of
// main by a fetch or a sync removes it.
func TestSyncAmendBaseIsWhatMainWasBuiltOn(t *testing.T) {
	ctx := context.Background()
	amend := domain.SyncOptions{HistoryMode: domain.HistoryModeAmend}
	ours := domain.SyncOptions{OnConflict: domain.ConflictOurs, HistoryMode: domain.HistoryModeAmend}
	for _, tc := range []struct {
		name    string
		advance func(t *testing.T, a, b *Store) // what moves the tracking ref of a past its main
		want    []string                        // the conflicts the sync that follows resolves
	}{
		{"after a fetch that could not fast-forward", func(t *testing.T, a, _ *Store) {
			if err := a.Fetch(ctx); err != nil {
				t.Fatalf("Fetch: %v", err)
			}
		}, nil},
		{"after a sync that was refused", func(t *testing.T, a, b *Store) {
			// A conflict of the clone's own, which the first sync stops on.
			syncTestPut(t, b, "users", "other", `{"v":"remote"}`)
			if _, err := b.Sync(ctx, ours); err != nil {
				t.Fatalf("sync of the other clone: %v", err)
			}
			syncTestPut(t, a, "users", "other", `{"v":"local"}`)
			_, err := a.Sync(ctx, amend)
			if got := syncTestConflictLabels(syncTestRequireConflict(t, err).Conflicts); !slices.Equal(got, []string{"users/other"}) {
				t.Fatalf("the first sync stops on %v, want users/other alone", got)
			}
		}, []string{"users/other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := syncTestRequireGit(t)
			remote, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAmend)
			syncTestPut(t, b, "users", "other", `{"v":0}`)
			if _, err := b.Sync(ctx, amend); err != nil {
				t.Fatalf("sync of the other clone: %v", err)
			}
			if err := a.Fetch(ctx); err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			builtOn := syncTestMain(t, a.repoPath)
			// The clone writes a document of its own, on origin as it has it;
			// origin then changes another one.
			onlyLocal := syncTestPut(t, a, "users", "only-local", `{"v":1}`)
			syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
			if _, err := b.Sync(ctx, ours); err != nil {
				t.Fatalf("sync of the other clone: %v", err)
			}
			tc.advance(t, a, b)
			if got := recordedBuiltOn(a.repoPath); got != builtOn {
				t.Fatalf("%s holds %s, want the commit main was built on, %s", builtOnFile, got, builtOn)
			}
			if tracked := syncTestRef(t, a.repoPath, domain.RemoteMainRef); tracked == builtOn {
				t.Fatal("the tracking ref did not move past what main was built on: the case is not the one under test")
			}
			// The reflog no longer tells, as after maintenance cut it.
			if err := os.Remove(filepath.Join(a.repoPath, "logs", "refs", "heads", "main")); err != nil {
				t.Fatal(err)
			}

			result, err := a.Sync(ctx, ours)
			if err != nil || !result.Pushed || !slices.Equal(syncTestConflictLabels(result.Conflicts), tc.want) {
				t.Fatalf("Sync = %+v, %v; want it pushed with the conflicts %v", result, err, tc.want)
			}
			if got := string(syncTestSnapshot(t, a, "users", "seed")); got != `{"v":"remote"}` {
				t.Fatalf("users/seed = %s after the sync: the version only origin changed was overwritten", got)
			}
			if got := charHead(t, a, "only-local"); got != onlyLocal {
				t.Fatalf("head of the local document = %q, want %q", got, onlyLocal)
			}
			if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
				t.Fatal("origin did not receive the sync")
			}
			// Main has parents that tell now: the record went with the move.
			if _, err := os.Stat(filepath.Join(a.repoPath, builtOnFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s is still there after the sync moved main (%v)", builtOnFile, err)
			}
		})
	}
}

// TestBuiltOnIsKeptOnlyWhileAMainWithoutParentStays checks who gets the
// record of what main was built on, and for how long: no repository whose
// syncs go through, in either history mode (its files are as they were,
// and a sync of the amend mode pays nothing for the record but one failed
// open); a move of main that is lost keeps a record that was there, and
// the move that wins removes it.
func TestBuiltOnIsKeptOnlyWhileAMainWithoutParentStays(t *testing.T) {
	ctx := context.Background()
	rt := syncTestRequireGit(t)
	record := func(store *Store) string { return filepath.Join(store.repoPath, builtOnFile) }
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		opts := domain.SyncOptions{HistoryMode: mode}
		_, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, mode)
		// A replay on each side, then a fast-forward.
		syncTestPut(t, b, "users", "b1", `{"v":1}`)
		if _, err := b.Sync(ctx, opts); err != nil {
			t.Fatalf("%s: sync of the other clone: %v", mode, err)
		}
		syncTestPut(t, a, "users", "a1", `{"v":1}`)
		if result, err := a.Sync(ctx, opts); err != nil || result.Replayed != 1 {
			t.Fatalf("%s: Sync = %+v, %v; want one commit replayed", mode, result, err)
		}
		syncTestPut(t, b, "users", "b2", `{"v":1}`)
		if _, err := b.Sync(ctx, opts); err != nil {
			t.Fatalf("%s: second sync of the other clone: %v", mode, err)
		}
		if err := a.Fetch(ctx); err != nil || syncTestMain(t, a.repoPath) != syncTestMain(t, b.repoPath) {
			t.Fatalf("%s: Fetch: %v, main at %s, want a fast-forward to %s", mode, err, syncTestMain(t, a.repoPath), syncTestMain(t, b.repoPath))
		}
		for _, store := range []*Store{a, b} {
			if _, err := os.Stat(record(store)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s: a repository whose syncs went through has %s (%v)", mode, builtOnFile, err)
			}
		}

		// A record, and a move of main that loses its compare-and-swap, then
		// the one that wins.
		main := syncTestMain(t, a.repoPath)
		kept := plumbing.NewHash("00000000000000000000000000000000000000aa")
		keepBuiltOn(a.repoPath, kept)
		lost := rt.moveMain(a.repoPath, objstore.RefUpdate{Expected: kept, Next: main, NoSync: true})
		if !errors.Is(lost, domain.ErrRefChanged) || recordedBuiltOn(a.repoPath) != kept {
			t.Fatalf("%s: a move of main that is lost: %v, record %s; want the record kept", mode, lost, recordedBuiltOn(a.repoPath))
		}
		if err := rt.moveMain(a.repoPath, objstore.RefUpdate{Expected: main, Next: main, NoSync: true}); err != nil {
			t.Fatalf("%s: a move of main: %v", mode, err)
		}
		if _, err := os.Stat(record(a)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: the record outlived a move of main (%v)", mode, err)
		}
	}
	// A record that does not hold a commit reads as none.
	dir := t.TempDir()
	for _, content := range []string{"", "0000", strings.Repeat("z", 40) + "\n"} {
		if err := os.WriteFile(filepath.Join(dir, builtOnFile), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := recordedBuiltOn(dir); !got.IsZero() {
			t.Fatalf("a record that holds %q reads as %s", content, got)
		}
	}
}

// TestRecorderHoldsWhatItStoresUntilFlushed checks the object storer of an
// integration: what is stored through it reads back through it and is not
// in the repository before flush, which writes it in the order stored; the
// hashes are recorded as they come, for the flush before main moves; and
// what is held passes no more than maxHeldBytes before all of it is
// written.
func TestRecorderHoldsWhatItStoresUntilFlushed(t *testing.T) {
	t.Parallel()
	repo := memory.NewStorage()
	wrote := recorder{EncodedObjectStorer: repo}
	blob, err := objstore.WriteBlob(&wrote, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	tree, err := objstore.WriteTree(&wrote, &object.Tree{Entries: []object.TreeEntry{{Name: "f", Mode: filemode.Regular, Hash: blob}}})
	if err != nil {
		t.Fatal(err)
	}
	// The same object again is recorded again, as it was when each store
	// was a write, and held once.
	if again, err := objstore.WriteBlob(&wrote, []byte("hello")); err != nil || again != blob {
		t.Fatalf("the same blob again: %s, %v", again, err)
	}
	if !slices.Equal(wrote.written, []plumbing.Hash{blob, tree, blob}) || len(wrote.held) != 2 {
		t.Fatalf("recorded %v and holds %d object(s); want %v and two", wrote.written, len(wrote.held), []plumbing.Hash{blob, tree, blob})
	}
	for _, hash := range []plumbing.Hash{blob, tree} {
		if _, err := repo.EncodedObject(plumbing.AnyObject, hash); !errors.Is(err, plumbing.ErrObjectNotFound) {
			t.Fatalf("%s is in the repository before the flush (%v)", hash, err)
		}
	}
	// It reads through the recorder, by its type or by any.
	trees := newTreeReader(&wrote)
	if data, ok, err := trees.file(tree, "f"); err != nil || !ok || string(data) != "hello" {
		t.Fatalf("a file of a tree that is held: %q, found %v, %v", data, ok, err)
	}
	if _, err := wrote.EncodedObject(plumbing.CommitObject, blob); !errors.Is(err, plumbing.ErrObjectNotFound) {
		t.Fatalf("a blob that is held, asked for as a commit: %v; want the repository's answer", err)
	}
	if err := wrote.flush(); err != nil || len(wrote.held) != 0 || wrote.size != 0 {
		t.Fatalf("flush: %v, %d object(s) still held", err, len(wrote.held))
	}
	if got := treeListing(t, repo, tree); !slices.Equal(got, []string{"f hello"}) {
		t.Fatalf("the tree in the repository after the flush = %q", got)
	}

	// Past the bound everything held is written.
	big := make([]byte, maxHeldBytes/2+1)
	first, err := objstore.WriteBlob(&wrote, big)
	if err != nil || len(wrote.held) != 1 {
		t.Fatalf("half the bound: %v, %d object(s) held; want it held", err, len(wrote.held))
	}
	big[0] = 1
	second, err := objstore.WriteBlob(&wrote, big)
	if err != nil || len(wrote.held) != 0 {
		t.Fatalf("past the bound: %v, %d object(s) held; want everything written", err, len(wrote.held))
	}
	for _, hash := range []plumbing.Hash{first, second} {
		if _, err := repo.EncodedObject(plumbing.BlobObject, hash); err != nil {
			t.Fatalf("%s is not in the repository after the bound was passed: %v", hash, err)
		}
	}

	// A write that fails says which kind of object it was.
	failing := recorder{EncodedObjectStorer: refusingStorer{repo}}
	if _, err := objstore.WriteBlob(&failing, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := failing.flush(); err == nil || err.Error() != "write object: disk full" {
		t.Fatalf("flush of a blob that cannot be written: %v; want \"write object: disk full\"", err)
	}
	failing = recorder{EncodedObjectStorer: refusingStorer{repo}}
	commit := failing.NewEncodedObject()
	if err := (&object.Commit{Message: "m", TreeHash: tree}).Encode(commit); err != nil {
		t.Fatal(err)
	}
	if _, err := failing.SetEncodedObject(commit); err != nil {
		t.Fatal(err)
	}
	if err := failing.flush(); err == nil || err.Error() != "write commit: disk full" {
		t.Fatalf("flush of a commit that cannot be written: %v; want \"write commit: disk full\"", err)
	}
}

// refusingStorer is a storer that stores nothing: every write fails with
// "disk full".
type refusingStorer struct{ *memory.Storage }

// SetEncodedObject fails.
func (refusingStorer) SetEncodedObject(plumbing.EncodedObject) (plumbing.Hash, error) {
	return plumbing.ZeroHash, errors.New("disk full")
}

// TestTreeReaderFindsThroughAnIndex checks the lookup by name of the reader
// of an integration once a directory has its index: a directory of more
// than scanLimit entries gets one after scanLimit lookups, a smaller one
// never, and the index answers as the scan does, the first of two entries
// of one name and an entry out of git's order included (what
// TestTreeReaderFindsEntriesWhateverTheOrder pins of the scan). A commit
// that changes every document of a flat collection looked each of them up
// by a scan of the collection: the square of its size.
func TestTreeReaderFindsThroughAnIndex(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	first, second := blobFor(t, s, "first"), blobFor(t, s, "second")
	// go-git encodes no tree that is out of order or names an entry twice,
	// so the object is written as git stores it.
	const n = 4 * scanLimit
	store := func(count int) plumbing.Hash {
		t.Helper()
		var raw []byte
		entry := func(name string, hash plumbing.Hash) {
			raw = append(append(append(raw, "100644 "+name...), 0), hash[:]...)
		}
		for i := count; i > 0; i-- { // out of order on purpose
			entry(fmt.Sprintf("DOC_%04d", i), first)
		}
		entry("DOC_0001", second) // a second entry of one name
		obj := s.NewEncodedObject()
		obj.SetType(plumbing.TreeObject)
		w, err := obj.Writer()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		hash, err := s.SetEncodedObject(obj)
		if err != nil {
			t.Fatal(err)
		}
		return hash
	}
	dir := store(n)
	r := newTreeReader(s)
	check := func(when string) {
		t.Helper()
		for i := 1; i <= n; i++ {
			name := fmt.Sprintf("DOC_%04d", i)
			if entry, ok, err := r.find(dir, name); err != nil || !ok || entry.Name != name || entry.Hash != first {
				t.Fatalf("%s: %s = %+v, found %v, %v; want the first entry of that name", when, name, entry, ok, err)
			}
		}
		if _, ok, err := r.find(dir, "DOC_9999"); err != nil || ok {
			t.Fatalf("%s: a name the tree does not hold: found %v, %v", when, ok, err)
		}
	}
	for i := 0; i < scanLimit; i++ {
		if _, ok, err := r.find(dir, "DOC_0001"); err != nil || !ok || r.trees[dir].names != nil || r.trees[dir].scans != i+1 {
			t.Fatalf("lookup %d: found %v, %v, index built %v after %d scans; want a scan", i+1, ok, err, r.trees[dir].names != nil, r.trees[dir].scans)
		}
	}
	check("the lookups that follow")
	if cached := r.trees[dir]; len(cached.names) != n || cached.scans != scanLimit {
		t.Fatalf("after %d lookups: an index of %d names, %d scans; want %d names after %d scans", n+scanLimit+1, len(cached.names), cached.scans, n, scanLimit)
	}
	check("through the index")

	// A directory of scanLimit entries is scanned every time, and nothing
	// is counted for it.
	small := store(scanLimit - 1)
	for i := 0; i < 10*scanLimit; i++ {
		if entry, ok, err := r.find(small, "DOC_0001"); err != nil || !ok || entry.Hash != first || r.trees[small].names != nil || r.trees[small].scans != 0 {
			t.Fatalf("a directory of %d entries: %+v, found %v, %v; want the first entry, by a scan, every time", scanLimit, entry, ok, err)
		}
	}
	if _, ok, err := r.find(plumbing.ZeroHash, "DOC_0001"); err != nil || ok {
		t.Fatalf("a name in the empty tree: found %v, %v", ok, err)
	}
	if _, _, err := r.find(plumbing.NewHash("00000000000000000000000000000000000000aa"), "x"); err == nil {
		t.Fatal("a tree that does not read gave no error")
	}
}

// TestCloneSaysWhatItCouldNotRemove checks that a clone that is refused for
// what its main holds, and then cannot remove the copy it made, says so:
// the error of the removal is joined to the refusal, where it was dropped,
// and the caller was told nothing was left at the path.
func TestCloneSaysWhatItCouldNotRemove(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the test can make read-only for itself")
	}
	ctx := context.Background()
	rt := syncTestRequireGit(t)
	remote, _, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
	repo, err := objstore.OpenStableRepo(b.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	blob := blobFor(t, repo.Storer, "tx/current.txpb\n")
	syncTestCommitTree(t, b.repoPath, []treeEdit{
		{Path: "documents/.GIT/DOC_x/HEAD", Hash: blob, Mode: filemode.Regular},
		{Path: "state/.GIT/DOC_x/HEAD", Hash: blob, Mode: filemode.Regular},
	})
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push of the tree with the collection: %v", err)
	}

	parent := filepath.Join(t.TempDir(), "clones")
	if err := os.Mkdir(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(parent, "clone")
	cloning := newTestRuntime(t)
	// The copy is made as go-git makes it; then its parent directory stops
	// taking changes, so that the copy cannot be removed from it.
	cloning.hooks.goGitClone = func(url, path string) error {
		if err := rt.cloneMain(ctx, url, path, nil); err != nil {
			return err
		}
		return os.Chmod(parent, 0o555)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })

	err = cloning.Clone(ctx, remote, dst)
	const refusal = `origin's main holds the collection ".GIT", which git takes for its own directory: invalid collection name`
	if !errors.Is(err, domain.ErrInvalidCollectionName) || !errors.Is(err, os.ErrPermission) ||
		!strings.HasPrefix(err.Error(), refusal+" (remove refused clone: ") || !strings.HasSuffix(err.Error(), ")") {
		t.Fatalf("Clone that cannot remove what it refused: %v; want the refusal with the error of the removal joined to it", err)
	}
	if _, err := os.Stat(dst); err != nil {
		t.Fatalf("the copy that could not be removed is gone: %v", err)
	}
}
