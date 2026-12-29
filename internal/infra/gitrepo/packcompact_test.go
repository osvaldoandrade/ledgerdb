package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// packSizes returns one pack per size, named p0, p1, ... and in the order
// given: selectGeometricRollup looks only at the sizes.
//
// Time: O(n) | Space: O(n), where n is len(sizes).
func packSizes(sizes ...int64) []packOnDisk {
	packs := make([]packOnDisk, len(sizes))
	for i, size := range sizes {
		packs[i] = packOnDisk{base: fmt.Sprintf("p%d", i), size: size}
	}
	return packs
}

// TestSelectGeometricRollup pins which packs a compaction merges, as git's
// geometric repack does: the smallest packs up to where a progression of
// factor 2 breaks, the rollup growing into the next pack while that pack is
// smaller than twice the rollup; never a pack of compactMaxPackBytes or more;
// and nothing when the packs already progress or there is only one. It keeps
// the number of packs logarithmic in the number of writes without rewriting
// the big packs at every write.
func TestSelectGeometricRollup(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		sizes []int64
		want  int
	}{
		{"single pack", []int64{100}, 0},
		{"already geometric", []int64{10, 20, 40, 80, 1000}, 0},
		{"equal small packs roll up", []int64{10, 10, 10, 10, 1000}, 4},
		{"rollup grows into the next pack", []int64{10, 10, 10, 50, 1000}, 4},
		{"big packs are never candidates", []int64{10, 10, compactMaxPackBytes, compactMaxPackBytes}, 2},
		{"progression restored above the rollup", []int64{1, 1, 1, 1, 100, 300, 1000}, 4},
	}
	for _, tc := range cases {
		got := selectGeometricRollup(packSizes(tc.sizes...))
		if len(got) != tc.want {
			t.Errorf("%s: rolled up %d packs, want %d", tc.name, len(got), tc.want)
		}
	}
}

// writeDocs performs n puts of a few documents with the given store, into
// the repository it is bound to.
//
// The puts go through the put service in the append mode, round robin over
// the seven documents <prefix>-0 to <prefix>-6 of users, with 160 to 256
// bytes of padding in each body: each put stores one pack, and compactions
// run as they come due. Fails the test with t.Fatalf on a write error.
//
// Time: O(n·w) | Space: O(1), where w is the cost of one write, compaction
// included.
func writeDocs(t *testing.T, ctx context.Context, store *Store, n int, prefix string) {
	t.Helper()
	put := newTestPutService(store.repoPath, store, domain.HistoryModeAppend)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s-%d", prefix, i%7)
		body := fmt.Sprintf(`{"n":%d,"text":"%s"}`, i, strings.Repeat("payload ", 20+i%13))
		if _, err := put.Put(ctx, "users", id, []byte(body)); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
}

// TestWritesKeepPackCountBounded checks that inline compaction bounds the
// packs a long run of writes leaves: after 200 writes, each of which stores
// a pack, fewer than compactTriggerPacks+12 remain; no temporary file stays,
// git verifies every pack, fsck passes, and every revision of every
// document reads through the cached handle and through a fresh one. A
// reader searches the index of every pack, so unbounded packs would make
// every lookup slower.
func TestWritesKeepPackCountBounded(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, 200, "doc")

	packs := packFilesIn(t, repoDir, "pack-*.pack")
	if len(packs) >= compactTriggerPacks+12 {
		t.Fatalf("%d packs after 200 writes: compaction is not bounding them", len(packs))
	}
	if left := stagedTempFiles(t, repoDir); len(left) != 0 {
		t.Fatalf("temporary files left behind: %v", left)
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")
	for _, idx := range packFilesIn(t, repoDir, "pack-*.idx") {
		if out, err := gitCommand(rt, "-C", repoDir, "verify-pack", idx).CombinedOutput(); err != nil {
			t.Fatalf("git verify-pack %s: %v\n%s", filepath.Base(idx), err, out)
		}
	}
	// Every version of every document is still readable, through the
	// cached handle and through a fresh one.
	for _, fresh := range []bool{false, true} {
		if fresh {
			rt.invalidateRepo(repoDir)
		}
		for d := 0; d < 7; d++ {
			stream := domain.StreamPath(domain.StreamLayoutSharded, "users", fmt.Sprintf("doc-%d", d))
			txs, err := store.LoadStreamTxs(ctx, stream)
			if err != nil {
				t.Fatalf("LoadStreamTxs: %v", err)
			}
			if len(txs) < 28 {
				t.Fatalf("doc-%d has %d revisions, want at least 28", d, len(txs))
			}
		}
	}
}

// TestMergePacksResolvesDeltaEntries checks mergePacks on a pack git made,
// full of deltas, next to LedgerDB's own packs of whole objects: the merged
// pack holds every object, git verifies it, fsck passes, and in synced mode
// the merge writes out the pack and its index and issues two barriers, so
// that the rename into place is ordered before the old packs are deleted.
// Compaction must read packs it did not write: a user's git gc or repack
// makes delta packs.
func TestMergePacksResolvesDeltaEntries(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, 12, "a")
	// A git-made pack full of deltas next to write packs.
	if out, err := gitCommand(rt, "-C", repoDir, "repack", "-adf", "--quiet").CombinedOutput(); err != nil {
		t.Fatalf("repack: %v\n%s", err, out)
	}
	writeDocs(t, ctx, store, 6, "b")
	packs, err := listPacks(filepath.Join(repoDir, "objects", "pack"))
	if err != nil {
		t.Fatal(err)
	}
	if len(packs) < 3 {
		t.Fatalf("want a delta pack and write packs, have %d packs", len(packs))
	}
	before := allObjectIDs(t, rt, repoDir)

	counter := &syncCounter{}
	base, err := mergePacks(ctx, repoDir, packs, true, counter.ops())
	if err != nil {
		t.Fatalf("mergePacks: %v", err)
	}
	rt.invalidateRepo(repoDir)
	for _, p := range packs {
		if err := rt.removePack(p.base); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(packFilesIn(t, repoDir, "pack-*.pack")); n != 1 {
		t.Fatalf("expected only the merged pack, have %d", n)
	}
	if out, err := gitCommand(rt, "-C", repoDir, "verify-pack", base+".idx").CombinedOutput(); err != nil {
		t.Fatalf("git verify-pack: %v\n%s", err, out)
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")
	after := allObjectIDs(t, rt, repoDir)
	if len(after) != len(before) {
		t.Fatalf("merged pack holds %d objects, the sources held %d", len(after), len(before))
	}
	if counter.barriers.Load() != 2 || counter.writeouts.Load() != 2 {
		t.Fatalf("merge must write out pack and index and order the renames before deletions (barriers=%d writeouts=%d)",
			counter.barriers.Load(), counter.writeouts.Load())
	}
}

// allObjectIDs returns the id of every object of the repository, loose or
// packed, as a set (git cat-file --batch-all-objects, run as gitCommand
// runs git for rt). Fails the test when git fails.
//
// Time: O(o) | Space: O(o), where o is the number of objects.
func allObjectIDs(t *testing.T, rt *Runtime, repoDir string) map[string]bool {
	t.Helper()
	out, err := gitCommand(rt, "-C", repoDir, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)").Output()
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]bool)
	for _, line := range strings.Fields(string(out)) {
		ids[line] = true
	}
	return ids
}

// TestMergePacksRejectsCorruptEntries checks that mergePacks verifies the
// CRC of every entry it copies: one byte flipped inside an entry fails the
// merge with a CRC error, leaves no temporary file and leaves the packs as
// they were. Copying the entry would carry the corruption into the merged
// pack, and the merge would then delete the pack it came from.
func TestMergePacksRejectsCorruptEntries(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, 3, "c")
	packs, err := listPacks(filepath.Join(repoDir, "objects", "pack"))
	if err != nil || len(packs) != 3 {
		t.Fatalf("listPacks = %d, %v", len(packs), err)
	}
	// Flip one byte inside the first entry of one pack (not its trailer).
	path := packs[1].base + ".pack"
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[16] ^= 0xff
	_ = os.Chmod(path, 0o644)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mergePacks(ctx, repoDir, packs, false, platformDurabilityOps); err == nil || !strings.Contains(err.Error(), "CRC") {
		t.Fatalf("mergePacks error = %v, want a CRC failure", err)
	}
	if left := stagedTempFiles(t, repoDir); len(left) != 0 {
		t.Fatalf("failed merge left files behind: %v", left)
	}
	if n := len(packFilesIn(t, repoDir, "pack-*.pack")); n != 3 {
		t.Fatalf("failed merge changed the packs (%d)", n)
	}
}

// TestCompactionRunsAlongsideWriters writes from several independent
// "processes" while compaction keeps merging: no write is lost and the
// repository stays consistent.
func TestCompactionRunsAlongsideWriters(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	simulateIndependentProcesses(t, rt)
	ctx := context.Background()
	repoDir := t.TempDir()
	if err := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed}).Init(ctx); err != nil {
		t.Fatal(err)
	}
	// On a failure, report what the direct pack reader handed to go-git and
	// what the pack directory held: the interleavings this test catches are
	// rare, and mostly seen on Windows.
	var fallbacks struct {
		sync.Mutex
		errs []string
	}
	rt.hooks.fallback = func(h plumbing.Hash, err error) {
		fallbacks.Lock()
		defer fallbacks.Unlock()
		fallbacks.errs = append(fallbacks.errs, fmt.Sprintf("%s: %v", h, err))
	}
	t.Cleanup(func() { rt.hooks.fallback = nil })
	defer func() {
		if !t.Failed() {
			return
		}
		fallbacks.Lock()
		t.Logf("lookups handed to go-git: %d %q", len(fallbacks.errs), fallbacks.errs)
		fallbacks.Unlock()
		if entries, err := os.ReadDir(filepath.Join(repoDir, "objects", "pack")); err == nil {
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				names = append(names, e.Name())
			}
			t.Logf("objects/pack: %v", names)
		}
	}()
	const writers, perWriter = 4, 30
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
			put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("w%d-%d", w, i)
				// Contention on main is retryable (clients retry on
				// "retryable": true); a write must never be lost.
				var err error
				for attempt := 0; attempt < 20; attempt++ {
					_, err = put.Put(ctx, "users", id, []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, w, i)))
					if !errors.Is(err, domain.ErrHeadChanged) {
						break
					}
				}
				if err != nil {
					errs <- fmt.Errorf("writer %d put %d: %w", w, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			stream := domain.StreamPath(domain.StreamLayoutSharded, "users", fmt.Sprintf("w%d-%d", w, i))
			if head, err := store.LoadStreamHead(ctx, stream); err != nil || head == "" {
				t.Fatalf("w%d-%d lost: head=%q err=%v", w, i, head, err)
			}
		}
	}
	if n := len(packFilesIn(t, repoDir, "pack-*.pack")); n >= compactTriggerPacks+12 {
		t.Fatalf("%d packs: compaction did not keep up", n)
	}
}

// TestEncodePackRejectsDuplicates checks that encodePack refuses an object
// listed twice: a pack index names each object once, and a duplicate would
// mean the batch staged an object twice.
func TestEncodePackRejectsDuplicates(t *testing.T) {
	t.Parallel()
	obj := packObject{hash: plumbing.ComputeHash(plumbing.BlobObject, []byte("x")), typ: plumbing.BlobObject, data: []byte("x")}
	if _, err := encodePack([]packObject{obj, obj}); err == nil {
		t.Fatal("encodePack accepted the same object twice")
	}
}

// TestBackgroundCompactionBoundsPacks checks compaction on the runtime's
// goroutine, which the SDK and serve turn on (SetBackgroundCompaction):
// after 120 writes and WaitBackgroundCompaction the packs are bounded as
// inline compaction bounds them, fsck passes and every revision reads back.
// The cleanup waits for the compactions before it switches back, so none
// outlives the test.
func TestBackgroundCompactionBoundsPacks(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	rt.SetBackgroundCompaction(true)
	t.Cleanup(func() {
		rt.WaitBackgroundCompaction()
		rt.SetBackgroundCompaction(false)
	})
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, 120, "bg")
	rt.WaitBackgroundCompaction()
	if n := len(packFilesIn(t, repoDir, "pack-*.pack")); n >= compactTriggerPacks+12 {
		t.Fatalf("%d packs: background compaction did not run", n)
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")
	for d := 0; d < 7; d++ {
		stream := domain.StreamPath(domain.StreamLayoutSharded, "users", fmt.Sprintf("bg-%d", d))
		if txs, err := store.LoadStreamTxs(ctx, stream); err != nil || len(txs) < 17 {
			t.Fatalf("bg-%d: %d revisions, %v", d, len(txs), err)
		}
	}
}

// TestObjectIDMatchesGit checks that objectID, the plain SHA-1 a batch uses
// to check that a staged object's content matches its id, gives git's id
// (plumbing.ComputeHash) for blobs, trees and commits of empty, small and
// large content. A different id would make the batch refuse every object.
func TestObjectIDMatchesGit(t *testing.T) {
	t.Parallel()
	for _, typ := range []plumbing.ObjectType{plumbing.BlobObject, plumbing.TreeObject, plumbing.CommitObject} {
		for _, content := range [][]byte{nil, []byte("x"), []byte(strings.Repeat("ledger ", 5000))} {
			if got, want := objectID(typ, content), plumbing.ComputeHash(typ, content); got != want {
				t.Fatalf("objectID(%s, %d bytes) = %s, want %s", typ, len(content), got, want)
			}
		}
	}
}

// TestListPacksSkipsKeptAndCruftPacks checks that compaction lists only
// plain packs: a pack with a .keep, a cruft pack (.mtimes: unreachable
// objects with their own expiry times, which a merge would reset) and a
// promisor pack are left out, so a merge never undoes what git keeps them
// apart for.
func TestListPacksSkipsKeptAndCruftPacks(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, name := range []string{"a", "b", "c", "d"} {
		base := filepath.Join(dir, "pack-"+strings.Repeat(name, 40))
		for _, ext := range []string{".pack", ".idx"} {
			if err := os.WriteFile(base+ext, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, marker := range []string{"pack-" + strings.Repeat("b", 40) + ".keep", "pack-" + strings.Repeat("c", 40) + ".mtimes",
		"pack-" + strings.Repeat("d", 40) + ".promisor"} {
		if err := os.WriteFile(filepath.Join(dir, marker), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := listPacks(dir)
	if err != nil || len(packs) != 1 || filepath.Base(packs[0].base) != "pack-"+strings.Repeat("a", 40) {
		t.Fatalf("listPacks = %v, %v; want only the plain pack", packs, err)
	}
}

// TestPublishPackRemovesItsTemporaryFilesWhenItFails pins the one cleanup
// rule of the one publication of a pack, for the pack of a write and for
// the pack of a merge: when the barrier before the renames fails, nothing
// was renamed, the error names the flush and wraps its cause, and no
// temporary file stays in objects/pack; the packs that were there are
// untouched.
func TestPublishPackRemovesItsTemporaryFilesWhenItFails(t *testing.T) {
	t.Parallel()
	gitDir := newBareRepo(t)
	pack := func(content string) packFiles {
		t.Helper()
		data := []byte(content)
		files, err := encodePack([]packObject{{hash: plumbing.ComputeHash(plumbing.BlobObject, data), typ: plumbing.BlobObject, data: data}})
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	failed := errors.New("the device said no")
	failing := (&syncCounter{}).ops()
	failing.barrier = func(string) error { return failed }

	if _, err := writePackFiles(gitDir, pack("one"), true, failing); !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), "flush pack: ") {
		t.Fatalf("writePackFiles whose barrier fails: %v", err)
	}
	if left := packFilesIn(t, gitDir, "*"); len(left) != 0 {
		t.Fatalf("a write pack that was not published left %v", left)
	}

	for _, content := range []string{"one", "two"} {
		if _, err := writePackFiles(gitDir, pack(content), false, failing); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := listPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil || len(packs) != 2 {
		t.Fatalf("listPacks = %d, %v", len(packs), err)
	}
	if _, err := mergePacks(context.Background(), gitDir, packs, true, failing); !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), "flush pack: ") {
		t.Fatalf("mergePacks whose barrier fails: %v", err)
	}
	if left := stagedTempFiles(t, gitDir); len(left) != 0 || len(packFilesIn(t, gitDir, "pack-*.pack")) != 2 {
		t.Fatalf("a merged pack that was not published left %v and %d packs", left, len(packFilesIn(t, gitDir, "pack-*.pack")))
	}
}
