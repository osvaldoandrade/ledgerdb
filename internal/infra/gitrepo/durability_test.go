package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// TestParseDurability pins how a durability setting is read: blank means
// full, case and surrounding blanks are ignored, and any other word fails
// with domain.ErrInvalidDurability. The value comes from --durability,
// LEDGERDB_DURABILITY and the SDK options: reading a blank or a typo as
// relaxed would silently stop syncing writes.
func TestParseDurability(t *testing.T) {
	t.Parallel()
	cases := map[string]domain.Durability{
		"":          domain.DurabilityFull,
		"full":      domain.DurabilityFull,
		" FULL ":    domain.DurabilityFull,
		"relaxed":   domain.DurabilityRelaxed,
		"Relaxed\n": domain.DurabilityRelaxed,
		"ordered":   domain.DurabilityOrdered,
		" Ordered":  domain.DurabilityOrdered,
	}
	for input, want := range cases {
		got, err := domain.ParseDurability(input)
		if err != nil || got != want {
			t.Errorf("ParseDurability(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, input := range []string{"fsync", "none", "fulll"} {
		if _, err := domain.ParseDurability(input); !errors.Is(err, domain.ErrInvalidDurability) {
			t.Errorf("ParseDurability(%q) error = %v, want ErrInvalidDurability", input, err)
		}
	}
}

// syncCounter replaces the flush primitives to observe the protocol.
//
// It counts the calls of each primitive; with packDir and lockPath set it
// also records, at each barrier, whether a pack was already visible and
// whether the ref lock already held a 40-hex value, and at each full flush
// whether the lock was gone (the ref had moved). Nothing is flushed, so a
// test with it proves the order and the number of flushes, not durability.
// Concurrency: the counters and flags are atomic, so concurrent writes may
// share one; packDir and lockPath are set before the writes start.
type syncCounter struct {
	writeouts, barriers, dirs, externals, fullDirs atomic.Int64
	// packDir, when set, is checked at every barrier: no published pack may
	// be visible yet, and the ref lock (lockPath) must already hold its new
	// value.
	packDir          string
	lockPath         string
	visibleAtBarrier atomic.Bool
	lockAtBarrier    atomic.Bool
	fullDirAfterRef  atomic.Bool
}

// ops returns flush primitives that count their calls into c instead of
// flushing. They read c's fields when they run, so fields set after the
// table was installed still apply.
//
// Time: O(1) | Space: O(1) to build the table; a barrier lists packDir and
// reads lockPath when they are set, a full flush stats lockPath.
func (c *syncCounter) ops() durabilityOps {
	return durabilityOps{
		writeout: func(*os.File) error { c.writeouts.Add(1); return nil },
		barrier: func(string) error {
			c.barriers.Add(1)
			if c.packDir != "" {
				if packs, _ := filepath.Glob(filepath.Join(c.packDir, "pack-*.pack")); len(packs) > 0 {
					c.visibleAtBarrier.Store(true)
				}
			}
			if c.lockPath != "" {
				if data, err := os.ReadFile(c.lockPath); err == nil && len(strings.TrimSpace(string(data))) == 40 {
					c.lockAtBarrier.Store(true)
				}
			}
			return nil
		},
		dir:      func(string) error { c.dirs.Add(1); return nil },
		external: func(string) error { c.externals.Add(1); return nil },
		fullDir: func(string) error {
			c.fullDirs.Add(1)
			if c.lockPath != "" {
				if _, err := os.Stat(c.lockPath); os.IsNotExist(err) {
					c.fullDirAfterRef.Store(true)
				}
			}
			return nil
		},
	}
}

// installSyncCounter makes every batch created by PutTx (through a store of
// testRuntime) use counting ops.
//
// The counting table replaces testRuntime's flush primitives (those of
// batches, compactions and ref updates alike) until the test ends, when the
// previous ones come back. It returns the counter, with no field set.
// Requires: no write of testRuntime runs while it swaps the table (a plain
// field).
func installSyncCounter(tb testing.TB) *syncCounter {
	tb.Helper()
	counter := &syncCounter{}
	previous := testRuntime.durability
	testRuntime.durability = counter.ops()
	tb.Cleanup(func() { testRuntime.durability = previous })
	return counter
}

// newTestBatch returns an object batch at durability over a new, empty bare
// repository (newBareRepo) opened with go-git, with that repository and its
// git directory. The batch uses testRuntime's flush primitives; tests that
// count flushes replace batch.ops. Fails the test when the repository does
// not open.
//
// Time: O(1) | Space: O(1): one git init and one open on disk.
func newTestBatch(t *testing.T, durability domain.Durability) (*objectBatch, *git.Repository, string) {
	t.Helper()
	dir := newBareRepo(t)
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	return newObjectBatch(repo.Storer, dir, durability, testRuntime.durability), repo, dir
}

// packFilesIn returns the paths of the files of objects/pack under gitDir
// whose names match pattern, a filepath.Match pattern such as "pack-*.pack"
// or "tmp_*". Fails the test on a malformed pattern.
//
// Time: O(e) | Space: O(m), where e is the number of entries in objects/pack
// and m the number that match.
func packFilesIn(t *testing.T, gitDir, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", pattern))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

// stagedTempFiles lists temporary files a batch may leave behind.
//
// They are the temporary loose objects (objects/??/tmp_obj_*) and the
// temporary pack files (objects/pack/tmp_*); a write that ended, well or
// not, leaves none.
//
// Time: O(e) | Space: O(m), where e is the number of entries of objects/ and
// its subdirectories and m the number of temporary files.
func stagedTempFiles(t *testing.T, gitDir string) []string {
	t.Helper()
	loose, err := filepath.Glob(filepath.Join(gitDir, "objects", "*", "tmp_obj_*"))
	if err != nil {
		t.Fatal(err)
	}
	return append(loose, packFilesIn(t, gitDir, "tmp_*")...)
}

// TestObjectBatchPublishesOnePack checks the publish protocol of a batch in
// full durability: staged objects stay in memory (a duplicate is staged
// once) until publish, which writes exactly one pack and its index, read
// only, with two writeouts, one barrier while no pack is visible yet and one
// directory sync; no temporary file stays; the objects read back through a
// fresh go-git handle and through git; and a publish with nothing staged
// does nothing. A batch that let objects reach the disk early, or made the
// pack visible before the barrier, could expose a torn pack after a power
// loss.
func TestObjectBatchPublishesOnePack(t *testing.T) {
	t.Parallel()
	batch, _, gitDir := newTestBatch(t, domain.DurabilityFull)
	counter := &syncCounter{packDir: filepath.Join(gitDir, "objects", "pack")}
	batch.ops = counter.ops()

	first, err := writeBlob(batch, []byte("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := writeBlob(batch, []byte("beta"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeBlob(batch, []byte("alpha")); err != nil {
		t.Fatal(err)
	}
	if got := len(batch.pending); got != 2 {
		t.Fatalf("expected 2 staged objects (duplicate skipped), got %d", got)
	}
	if n := counter.writeouts.Load(); n != 0 || len(packFilesIn(t, gitDir, "*")) != 0 {
		t.Fatalf("objects reached the disk before publish (writeouts=%d)", n)
	}

	if err := batch.publish(); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if counter.writeouts.Load() != 2 || counter.barriers.Load() != 1 || counter.dirs.Load() != 1 {
		t.Fatalf("expected pack+index writeouts, one barrier and one directory sync; got writeouts=%d barriers=%d dirs=%d",
			counter.writeouts.Load(), counter.barriers.Load(), counter.dirs.Load())
	}
	if counter.visibleAtBarrier.Load() {
		t.Fatal("pack visible before the barrier")
	}
	packs, idxs := packFilesIn(t, gitDir, "pack-*.pack"), packFilesIn(t, gitDir, "pack-*.idx")
	if len(packs) != 1 || len(idxs) != 1 || len(batch.packs) != 1 {
		t.Fatalf("expected exactly one pack and index, got %v %v", packs, idxs)
	}
	if left := stagedTempFiles(t, gitDir); len(left) != 0 {
		t.Fatalf("temporary files left behind: %v", left)
	}
	if runtime.GOOS != "windows" {
		for _, path := range append(packs, idxs...) {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0o222 != 0 {
				t.Fatalf("%s should be read only: %v %v", path, info.Mode(), err)
			}
		}
	}

	// Readable by go-git (fresh handle) and by git itself.
	fresh, err := git.PlainOpen(gitDir)
	if err != nil {
		t.Fatal(err)
	}
	for hash, content := range map[plumbing.Hash]string{first: "alpha", second: "beta"} {
		blob, err := fresh.BlobObject(hash)
		if err != nil || blob.Size != int64(len(content)) {
			t.Fatalf("go-git cannot read %s: %v", hash, err)
		}
	}
	if _, err := exec.LookPath("git"); err == nil {
		if out, err := exec.Command("git", "-C", gitDir, "verify-pack", "-v", idxs[0]).CombinedOutput(); err != nil {
			t.Fatalf("git verify-pack: %v\n%s", err, out)
		}
		out, err := exec.Command("git", "-C", gitDir, "cat-file", "-p", first.String()).Output()
		if err != nil || string(out) != "alpha" {
			t.Fatalf("git cat-file = %q, %v", out, err)
		}
	}

	// Publishing again with nothing staged is a no-op.
	if err := batch.publish(); err != nil || counter.barriers.Load() != 1 || len(packFilesIn(t, gitDir, "pack-*.pack")) != 1 {
		t.Fatalf("empty publish: err=%v barriers=%d", err, counter.barriers.Load())
	}
}

// TestEncodePackIndexMatchesGitIndexPack checks that encodePack writes a
// pack git accepts (git index-pack --strict), under the name git gives it,
// and an index identical byte for byte to the one git writes for it; the
// objects include an empty blob, blobs at the size where an entry header
// grows (15 and 16 bytes), a large one and 300 more. An index git would not
// write could still read through go-git and yet break git's own tools on a
// ledger.
func TestEncodePackIndexMatchesGitIndexPack(t *testing.T) {
	requireGit(t)
	var objects []packObject
	add := func(typ plumbing.ObjectType, data string) {
		objects = append(objects, packObject{hash: plumbing.ComputeHash(typ, []byte(data)), typ: typ, data: []byte(data)})
	}
	add(plumbing.BlobObject, "")
	add(plumbing.BlobObject, strings.Repeat("x", 15))
	add(plumbing.BlobObject, strings.Repeat("y", 16))
	add(plumbing.BlobObject, strings.Repeat("large document body ", 20000))
	for i := 0; i < 300; i++ {
		add(plumbing.BlobObject, fmt.Sprintf("blob number %d", i))
	}
	files, err := encodePack(objects)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	packPath := filepath.Join(dir, "test.pack")
	if err := os.WriteFile(packPath, files.pack, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("git", "index-pack", "--strict", packPath).CombinedOutput()
	if err != nil {
		t.Fatalf("git index-pack rejected the pack: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out)); got != files.checksum.String() {
		t.Fatalf("git names the pack %s, we name it %s", got, files.checksum)
	}
	gitIdx, err := os.ReadFile(filepath.Join(dir, "test.idx"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gitIdx, files.idx) {
		t.Fatal("our pack index differs from the one git index-pack writes")
	}
}

// TestEncodeEntryHeaderSizes checks the variable-length header of a pack
// entry at every boundary of its encoding (4 bits of size in the first
// byte, 7 in each next one, up to sizes beyond 32 bits): the type comes back
// from bits 4 to 6 of the first byte, every byte but the last has its
// continuation bit, and the size decodes back. A wrong header corrupts every
// entry after it in the pack.
func TestEncodeEntryHeaderSizes(t *testing.T) {
	t.Parallel()
	for _, size := range []uint64{0, 1, 15, 16, 127, 128, 2047, 2048, 1 << 20, 1<<32 + 5} {
		var buf [16]byte
		n := encodeEntryHeader(buf[:], 3, size)
		if got := buf[0] >> 4 & 7; got != 3 {
			t.Fatalf("size %d: type %d", size, got)
		}
		decoded := uint64(buf[0] & 0x0f)
		shift := uint(4)
		for i := 1; i < n; i++ {
			if buf[i-1]&0x80 == 0 {
				t.Fatalf("size %d: continuation bit missing", size)
			}
			decoded |= uint64(buf[i]&0x7f) << shift
			shift += 7
		}
		if buf[n-1]&0x80 != 0 || decoded != size {
			t.Fatalf("size %d decoded as %d", size, decoded)
		}
	}
}

// TestObjectBatchRelaxedNeverSyncs checks that a batch in relaxed
// durability publishes without a single flush: no writeout, barrier,
// directory sync or flush of an external object. Relaxed is the opt-out of
// durability; a flush there would cost what the setting exists to avoid.
func TestObjectBatchRelaxedNeverSyncs(t *testing.T) {
	t.Parallel()
	batch, _, _ := newTestBatch(t, domain.DurabilityRelaxed)
	counter := &syncCounter{}
	batch.ops = counter.ops()
	if _, err := writeBlob(batch, []byte("gamma")); err != nil {
		t.Fatal(err)
	}
	batch.trackExternal(plumbing.NewHash(strings.Repeat("ab", 20)))
	if err := batch.publish(); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if n := counter.writeouts.Load() + counter.barriers.Load() + counter.dirs.Load() + counter.externals.Load(); n != 0 {
		t.Fatalf("relaxed durability synced %d times", n)
	}
}

// TestObjectBatchStoresObjectsAgain covers objects that already exist, packed
// or loose: the batch does not look them up, it stores them again in its own
// pack. Duplicates are harmless; relying on an existing copy is not (a loose
// copy may have been left torn by an older writer).
func TestObjectBatchStoresObjectsAgain(t *testing.T) {
	requireGit(t)
	gitDir := newBareRepo(t)
	cmd := exec.Command("git", "-C", gitDir, "hash-object", "-w", "--stdin")
	cmd.Stdin = strings.NewReader("packed content")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("hash-object: %v", err)
	}
	packedHash := strings.TrimSpace(string(out))
	pack := exec.Command("git", "-C", gitDir, "pack-objects", "objects/pack/pack")
	pack.Dir = gitDir
	pack.Stdin = strings.NewReader(packedHash + "\n")
	if out, err := pack.CombinedOutput(); err != nil {
		t.Fatalf("pack-objects: %v %s", err, out)
	}
	if out, err := exec.Command("git", "-C", gitDir, "prune-packed").CombinedOutput(); err != nil {
		t.Fatalf("prune-packed: %v %s", err, out)
	}

	repo, err := openStableRepo(gitDir)
	if err != nil {
		t.Fatal(err)
	}
	testRuntime.installReindexingStorage(repo)
	// An uncached handle: close its pack files before the temporary
	// repository is removed (Windows refuses to delete open files).
	t.Cleanup(func() { closePackDescriptors(repo) })
	batch := newObjectBatch(repo.Storer, gitDir, domain.DurabilityFull, testRuntime.durability)
	got, err := writeBlob(batch, []byte("packed content"))
	if err != nil {
		t.Fatal(err)
	}
	if got.String() != packedHash {
		t.Fatalf("hash mismatch: %s vs %s", got, packedHash)
	}
	if err := batch.publish(); err != nil {
		t.Fatal(err)
	}
	if n := len(packFilesIn(t, gitDir, "pack-*.pack")); n != 2 {
		t.Fatalf("expected the object stored again in a second pack, have %d packs", n)
	}
	gitFsck(t, gitDir, "--full", "--strict")
	blob, err := repo.BlobObject(got)
	if err != nil || blob.Size != int64(len("packed content")) {
		t.Fatalf("object unreadable after storing it twice: %v", err)
	}
}

// TestPackedCopyShadowsTornLooseObject: a loose object an older, non-syncing
// writer left torn by a power loss must not be what readers get once a write
// stored the object again.
func TestPackedCopyShadowsTornLooseObject(t *testing.T) {
	requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := newDurabilityStore(repoDir, domain.DurabilityFull)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// The state HEAD blob is the same in every write.
	stateHead := plumbing.ComputeHash(plumbing.BlobObject, []byte(domain.TxDirName+"/"+domain.TxCompactFile+"\n"))
	hex := stateHead.String()
	loose := filepath.Join(repoDir, "objects", hex[:2], hex[2:])
	if err := os.MkdirAll(filepath.Dir(loose), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(loose, []byte("\x78\x01torn"), 0o444); err != nil {
		t.Fatal(err)
	}
	testRuntime.invalidateRepo(repoDir)

	put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
	if _, err := put.Put(ctx, "users", "u1", []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := newTestGetService(repoDir, store).Get(ctx, "users", "u1")
	if err != nil || string(got.Payload) != `{"ok":true}` {
		t.Fatalf("Get = %s, %v", got.Payload, err)
	}
	repo, release, err := testRuntime.acquireRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	blob, err := repo.BlobObject(stateHead)
	if err != nil {
		t.Fatalf("state HEAD blob unreadable: %v", err)
	}
	reader, err := blob.Reader()
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(reader)
	if string(data) != domain.TxDirName+"/"+domain.TxCompactFile+"\n" {
		t.Fatalf("read the torn loose copy: %q", data)
	}
}

// TestObjectBatchDiscardAndRollback checks the two ways a batch drops staged
// objects: rollback(mark) drops what was staged after the mark, which can
// then be staged again (a retried compare-and-swap builds its trees and
// commit anew), and discard drops everything, so that a publish after it
// writes no pack (a failed write leaves nothing behind).
func TestObjectBatchDiscardAndRollback(t *testing.T) {
	t.Parallel()
	batch, _, gitDir := newTestBatch(t, domain.DurabilityFull)
	if _, err := writeBlob(batch, []byte("kept")); err != nil {
		t.Fatal(err)
	}
	mark := batch.mark()
	dropped, err := writeBlob(batch, []byte("dropped"))
	if err != nil {
		t.Fatal(err)
	}
	batch.rollback(mark)
	if len(batch.pending) != 1 {
		t.Fatalf("rollback kept %d objects, want 1", len(batch.pending))
	}
	// A rolled back object can be staged again.
	if _, err := writeBlob(batch, []byte("dropped")); err != nil || len(batch.pending) != 2 {
		t.Fatalf("restage after rollback: %v (%d staged)", err, len(batch.pending))
	}
	batch.discard()
	if err := batch.publish(); err != nil {
		t.Fatal(err)
	}
	if n := len(packFilesIn(t, gitDir, "*")); n != 0 {
		t.Fatalf("discarded objects were published (%d pack files)", n)
	}
	_ = dropped
}

// newDurabilityStore returns a store of testRuntime bound to repoPath, in the
// append history mode with durability mode. An invalid mode is kept as it
// is: the store fails at its first write (see
// TestPutTxRejectsInvalidDurability).
func newDurabilityStore(repoPath string, mode domain.Durability) *Store {
	return testRuntime.NewStore(repoPath, StoreOptions{HistoryMode: domain.HistoryModeAppend, Durability: mode})
}

// runDocLifecycle writes seven transactions through the real use cases, in
// the append mode, into the repository store is bound to: a put and a patch
// of each of doc-0, doc-1 and doc-2 of users, then a delete of doc-0. Fails
// the test with t.Fatalf on any error.
//
// Time: O(k·w) | Space: O(1), where k is the seven writes and w the cost of
// one write through store (PutTx).
func runDocLifecycle(t *testing.T, ctx context.Context, store *Store) {
	t.Helper()
	repoDir := store.repoPath
	put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
	patch := newTestPatchService(repoDir, store, store, domain.HistoryModeAppend)
	del := doc.NewDeleteService(repoDir, store, store, txv3.Encoder{}, txv3.Decoder{}, hash.SHA256{},
		platform.RealClock{}, ident.NewULIDGenerator(), domain.StreamLayoutSharded, domain.HistoryModeAppend)
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("doc-%d", i)
		if _, err := put.Put(ctx, "users", id, []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := patch.Patch(ctx, "users", id, []byte(`[{"op":"add","path":"/p","value":true}]`)); err != nil {
			t.Fatalf("Patch: %v", err)
		}
	}
	if _, err := del.Delete(ctx, "users", "doc-0"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

// TestPutTxDurabilityModesKeepRepositoryConsistent runs the same document
// lifecycle (seven writes) in full and in relaxed durability. Both must
// leave a repository git fsck --full --strict accepts, no temporary objects,
// one reflog entry per write and readable documents. Then the flushes: full
// durability makes, per write, three writeouts (pack, index, ref lock), one
// barrier, one pack directory sync, one full flush and one pack; relaxed
// makes none. The counts are the cost of the protocol: one more flush per
// write is a slower write path, one less a hole in durability.
func TestPutTxDurabilityModesKeepRepositoryConsistent(t *testing.T) {
	requireGit(t)
	for _, mode := range []domain.Durability{domain.DurabilityFull, domain.DurabilityRelaxed} {
		t.Run(string(mode), func(t *testing.T) {
			counter := installSyncCounter(t)
			ctx := context.Background()
			repoDir := t.TempDir()
			store := newDurabilityStore(repoDir, mode)
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			runDocLifecycle(t, ctx, store)

			gitFsck(t, repoDir, "--full", "--strict")
			if left := stagedTempFiles(t, repoDir); len(left) != 0 {
				t.Fatalf("temporary objects left behind: %v", left)
			}
			const writes = 7
			reflog, err := os.ReadFile(filepath.Join(repoDir, "logs", "refs", "heads", "main"))
			if err != nil || strings.Count(string(reflog), "ledgerdb tx ") != writes {
				t.Fatalf("expected %d reflog entries, got %q (%v)", writes, reflog, err)
			}
			got, err := newTestGetService(repoDir, store).Get(ctx, "users", "doc-1")
			if err != nil || string(got.Payload) != `{"n":1,"p":true}` {
				t.Fatalf("Get = %s, %v", got.Payload, err)
			}

			switch mode {
			case domain.DurabilityFull:
				// Per write: pack, index and ref lock written out, one
				// barrier, one pack directory sync, one full flush.
				if counter.barriers.Load() != writes || counter.writeouts.Load() != 3*writes ||
					counter.dirs.Load() != writes || counter.fullDirs.Load() != writes {
					t.Fatalf("full durability: barriers=%d writeouts=%d dirs=%d full=%d", counter.barriers.Load(),
						counter.writeouts.Load(), counter.dirs.Load(), counter.fullDirs.Load())
				}
				if n := len(packFilesIn(t, repoDir, "pack-*.pack")); n != writes {
					t.Fatalf("expected one pack per write, have %d", n)
				}
			case domain.DurabilityRelaxed:
				if counter.barriers.Load() != 0 || counter.writeouts.Load() != 0 || counter.fullDirs.Load() != 0 {
					t.Fatalf("relaxed durability synced: barriers=%d writeouts=%d", counter.barriers.Load(), counter.writeouts.Load())
				}
			}
		})
	}
}

// TestPutTxFullDurabilityProtocolOrder checks the order of one write: the
// new ref value is in the lock (written out) when the single barrier runs, no
// pack is visible yet, and the full flush runs after the ref moved.
func TestPutTxFullDurabilityProtocolOrder(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := newDurabilityStore(repoDir, domain.DurabilityFull)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	counter := installSyncCounter(t)
	counter.packDir = filepath.Join(repoDir, "objects", "pack")
	counter.lockPath = filepath.Join(repoDir, "refs", "heads", "main.lock")
	testRuntime.durability = counter.ops()

	tx := domain.Transaction{TxID: "01HORDER", Timestamp: 1, Collection: "users", DocID: "o", Op: domain.TxOpPut, Snapshot: []byte(`{"o":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	write := buildTxWrite(t, stream, tx)
	write.ExpectedStreamHead = doc.ExpectNoStream
	if _, err := store.PutTx(ctx, write); err != nil {
		t.Fatal(err)
	}
	switch {
	case counter.barriers.Load() != 1:
		t.Fatalf("expected one barrier, got %d", counter.barriers.Load())
	case !counter.lockAtBarrier.Load():
		t.Fatal("the ref value was not written out before the barrier")
	case counter.visibleAtBarrier.Load():
		t.Fatal("the pack was visible before the barrier")
	case counter.fullDirs.Load() != 1 || !counter.fullDirAfterRef.Load():
		t.Fatalf("expected one full flush after the ref moved (got %d)", counter.fullDirs.Load())
	}
}

// TestPutTxOrderedDurabilityProtocol: ordered keeps the writeouts and the
// barrier of full durability but never issues the full device flush.
func TestPutTxOrderedDurabilityProtocol(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := newDurabilityStore(repoDir, domain.DurabilityOrdered)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	counter := installSyncCounter(t)
	counter.packDir = filepath.Join(repoDir, "objects", "pack")
	counter.lockPath = filepath.Join(repoDir, "refs", "heads", "main.lock")
	testRuntime.durability = counter.ops()
	tx := domain.Transaction{TxID: "01HORDERED", Timestamp: 1, Collection: "users", DocID: "o", Op: domain.TxOpPut, Snapshot: []byte(`{"o":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if _, err := store.PutTx(ctx, buildTxWrite(t, stream, tx)); err != nil {
		t.Fatal(err)
	}
	switch {
	case counter.barriers.Load() != 1 || !counter.lockAtBarrier.Load() || counter.visibleAtBarrier.Load():
		t.Fatalf("ordered durability must keep the barrier protocol (barriers=%d)", counter.barriers.Load())
	case counter.writeouts.Load() != 3:
		t.Fatalf("expected pack, index and lock writeouts, got %d", counter.writeouts.Load())
	case counter.fullDirs.Load() != 0:
		t.Fatal("ordered durability issued a full device flush")
	case counter.dirs.Load() != 2:
		t.Fatalf("expected the pack and ref directories written out, got %d", counter.dirs.Load())
	}
	gitFsck(t, repoDir, "--full", "--strict")
}

// TestPutTxRejectsInvalidDurability checks that a store with a durability
// it does not know refuses to write: PutTx fails with
// domain.ErrInvalidDurability, naming the value. Writing with a default
// instead would give guarantees the caller did not ask for.
func TestPutTxRejectsInvalidDurability(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := t.TempDir()
	if err := NewStore(repoDir).Init(ctx); err != nil {
		t.Fatal(err)
	}
	store := newDurabilityStore(repoDir, "fsync-always")
	tx := domain.Transaction{TxID: "01HDUR", Timestamp: 1, Collection: "users", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	_, err := store.PutTx(ctx, buildTxWrite(t, stream, tx))
	if !errors.Is(err, domain.ErrInvalidDurability) || !strings.Contains(err.Error(), "fsync-always") {
		t.Fatalf("expected ErrInvalidDurability naming the value, got %v", err)
	}
}

// TestPutTxSignedCommitIsDurable covers the commit written by `git
// commit-tree -S`: the staged trees must be published before git reads them
// and the commit object must be flushed before the ref moves.
func TestPutTxSignedCommitIsDurable(t *testing.T) {
	requireGit(t)
	keygen, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Skip("ssh-keygen not available for ssh commit signing")
	}
	keyDir := t.TempDir()
	key := filepath.Join(keyDir, "signing")
	if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-f", key).CombinedOutput(); err != nil {
		t.Skipf("ssh-keygen failed: %v %s", err, out)
	}

	counter := installSyncCounter(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := testRuntime.NewStore(repoDir, StoreOptions{SignCommits: true, Durability: domain.DurabilityFull})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{{"gpg.format", "ssh"}, {"user.signingkey", key}} {
		if out, err := exec.Command("git", "-C", repoDir, "config", kv[0], kv[1]).CombinedOutput(); err != nil {
			t.Fatalf("git config: %v %s", err, out)
		}
	}

	tx := domain.Transaction{TxID: "01HSIGNED", Timestamp: 1, Collection: "users", DocID: "s", Op: domain.TxOpPut, Snapshot: []byte(`{"s":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	res, err := store.PutTx(ctx, buildTxWrite(t, stream, tx))
	if err != nil {
		t.Fatalf("PutTx (signed): %v", err)
	}
	out, err := exec.Command("git", "-C", repoDir, "cat-file", "-p", res.CommitHash).Output()
	if err != nil || !strings.Contains(string(out), "gpgsig") {
		t.Fatalf("commit is not signed: %s (%v)", out, err)
	}
	if counter.externals.Load() != 1 {
		t.Fatalf("expected the signed commit object to be flushed once, got %d", counter.externals.Load())
	}
	gitFsck(t, repoDir, "--full")
}

// BenchmarkPutTxDurability measures one document put (stream + state, sharded
// layout) per op with each durability level and payload size.
//
// It reports allocations, the payload's throughput (b.SetBytes) and the p50
// and p90 latency of a write. bench/gate.conf runs it (50x): the
// performance gate compares it with main, so a slower write path at either
// durability shows up there.
func BenchmarkPutTxDurability(b *testing.B) {
	sizes := []int{1 << 10, 256 << 10}
	for _, mode := range []domain.Durability{domain.DurabilityRelaxed, domain.DurabilityFull} {
		for _, size := range sizes {
			b.Run(fmt.Sprintf("%s/payload=%dKiB", mode, size>>10), func(b *testing.B) {
				benchmarkPutTx(b, mode, size)
			})
		}
	}
}

// benchmarkPutTx times b.N puts of distinct documents at durability mode
// with a payload of about size bytes, each with its state entry and
// ExpectNoStream, like the first put of a document by the put service. The
// writes are encoded before the timer starts, so the timed loop is PutTx
// alone; latencies feed reportLatencyPercentiles.
//
// Time: O(N·w) | Space: O(N·x), where N is b.N, w the cost of one write and
// x the size of one encoded transaction (every write is built up front).
func benchmarkPutTx(b *testing.B, mode domain.Durability, size int) {
	ctx := context.Background()
	repoDir := b.TempDir()
	store := newDurabilityStore(repoDir, mode)
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	payload := benchmarkPayload(size)
	canonical, err := canonicaljson.Canonicalizer{}.Canonicalize(ctx, payload)
	if err != nil {
		b.Fatal(err)
	}
	writes := make([]doc.TxWrite, b.N)
	for i := range writes {
		tx := domain.Transaction{
			TxID: fmt.Sprintf("01HBENCH%08d", i), Timestamp: int64(i + 1), Collection: "bench",
			DocID: fmt.Sprintf("doc-%d", i), Op: domain.TxOpPut, Snapshot: canonical,
		}
		stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
		write := buildTxWrite(b, stream, tx)
		write.StatePath = domain.StatePath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
		write.StateTxBytes = write.TxBytes
		write.StateTxHash = write.TxHash
		write.StateTx = tx
		write.ExpectedStreamHead = doc.ExpectNoStream
		writes[i] = write
	}
	latencies := make([]time.Duration, len(writes))
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range writes {
		start := time.Now()
		if _, err := store.PutTx(ctx, writes[i]); err != nil {
			b.Fatalf("PutTx: %v", err)
		}
		latencies[i] = time.Since(start)
	}
	b.StopTimer()
	reportLatencyPercentiles(b, latencies)
}

// reportLatencyPercentiles adds p50/p90 per-op latency: medians are far more
// stable than means when other processes share the disk (fsync latency
// depends on everything queued on the device).
//
// It sorts a copy of latencies and reports nothing when there are none.
//
// Time: O(n·log n) | Space: O(n), where n is len(latencies).
func reportLatencyPercentiles(b *testing.B, latencies []time.Duration) {
	if len(latencies) == 0 {
		return
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) float64 {
		return float64(sorted[int(q*float64(len(sorted)-1))].Microseconds()) / 1000
	}
	b.ReportMetric(at(0.5), "p50-ms")
	b.ReportMetric(at(0.9), "p90-ms")
}

// benchmarkPayload returns a JSON object with one string field of repeated
// lorem ipsum, from size to size+26 bytes long for the sizes the benchmark
// uses: a payload whose size the benchmark controls.
//
// Time: O(s) | Space: O(s), where s is size.
func benchmarkPayload(size int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"content":"`)
	for sb.Len() < size-2 {
		sb.WriteString("lorem ipsum dolor sit amet ")
	}
	sb.WriteString(`"}`)
	return []byte(sb.String())
}
