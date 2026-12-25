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

func TestParseDurability(t *testing.T) {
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
func installSyncCounter(tb testing.TB) *syncCounter {
	tb.Helper()
	counter := &syncCounter{}
	previous := testRuntime.durability
	testRuntime.durability = counter.ops()
	tb.Cleanup(func() { testRuntime.durability = previous })
	return counter
}

func newTestBatch(t *testing.T, durability domain.Durability) (*objectBatch, *git.Repository, string) {
	t.Helper()
	dir := newBareRepo(t)
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	return newObjectBatch(repo.Storer, dir, durability, testRuntime.durability), repo, dir
}

func packFilesIn(t *testing.T, gitDir, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", pattern))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

// stagedTempFiles lists temporary files a batch may leave behind.
func stagedTempFiles(t *testing.T, gitDir string) []string {
	t.Helper()
	loose, err := filepath.Glob(filepath.Join(gitDir, "objects", "*", "tmp_obj_*"))
	if err != nil {
		t.Fatal(err)
	}
	return append(loose, packFilesIn(t, gitDir, "tmp_*")...)
}

func TestObjectBatchPublishesOnePack(t *testing.T) {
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

func TestEncodeEntryHeaderSizes(t *testing.T) {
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

func TestObjectBatchRelaxedNeverSyncs(t *testing.T) {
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
	store := newDurabilityStore(domain.DurabilityFull)
	if err := store.Init(ctx, repoDir); err != nil {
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

	put := newTestPutService(store, domain.HistoryModeAppend)
	if _, err := put.Put(ctx, repoDir, "users", "u1", []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := newTestGetService(store).Get(ctx, repoDir, "users", "u1")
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

func TestObjectBatchDiscardAndRollback(t *testing.T) {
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

func newDurabilityStore(mode domain.Durability) *Store {
	return testRuntime.NewStore(StoreOptions{HistoryMode: domain.HistoryModeAppend, Durability: mode})
}

func runDocLifecycle(t *testing.T, ctx context.Context, store *Store, repoDir string) {
	t.Helper()
	put := newTestPutService(store, domain.HistoryModeAppend)
	patch := newTestPatchService(store, store, domain.HistoryModeAppend)
	del := doc.NewDeleteService(store, store, txv3.Encoder{}, txv3.Decoder{}, hash.SHA256{},
		platform.RealClock{}, ident.NewULIDGenerator(), domain.StreamLayoutSharded, domain.HistoryModeAppend)
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("doc-%d", i)
		if _, err := put.Put(ctx, repoDir, "users", id, []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := patch.Patch(ctx, repoDir, "users", id, []byte(`[{"op":"add","path":"/p","value":true}]`)); err != nil {
			t.Fatalf("Patch: %v", err)
		}
	}
	if _, err := del.Delete(ctx, repoDir, "users", "doc-0"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

func TestPutTxDurabilityModesKeepRepositoryConsistent(t *testing.T) {
	requireGit(t)
	for _, mode := range []domain.Durability{domain.DurabilityFull, domain.DurabilityRelaxed} {
		t.Run(string(mode), func(t *testing.T) {
			counter := installSyncCounter(t)
			ctx := context.Background()
			repoDir := t.TempDir()
			store := newDurabilityStore(mode)
			if err := store.Init(ctx, repoDir); err != nil {
				t.Fatal(err)
			}
			runDocLifecycle(t, ctx, store, repoDir)

			gitFsck(t, repoDir, "--full", "--strict")
			if left := stagedTempFiles(t, repoDir); len(left) != 0 {
				t.Fatalf("temporary objects left behind: %v", left)
			}
			const writes = 7
			reflog, err := os.ReadFile(filepath.Join(repoDir, "logs", "refs", "heads", "main"))
			if err != nil || strings.Count(string(reflog), "ledgerdb tx ") != writes {
				t.Fatalf("expected %d reflog entries, got %q (%v)", writes, reflog, err)
			}
			got, err := newTestGetService(store).Get(ctx, repoDir, "users", "doc-1")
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
	store := newDurabilityStore(domain.DurabilityFull)
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	counter := installSyncCounter(t)
	counter.packDir = filepath.Join(repoDir, "objects", "pack")
	counter.lockPath = filepath.Join(repoDir, "refs", "heads", "main.lock")
	testRuntime.durability = counter.ops()

	tx := domain.Transaction{TxID: "01HORDER", Timestamp: 1, Collection: "users", DocID: "o", Op: domain.TxOpPut, Snapshot: []byte(`{"o":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	write := buildTxWrite(t, repoDir, stream, tx)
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
	store := newDurabilityStore(domain.DurabilityOrdered)
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	counter := installSyncCounter(t)
	counter.packDir = filepath.Join(repoDir, "objects", "pack")
	counter.lockPath = filepath.Join(repoDir, "refs", "heads", "main.lock")
	testRuntime.durability = counter.ops()
	tx := domain.Transaction{TxID: "01HORDERED", Timestamp: 1, Collection: "users", DocID: "o", Op: domain.TxOpPut, Snapshot: []byte(`{"o":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if _, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx)); err != nil {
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

func TestPutTxRejectsInvalidDurability(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	if err := NewStore().Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	store := newDurabilityStore("fsync-always")
	tx := domain.Transaction{TxID: "01HDUR", Timestamp: 1, Collection: "users", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	_, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx))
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
	store := testRuntime.NewStore(StoreOptions{SignCommits: true, Durability: domain.DurabilityFull})
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{{"gpg.format", "ssh"}, {"user.signingkey", key}} {
		if out, err := exec.Command("git", "-C", repoDir, "config", kv[0], kv[1]).CombinedOutput(); err != nil {
			t.Fatalf("git config: %v %s", err, out)
		}
	}

	tx := domain.Transaction{TxID: "01HSIGNED", Timestamp: 1, Collection: "users", DocID: "s", Op: domain.TxOpPut, Snapshot: []byte(`{"s":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	res, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx))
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

func benchmarkPutTx(b *testing.B, mode domain.Durability, size int) {
	ctx := context.Background()
	repoDir := b.TempDir()
	store := newDurabilityStore(mode)
	if err := store.Init(ctx, repoDir); err != nil {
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
		write := buildTxWrite(b, repoDir, stream, tx)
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

func benchmarkPayload(size int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"content":"`)
	for sb.Len() < size-2 {
		sb.WriteString("lorem ipsum dolor sit amet ")
	}
	sb.WriteString(`"}`)
	return []byte(sb.String())
}
