package objstore

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// newTestBatch returns an object batch at durability over a new, empty bare
// repository (gittest.NewBareRepo) opened with go-git, with that repository and its
// git directory. The batch uses the flush primitives of the platform; tests
// that count flushes replace batch.ops. Fails the test when the repository does
// not open.
//
// Time: O(1) | Space: O(1): one git init and one open on disk.
func newTestBatch(t *testing.T, durability domain.Durability) (*Batch, *git.Repository, string) {
	t.Helper()
	dir := gittest.NewBareRepo(t)
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	return NewBatch(repo.Storer, dir, durability, PlatformOps()), repo, dir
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
	counter := &gittest.SyncCounter{PackDir: filepath.Join(gitDir, "objects", "pack")}
	batch.Ops = syncOps(counter)

	first, err := WriteBlob(batch, []byte("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := WriteBlob(batch, []byte("beta"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WriteBlob(batch, []byte("alpha")); err != nil {
		t.Fatal(err)
	}
	if got := len(batch.pending); got != 2 {
		t.Fatalf("expected 2 staged objects (duplicate skipped), got %d", got)
	}
	if n := counter.Writeouts.Load(); n != 0 || len(gittest.PackFilesIn(t, gitDir, "*")) != 0 {
		t.Fatalf("objects reached the disk before publish (writeouts=%d)", n)
	}

	if err := batch.Publish(); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if counter.Writeouts.Load() != 2 || counter.Barriers.Load() != 1 || counter.Dirs.Load() != 1 {
		t.Fatalf("expected pack+index writeouts, one barrier and one directory sync; got writeouts=%d barriers=%d dirs=%d",
			counter.Writeouts.Load(), counter.Barriers.Load(), counter.Dirs.Load())
	}
	if counter.VisibleAtBarrier.Load() {
		t.Fatal("pack visible before the barrier")
	}
	packs, idxs := gittest.PackFilesIn(t, gitDir, "pack-*.pack"), gittest.PackFilesIn(t, gitDir, "pack-*.idx")
	if len(packs) != 1 || len(idxs) != 1 || len(batch.packs) != 1 {
		t.Fatalf("expected exactly one pack and index, got %v %v", packs, idxs)
	}
	if left := gittest.StagedTempFiles(t, gitDir); len(left) != 0 {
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
	if err := batch.Publish(); err != nil || counter.Barriers.Load() != 1 || len(gittest.PackFilesIn(t, gitDir, "pack-*.pack")) != 1 {
		t.Fatalf("empty publish: err=%v barriers=%d", err, counter.Barriers.Load())
	}
}

// TestEncodePackIndexMatchesGitIndexPack checks that EncodePack writes a
// pack git accepts (git index-pack --strict), under the name git gives it,
// and an index identical byte for byte to the one git writes for it; the
// objects include an empty blob, blobs at the size where an entry header
// grows (15 and 16 bytes), a large one and 300 more. An index git would not
// write could still read through go-git and yet break git's own tools on a
// ledger.
func TestEncodePackIndexMatchesGitIndexPack(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	var objects []PackObject
	add := func(typ plumbing.ObjectType, data string) {
		objects = append(objects, PackObject{Hash: plumbing.ComputeHash(typ, []byte(data)), Type: typ, Data: []byte(data)})
	}
	add(plumbing.BlobObject, "")
	add(plumbing.BlobObject, strings.Repeat("x", 15))
	add(plumbing.BlobObject, strings.Repeat("y", 16))
	add(plumbing.BlobObject, strings.Repeat("large document body ", 20000))
	for i := 0; i < 300; i++ {
		add(plumbing.BlobObject, fmt.Sprintf("blob number %d", i))
	}
	files, err := EncodePack(objects, PlatformOps())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	packPath := filepath.Join(dir, "test.pack")
	if err := os.WriteFile(packPath, files.pack, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := gitCommand(rt, "index-pack", "--strict", packPath).CombinedOutput()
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
	counter := &gittest.SyncCounter{}
	batch.Ops = syncOps(counter)
	if _, err := WriteBlob(batch, []byte("gamma")); err != nil {
		t.Fatal(err)
	}
	batch.TrackExternal(plumbing.NewHash(strings.Repeat("ab", 20)))
	if err := batch.Publish(); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if n := counter.Writeouts.Load() + counter.Barriers.Load() + counter.Dirs.Load() + counter.Externals.Load(); n != 0 {
		t.Fatalf("relaxed durability synced %d times", n)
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
	if _, err := WriteBlob(batch, []byte("kept")); err != nil {
		t.Fatal(err)
	}
	mark := batch.Mark()
	dropped, err := WriteBlob(batch, []byte("dropped"))
	if err != nil {
		t.Fatal(err)
	}
	batch.Rollback(mark)
	if len(batch.pending) != 1 {
		t.Fatalf("rollback kept %d objects, want 1", len(batch.pending))
	}
	// A rolled back object can be staged again.
	if _, err := WriteBlob(batch, []byte("dropped")); err != nil || len(batch.pending) != 2 {
		t.Fatalf("restage after rollback: %v (%d staged)", err, len(batch.pending))
	}
	batch.discard()
	if err := batch.Publish(); err != nil {
		t.Fatal(err)
	}
	if n := len(gittest.PackFilesIn(t, gitDir, "*")); n != 0 {
		t.Fatalf("discarded objects were published (%d pack files)", n)
	}
	_ = dropped
}

// lyingObject is an object that answers another id than its content has.
type lyingObject struct {
	plumbing.MemoryObject
	claims plumbing.Hash
}

// Hash returns the id the object claims.
func (o *lyingObject) Hash() plumbing.Hash { return o.claims }

// TestBatchNamesItsObjectsItself checks how a batch names what it stages.
// An object the batch made (NewEncodedObject) is named by the batch, once,
// from the buffer it keeps: the id is git's, the bytes go to the pack
// without a copy, and writing more into the object afterwards cannot reach
// them. An object from elsewhere is still copied and checked: one that
// claims an id its content does not have is refused.
func TestBatchNamesItsObjectsItself(t *testing.T) {
	t.Parallel()
	batch, _, _ := newTestBatch(t, domain.DurabilityRelaxed)

	content := []byte(strings.Repeat("ledger ", 300))
	blobHash, err := WriteBlob(batch, content)
	if err != nil || blobHash != plumbing.ComputeHash(plumbing.BlobObject, content) {
		t.Fatalf("writeBlob = %s, %v; want git's id %s", blobHash, err, plumbing.ComputeHash(plumbing.BlobObject, content))
	}
	tree := &object.Tree{Entries: []object.TreeEntry{{Name: "f", Mode: 0o100644, Hash: blobHash}}}
	treeHash, err := WriteTree(batch, tree)
	if err != nil {
		t.Fatal(err)
	}
	reference := &plumbing.MemoryObject{}
	if err := tree.Encode(reference); err != nil {
		t.Fatal(err)
	}
	if treeHash != reference.Hash() {
		t.Fatalf("writeTree = %s, want git's id %s", treeHash, reference.Hash())
	}
	if len(batch.pending) != 2 || batch.pending[0].Hash != blobHash || !bytes.Equal(batch.pending[0].Data, content) {
		t.Fatalf("staged %d objects; the first is %s", len(batch.pending), batch.pending[0].Hash)
	}

	// The batch owns the buffer of an object it staged.
	own := batch.NewEncodedObject()
	own.SetType(plumbing.BlobObject)
	w, err := own.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	ownHash, err := batch.SetEncodedObject(own)
	if err != nil || ownHash != plumbing.ComputeHash(plumbing.BlobObject, []byte("first")) || own.Hash() != ownHash {
		t.Fatalf("SetEncodedObject = %s, %v; the object answers %s", ownHash, err, own.Hash())
	}
	if _, err := w.Write([]byte(" and more")); err != nil {
		t.Fatal(err)
	}
	if staged := batch.pending[len(batch.pending)-1]; string(staged.Data) != "first" {
		t.Fatalf("a write after staging reached the staged bytes: %q", staged.Data)
	}

	// An object from elsewhere is checked.
	honest := &plumbing.MemoryObject{}
	honest.SetType(plumbing.BlobObject)
	_, _ = honest.Write([]byte("from elsewhere"))
	if got, err := batch.SetEncodedObject(honest); err != nil || got != plumbing.ComputeHash(plumbing.BlobObject, []byte("from elsewhere")) {
		t.Fatalf("an object of go-git's own: %s, %v", got, err)
	}
	lying := &lyingObject{claims: gittest.HashOf(9)}
	lying.SetType(plumbing.BlobObject)
	_, _ = lying.Write([]byte("something else"))
	staged := len(batch.pending)
	if _, err := batch.SetEncodedObject(lying); err == nil || err.Error() != "stage object "+gittest.HashOf(9).String()+": content does not match its hash" {
		t.Fatalf("an object that claims another id: %v", err)
	}
	if len(batch.pending) != staged {
		t.Fatal("the object that was refused was staged")
	}
	delta := batch.NewEncodedObject()
	delta.SetType(plumbing.REFDeltaObject)
	if _, err := batch.SetEncodedObject(delta); err != plumbing.ErrInvalidType {
		t.Fatalf("a delta object: %v, want plumbing.ErrInvalidType", err)
	}
}

// TestFlushPathKeepsTheTextOfAFailedFlush pins the error of a flush of a
// sync that fails, whichever primitive of the runtime performed it: the text
// a failed os.File.Sync always gave here, "sync <file>: sync <file>:
// <cause>", with the cause still matched; a file that is gone is reported
// as os.Open reports it, which the callers read as "packed meanwhile".
func TestFlushPathKeepsTheTextOfAFailedFlush(t *testing.T) {
	t.Parallel()
	name := filepath.Join(t.TempDir(), "object")
	if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("device gone")
	want := fmt.Sprintf("sync %s: sync %s: device gone", name, name)
	for label, flush := range map[string]func(*os.File) error{
		"a primitive that returns the cause bare":           func(*os.File) error { return cause },
		"a primitive that words it as os.File.Sync does":    func(f *os.File) error { return &os.PathError{Op: "sync", Path: f.Name(), Err: cause} },
		"a primitive that wraps what os.File.Sync returned": func(f *os.File) error { return fmt.Errorf("%w", &os.PathError{Op: "sync", Path: f.Name(), Err: cause}) },
	} {
		if err := FlushPath(name, flush); err == nil || err.Error() != want || !errors.Is(err, cause) {
			t.Errorf("%s: %v; want %q, matching its cause", label, err, want)
		}
	}
	flushed := 0
	if err := FlushPath(name, func(*os.File) error { flushed++; return nil }); err != nil || flushed != 1 {
		t.Fatalf("a flush that succeeds: %v after %d call(s)", err, flushed)
	}
	if err := FlushPath(name+".gone", func(*os.File) error { flushed++; return nil }); !errors.Is(err, os.ErrNotExist) || flushed != 1 {
		t.Fatalf("a file that is gone: %v after %d call(s); want os.ErrNotExist and no flush", err, flushed)
	}
}
