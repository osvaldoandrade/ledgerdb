package gitrepo

import (
	"bytes"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// objectBatch is the object store of one write. Reads go to the repository;
// new objects are staged in memory and become visible together, as one pack,
// on publish (see packwrite.go). In synced durability the protocol is:
//
//  1. the ref lock of the write is created and its new value written out
//     (beginRefUpdate), before any object is published;
//  2. publish writes the pack and its index to temporary files and writes
//     them out (fsync; on darwin a plain fsync, which skips the expensive
//     drive-cache flush), then issues ONE write barrier (F_BARRIERFSYNC on
//     darwin; elsewhere each fsync already flushed the device): the objects
//     and the ref value are persisted before anything that follows, so a
//     crash can never expose a torn pack or a ref pointing at missing data;
//  3. the files are renamed into place and the pack directory written out;
//  4. the ref lock is renamed over the ref and, in full durability, the ref
//     directory gets the single full device flush of the write (F_FULLFSYNC
//     on darwin), which makes the whole write durable before PutTx returns.
//     Ordered durability writes the directory out instead (no device flush).
//
// Objects are written whole (no deltas) and are not looked up first: an
// object that already exists elsewhere is simply stored again, which is
// harmless (maintenance drops duplicates) and never depends on a loose copy
// an older writer may have left torn by a power loss.
//
// Invariants: known holds the hash of every object staged or tracked since
// the batch began, less the ones rolled back; pending holds the staged
// objects not published yet, each once; external the tracked objects not
// flushed yet. Reads see published objects only: a staged object cannot be
// read through the batch until publish.
// Concurrency: owned by one write, which holds the handle of its repository
// for the batch's whole life; not safe for concurrent use.
type objectBatch struct {
	storer.EncodedObjectStorer

	gitDir string
	// sync orders objects and the ref value before the ref moves (full and
	// ordered); full also flushes the device once the ref moved.
	sync bool
	full bool
	ops  durabilityOps

	known    map[plumbing.Hash]struct{}
	pending  []packObject
	external []plumbing.Hash
	// barriers counts the barriers publish issued, so the ref update knows
	// whether its lock content is already ordered.
	barriers int
	// packs lists the pack base paths published by this batch.
	packs []string
}

// durabilityOps are the flush primitives of a batch (platform specific); a
// runtime holds the ones its writes use, which tests replace to observe the
// protocol.
//
// Invariants: every field is set; platformDurabilityOps is the production
// table, and a test table counts the calls of the protocol.
// Concurrency: plain function values, read by every write of the runtime;
// replaced only before the writes that use them start.
type durabilityOps struct {
	// writeout pushes a file's data and metadata to the device, without
	// flushing the device's cache where the platform can tell the two apart.
	writeout func(*os.File) error
	// barrier orders every writeout before it ahead of every write after it,
	// through a file on the volume.
	barrier func(path string) error
	// dir writes out the entries of a directory (renames, new files).
	dir func(path string) error
	// external writes out an object file git created (a signed commit).
	external func(path string) error
	// fullDir makes a directory entry durable, device cache included.
	fullDir func(path string) error
}

// platformDurabilityOps are the flush primitives of this platform: what
// NewRuntime gives a runtime. Never assigned.
var platformDurabilityOps = durabilityOps{
	writeout: syncWriteout,
	barrier:  syncBarrier,
	dir:      syncDirWriteout,
	external: syncExternalObject,
	fullDir:  syncDirFull,
}

// newObjectBatch returns the object store of one write over st, flushing at
// the given durability with ops.
//
// Requires: durability was parsed (domain.ParseDurability); any value but
// relaxed syncs, and only full flushes the device.
//
// Time: O(1) | Space: O(1).
func newObjectBatch(st storer.EncodedObjectStorer, gitDir string, durability domain.Durability, ops durabilityOps) *objectBatch {
	return &objectBatch{
		EncodedObjectStorer: st,
		gitDir:              gitDir,
		sync:                durability != domain.DurabilityRelaxed,
		full:                durability == domain.DurabilityFull,
		ops:                 ops,
		known:               make(map[plumbing.Hash]struct{}),
	}
}

// SetEncodedObject stages obj and returns its hash. It is what writeBlob,
// writeTree and writeUnsignedCommit call through the storer interface.
//
// Guarantees: an object the batch already knows is not staged twice; a
// staged object's content hashes to its id, so a pack never stores an object
// under a wrong name.
// Errors: plumbing.ErrInvalidType for a delta object; "stage object <hash>:
// ..." wrapping an error reading obj, or saying that its content does not
// match its hash.
// Concurrency: see objectBatch.
//
// Time: O(s) | Space: O(s), where s is the size of obj: one copy and one
// SHA-1 of its content.
func (b *objectBatch) SetEncodedObject(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	if obj.Type() == plumbing.OFSDeltaObject || obj.Type() == plumbing.REFDeltaObject {
		return plumbing.ZeroHash, plumbing.ErrInvalidType
	}
	hash := obj.Hash()
	if _, ok := b.known[hash]; ok {
		return hash, nil
	}
	data, err := readObjectContent(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("stage object %s: %w", hash, err)
	}
	if objectID(obj.Type(), data) != hash {
		return plumbing.ZeroHash, fmt.Errorf("stage object %s: content does not match its hash", hash)
	}
	b.pending = append(b.pending, packObject{hash: hash, typ: obj.Type(), data: data})
	b.known[hash] = struct{}{}
	return hash, nil
}

// readObjectContent returns the whole content of obj, in a buffer sized
// from the size obj declares.
//
// Errors: the reader's errors, as they are; "read <n> bytes, object declares
// <size>" when the content and the declared size differ.
//
// Time: O(s) | Space: O(s), where s is the size of obj.
func readObjectContent(obj plumbing.EncodedObject) ([]byte, error) {
	reader, err := obj.Reader()
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	data := make([]byte, 0, obj.Size())
	buf := bytes.NewBuffer(data)
	if _, err := io.Copy(buf, reader); err != nil {
		return nil, err
	}
	if int64(buf.Len()) != obj.Size() {
		return nil, fmt.Errorf("read %d bytes, object declares %d", buf.Len(), obj.Size())
	}
	return buf.Bytes(), nil
}

// mark returns the staging position, for rollback.
//
// Time: O(1) | Space: O(1).
func (b *objectBatch) mark() int { return len(b.pending) }

// rollback drops the objects staged after mark (a write attempt that lost the
// compare-and-swap rebuilds its trees on the new base).
//
// Requires: mark came from b.mark, with no publish in between.
// Guarantees: the dropped objects are forgotten, so the next attempt stages
// them again if it needs them.
//
// Time: O(k) | Space: O(1), where k is the number of objects dropped.
func (b *objectBatch) rollback(mark int) {
	if mark >= len(b.pending) {
		return
	}
	for _, obj := range b.pending[mark:] {
		delete(b.known, obj.hash)
	}
	b.pending = b.pending[:mark]
}

// trackExternal registers an object written by another process (git
// commit-tree for signed commits) so publish also makes it durable.
//
// Time: O(1) | Space: O(1), amortized.
func (b *objectBatch) trackExternal(hash plumbing.Hash) {
	b.known[hash] = struct{}{}
	b.external = append(b.external, hash)
}

// loosePath returns where git stores hash as a loose object:
// objects/<first two hex digits>/<the other 38>.
//
// Time: O(1) | Space: O(1).
func (b *objectBatch) loosePath(hash plumbing.Hash) string {
	hex := hash.String()
	return filepath.Join(b.gitDir, "objects", hex[:2], hex[2:])
}

// publish makes every staged object visible (and ordered before what follows
// in synced durability). It must run before anything outside this batch reads
// the objects: before git commit-tree and before the ref moves.
//
// Guarantees: on success the staged objects are in one new pack (none when
// nothing was staged) and, when synced, the pack's barrier is counted and
// the tracked external objects and their directories are written out;
// nothing is left to publish. On error the staged objects stay staged.
// Errors: those of encodePack and writePackFiles; "sync object <hash>: ..."
// or "sync object directory: ..." wrapping the error of a flush primitive.
// Concurrency: see objectBatch.
//
// Time: O(S + e) | Space: O(S), where S is the total size of the staged
// objects and e the number of external objects.
func (b *objectBatch) publish() error {
	if len(b.pending) > 0 {
		files, err := encodePack(b.pending)
		if err != nil {
			return err
		}
		base, err := writePackFiles(b.gitDir, files, b.sync, b.ops)
		if err != nil {
			return err
		}
		if b.sync {
			b.barriers++
		}
		b.packs = append(b.packs, base)
		b.pending = nil
	}
	if b.sync && len(b.external) > 0 {
		dirs := make(map[string]struct{})
		for _, hash := range b.external {
			if err := b.ops.external(b.loosePath(hash)); err != nil {
				return fmt.Errorf("sync object %s: %w", hash, err)
			}
			dirs[filepath.Dir(b.loosePath(hash))] = struct{}{}
		}
		for dir := range dirs {
			if err := b.ops.dir(dir); err != nil {
				return fmt.Errorf("sync object directory: %w", err)
			}
		}
		if err := b.ops.dir(filepath.Join(b.gitDir, "objects")); err != nil {
			return fmt.Errorf("sync object directory: %w", err)
		}
	}
	b.external = b.external[:0]
	return nil
}

// discard drops staged objects that were never published (failed write).
//
// Time: O(1) | Space: O(1).
func (b *objectBatch) discard() {
	b.pending = nil
}

// syncDirWriteout flushes directory entries (renames, new files). Windows
// cannot fsync directories; NTFS journals metadata itself. Filesystems that do
// not support fsync on directories report EINVAL, which is not a failure.
//
// Errors: the error of opening dir, of the writeout (but EINVAL) or of
// closing it, as they are.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func syncDirWriteout(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = syncWriteout(d)
	closeErr := d.Close()
	if err != nil && !errors.Is(err, syscall.EINVAL) {
		return err
	}
	return closeErr
}

// syncExternalObject writes out an object file created by git itself. On
// Windows git creates objects read-only and FlushFileBuffers needs write
// access; there the commit-tree call is asked to fsync (core.fsync).
//
// Errors: the error of opening path, of the writeout or of closing it, as
// they are; unlike a directory, a file that cannot be synced is a failure.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func syncExternalObject(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = syncWriteout(f)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// syncDirFull makes the entries of dir durable, device cache included: on
// darwin os.File.Sync issues F_FULLFSYNC, elsewhere fsync. Windows cannot
// sync directories (NTFS journals metadata itself); filesystems that do not
// support it report EINVAL, which is not a failure.
//
// Errors: the error of opening dir, of the flush (but EINVAL) or of closing
// it, as they are.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func syncDirFull(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	closeErr := d.Close()
	if err != nil && !errors.Is(err, syscall.EINVAL) {
		return err
	}
	return closeErr
}

// objectID is the git object id of content. It uses the standard library
// SHA-1 (hardware accelerated): a consistency check of content we produced
// needs no collision detection, which costs several times more per byte.
//
// Time: O(s) | Space: O(1), where s is len(content).
func objectID(t plumbing.ObjectType, content []byte) plumbing.Hash {
	h := sha1.New() //nolint:gosec // git object ids are SHA-1
	_, _ = fmt.Fprintf(h, "%s %d\x00", t, len(content))
	_, _ = h.Write(content)
	var id plumbing.Hash
	copy(id[:], h.Sum(nil))
	return id
}
