package objstore

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Batch is the object store of one write. Reads go to the repository;
// new objects are staged in memory and become visible together, as one pack,
// on Publish (see packwrite.go). Where Publish stands in the order a synced
// write gives its flushes, after the ref lock is written out
// (BeginRefUpdate) and before the ref moves (RefTxn.Commit), is in the
// package comment, under Durability.
//
// Objects are written whole (no deltas) and are not looked up first: an
// object that already exists elsewhere is simply stored again, which is
// harmless (maintenance drops duplicates) and never depends on a loose copy
// an older writer may have left torn by a power loss.
//
// The batch makes the objects it is asked to store itself (NewEncodedObject
// returns a stagedObject): the writer fills its buffer once, and the batch
// takes that buffer and the id it computed from it, so an object is copied
// once and hashed once on its way to the pack.
//
// Invariants: known holds the hash of every object staged or tracked since
// the batch began, less the ones rolled back; pending holds the staged
// objects not published yet, each once; external the tracked objects not
// flushed yet. Reads see published objects only: a staged object cannot be
// read through the batch until Publish.
// Concurrency: owned by one write, which holds the handle of its repository
// for the batch's whole life; not safe for concurrent use.
type Batch struct {
	storer.EncodedObjectStorer

	gitDir string
	// Sync orders objects and the ref value before the ref moves (full and
	// ordered); Full also flushes the device once the ref moved; Ops is
	// the table of the runtime the batch flushes and compresses with.
	// NewBatch sets the three and nothing changes them: the write that
	// owns the batch reads them, to move its ref as durably as it stored
	// its objects.
	Sync bool
	Full bool
	// barriers counts the barriers Publish issued, so the ref update knows
	// whether its lock content is already ordered. It shares a word with
	// the two flags, so the table, which grew by the deflate states, left
	// the batch in the size class it had.
	barriers int32
	Ops      Ops

	known    map[plumbing.Hash]struct{}
	pending  []PackObject
	external []plumbing.Hash
	// hasher names the objects the batch stages, with one SHA-1 state for
	// them all.
	hasher objectHasher
	// packs lists the pack base paths published by this batch. Only a
	// test reads it: TestObjectBatchPublishesOnePack.
	packs []string
}

// Ops is what the object store needs of the process that owns it, which
// this package keeps none of: the flush primitives of the platform, which
// a batch, a ref update and a pack merge flush with, and the deflate
// states the packs written with the table share. The runtime of the
// adapter (gitrepo.Runtime) holds the table its writes use and passes it to
// every call that flushes or writes a pack, which is where tests replace a
// primitive to observe the protocol.
//
// Invariants: every field is set: a table comes from PlatformOps, and a
// test changes the primitives of one. A copy of a table shares the deflate
// states of the table it was copied from.
// Concurrency: the primitives are plain function values, read by every
// write of the runtime that holds the table and replaced only before the
// writes that use them start; the deflate states are pooled, for any
// number of writes at once.
type Ops struct {
	// Writeout pushes a file's data and metadata to the device, without
	// flushing the device's cache where the platform can tell the two apart.
	Writeout func(*os.File) error
	// Barrier orders every writeout before it ahead of every write after it,
	// through a file on the volume.
	Barrier func(path string) error
	// Dir writes out the entries of a directory (renames, new files).
	Dir func(path string) error
	// External writes out an object file git created (a signed commit).
	External func(path string) error
	// FullDir makes a directory entry durable, device cache included.
	FullDir func(path string) error
	// deflaters pools the deflate states (*zlib.Writer, see newDeflater) of
	// the packs written with the table: one per pack being encoded, so the
	// writes of a runtime make as many states as run at once, and the
	// states live and die with the runtime that holds the table.
	deflaters *sync.Pool
}

// PlatformOps returns the table of this platform, with deflate states of
// its own: what gitrepo.NewRuntime gives a runtime. The full flush of a
// directory is the one the whole module shares (platform.SyncDir).
//
// Guarantees: two tables it returned share nothing, so two runtimes pool
// their deflate states apart.
// Why a function and not a variable: an exported variable can be assigned
// from anywhere in the module, and the deflate states must belong to the
// one runtime that asked for the table.
//
// Time: O(1) | Space: O(1): the empty pool.
func PlatformOps() Ops {
	return Ops{
		Writeout:  syncWriteout,
		Barrier:   syncBarrier,
		Dir:       syncDirWriteout,
		External:  syncExternalObject,
		FullDir:   platform.SyncDir,
		deflaters: &sync.Pool{New: newDeflater},
	}
}

// newDeflater makes a deflate state for the pool of a table. Level 1 (best
// speed) is git's default for loose objects (core.looseCompression);
// maintenance recompresses.
//
// Why pooled: a state holds the tables and the window of the compressor,
// hundreds of kilobytes that zlib allocates on first use: one per pack
// would dominate the allocations of a write.
func newDeflater() any {
	zw, _ := zlib.NewWriterLevel(nil, zlib.BestSpeed) // the level is valid: no error
	return zw
}

// NewBatch returns the object store of one write over st, flushing at
// the given durability with ops.
//
// Requires: durability was parsed (domain.ParseDurability); any value but
// relaxed syncs, and only full flushes the device.
func NewBatch(st storer.EncodedObjectStorer, gitDir string, durability domain.Durability, ops Ops) *Batch {
	return &Batch{
		EncodedObjectStorer: st,
		gitDir:              gitDir,
		Sync:                durability != domain.DurabilityRelaxed,
		Full:                durability == domain.DurabilityFull,
		Ops:                 ops,
		known:               make(map[plumbing.Hash]struct{}),
	}
}

// stagedObject is an object a batch hands a writer to fill
// (Batch.NewEncodedObject): its type and its content, in memory. It is
// go-git's plumbing.EncodedObject for the encoders of trees and commits and
// for WriteBlob, which set the type and write the content.
//
// Invariants: hash is what Hash answers once hashed is set. The batch sets
// both when it stages the object, from the content as it is then, and the
// buffer it took is never written again (a later Write copies it first).
// Concurrency: belongs to the write that asked for it.
type stagedObject struct {
	typ    plumbing.ObjectType
	data   []byte
	hash   plumbing.Hash
	hashed bool
}

// Hash returns the git id of the object: the one the batch gave it when it
// staged it, or else the id of what was written so far (objectID), which is
// then kept.
//
// Time: O(s) the first time, O(1) after | Space: O(1), where s is the size
// of the content.
func (o *stagedObject) Hash() plumbing.Hash {
	if !o.hashed {
		o.hash, o.hashed = objectID(o.typ, o.data), true
	}
	return o.hash
}

// Type returns the type of the object.
func (o *stagedObject) Type() plumbing.ObjectType { return o.typ }

// SetType sets the type of the object.
func (o *stagedObject) SetType(t plumbing.ObjectType) { o.typ = t }

// Size returns the number of bytes written so far.
func (o *stagedObject) Size() int64 { return int64(len(o.data)) }

// SetSize does nothing: the size of the object is that of its content.
func (o *stagedObject) SetSize(int64) {}

// Reader returns a reader of the content written so far.
func (o *stagedObject) Reader() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(o.data)), nil
}

// Writer returns the object itself: Write appends to its content.
func (o *stagedObject) Writer() (io.WriteCloser, error) { return o, nil }

// Write appends p to the content of the object.
//
// Time: O(len(p)) amortized | Space: O(len(p)).
func (o *stagedObject) Write(p []byte) (int, error) {
	o.data = append(o.data, p...)
	return len(p), nil
}

// Close does nothing: the content is in memory.
func (o *stagedObject) Close() error { return nil }

// NewEncodedObject returns an empty object of the batch for a writer to
// fill and hand back to SetEncodedObject. It shadows the storer's, whose
// objects the batch would have to copy and hash a second time.
func (b *Batch) NewEncodedObject() plumbing.EncodedObject { return new(stagedObject) }

// SetEncodedObject stages obj and returns its hash. It is what WriteBlob,
// WriteTree and the commit writer of the store call through the storer
// interface.
//
// Guarantees: an object the batch already knows is not staged twice; a
// staged object's content hashes to its id, so a pack never stores an object
// under a wrong name. For an object of the batch's own (NewEncodedObject)
// that holds by construction: the id is computed here, once, from the
// buffer the batch keeps, which nothing writes to afterwards. An object
// from elsewhere is copied, and its content checked against the id it
// claims.
// Errors: plumbing.ErrInvalidType for a delta object; an error reading obj,
// wrapped, or one saying that its content does not match its hash, each
// naming the object.
// Concurrency: see Batch.
//
// Time: O(s) | Space: O(1) for an object of the batch's own, O(s) for
// another, where s is the size of obj: one SHA-1 of its content, and for
// another object one copy and one SHA-1 more.
func (b *Batch) SetEncodedObject(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	typ := obj.Type()
	if typ == plumbing.OFSDeltaObject || typ == plumbing.REFDeltaObject {
		return plumbing.ZeroHash, plumbing.ErrInvalidType
	}
	staged, own := obj.(*stagedObject)
	if own {
		// The id is the batch's, whatever the object answered before; the
		// cap keeps a later Write out of the buffer the batch takes.
		staged.data = staged.data[:len(staged.data):len(staged.data)]
		staged.hash, staged.hashed = b.hasher.id(typ, staged.data), true
	}
	hash := obj.Hash()
	if _, ok := b.known[hash]; ok {
		return hash, nil
	}
	var data []byte
	if own {
		data = staged.data
	} else {
		var err error
		if data, err = readObjectContent(obj); err != nil {
			return plumbing.ZeroHash, fmt.Errorf("stage object %s: %w", hash, err)
		}
		if b.hasher.id(typ, data) != hash {
			return plumbing.ZeroHash, fmt.Errorf("stage object %s: content does not match its hash", hash)
		}
	}
	b.pending = append(b.pending, PackObject{Hash: hash, Type: typ, Data: data})
	b.known[hash] = struct{}{}
	return hash, nil
}

// readObjectContent returns the whole content of obj, in a buffer sized
// from the size obj declares.
//
// Errors: the reader's errors, as they are; one without a cause when the
// content and the declared size differ.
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

// Mark returns the staging position, for Rollback.
func (b *Batch) Mark() int { return len(b.pending) }

// Rollback drops the objects staged after mark (a write attempt that lost the
// compare-and-swap rebuilds its trees on the new base).
//
// Requires: mark came from b.Mark, and nothing was staged after a Publish
// that followed it.
// Guarantees: the dropped objects are forgotten, so the next attempt stages
// them again if it needs them. A Publish since the mark left nothing staged,
// and nothing is dropped then: what it published stays known, and the next
// attempt does not store it again.
//
// Time: O(k) | Space: O(1), where k is the number of objects dropped.
func (b *Batch) Rollback(mark int) {
	if mark >= len(b.pending) {
		return
	}
	for _, obj := range b.pending[mark:] {
		delete(b.known, obj.Hash)
	}
	b.pending = b.pending[:mark]
}

// TrackExternal registers an object written by another process (git
// commit-tree for signed commits) so Publish also makes it durable.
func (b *Batch) TrackExternal(hash plumbing.Hash) {
	b.known[hash] = struct{}{}
	b.external = append(b.external, hash)
}

// loosePath returns where git stores hash as a loose object:
// objects/<first two hex digits>/<the other 38>.
func (b *Batch) loosePath(hash plumbing.Hash) string {
	hex := hash.String()
	return filepath.Join(b.gitDir, "objects", hex[:2], hex[2:])
}

// Publish makes every staged object visible (and ordered before what follows
// in synced durability). It must run before anything outside this batch reads
// the objects: before git commit-tree and before the ref moves.
//
// Guarantees: on success the staged objects are in one new pack (none when
// nothing was staged) and, when synced, the pack's barrier is counted and
// the tracked external objects and their directories are written out;
// nothing is left to publish. When the pack fails the staged objects stay
// staged (a pack whose directory could not be written out is in place all
// the same, and publishing again writes the same files under the same
// name); a failed flush of an external object comes after the staged
// objects were published.
// Errors: those of EncodePack and WritePackFiles; the error of a flush
// primitive, wrapped under the step that failed, the object or its
// directory (pinned by TestBatchPublishReportsAnExternalObjectItCannotFlush).
// Concurrency: see Batch.
//
// Time: O(S + n·log n + e) | Space: O(S + n + e), where S is the total size
// of the staged objects, n their number, which the index of the pack sorts,
// and e the number of external objects.
func (b *Batch) Publish() error {
	if len(b.pending) > 0 {
		files, err := EncodePack(b.pending, b.Ops)
		if err != nil {
			return err
		}
		base, err := WritePackFiles(b.gitDir, files, b.Sync, b.Ops)
		if err != nil {
			return err
		}
		if b.Sync {
			b.barriers++
		}
		b.packs = append(b.packs, base)
		b.pending = nil
	}
	if b.Sync && len(b.external) > 0 {
		dirs := make(map[string]struct{})
		for _, hash := range b.external {
			if err := b.Ops.External(b.loosePath(hash)); err != nil {
				return fmt.Errorf("sync object %s: %w", hash, err)
			}
			dirs[filepath.Dir(b.loosePath(hash))] = struct{}{}
		}
		for dir := range dirs {
			if err := b.Ops.Dir(dir); err != nil {
				return fmt.Errorf("sync object directory: %w", err)
			}
		}
		if err := b.Ops.Dir(filepath.Join(b.gitDir, "objects")); err != nil {
			return fmt.Errorf("sync object directory: %w", err)
		}
	}
	b.external = b.external[:0]
	return nil
}

// discard drops staged objects that were never published. Only a test
// calls it: TestObjectBatchDiscardAndRollback pins that a discarded batch
// publishes nothing. A write that fails drops its batch whole, and nothing
// else holds the objects.
func (b *Batch) discard() {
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
// access; there the commit-tree call is asked to fsync (core.fsync,
// gitexec.FsyncObject).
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

// objectHasher computes git object ids with one SHA-1 state and one
// scratch buffer, so that the objects of a write cost no allocation to
// name. It uses the standard library SHA-1 (hardware accelerated): naming
// content this process produced needs no collision detection, which costs
// several times more per byte.
//
// Invariants: the zero value is ready; sha is made on first use.
// Concurrency: not safe for concurrent use; a batch owns one.
type objectHasher struct {
	sha hash.Hash
	// scratch holds the header "<type> <size>\x00" of the object being
	// named (at most 31 bytes), then the 20 bytes of its sum.
	scratch [52]byte
}

// id returns the git object id of content as an object of type t: the SHA-1
// of the header "<type> <size>\x00" followed by content.
//
// Time: O(s) | Space: O(1), where s is len(content).
func (h *objectHasher) id(t plumbing.ObjectType, content []byte) plumbing.Hash {
	if h.sha == nil {
		h.sha = sha1.New() //nolint:gosec // git object ids are SHA-1
	}
	h.sha.Reset()
	header := append(h.scratch[:0], t.String()...)
	header = append(header, ' ')
	header = strconv.AppendInt(header, int64(len(content)), 10)
	_, _ = h.sha.Write(append(header, 0))
	_, _ = h.sha.Write(content)
	var id plumbing.Hash
	copy(id[:], h.sha.Sum(h.scratch[32:32]))
	return id
}

// objectID is the git object id of content, for the callers that name one
// object and keep no hasher.
//
// Time: O(s) | Space: O(1), where s is len(content).
func objectID(t plumbing.ObjectType, content []byte) plumbing.Hash {
	var h objectHasher
	return h.id(t, content)
}

// FlushPath opens the file name and flushes it with flush, a primitive of
// the runtime: its writeout, or its flush to the device.
//
// Errors: the error of opening it (matching os.ErrNotExist when it is
// gone); "sync <name>: ..." wrapping the flush's error, which reads "sync
// <name>: <cause>" whatever the primitive, as os.File.Sync words it; the
// error of closing it.
// Why the wrapping of a bare cause: a primitive returns the cause alone or
// as os.File.Sync words it, and a failed flush reads the same either way
// (pinned by TestFlushPathKeepsTheTextOfAFailedFlush).
//
// Time: O(1) | Space: O(1): one open, one flush and one close.
func FlushPath(name string, flush func(*os.File) error) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	flushErr := flush(f)
	closeErr := f.Close()
	if flushErr != nil {
		var pathErr *os.PathError
		if !errors.As(flushErr, &pathErr) {
			flushErr = &os.PathError{Op: "sync", Path: name, Err: flushErr}
		}
		return fmt.Errorf("sync %s: %w", name, flushErr)
	}
	return closeErr
}

// WriteBlob stores data as a blob through s and returns its id.
//
// Errors: an error of the object's writer, wrapped; the errors of
// s.SetEncodedObject, as they are.
//
// Time: O(d) | Space: O(d), where d is len(data).
func WriteBlob(s storer.EncodedObjectStorer, data []byte) (plumbing.Hash, error) {
	obj := s.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if _, err := io.Copy(writer, bytes.NewReader(data)); err != nil {
		_ = writer.Close()
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if err := writer.Close(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	return s.SetEncodedObject(obj)
}

// WriteTree stores tree through s and returns its id.
//
// Requires: tree's entries are sorted in git's order (object.TreeEntrySorter).
// Errors: go-git's error of encoding the tree, wrapped; the errors of
// s.SetEncodedObject, as they are.
//
// Time: O(e) | Space: O(e), where e is the number of entries.
func WriteTree(s storer.EncodedObjectStorer, tree *object.Tree) (plumbing.Hash, error) {
	obj := s.NewEncodedObject()
	if err := tree.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode tree: %w", err)
	}
	return s.SetEncodedObject(obj)
}
