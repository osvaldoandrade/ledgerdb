package packread

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
)

// The sentinels of a failed lookup. Their texts reach users inside wrapped
// errors, and callers classify with them (the git adapter with ErrNotFound),
// so neither changes.
var (
	// ErrNotFound reports that no pack holds the object. Object and the
	// search return it bare, so a miss carries no pack name.
	ErrNotFound = errors.New("packread: object not found")
	// ErrUnsupported reports data this reader does not handle (index
	// version 1, a pack version other than 2 and 3, an object above
	// maxObjectSize, a delta base outside the packs); callers should read
	// the object another way.
	ErrUnsupported = errors.New("packread: unsupported")

	// errCorrupt marks invalid pack or index data. It is unexported so that
	// only this package makes errors IsCorrupt matches: another error with
	// the same text is not one.
	//
	// Why an error made with it carries its cause with %v, in the text and
	// out of the chain, where %w would keep it: errors.Is must see the
	// corruption alone. A cause such as io.EOF, io.ErrUnexpectedEOF or a
	// *fs.PathError would let a caller take damaged data for the end of a
	// stream or for a missing file (Object itself retries on
	// os.ErrNotExist, taking it for a deleted pack), and an error must
	// never be two classes at once (see the package comment).
	errCorrupt = errors.New("packread: corrupt pack data")
)

// IsCorrupt reports whether err, or an error it wraps, comes from invalid
// pack or index data. Such an error is never ErrNotFound nor ErrUnsupported:
// a damaged pack must not pass for a missing object.
//
// Kept for its pins: no production code calls it, since the git adapter
// tells ErrNotFound from every other error and hands the others to go-git.
// The tests pin the three classes through it (charWantError,
// TestCharSentinelsAndClassification), and it is the one way a caller
// outside the package can tell damaged data from unsupported data.
func IsCorrupt(err error) bool { return errors.Is(err, errCorrupt) }

// corruptText is a corruption error whose text has no variable part. It
// reads and matches as fmt.Errorf("%w: "+text, errCorrupt) would: the same
// text, and errors.Is finds errCorrupt through Unwrap.
//
// Concurrency: an immutable string; safe from any goroutine.
// Why constants of a type rather than variables made by fmt.Errorf: a
// function that returns a constant allocates nothing and stays cheap enough
// for the compiler to inline it (entrySize and ofsDistance, which decode
// every entry read), and constants need no initialization, which would run
// at the start of every process that links the package.
type corruptText string

// Error returns errCorrupt's text, then e's.
func (e corruptText) Error() string { return errCorrupt.Error() + ": " + string(e) }

// Unwrap returns errCorrupt, which IsCorrupt matches.
func (e corruptText) Unwrap() error { return errCorrupt }

// The bounds that keep a damaged or hostile pack from exhausting memory,
// time or file descriptors.
const (
	// maxObjectSize bounds what the reader inflates in memory (512 MiB);
	// larger objects are ErrUnsupported, left to the caller's streaming
	// reader.
	maxObjectSize = 512 << 20
	// maxDeltaDepth bounds the deltas resolve walks down before it meets a
	// whole object or a cached base. git writes chains of at most 4095
	// deltas, so a longer walk is a corrupt pack, or a REF_DELTA that names
	// itself.
	maxDeltaDepth = 10000
	// maxOpenPacks bounds the packs whose files stay open.
	maxOpenPacks = 32
	// defaultBaseCacheBytes bounds the cache of inflated delta bases
	// (32 MiB).
	defaultBaseCacheBytes = 32 << 20
)

// Object is an object read from a pack: its id, its type and its whole
// inflated content. It implements go-git's plumbing.EncodedObject, which the
// git adapter hands to go-git to decode commits and trees.
//
// Invariants: data is never modified, by this package or by a caller. It may
// be shared with the base cache and with other Objects of the same id, so a
// write through Bytes would change what later reads return.
// Concurrency: immutable; safe to read from any goroutine.
// Why read only: the setters and Writer of EncodedObject serve objects being
// built; a packed object is already stored, so they do nothing or fail.
type Object struct {
	hash plumbing.Hash
	typ  plumbing.ObjectType
	data []byte
}

// Hash returns the id the object was looked up with. The content is not
// hashed to check it: the reader trusts the index, as git and go-git do.
func (o *Object) Hash() plumbing.Hash { return o.hash }

// Type returns the object's type: commit, tree, blob or tag, never a delta.
func (o *Object) Type() plumbing.ObjectType { return o.typ }

// SetType does nothing: a packed object keeps its type.
func (o *Object) SetType(plumbing.ObjectType) {}

// Size returns the length of the inflated content in bytes.
func (o *Object) Size() int64 { return int64(len(o.data)) }

// SetSize does nothing: a packed object keeps its size.
func (o *Object) SetSize(int64) {}

// Reader returns a new reader at the first byte of the content, which it
// shares. It never fails, and its Close does nothing.
func (o *Object) Reader() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(o.data)), nil
}

// Writer always fails with "packread: object is read only".
func (o *Object) Writer() (io.WriteCloser, error) {
	return nil, errors.New("packread: object is read only")
}

// Bytes returns the content itself, not a copy; the caller must not modify
// it.
func (o *Object) Bytes() []byte { return o.data }

// Reader serves the objects of the packs of one objects/pack directory.
//
// It lists the directory on the first lookup, and again when a lookup misses
// and the directory changed. It opens a pack's files only when a lookup needs
// them: the index when a lookup searches the pack, the pack when an object is
// read from it. At most maxOpenPacks packs keep their files open; the least
// recently used closes first.
//
// Invariants: packs holds one entry per pack-*.idx with its .pack found by
// the last listing, less those found deleted since; open counts the packs
// whose index is open; scanned is false only while packs is empty; a pack
// that leaves packs leaves no base in bases (forget, or Close, which clears
// both).
// Concurrency: safe for concurrent use. Every method holds mu for its whole
// run, so the lookups of one Reader are serialized.
// Why one mutex: a lookup takes microseconds, and almost every lookup
// changes the state it reads (the recency order, the open files, the
// caches, the scratch buffers of the indexes and the zlib state the packs
// share).
// Why no context: go-git's object storer interface, which the git adapter
// implements with this reader, passes none; the bounds on objects and
// delta chains bound a lookup instead.
type Reader struct {
	packDir string // objects/pack; set by NewReader and never changed

	mu      sync.Mutex
	scanned bool       // packs reflects a listing
	stamp   string     // name, index size and modification time of every pack of the last listing
	packs   []*pack    // most recently used first
	open    int        // packs whose index is open
	tick    uint64     // use counter; openIndex stamps a pack's lastUse with it
	bases   *baseCache // inflated delta bases, shared by every pack
	zlib    inflater   // the zlib state every entry of every pack is inflated through

	// The pack directory's modification time at the last listing, and when
	// that listing ran: an unchanged directory is not listed again (see
	// rescan).
	dirModTime time.Time
	scanTime   time.Time

	// openIndexHook, which only tests set, runs before an index is opened,
	// with the name of its pack.
	openIndexHook func(name string)
}

// dirSettle is how long after a directory change a listing must run before
// the directory's modification time alone proves nothing changed since:
// filesystems with coarse timestamps can change it twice within one tick.
const dirSettle = 2 * time.Second

// maxRescans bounds how often one lookup lists the pack directory again. A
// rescan follows a miss only when the set of packs changed since the last
// listing, so the bound is reached only while packs keep being replaced.
const maxRescans = 8

// pack is one pack of the directory: its name, and its index and pack files
// while they are open.
//
// Invariants: data is open only while idx is; both are nil while the pack's
// files are closed (not opened yet, or evicted). A closed pack keeps its
// cached bases: git names a pack after its content, so the same pack reopens
// with the same entries at the same offsets. A pack found deleted, or whose
// open index was rewritten in place, loses them (forget).
type pack struct {
	name    string     // pack-<hash>, without extension
	idx     *packIndex // nil while closed
	data    *packFile  // nil while closed or not read from yet
	lastUse uint64     // Reader.tick when a lookup last used the pack
}

// NewReader returns a reader for the packs under objectsDir/pack. Nothing is
// read or opened until the first lookup.
func NewReader(objectsDir string) *Reader {
	return &Reader{
		packDir: filepath.Join(objectsDir, "pack"),
		bases:   newBaseCache(defaultBaseCacheBytes),
	}
}

// Object returns the object h, inflated, with its deltas applied.
//
// Guarantees: the result's Hash is h, and its Type is never a delta.
// Errors: ErrNotFound, bare, when no pack holds h, even after listing the
// directory again because it changed; locate's other errors, as they are
// (listing the directory; opening an index, ErrUnsupported for a version 1
// index; reading one, which search wraps); ErrUnsupported or a corruption
// error of h's entry, wrapped with h and the pack's name.
// Concurrency: holds r.mu for the whole lookup.
// Why it retries: a repack or a compaction can delete a pack after a listing
// and before its files are opened. The object is then in the pack that
// replaced it, so a vanished file (os.ErrNotExist) makes the lookup list the
// directory again and start over, at most maxRescans times.
//
// Time: O(p·log n + k·d) | Space: O(k + d), where p is the number of packs
// searched, n the number of objects of the largest, k the deltas walked
// before a whole object or a cached base, and d the largest size of the
// object and its bases; a REF_DELTA adds a search, a changed directory a
// listing (see rescan); see search for what a pack found deleted and an
// index opened while maxOpenPacks are open add.
func (r *Reader) Object(h plumbing.Hash) (*Object, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for retries := 0; ; retries++ {
		p, offset, err := r.locate(h)
		if err != nil {
			return nil, err
		}
		typ, data, err := r.resolve(p, offset)
		if err == nil {
			return &Object{hash: h, typ: objectType(typ), data: data}, nil
		}
		if retries == maxRescans || !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read %s from %s: %w", h, p.name, err)
		}
		// Forget the directory's time so that rescan lists it: the listing
		// drops the deleted pack.
		r.dirModTime = time.Time{}
		if _, err := r.rescan(); err != nil {
			return nil, err
		}
	}
}

// Has reports whether a pack's index lists h, without reading the object.
//
// Errors: an error listing the directory or opening or reading an index, as
// Object's search returns it (ErrUnsupported for a version 1 index). A miss
// is false, not an error.
// Concurrency: holds r.mu.
// Why the index is enough: writers ask Has whether an object must be
// written, and an object the index lists is stored, whether or not this
// reader can read its data (a REF_DELTA whose base is loose, an object above
// maxObjectSize).
//
// Time: O(p·log n) | Space: O(1), where p is the number of packs searched
// and n the number of objects of the largest; a miss in a changed directory
// adds a listing (see rescan); see search for what a pack found deleted and
// an index opened while maxOpenPacks are open add.
func (r *Reader) Has(h plumbing.Hash) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, _, err := r.locate(h)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Close closes every open file and forgets the listing, the cached bases
// and the zlib state. The reader stays usable: the next lookup lists the
// directory again, reopens what it needs and makes a zlib state again.
//
// Errors: the first error closing a file; every file is closed regardless.
// Concurrency: holds r.mu, so it waits for a lookup in progress.
//
// Time: O(p) | Space: O(1), where p is the number of packs.
func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var first error
	for _, p := range r.packs {
		if err := r.closePack(p); err != nil && first == nil {
			first = err
		}
	}
	r.packs = nil
	r.scanned = false
	r.stamp = ""
	r.dirModTime = time.Time{}
	r.bases.clear()
	r.zlib = inflater{}
	return first
}

// locate finds the pack and the offset of h's entry. When no listed pack
// holds h it lists the pack directory again and looks again, for as long as
// the set of packs keeps changing (repack, fetch, compaction), at most
// maxRescans times.
//
// Errors: ErrNotFound, bare; search's and rescan's errors.
// Requires: r.mu held.
// Why more than one rescan: a compaction publishes the merged pack before it
// deletes the packs it merged, so an object never leaves the directory. A
// lookup that races two compactions can still find the pack it listed
// deleted before it opens it, twice in a row: a single rescan would then
// report an object that was there all along as missing.
//
// Time: O(r·p·log n), plus each rescan's listing (see rescan) and search's
// terms for a pack found deleted and for an index opened while maxOpenPacks
// are open | Space: O(1) besides the listings, where r ≤ maxRescans+1 is
// the number of searches, p the number of packs and n the number of objects
// of the largest.
func (r *Reader) locate(h plumbing.Hash) (*pack, int64, error) {
	if !r.scanned {
		if _, err := r.rescan(); err != nil {
			return nil, 0, err
		}
	}
	for rescans := 0; ; rescans++ {
		p, offset, err := r.search(h)
		if !errors.Is(err, ErrNotFound) || rescans == maxRescans {
			return p, offset, err
		}
		changed, err := r.rescan()
		if err != nil {
			return nil, 0, err
		}
		if !changed {
			return nil, 0, ErrNotFound
		}
	}
}

// search returns the first listed pack, in recency order, whose index holds
// h, with the offset of h's entry, and moves that pack to the front.
//
// Guarantees: a pack whose index file is gone (deleted by a repack since the
// listing, while its index was closed) is forgotten, files and cached bases,
// and dropped from the list, and the search goes on.
// Errors: ErrNotFound, bare, when no listed pack holds h; an error opening an
// index, as it is (ErrUnsupported, corruption); an error reading one,
// wrapped with the pack's name.
// Requires: r.mu held.
// Why recency order: consecutive lookups mostly hit the pack the last one
// hit, so the front pack answers most of them with one index search.
//
// Time: O(p·log n + q·b + e·p) | Space: O(1), where p is the number of
// packs, n the number of objects of the largest, q the number of packs found
// deleted, b the number of cached bases (forget's walk) and e the number of
// indexes opened while maxOpenPacks are open (openIndex's eviction).
func (r *Reader) search(h plumbing.Hash) (*pack, int64, error) {
	for i := 0; i < len(r.packs); i++ {
		p := r.packs[i]
		if err := r.openIndex(p); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				r.forget(p)
				r.packs = append(r.packs[:i], r.packs[i+1:]...)
				i--
				continue
			}
			return nil, 0, err
		}
		offset, ok, err := p.idx.find(h)
		if err != nil {
			return nil, 0, fmt.Errorf("search %s: %w", p.name, err)
		}
		if ok {
			if i > 0 { // the front pack, the common case, stays put
				copy(r.packs[1:i+1], r.packs[:i])
				r.packs[0] = p
			}
			return p, offset, nil
		}
	}
	return nil, 0, ErrNotFound
}

// Refresh lists the pack directory now, whatever its modification time
// says, keeping the packs that did not change with their open files and
// cached bases. The git adapter calls it when go-git's view of the packs
// changed, which also catches an index another process rewrote in place
// under the same name.
//
// Errors: rescan's.
// Concurrency: holds r.mu.
//
// Time: O(f·log f + q·b) | Space: O(f), as rescan, where f is the number of
// files in the directory, q the number of packs gone or rewritten and b the
// number of cached bases.
func (r *Reader) Refresh() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dirModTime = time.Time{}
	_, err := r.rescan()
	return err
}

// rescan lists the pack directory, unless its modification time proves that
// nothing changed, updates the pack list, and reports whether the set of
// packs changed.
//
// Guarantees: a pack still listed keeps its place in the base cache and its
// open files, unless its open index changed on disk (then it is forgotten
// and stays listed, closed); a pack no longer listed is forgotten, files and
// bases; a new pack joins unopened. A changed list is ordered largest index
// first.
// Errors: the error reading the directory, wrapped; a missing directory
// lists no pack.
// Requires: r.mu held.
// Why the modification time: a lookup that misses lists the directory, and
// most misses are objects stored nowhere, which a stat keeps cheap. A
// directory's time changes when an entry is added, removed or renamed, but a
// coarse clock can give two changes one time, so it proves nothing until
// dirSettle has passed.
// Why largest first: the size of an index grows with its objects, so most
// objects live in the large packs, and a lookup rarely opens the indexes of
// the small packs recent writes added. Lookups then reorder by use.
//
// Time: O(f·log f + q·b) | Space: O(f), where f is the number of files in
// the directory (listPacks; the sort of the packs, p·log p with p ≤ f, adds
// no more), q the number of packs gone or rewritten and b the number of
// cached bases (forget's walk); one stat when the time proves nothing
// changed.
func (r *Reader) rescan() (bool, error) {
	dirInfo, statErr := os.Stat(r.packDir)
	if r.scanned && statErr == nil && dirInfo.ModTime().Equal(r.dirModTime) &&
		r.scanTime.Sub(r.dirModTime) > dirSettle {
		return false, nil
	}
	scanTime := time.Now()
	found, stamp, err := listPacks(r.packDir)
	if err != nil {
		return false, fmt.Errorf("list packs: %w", err)
	}
	if statErr == nil {
		r.dirModTime, r.scanTime = dirInfo.ModTime(), scanTime
	}
	if r.scanned && stamp == r.stamp {
		return false, nil
	}

	known := make(map[string]*pack, len(r.packs))
	for _, p := range r.packs {
		known[p.name] = p
	}
	sort.Slice(found, func(i, j int) bool { return found[i].idxSize > found[j].idxSize })
	next := make([]*pack, 0, len(found))
	for _, c := range found {
		p := known[c.name]
		delete(known, c.name)
		if p == nil {
			p = &pack{name: c.name}
		} else if p.idx != nil && !p.idx.matches(filepath.Join(r.packDir, c.name+".idx")) {
			// Rewritten in place under the same name: its open files and
			// cached bases may describe the old file.
			r.forget(p)
		}
		next = append(next, p)
	}
	for _, p := range known {
		r.forget(p)
	}
	r.packs, r.stamp, r.scanned = next, stamp, true
	return true, nil
}

// forget closes p's files and drops the bases cached from it: p left the
// directory, or its index changed under it, so neither its open files nor
// its bases describe a pack a lookup can reach. Without the drop, the bases
// of a pack gone from the list would stay until the cache evicts them,
// holding memory no lookup can use.
//
// Errors: none; a failed close leaves nothing to undo, so it is dropped.
// Requires: r.mu held.
//
// Time: O(b) | Space: O(1), where b is the number of cached bases (see
// dropPack).
func (r *Reader) forget(p *pack) {
	_ = r.closePack(p)
	r.bases.dropPack(p)
}

// listedPack is a pack listPacks found: its name, without extension, and the
// size of its index, which orders the pack list.
type listedPack struct {
	name    string
	idxSize int64
}

// listPacks lists the packs of dir, in name order: every pack-*.idx whose
// .pack is present. It also returns a stamp of the listing, the name, index
// size and modification time of every pack, which changes whenever a pack is
// added, removed or rewritten.
//
// Guarantees: an index whose pack is not there yet (go-git's fetch writes
// the .idx before it renames the .pack into place) or any more (a deletion
// removes the .pack first) is skipped, and so is an index removed while
// listing.
// Errors: the error reading the directory; a missing directory lists nothing.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files in dir:
// os.ReadDir sorts the entries by name.
func listPacks(dir string) ([]listedPack, string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, "", err
	}
	present := make(map[string]bool, len(entries))
	for _, entry := range entries {
		present[entry.Name()] = true
	}
	var found []listedPack
	var stamp strings.Builder
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "pack-") || !strings.HasSuffix(name, ".idx") {
			continue
		}
		base := strings.TrimSuffix(name, ".idx")
		if !present[base+".pack"] {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		found = append(found, listedPack{name: base, idxSize: info.Size()})
		fmt.Fprintf(&stamp, "%s:%d:%d|", base, info.Size(), info.ModTime().UnixNano())
	}
	return found, stamp.String(), nil
}

// openIndex marks p as just used and opens its index if it is closed, first
// closing the least recently used packs so that at most maxOpenPacks stay
// open.
//
// Errors: openPackIndex's: os.ErrNotExist when the index is gone,
// ErrUnsupported, corruption.
// Requires: r.mu held.
//
// Time: O(1) when the index is open; otherwise O(p) for the eviction, where
// p is the number of packs, plus openPackIndex's open, stat and 1 KiB read |
// Space: O(1).
func (r *Reader) openIndex(p *pack) error {
	r.tick++
	p.lastUse = r.tick
	if p.idx != nil {
		return nil
	}
	if r.openIndexHook != nil {
		r.openIndexHook(p.name)
	}
	r.evictOpenPacks()
	idx, err := openPackIndex(filepath.Join(r.packDir, p.name+".idx"))
	if err != nil {
		return err
	}
	p.idx = idx
	r.open++
	return nil
}

// openData opens p's pack file, and its index first, if they are closed.
//
// Errors: openIndex's, then openPackFile's: os.ErrNotExist when the pack is
// gone, ErrUnsupported, corruption.
// Requires: r.mu held.
//
// Time: as openIndex, plus openPackFile's open, stat and 12-byte read |
// Space: O(1).
func (r *Reader) openData(p *pack) error {
	if p.data != nil {
		return nil
	}
	if err := r.openIndex(p); err != nil {
		return err
	}
	data, err := openPackFile(filepath.Join(r.packDir, p.name+".pack"), p.idx)
	if err != nil {
		return err
	}
	p.data = data
	return nil
}

// evictOpenPacks closes the least recently used open packs until fewer than
// maxOpenPacks are open, which makes room for one more. Their cached bases
// stay (see pack).
//
// Requires: r.mu held.
//
// Time: O(p) per pack closed | Space: O(1), where p is the number of packs.
func (r *Reader) evictOpenPacks() {
	for r.open >= maxOpenPacks {
		var victim *pack
		for _, p := range r.packs {
			if p.idx != nil && (victim == nil || p.lastUse < victim.lastUse) {
				victim = p
			}
		}
		if victim == nil {
			return
		}
		_ = r.closePack(victim)
	}
}

// closePack closes p's files. p stays in the list with its cached bases
// (see pack); forget is the close that drops them.
//
// Errors: the first error closing a file; both are closed regardless.
// Requires: r.mu held.
//
// Time: O(1) | Space: O(1): two system calls at most.
func (r *Reader) closePack(p *pack) error {
	var first error
	if p.data != nil {
		first = p.data.close()
		p.data = nil
	}
	if p.idx != nil {
		if err := p.idx.close(); err != nil && first == nil {
			first = err
		}
		p.idx = nil
		r.open--
	}
	return first
}

// resolve returns the type and content of the object whose entry is at
// offset in p. A whole entry is inflated. A delta is resolved in two passes:
// down the chain to its base until a whole entry or a cached base (descend),
// then back up, applying each delta to the result of the one below
// (ascend).
//
// Guarantees: the type is a whole type. The bottom base of a chain and every
// intermediate result are offered to the base cache (see put); the requested
// object itself is not (the caller's object cache keeps it), and a walk that
// fails on its way down adds nothing.
// Errors: descend's and ascend's.
// Requires: r.mu held.
// Why the caller owns the chain's first links: most walks end within a few
// deltas, on a cached base, so their chain stays in this frame's array;
// descend appends to it and returns it, which escape analysis allows
// without a heap allocation.
//
// Time: O(k·d) | Space: O(k + d), where k is the number of deltas walked and
// d the largest size of the object and its bases; each REF_DELTA adds a
// search.
func (r *Reader) resolve(p *pack, offset int64) (int, []byte, error) {
	var stack [4]link
	chain, typ, data, err := r.descend(p, offset, stack[:0])
	if err != nil {
		return 0, nil, err
	}
	if data, err = r.ascend(chain, typ, data); err != nil {
		return 0, nil, err
	}
	return typ, data, nil
}

// link is one delta of a chain resolve walks: where its entry is and the
// entry's decoded header, kept so that ascend inflates it without parsing
// the header again.
type link struct {
	pack   *pack
	offset int64
	header entryHeader
}

// descend walks down the delta chain that starts at offset in p, an
// OFS_DELTA's base in the same pack, a REF_DELTA's found by id in any pack,
// until it meets a cached base or a whole entry, which it inflates. It
// appends every delta it passes to chain, the first nearest the object, and
// returns chain with the type and content of the base it met.
//
// Guarantees: a whole entry met below at least one delta is offered to the
// base cache; nothing else is cached on the way down.
// Errors: corruption once the walk has passed maxDeltaDepth deltas without
// meeting a base; ErrUnsupported when a REF_DELTA's base is in no pack (a
// thin pack's base kept loose); openData's (os.ErrNotExist when a pack was
// deleted), header's, inflate's and search's errors.
// Requires: r.mu held.
// Why the bound counts the deltas walked, not the length of the chain: a
// cached base ends the walk, so an object deeper than maxDeltaDepth is read
// once a neighbour has cached the lower part of its chain. The check runs
// before each step's cache lookup, so a walk passes at most maxDeltaDepth
// deltas.
//
// Time: O(k + d) | Space: O(k + d), where k is the number of deltas walked
// and d the size of the base inflated; each REF_DELTA adds a search.
func (r *Reader) descend(p *pack, offset int64, chain []link) ([]link, int, []byte, error) {
	for {
		if len(chain) > maxDeltaDepth {
			return nil, 0, nil, fmt.Errorf("%w: delta chain deeper than %d", errCorrupt, maxDeltaDepth)
		}
		if typ, data, ok := r.bases.get(p, offset); ok {
			return chain, typ, data, nil
		}
		if err := r.openData(p); err != nil {
			return nil, 0, nil, err
		}
		h, err := p.data.header(offset)
		if err != nil {
			return nil, 0, nil, err
		}
		if h.typ != objOfsDelta && h.typ != objRefDelta {
			data, err := p.data.inflate(&r.zlib, h)
			if err != nil {
				return nil, 0, nil, err
			}
			if len(chain) > 0 {
				r.bases.put(p, offset, h.typ, data)
			}
			return chain, h.typ, data, nil
		}
		chain = append(chain, link{p, offset, h})
		if h.typ == objOfsDelta {
			offset = h.baseOffset
			continue
		}
		if p, offset, err = r.search(h.baseHash); err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, 0, nil, fmt.Errorf("%w: delta base %s is not packed", ErrUnsupported, h.baseHash)
			}
			return nil, 0, nil, err
		}
	}
}

// ascend applies the deltas of chain to data, the content of their base,
// from the last link (just above the base) to the first, and returns the
// content of the object the first link builds. Every intermediate result is
// offered to the base cache, under the type of the base: a delta has the
// type of its base.
//
// Errors: openData's (a REF_DELTA's search may have closed a pack of the
// chain to stay within maxOpenPacks, and it may be gone since), inflate's
// and applyDelta's.
// Requires: r.mu held; chain and data as descend returned them.
//
// Time: O(k·d) | Space: O(d), where k is len(chain) and d the largest size
// of the object and its bases; a pack of the chain that a search closed is
// opened again at openData's cost.
func (r *Reader) ascend(chain []link, typ int, data []byte) ([]byte, error) {
	for i := len(chain) - 1; i >= 0; i-- {
		l := &chain[i]
		if err := r.openData(l.pack); err != nil {
			return nil, err
		}
		delta, err := l.pack.data.inflate(&r.zlib, l.header)
		if err != nil {
			return nil, err
		}
		if data, err = applyDelta(data, delta); err != nil {
			return nil, err
		}
		if i > 0 {
			r.bases.put(l.pack, l.offset, typ, data)
		}
	}
	return data, nil
}
