// Package packread reads objects from git packfiles without loading the pack
// indexes into memory.
//
// go-git decodes every .idx of a repository, and builds an offset→hash map of
// every packed object, the first time a process reads (or asks for the
// existence of) one packed object. A process that reads or writes one document
// therefore pays O(objects in the repository) in time and memory, and that
// cost grows with every write the database ever had. This package looks an
// object up with a binary search over the .idx on disk (positioned reads, the
// way git searches its mapped index) and inflates only the requested object
// and its delta bases, so a lookup costs O(log n) and opening a repository
// costs nothing, whatever its age.
//
// The reader trusts the pack index like git and go-git do: objects are not
// rehashed on read, but every inflated stream is checked against its declared
// size and zlib checksum, and every offset and delta instruction is bounds
// checked. Corrupt or unsupported data yields an error so callers can fall
// back to another reader.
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

var (
	// ErrNotFound reports that no pack contains the object.
	ErrNotFound = errors.New("packread: object not found")
	// ErrUnsupported reports data this reader does not handle (index
	// version 1, oversized objects, a delta base outside the packs); callers
	// should read the object another way.
	ErrUnsupported = errors.New("packread: unsupported")

	errUnsupported = ErrUnsupported
	errCorrupt     = errors.New("packread: corrupt pack data")
)

// IsCorrupt reports whether err comes from invalid pack or index data.
func IsCorrupt(err error) bool { return errors.Is(err, errCorrupt) }

const (
	// maxObjectSize bounds what the reader inflates in memory; larger
	// objects are left to the caller's streaming reader.
	maxObjectSize = 512 << 20
	// maxDeltaDepth bounds a delta chain (git writes at most 4095).
	maxDeltaDepth = 10000
	// maxOpenPacks bounds the packs whose files stay open.
	maxOpenPacks = 32
	// defaultBaseCacheBytes bounds the cache of inflated delta bases.
	defaultBaseCacheBytes = 32 << 20
)

// Object is an object read from a pack. Its content is fully in memory and
// must not be modified.
type Object struct {
	hash plumbing.Hash
	typ  plumbing.ObjectType
	data []byte
}

// Hash returns the object id (the one it was looked up with).
func (o *Object) Hash() plumbing.Hash { return o.hash }

// Type returns the object type.
func (o *Object) Type() plumbing.ObjectType { return o.typ }

// SetType is part of plumbing.EncodedObject; packed objects are read only.
func (o *Object) SetType(plumbing.ObjectType) {}

// Size returns the content size.
func (o *Object) Size() int64 { return int64(len(o.data)) }

// SetSize is part of plumbing.EncodedObject; packed objects are read only.
func (o *Object) SetSize(int64) {}

// Reader returns a reader over the content.
func (o *Object) Reader() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(o.data)), nil
}

// Writer is part of plumbing.EncodedObject; packed objects are read only.
func (o *Object) Writer() (io.WriteCloser, error) {
	return nil, errors.New("packread: object is read only")
}

// Bytes returns the content without copying it.
func (o *Object) Bytes() []byte { return o.data }

// Reader serves objects from the packs of one repository. It is safe for
// concurrent use.
type Reader struct {
	packDir string

	mu      sync.Mutex
	scanned bool
	stamp   string
	packs   []*pack // most recently used first
	open    int
	tick    uint64
	bases   *baseCache

	// The pack directory's modification time at the last listing and when
	// that listing ran: an unchanged directory is not listed again.
	dirModTime time.Time
	scanTime   time.Time

	// openIndexHook, which only tests set, runs before an index is opened,
	// with the name of its pack.
	openIndexHook func(name string)
}

// dirSettle is how long after a directory change a listing must run before
// the directory's modification time alone proves nothing changed since
// (filesystems with coarse timestamps can change it twice within one tick).
const dirSettle = 2 * time.Second

// maxRescans bounds how often one lookup lists the pack directory again. A
// rescan follows a miss only when the set of packs changed since the last
// listing, so the bound is reached only while packs keep being replaced.
const maxRescans = 8

type pack struct {
	name    string // pack-<hash>, without extension
	idx     *packIndex
	data    *packFile
	lastUse uint64
}

// NewReader returns a reader for the packs under objectsDir/pack. Nothing is
// opened until the first lookup.
func NewReader(objectsDir string) *Reader {
	return &Reader{
		packDir: filepath.Join(objectsDir, "pack"),
		bases:   newBaseCache(defaultBaseCacheBytes),
	}
}

// Object returns the object h. It returns ErrNotFound when no pack contains
// it (after rescanning the pack directory once if it changed).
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
		if retries < maxRescans && errors.Is(err, os.ErrNotExist) {
			// A repack or a compaction deleted a pack (or its delta base's
			// pack) after the scan, while its files were not open: list the
			// packs again, which drops it, and look again.
			r.dirModTime = time.Time{}
			if _, scanErr := r.rescan(); scanErr != nil {
				return nil, scanErr
			}
			continue
		}
		return nil, fmt.Errorf("read %s from %s: %w", h, p.name, err)
	}
}

// Has reports whether a pack contains h.
func (r *Reader) Has(h plumbing.Hash) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, _, err := r.locate(h)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrNotFound):
		return false, nil
	default:
		return false, err
	}
}

// Close closes every open file. The reader stays usable: files are reopened
// (and the pack directory rescanned) on the next lookup.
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
	return first
}

// locate finds the pack and offset of h. When the object is missing it lists
// the pack directory again and looks again, for as long as the set of packs
// keeps changing (repack, fetch, compaction), at most maxRescans times.
//
// A compaction publishes the merged pack before it deletes the packs it
// merged, so an object never leaves the directory. A lookup that races two
// compactions can still find the pack it listed deleted before it opens it,
// twice in a row: a single rescan then reported an object that was there all
// along as missing.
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

func (r *Reader) search(h plumbing.Hash) (*pack, int64, error) {
	for i := 0; i < len(r.packs); i++ {
		p := r.packs[i]
		if err := r.openIndex(p); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				// Deleted by a repack since the scan: forget it.
				_ = r.closePack(p)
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
			if i > 0 {
				// Most recently used first: consecutive lookups mostly
				// hit the same pack.
				copy(r.packs[1:i+1], r.packs[:i])
				r.packs[0] = p
			}
			return p, offset, nil
		}
	}
	return nil, 0, ErrNotFound
}

// Refresh rescans the pack directory now, keeping the packs (and their open
// files and cached bases) that did not change. Use it when another process may
// have rewritten an index in place.
func (r *Reader) Refresh() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dirModTime = time.Time{}
	_, err := r.rescan()
	return err
}

// rescan lists the pack directory and reports whether the set of packs
// changed. Packs are kept (with their open files) when unchanged.
func (r *Reader) rescan() (bool, error) {
	dirInfo, statErr := os.Stat(r.packDir)
	if r.scanned && statErr == nil && dirInfo.ModTime().Equal(r.dirModTime) &&
		r.scanTime.Sub(r.dirModTime) > dirSettle {
		return false, nil
	}
	scanTime := time.Now()
	entries, err := os.ReadDir(r.packDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("list packs: %w", err)
	}
	type candidate struct {
		name    string
		idxSize int64
	}
	present := make(map[string]bool, len(entries))
	for _, entry := range entries {
		present[entry.Name()] = true
	}
	var found []candidate
	var stamp strings.Builder
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "pack-") || !strings.HasSuffix(name, ".idx") {
			continue
		}
		base := strings.TrimSuffix(name, ".idx")
		if !present[base+".pack"] {
			continue // pack still being written, or half deleted
		}
		info, err := entry.Info()
		if err != nil {
			continue // removed while listing
		}
		found = append(found, candidate{name: base, idxSize: info.Size()})
		fmt.Fprintf(&stamp, "%s:%d:%d|", base, info.Size(), info.ModTime().UnixNano())
	}
	newStamp := stamp.String()
	if statErr == nil {
		r.dirModTime, r.scanTime = dirInfo.ModTime(), scanTime
	}
	if r.scanned && newStamp == r.stamp {
		return false, nil
	}

	known := make(map[string]*pack, len(r.packs))
	for _, p := range r.packs {
		known[p.name] = p
	}
	// Largest packs first (the index size is proportional to the objects):
	// most objects live there, so a lookup rarely opens the indexes of the
	// small packs recent writes added. Lookups then reorder by use.
	sort.Slice(found, func(i, j int) bool { return found[i].idxSize > found[j].idxSize })
	next := make([]*pack, 0, len(found))
	for _, c := range found {
		if p, ok := known[c.name]; ok {
			delete(known, c.name)
			next = append(next, p)
			continue
		}
		next = append(next, &pack{name: c.name})
	}
	for _, p := range known {
		_ = r.closePack(p)
		r.bases.dropPack(p)
	}
	// A pack rewritten in place (same name) is reopened: drop its files.
	if r.scanned {
		for _, p := range next {
			if p.idx != nil && !p.idx.matches(filepath.Join(r.packDir, p.name+".idx")) {
				_ = r.closePack(p)
				r.bases.dropPack(p)
			}
		}
	}
	r.packs = next
	r.stamp = newStamp
	r.scanned = true
	return true, nil
}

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

// evictOpenPacks closes the least recently used packs beyond maxOpenPacks.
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

// resolve returns the type and content of the object at offset in p,
// applying its delta chain. Bases are taken from and added to the base cache.
func (r *Reader) resolve(p *pack, offset int64) (int, []byte, error) {
	type link struct {
		pack   *pack
		offset int64
		header entryHeader
	}
	var chain []link
	var baseType int
	var base []byte

	cur, curOffset := p, offset
	for {
		if len(chain) > maxDeltaDepth {
			return 0, nil, fmt.Errorf("%w: delta chain deeper than %d", errCorrupt, maxDeltaDepth)
		}
		if typ, data, ok := r.bases.get(cur, curOffset); ok {
			baseType, base = typ, data
			break
		}
		if err := r.openData(cur); err != nil {
			return 0, nil, err
		}
		h, err := cur.data.header(curOffset)
		if err != nil {
			return 0, nil, err
		}
		switch h.typ {
		case objOfsDelta:
			chain = append(chain, link{cur, curOffset, h})
			curOffset = h.baseOffset
			continue
		case objRefDelta:
			chain = append(chain, link{cur, curOffset, h})
			basePack, baseOffset, err := r.search(h.baseHash)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					// Thin pack base stored loose: not handled here.
					return 0, nil, fmt.Errorf("%w: delta base %s is not packed", errUnsupported, h.baseHash)
				}
				return 0, nil, err
			}
			cur, curOffset = basePack, baseOffset
			continue
		}
		data, err := cur.data.inflate(h)
		if err != nil {
			return 0, nil, err
		}
		baseType, base = h.typ, data
		if len(chain) > 0 {
			r.bases.put(cur, curOffset, baseType, base)
		}
		break
	}

	for i := len(chain) - 1; i >= 0; i-- {
		l := chain[i]
		if err := r.openData(l.pack); err != nil {
			return 0, nil, err
		}
		delta, err := l.pack.data.inflate(l.header)
		if err != nil {
			return 0, nil, err
		}
		target, err := applyDelta(base, delta)
		if err != nil {
			return 0, nil, err
		}
		base = target
		if i > 0 {
			// Intermediate results are bases of the next link: cache them
			// for the next object that shares the chain.
			r.bases.put(l.pack, l.offset, baseType, base)
		}
	}
	return baseType, base, nil
}
