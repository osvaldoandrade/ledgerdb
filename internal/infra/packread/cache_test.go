package packread

// Tests of what the Reader keeps between lookups: the open files of at most
// maxOpenPacks packs, the cached delta bases and the listing that Refresh
// renews. Like the characterization tests, they build their packs by hand
// (charPack) and run where git is not installed.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// charManyPacks installs n packs under packDir. Pack i holds a whole blob,
// an OFS_DELTA on it and i more blobs, so that every index has another size
// and the reader lists the packs in a fixed order, the last one first
// (largest index first). It returns, for each pack, its base and its delta,
// in that order: reading the delta caches the base.
//
// Time: O(n²) | Space: O(n²), where n is the number of packs: pack i holds
// i + 2 objects.
func charManyPacks(t testing.TB, packDir string, n int) [][]charObject {
	t.Helper()
	all := make([][]charObject, n)
	for i := range all {
		base := []byte(fmt.Sprintf("the base of pack %d\n", i))
		target := append(append([]byte(nil), base...), "and its delta\n"...)
		var p charPack
		baseID, at := p.whole(objBlob, base)
		targetID := plumbing.ComputeHash(plumbing.BlobObject, target)
		p.ofsDelta(targetID, at, charDelta(len(base), len(target), charCopy(0, len(base)), charInsert(target[len(base):])))
		for j := 0; j < i; j++ {
			filler := []byte(fmt.Sprintf("filler %d of pack %d\n", j, i))
			p.add(charID(string(filler)), charEntryHeader(objBlob, uint64(len(filler))), charStored(filler))
		}
		pack := p.pack()
		charInstall(t, packDir, fmt.Sprintf("many%02d", i), pack, p.index(pack, charNoLimit))
		all[i] = []charObject{
			{id: baseID, typ: plumbing.BlobObject, content: base},
			{id: targetID, typ: plumbing.BlobObject, content: target},
		}
	}
	return all
}

// charPackNamed returns the listed pack of r called name, or nil.
//
// Time: O(p) | Space: O(1), where p is the number of packs.
func charPackNamed(r *Reader, name string) *pack {
	for _, p := range r.packs {
		if p.name == name {
			return p
		}
	}
	return nil
}

// charHasBases reports whether r caches a base read from p.
//
// Time: O(b) | Space: O(1), where b is the number of cached bases.
func charHasBases(r *Reader, p *pack) bool {
	for key := range r.bases.entries {
		if key.pack == p {
			return true
		}
	}
	return false
}

// charWantOpenFiles fails the test unless the open files of r keep their
// invariants: open counts the packs whose index is open, at most
// maxOpenPacks, and a pack file is open only with its index.
//
// Time: O(p) | Space: O(1), where p is the number of packs.
func charWantOpenFiles(t testing.TB, r *Reader, when string) {
	t.Helper()
	open := 0
	for _, p := range r.packs {
		if p.idx != nil {
			open++
		}
		if p.data != nil && p.idx == nil {
			t.Fatalf("%s: %s has its pack open and its index closed", when, p.name)
		}
	}
	if open != r.open || open > maxOpenPacks {
		t.Fatalf("%s: %d indexes open, the reader counts %d, the bound is %d", when, open, r.open, maxOpenPacks)
	}
}

// TestReaderKeepsAtMostMaxOpenPacksOpen reads from one pack more than
// maxOpenPacks. A miss, which searches every pack, opens them all in list
// order, so the last one opened closes the least recently used: the first
// one searched. Every object of every pack then reads, packs closing to
// make room, and a closed pack keeps the bases read from it: git names a
// pack after its content, so it reopens with the same entries.
func TestReaderKeepsAtMostMaxOpenPacksOpen(t *testing.T) {
	objectsDir, packDir := charObjectsDir(t)
	packs := charManyPacks(t, packDir, maxOpenPacks+1)
	r := charReader(t, objectsDir)

	if ok, err := r.Has(charID("stored in no pack")); ok || err != nil {
		t.Fatalf("Has(missing) = %v, %v; want false, nil", ok, err)
	}
	charWantOpenFiles(t, r, "after a miss")
	if r.open != maxOpenPacks || r.packs[0].idx != nil {
		t.Fatalf("after a miss %d indexes are open and %s, searched first, has its index open: %v; want %d, closed",
			r.open, r.packs[0].name, r.packs[0].idx != nil, maxOpenPacks)
	}

	for i, objects := range packs {
		for _, want := range objects {
			charWantObject(t, r, want)
			charWantOpenFiles(t, r, fmt.Sprintf("after an object of pack %d", i))
		}
	}
	closed := 0
	for _, p := range r.packs {
		if p.idx == nil {
			closed++
		}
		if !charHasBases(r, p) {
			t.Fatalf("the base read from %s is no longer cached", p.name)
		}
	}
	if closed == 0 {
		t.Fatalf("%d packs are open, more than the bound %d", len(r.packs), maxOpenPacks)
	}
}

// TestReaderForgetsTheBasesOfAPackFoundDeleted checks that a pack a search
// finds deleted (its index closed by an eviction, then its files removed by
// a repack) leaves the list with the bases read from it. They used to stay
// in the cache: the listing that follows does not know the pack any more,
// so nothing dropped them, and they held memory, up to the cache's whole
// limit, that no lookup could reach until other bases evicted them.
func TestReaderForgetsTheBasesOfAPackFoundDeleted(t *testing.T) {
	objectsDir, packDir := charObjectsDir(t)
	packs := charManyPacks(t, packDir, maxOpenPacks+1)
	r := charReader(t, objectsDir)
	for _, objects := range packs {
		charWantObject(t, r, objects[1]) // the delta: caches the base
	}
	var gone *pack
	for _, p := range r.packs {
		if p.idx == nil {
			gone = p
			break
		}
	}
	if gone == nil || !charHasBases(r, gone) {
		t.Fatalf("want an evicted pack with a cached base, have %v", gone)
	}
	for _, ext := range []string{".pack", ".idx"} {
		if err := os.Remove(filepath.Join(packDir, gone.name+ext)); err != nil {
			t.Fatal(err)
		}
	}

	// A miss searches every listed pack, the deleted one included, before
	// it lists the directory again.
	if ok, err := r.Has(charID("stored in no pack")); ok || err != nil {
		t.Fatalf("Has(missing) = %v, %v; want false, nil", ok, err)
	}
	if charPackNamed(r, gone.name) != nil {
		t.Fatalf("%s is still listed", gone.name)
	}
	if charHasBases(r, gone) {
		t.Fatalf("the bases read from %s outlived it", gone.name)
	}
	charWantOpenFiles(t, r, "after the miss")
	for i, objects := range packs { // the other packs still serve their objects
		if fmt.Sprintf("pack-many%02d", i) != gone.name {
			charWantObject(t, r, objects[1])
		}
	}
}

// TestReaderObjectsHoldNoSpareCapacity checks that an object above
// exactAllocLimit, which inflate reads into a buffer that doubles as the
// data arrives, comes back with no capacity beyond its length, read whole
// or as the cached base of a delta. The base cache and the caller's object
// cache count what they hold by the object: the buffer used to double past
// it, so that an object of 4 MiB and one byte held 8 MiB, which neither
// cache counted.
func TestReaderObjectsHoldNoSpareCapacity(t *testing.T) {
	line := []byte("a line of a large object\n")
	var p charPack
	var wants []charObject
	var baseAt int64
	for _, size := range []int{exactAllocLimit + 1, 2*exactAllocLimit + 1} { // one doubling, then two
		content := bytes.Repeat(line, size/len(line)+1)[:size]
		id, at := p.whole(objBlob, content)
		if len(wants) == 0 {
			baseAt = at
		}
		wants = append(wants, charObject{id: id, typ: plumbing.BlobObject, content: content})
	}
	base := wants[0].content
	tail := base[len(base)-100:]
	tailID := plumbing.ComputeHash(plumbing.BlobObject, tail)
	p.ofsDelta(tailID, baseAt, charDelta(len(base), len(tail), charCopy(len(base)-len(tail), len(tail))))
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	charInstall(t, packDir, "large", pack, p.index(pack, charNoLimit))
	r := charReader(t, objectsDir)

	for _, want := range wants {
		charWantObject(t, r, want)
		obj, err := r.Object(want.id)
		if err != nil {
			t.Fatal(err)
		}
		if c := cap(obj.Bytes()); c != len(want.content) {
			t.Fatalf("Object(%s): %d bytes in a buffer of %d", want.id, len(want.content), c)
		}
	}
	charWantObject(t, r, charObject{id: tailID, typ: plumbing.BlobObject, content: tail})
	for el := r.bases.lru.Front(); el != nil; el = el.Next() {
		if e := el.Value.(*baseEntry); cap(e.data) != len(e.data) {
			t.Fatalf("a cached base of %d bytes holds a buffer of %d", len(e.data), cap(e.data))
		}
	}
	if r.bases.size != len(base) {
		t.Fatalf("the base cache counts %d bytes, want the base's %d", r.bases.size, len(base))
	}
}

// TestBaseCacheCountsCapacities checks that the base cache bounds what its
// bases hold, their capacities, not their lengths: a slice keeps its whole
// array alive, so a cache counting lengths could hold more than its limit.
// The capacity alone decides whether a base is small enough to cache, what
// the bound evicts and what an eviction or dropPack gives back.
func TestBaseCacheCountsCapacities(t *testing.T) {
	c := newBaseCache(1000)
	p := &pack{name: "pack-test"}
	c.put(p, 12, objBlob, make([]byte, 10, 200))
	if c.size != 200 {
		t.Fatalf("a base of 10 bytes in 200 counts %d bytes, want 200", c.size)
	}
	c.put(p, 30, objBlob, make([]byte, 10, c.limit/4+1))
	if _, _, ok := c.get(p, 30); ok || c.size != 200 {
		t.Fatalf("a base whose capacity passes a quarter of the limit was cached (size %d)", c.size)
	}
	for i := int64(0); i < 4; i++ { // 200 + 4·250 passes the limit: the oldest base goes
		c.put(p, 100+i, objBlob, make([]byte, 1, c.limit/4))
	}
	if _, _, ok := c.get(p, 12); ok || c.size != c.limit {
		t.Fatalf("after four more bases: the oldest cached %v, size %d; want gone, %d", ok, c.size, c.limit)
	}
	c.dropPack(p)
	if c.size != 0 || c.lru.Len() != 0 || len(c.entries) != 0 {
		t.Fatalf("after dropPack: size %d, %d bases, %d keys; want none", c.size, c.lru.Len(), len(c.entries))
	}
}

// TestReaderRefresh checks Refresh, which the git adapter calls when
// go-git's view of the packs changed. It lists the directory however
// recently a lookup listed it: it finds a pack added since, which a hit
// never looks for; keeps a pack that did not change, with its open files
// and cached bases; forgets a pack deleted since, files and bases; forgets
// a pack whose open index was rewritten in place under the same name while
// keeping it listed, so that it reads from the new file; and reports a
// directory it cannot list.
func TestReaderRefresh(t *testing.T) {
	keepBase := []byte("the base of the pack that stays\n")
	keepTarget := append(append([]byte(nil), keepBase...), "and its delta\n"...)
	var keep charPack
	_, keepAt := keep.whole(objBlob, keepBase)
	keepID := plumbing.ComputeHash(plumbing.BlobObject, keepTarget)
	keep.ofsDelta(keepID, keepAt, charDelta(len(keepBase), len(keepTarget),
		charCopy(0, len(keepBase)), charInsert(keepTarget[len(keepBase):])))
	wantKeep := charObject{id: keepID, typ: plumbing.BlobObject, content: keepTarget}

	base := []byte("the base lives in one pack\n")
	target := append(append([]byte(nil), base...), "and the delta in another\n"...)
	baseID, targetID := plumbing.ComputeHash(plumbing.BlobObject, base), plumbing.ComputeHash(plumbing.BlobObject, target)
	var thin, full charPack
	thin.refDelta(targetID, baseID, charDelta(len(base), len(target), charCopy(0, len(base)), charInsert(target[len(base):])))
	full.whole(objBlob, base)
	keepPack, thinPack, fullPack := keep.pack(), thin.pack(), full.pack()
	wantTarget := charObject{id: targetID, typ: plumbing.BlobObject, content: target}

	objectsDir, packDir := charObjectsDir(t)
	keepName := charInstall(t, packDir, "keep", keepPack, keep.index(keepPack, charNoLimit))
	thinName := charInstall(t, packDir, "thin", thinPack, thin.index(thinPack, charNoLimit))
	notPacked := fmt.Sprintf("read %s from %s: packread: unsupported: delta base %s is not packed", targetID, thinName, baseID)
	r := charReader(t, objectsDir)
	charWantObject(t, r, wantKeep)
	kp := charPackNamed(r, keepName)
	_, err := r.Object(targetID)
	charWantError(t, "base in no pack", err, notPacked, false, true)

	fullName := charInstall(t, packDir, "full", fullPack, full.index(fullPack, charNoLimit))
	if err := r.Refresh(); err != nil {
		t.Fatalf("Refresh after a pack was added: %v", err)
	}
	charWantObject(t, r, wantTarget)
	if charPackNamed(r, keepName) != kp || kp.idx == nil || kp.data == nil || !charHasBases(r, kp) {
		t.Fatalf("Refresh did not keep %s, unchanged, with its open files and its cached base", keepName)
	}

	// Closed first, as an eviction would, so that Windows lets the test
	// delete the files.
	fp := charPackNamed(r, fullName)
	if !charHasBases(r, fp) {
		t.Fatalf("reading the delta did not cache its base, from %s", fullName)
	}
	if err := r.closePack(fp); err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{".pack", ".idx"} {
		if err := os.Remove(filepath.Join(packDir, fullName+ext)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Refresh(); err != nil {
		t.Fatalf("Refresh after a pack was deleted: %v", err)
	}
	if charPackNamed(r, fullName) != nil || charHasBases(r, fp) {
		t.Fatalf("Refresh kept the deleted %s or the base read from it", fullName)
	}
	_, err = r.Object(targetID)
	charWantError(t, "base deleted", err, notPacked, false, true)

	// The same entries, with 64-bit offsets: an index of another size.
	charWriteFile(t, filepath.Join(packDir, keepName+".idx"), keep.index(keepPack, 0))
	if err := r.Refresh(); err != nil {
		t.Fatalf("Refresh after an index was rewritten: %v", err)
	}
	if charPackNamed(r, keepName) != kp || kp.idx != nil || kp.data != nil || charHasBases(r, kp) {
		t.Fatalf("Refresh did not close %s, rewritten in place, and drop its base while keeping it listed", keepName)
	}
	charWantObject(t, r, wantKeep)

	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(packDir); err != nil {
		t.Fatal(err)
	}
	charWriteFile(t, packDir, []byte("a file where the pack directory was\n"))
	err = r.Refresh()
	if runtime.GOOS == "windows" {
		// Windows answers a directory listing of a regular file with "path
		// not found", which reads as fs.ErrNotExist: the reader sees a
		// missing pack directory, which lists no pack.
		if err != nil || charPackNamed(r, keepName) != nil {
			t.Fatalf("Refresh of a pack directory that is a file (Windows) = %v; want no error and no pack", err)
		}
		return
	}
	if err == nil || !strings.HasPrefix(err.Error(), "list packs: ") || errors.Is(err, ErrNotFound) {
		t.Fatalf("Refresh of a pack directory that is a file = %v; want a listing error", err)
	}
}
