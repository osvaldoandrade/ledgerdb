package packread

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// TestReadIndexEntriesVerifiesTheChecksumOfTheIndex damages an index where
// no other check of it looks: a CRC-32, the last byte of an offset (the
// entry moves by one byte, and stays in the 31-bit table), the last byte of
// an id (the ids stay sorted), the pack checksum, and the checksum of the
// index itself. ReadIndexEntries, the reader a pack
// merge copies from, must refuse each as corrupt: it used to return the
// damaged entry, which the merge then stored in a pack with valid checksums
// of its own. An index that is whole still reads as it did.
//
// A lookup (Reader.Object) does not read the checksum, by design: it reads
// a few bytes of an index, not all of it, and trusts it as git does.
func TestReadIndexEntriesVerifiesTheChecksumOfTheIndex(t *testing.T) {
	t.Parallel()
	var p charPack
	first, _ := p.whole(objBlob, []byte("an object of an index that is checked\n"))
	second, _ := p.whole(objBlob, []byte("another object of the index\n"))
	pack := p.pack()
	whole := p.index(pack, charNoLimit)
	const n = 2
	crcs := idxNamesStart + n*hashLen
	off32 := crcs + n*4

	_, packDir := charObjectsDir(t)
	name := charInstall(t, packDir, "whole", pack, whole)
	entries, checksum, err := ReadIndexEntries(filepath.Join(packDir, name+".idx"))
	if err != nil || len(entries) != n || checksum != plumbing.Hash(pack[len(pack)-packTrailerLen:]) {
		t.Fatalf("ReadIndexEntries of a whole index = %d entries, %s, %v; want both entries and the checksum of the pack", len(entries), checksum, err)
	}
	if got := map[plumbing.Hash]bool{entries[0].Hash: true, entries[1].Hash: true}; !got[first] || !got[second] {
		t.Fatalf("ReadIndexEntries = %v; want the two objects of the pack", entries)
	}

	for what, at := range map[string]int{
		"a CRC-32":                  crcs + 1,
		"an offset":                 off32 + 3,
		"the last byte of an id":    idxNamesStart + n*hashLen - 1,
		"the checksum of the pack":  len(whole) - idxTrailerLen,
		"the checksum of the index": len(whole) - 1,
	} {
		t.Run(what, func(t *testing.T) {
			damaged := append([]byte(nil), whole...)
			damaged[at] ^= 0x01
			_, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "damaged", pack, damaged)
			entries, checksum, err := ReadIndexEntries(filepath.Join(packDir, name+".idx"))
			if entries != nil || checksum != plumbing.ZeroHash {
				t.Fatalf("ReadIndexEntries = %d entries, %s; want none", len(entries), checksum)
			}
			charWantError(t, "ReadIndexEntries", err, charCorrupt+"index does not match its checksum", true, false)
		})
	}
}

// TestReaderInflatesEveryPackThroughOneZlibState bounds what a reader
// allocates to read one object from each of many packs, which is what the
// handle of a resident process does as writes add a pack each: the zlib
// reader and the buffer in front of it, about 60 KiB, used to be made again
// for every pack an object was read from. They are the reader's now, made
// once.
//
// It does not run in parallel: the count is the process's, and the tests
// that do run in parallel wait until it ended.
func TestReaderInflatesEveryPackThroughOneZlibState(t *testing.T) {
	const packs = 24
	objectsDir, packDir := charObjectsDir(t)
	ids := make([]plumbing.Hash, packs)
	for i := range ids {
		var p charPack
		ids[i], _ = p.whole(objBlob, []byte(fmt.Sprintf("the one object of pack %d\n", i)))
		pack := p.pack()
		charInstall(t, packDir, fmt.Sprintf("%040x", i+1), pack, p.index(pack, charNoLimit))
	}
	r := charReader(t, objectsDir)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i, id := range ids {
		if obj, err := r.Object(id); err != nil || len(obj.Bytes()) == 0 {
			t.Fatalf("the object of pack %d: %v", i, err)
		}
	}
	runtime.ReadMemStats(&after)

	// One zlib state is about 60 KiB; the index and the pack file of each
	// pack opened cost a few kilobytes more. A state per pack was 1.4 MiB.
	const limit = 512 << 10
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > limit {
		t.Fatalf("reading one object from each of %d packs allocated %d bytes, want at most %d", packs, allocated, limit)
	}
}
