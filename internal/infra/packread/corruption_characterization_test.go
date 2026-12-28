package packread

// Characterization tests of damaged packs and indexes: for every branch that
// refuses data, the exact error text a caller gets and its class (corrupt or
// unsupported, never ErrNotFound). The packs are built by hand with
// charPack, so each case damages one field and nothing else.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// charCorrupt starts the text of every corruption error.
const charCorrupt = "packread: corrupt pack data: "

// charID returns an id for an entry whose content does not matter: the id
// git gives a blob holding s.
func charID(s string) plumbing.Hash { return plumbing.ComputeHash(plumbing.BlobObject, []byte(s)) }

// charWantClassified checks err with charWantError against prefix+text, the
// class taken from text: unsupported when text starts with ErrUnsupported's
// text, corrupt otherwise.
func charWantClassified(t testing.TB, what string, err error, prefix, text string) {
	t.Helper()
	unsupported := strings.HasPrefix(text, "packread: unsupported")
	charWantError(t, what, err, prefix+text, !unsupported, unsupported)
}

// TestCharCorruptEntries pins what Object returns for every way the header
// or the zlib stream of a pack entry can be damaged: the exact text, which
// names the object and its pack, and the class. Has still finds every one
// of them: the index lists them, and Has reads no entry. Each pack holds a
// good whole object before the damaged entry; a warm case reads it first,
// so that inflate resets the zlib reader it made instead of making one.
// header and inflate check in a fixed order: a refactor that reorders the
// checks, or merges two branches, changes a text here.
func TestCharCorruptEntries(t *testing.T) {
	good := []byte("a good object\n")
	line := []byte("a line of a large object\n")
	large := bytes.Repeat(line, exactAllocLimit/len(line)+1)[:exactAllocLimit+1]
	delta := charZlib(charDelta(1, 1, charInsert([]byte("x"))))
	for _, tc := range []struct {
		name string
		// add stores the damaged entry and returns its id and the error
		// Object must return after "read <id> from <pack>: ".
		add    func(p *charPack) (plumbing.Hash, string)
		damage func(pack []byte) // changes the pack once built, or nil
		warm   bool
	}{
		{name: "offset inside the pack header", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("offset inside the pack header")
			p.entries = append(p.entries, IndexEntry{Hash: id, Offset: 5})
			return id, charCorrupt + "object offset 5 out of range"
		}},
		{name: "offset at the trailer", add: func(p *charPack) (plumbing.Hash, string) {
			id, at := charID("offset at the trailer"), p.next()
			p.entries = append(p.entries, IndexEntry{Hash: id, Offset: at})
			return id, fmt.Sprintf(charCorrupt+"object offset %d out of range", at)
		}},
		{name: "size of eleven bytes", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("size of eleven bytes")
			p.add(id, []byte{0xb0}, bytes.Repeat([]byte{0x80}, 9), []byte{0})
			return id, charCorrupt + "object size overflows"
		}},
		{name: "size above the limit", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("size above the limit")
			p.add(id, charEntryHeader(objBlob, maxObjectSize+1), charZlib([]byte("small\n")))
			return id, "packread: unsupported: object of 536870913 bytes"
		}},
		{name: "type 0", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("type 0")
			p.add(id, charEntryHeader(0, 6), charZlib([]byte("type 0")))
			return id, charCorrupt + "unknown object type 0"
		}},
		{name: "type 5", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("type 5")
			p.add(id, charEntryHeader(5, 6), charZlib([]byte("type 5")))
			return id, charCorrupt + "unknown object type 5"
		}},
		{name: "distance of nine bytes", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("distance of nine bytes")
			p.add(id, charEntryHeader(objOfsDelta, 4), bytes.Repeat([]byte{0xff}, 8), []byte{0}, delta)
			return id, charCorrupt + "delta base offset overflows"
		}},
		{name: "distance 0", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("distance 0")
			p.add(id, charEntryHeader(objOfsDelta, 4), []byte{0}, delta)
			return id, charCorrupt + "delta base offset 0 out of range"
		}},
		{name: "distance past the start of the pack", add: func(p *charPack) (plumbing.Hash, string) {
			id, at := charID("distance past the start"), p.next()
			p.add(id, charEntryHeader(objOfsDelta, 4), charOfsBase(uint64(at+1)), delta)
			return id, fmt.Sprintf(charCorrupt+"delta base offset %d out of range", at+1)
		}},
		{name: "base inside the pack header", add: func(p *charPack) (plumbing.Hash, string) {
			id, at := charID("base inside the pack header"), p.next()
			p.add(id, charEntryHeader(objOfsDelta, 4), charOfsBase(uint64(at-packHeaderLen+1)), delta)
			return id, charCorrupt + "delta base before pack header"
		}},
		// A REF_DELTA of one byte, the pack's last, whose size goes on in
		// the trailer: the reader never checks the trailer, so the case
		// sets its first byte to end the size there, and the base id that
		// follows lies past the end of the file.
		{name: "base id cut by the end of the pack", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("base id cut")
			p.add(id, []byte{0xf0})
			return id, charCorrupt + "truncated delta base hash"
		}, damage: func(pack []byte) { pack[len(pack)-packTrailerLen] = 0x01 }},
		{name: "data at the trailer", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("data at the trailer")
			p.add(id, charEntryHeader(objBlob, 1))
			return id, charCorrupt + "object data out of range"
		}},
		{name: "zlib header", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("zlib header")
			p.add(id, charEntryHeader(objBlob, 4), []byte{0, 0, 0, 0})
			return id, charCorrupt + "zlib: zlib: invalid header"
		}},
		{name: "zlib header, reader reused", warm: true, add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("zlib header")
			p.add(id, charEntryHeader(objBlob, 4), []byte{0, 0, 0, 0})
			return id, charCorrupt + "zlib: zlib: invalid header"
		}},
		{name: "stream shorter than its size", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("stream shorter than its size")
			p.add(id, charEntryHeader(objBlob, 10), charZlib([]byte("short")))
			return id, charCorrupt + "inflate 10 bytes: unexpected EOF"
		}},
		{name: "stream longer than its size", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("stream longer than its size")
			p.add(id, charEntryHeader(objBlob, 3), charZlib([]byte("longer")))
			return id, charCorrupt + "inflate: stream longer than declared size"
		}},
		{name: "checksum", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("checksum")
			stream := charStored([]byte("checksum"))
			stream[len(stream)-1] ^= 0xff
			p.add(id, charEntryHeader(objBlob, 8), stream)
			return id, charCorrupt + "inflate: zlib: invalid checksum"
		}},
		{name: "length of a stored block", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("length of a stored block")
			stream := charStored([]byte("checksum"))
			stream[5] ^= 0xff // the complement of the block's length
			p.add(id, charEntryHeader(objBlob, 8), stream)
			return id, charCorrupt + "inflate 8 bytes: flate: corrupt input before offset 5"
		}},
		// A delta on the good object, whose own data is damaged: the walk
		// down the chain reads its header and inflates the base, and the
		// walk back up fails.
		{name: "delta stream shorter than its size", add: func(p *charPack) (plumbing.Hash, string) {
			id, at := charID("delta stream shorter than its size"), p.next()
			p.add(id, charEntryHeader(objOfsDelta, 10), charOfsBase(uint64(at-packHeaderLen)), charZlib([]byte("short")))
			return id, charCorrupt + "inflate 10 bytes: unexpected EOF"
		}},
		{name: "delta for a base of another size", add: func(p *charPack) (plumbing.Hash, string) {
			id, at := charID("delta for a base of another size"), p.next()
			d := charDelta(len(good)+1, 1, charInsert([]byte("x")))
			p.add(id, charEntryHeader(objOfsDelta, uint64(len(d))), charOfsBase(uint64(at-packHeaderLen)), charZlib(d))
			return id, fmt.Sprintf(charCorrupt+"delta base size %d, have %d", len(good)+1, len(good))
		}},
		// Above exactAllocLimit inflate grows its buffer with the data
		// (inflateLarge): the same defects take another path there.
		{name: "large stream shorter than its size", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("large stream shorter than its size")
			p.add(id, charEntryHeader(objBlob, exactAllocLimit+10), charZlib(make([]byte, 100)))
			return id, fmt.Sprintf(charCorrupt+"inflate 100 of %d bytes: EOF", exactAllocLimit+10)
		}},
		{name: "large stream with a bad checksum", add: func(p *charPack) (plumbing.Hash, string) {
			id := charID("large stream with a bad checksum")
			stream := charZlib(large)
			stream[len(stream)-1] ^= 0xff
			p.add(id, charEntryHeader(objBlob, uint64(len(large))), stream)
			return id, charCorrupt + "inflate: zlib: invalid checksum"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p charPack
			goodID, _ := p.whole(objBlob, good)
			id, want := tc.add(&p)
			pack := p.pack()
			if tc.damage != nil {
				tc.damage(pack)
			}
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "corrupt", pack, p.index(pack, charNoLimit))
			r := charReader(t, objectsDir)
			if tc.warm {
				charWantObject(t, r, charObject{id: goodID, typ: plumbing.BlobObject, content: good})
			}
			_, err := r.Object(id)
			charWantClassified(t, "Object", err, fmt.Sprintf("read %s from %s: ", id, name), want)
			if ok, err := r.Has(id); !ok || err != nil {
				t.Fatalf("Has(%s) = %v, %v; the index lists it", id, ok, err)
			}
		})
	}
}

// TestCharPackTruncatedUnderTheReader pins what Object returns when a pack
// is cut short after the reader opened it. The reader bounds its reads by
// the size it found at open, so the header read comes back empty for an
// entry now past the end, and short for an entry the end now splits, in
// its size or in its distance to its base. The damaged entry is an
// OFS_DELTA whose size and distance take two bytes each.
func TestCharPackTruncatedUnderTheReader(t *testing.T) {
	good := []byte("a good object\n")
	filler := bytes.Repeat([]byte("x"), 200) // puts the delta 128 bytes or more after its base
	target := append(append([]byte(nil), good...), bytes.Repeat([]byte("y"), 20)...)
	delta := charDelta(len(good), len(target), charCopy(0, len(good)), charInsert(target[len(good):]))
	for _, tc := range []struct {
		name string
		keep int64 // bytes of the damaged entry kept
		want string
	}{
		{"entry past the end", 0, charCorrupt + "read object header: EOF"},
		{"size cut", 1, charCorrupt + "truncated object header"},
		{"distance cut", 3, charCorrupt + "truncated object header"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p charPack
			goodID, goodAt := p.whole(objBlob, good)
			p.add(charID(string(filler)), charEntryHeader(objBlob, uint64(len(filler))), charStored(filler))
			id, at := charID(string(target)), p.next()
			size, distance := charEntryHeader(objOfsDelta, uint64(len(delta))), charOfsBase(uint64(at-goodAt))
			if len(size) != 2 || len(distance) != 2 {
				t.Fatalf("the delta's size takes %d bytes and its distance %d, want 2 and 2", len(size), len(distance))
			}
			p.add(id, size, distance, charZlib(delta))
			pack := p.pack()
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "cut", pack, p.index(pack, charNoLimit))
			r := charReader(t, objectsDir)
			charWantObject(t, r, charObject{id: goodID, typ: plumbing.BlobObject, content: good}) // opens the pack
			if err := os.Truncate(filepath.Join(packDir, name+".pack"), at+tc.keep); err != nil {
				t.Fatal(err)
			}
			_, err := r.Object(id)
			charWantError(t, "Object", err, fmt.Sprintf("read %s from %s: %s", id, name, tc.want), true, false)
		})
	}
}

// TestCharCorruptPackFiles pins what Object returns when the pack file
// beside a good index is damaged: each check of openPackFile, with its text
// and class, and a version 3 pack, which reads as version 2 does. Has
// answers from the index alone, so it still finds the object.
func TestCharCorruptPackFiles(t *testing.T) {
	content := []byte("an object of a damaged pack file\n")
	var p charPack
	id, _ := p.whole(objBlob, content)
	pack := p.pack()
	idx := p.index(pack, charNoLimit)
	with := func(at int, v uint32) []byte { // pack with the header integer at at set to v
		out := append([]byte(nil), pack...)
		binary.BigEndian.PutUint32(out[at:], v)
		return out
	}
	for _, tc := range []struct {
		name string
		file []byte
		want string // after "read <id> from <pack>: "; "" when the object reads
	}{
		{"shorter than its header", []byte("PACK\x00"), charCorrupt + "read pack header: EOF"},
		{"bad signature", append([]byte("KCAP"), pack[4:]...), charCorrupt + "bad pack signature"},
		{"version 4", with(4, 4), "packread: unsupported"},
		{"version 3", with(4, 3), ""},
		{"object count", with(8, 2), charCorrupt + "pack has 2 objects, index 1"},
		{"shorter than a header and a trailer", append(pack[:packHeaderLen:packHeaderLen], 0, 0, 0, 0, 0), charCorrupt + "pack too small"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "file", tc.file, idx)
			r := charReader(t, objectsDir)
			if tc.want == "" {
				charWantObject(t, r, charObject{id: id, typ: plumbing.BlobObject, content: content})
				return
			}
			_, err := r.Object(id)
			charWantClassified(t, "Object", err, fmt.Sprintf("read %s from %s: ", id, name), tc.want)
			if ok, err := r.Has(id); !ok || err != nil {
				t.Fatalf("Has(%s) = %v, %v; the index lists it", id, ok, err)
			}
		})
	}
}

// TestCharCorruptIndexes pins what Object, Has and ReadIndexEntries return
// for a damaged index: each check of openPackIndex, which the lookups
// return as it is, and each check of decodeOffset, which the lookups meet
// in their search and wrap as "search <pack>: ...", while ReadIndexEntries
// returns it as it is. ReadIndexEntries alone checks that the ids are
// sorted; a lookup's binary search takes them as they are.
func TestCharCorruptIndexes(t *testing.T) {
	var p charPack
	id, _ := p.whole(objBlob, []byte("an object of a damaged index\n"))
	p.whole(objBlob, []byte("another object of the index\n"))
	pack := p.pack()
	small, large := p.index(pack, charNoLimit), p.index(pack, 0) // 31-bit offsets; 64-bit ones
	const n = 2
	off32 := idxNamesStart + n*(hashLen+4)
	off64 := off32 + n*4
	damage := func(idx []byte, change func(b []byte)) []byte {
		out := append([]byte(nil), idx...)
		change(out)
		return out
	}
	for _, tc := range []struct {
		name   string
		idx    []byte
		want   string
		search bool // the lookups meet the defect in their search
		sorted bool // only ReadIndexEntries sees the defect
	}{
		{name: "shorter than its header", idx: small[:100], want: charCorrupt + "read index header: EOF"},
		{name: "no magic, as in version 1", idx: damage(small, func(b []byte) { b[0] = 0 }), want: "packread: unsupported"},
		{name: "version 3", idx: damage(small, func(b []byte) { b[7] = 3 }), want: "packread: unsupported"},
		{name: "decreasing fan-out", idx: damage(small, func(b []byte) {
			binary.BigEndian.PutUint32(b[idxHeaderLen:], n+1)
		}), want: charCorrupt + "index fan-out is not monotonic"},
		{name: "size that fits no count", idx: append(append([]byte(nil), small...), 0, 0, 0, 0),
			want: fmt.Sprintf(charCorrupt+"index size %d does not match %d objects", len(small)+4, n)},
		{name: "64-bit position beyond the table", idx: damage(small, func(b []byte) {
			for i := 0; i < n; i++ {
				binary.BigEndian.PutUint32(b[off32+4*i:], idxLargeOffset|3)
			}
		}), want: charCorrupt + "large offset entry 3 out of range", search: true},
		{name: "64-bit offset of 2^62", idx: damage(large, func(b []byte) {
			for i := 0; i < n; i++ {
				binary.BigEndian.PutUint64(b[off64+8*i:], maxLargeOffset)
			}
		}), want: charCorrupt + "large offset 4611686018427387904 out of range", search: true},
		{name: "ids out of order", idx: damage(small, func(b []byte) {
			var first [hashLen]byte
			copy(first[:], b[idxNamesStart:])
			copy(b[idxNamesStart:], b[idxNamesStart+hashLen:idxNamesStart+2*hashLen])
			copy(b[idxNamesStart+hashLen:], first[:])
		}), want: charCorrupt + "index names are not sorted", sorted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "index", pack, tc.idx)
			entries, checksum, err := ReadIndexEntries(filepath.Join(packDir, name+".idx"))
			if entries != nil || checksum != plumbing.ZeroHash {
				t.Fatalf("ReadIndexEntries = %d entries, %s; want none", len(entries), checksum)
			}
			charWantClassified(t, "ReadIndexEntries", err, "", tc.want)
			if tc.sorted {
				return
			}
			prefix := ""
			if tc.search {
				prefix = "search " + name + ": "
			}
			r := charReader(t, objectsDir)
			_, err = r.Object(id)
			charWantClassified(t, "Object", err, prefix, tc.want)
			ok, err := r.Has(id)
			if ok {
				t.Fatalf("Has(%s) = true with a damaged index", id)
			}
			charWantClassified(t, "Has", err, prefix, tc.want)
		})
	}
}

// TestCharIndexTruncatedUnderTheReader pins what a lookup returns when an
// index is cut short after the reader opened it: openPackIndex checked the
// size at open, so each table the search reads past the new end fails with
// its own name, wrapped as "search <pack>: ...".
func TestCharIndexTruncatedUnderTheReader(t *testing.T) {
	var p charPack
	id, _ := p.whole(objBlob, []byte("an object of a cut index\n"))
	pack := p.pack()
	for _, tc := range []struct {
		name       string
		off32Limit int64
		keep       int64 // bytes of the index kept
		want       string
	}{
		{"ids cut", charNoLimit, idxNamesStart, charCorrupt + "read index name: EOF"},
		{"31-bit offsets cut", charNoLimit, idxNamesStart + hashLen + 4, charCorrupt + "read index offset: EOF"},
		{"64-bit offsets cut", 0, idxNamesStart + hashLen + 4 + 4, charCorrupt + "read index large offset: EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "cut", pack, p.index(pack, tc.off32Limit))
			r := charReader(t, objectsDir)
			if ok, err := r.Has(id); !ok || err != nil { // opens the index
				t.Fatalf("Has(%s) = %v, %v", id, ok, err)
			}
			if err := os.Truncate(filepath.Join(packDir, name+".idx"), tc.keep); err != nil {
				t.Fatal(err)
			}
			_, err := r.Object(id)
			charWantError(t, "Object", err, fmt.Sprintf("search %s: %s", name, tc.want), true, false)
			ok, err := r.Has(id)
			if ok {
				t.Fatalf("Has(%s) = true with a cut index", id)
			}
			charWantError(t, "Has", err, fmt.Sprintf("search %s: %s", name, tc.want), true, false)
		})
	}
}

// TestCharDeltaBaseSearchMeetsADamagedIndex pins how the errors of two
// packs compose: a REF_DELTA whose base search meets a damaged index in
// another pack fails with that search's error, inside the error of the
// object asked for, never as a base that is not packed.
func TestCharDeltaBaseSearchMeetsADamagedIndex(t *testing.T) {
	base := []byte("the base lives in a pack whose index is damaged\n")
	target := append(append([]byte(nil), base...), "and the delta in a sound one\n"...)
	baseID, targetID := charID(string(base)), charID(string(target))
	var thin, full charPack
	thin.refDelta(targetID, baseID, charDelta(len(base), len(target), charCopy(0, len(base)), charInsert(target[len(base):])))
	full.whole(objBlob, base)
	thinPack, fullPack := thin.pack(), full.pack()
	fullIdx := full.index(fullPack, charNoLimit)
	binary.BigEndian.PutUint32(fullIdx[idxNamesStart+hashLen+4:], idxLargeOffset|3) // its one 31-bit entry

	objectsDir, packDir := charObjectsDir(t)
	thinName := charInstall(t, packDir, "thin", thinPack, thin.index(thinPack, charNoLimit))
	fullName := charInstall(t, packDir, "full", fullPack, fullIdx)
	_, err := charReader(t, objectsDir).Object(targetID)
	charWantError(t, "Object", err, fmt.Sprintf("read %s from %s: search %s: %slarge offset entry 3 out of range",
		targetID, thinName, fullName, charCorrupt), true, false)
}

// charSampledPack returns a pack of minSampled+sampleStride blobs, enough
// for its index to load samples, and its index. It also returns the
// smallest id: a lookup of it searches the first fan-out slot only.
//
// Time: O(n·log n) | Space: O(n), where n is the number of blobs: stored,
// not compressed, since a thousand compressors would dominate the test.
func charSampledPack() (pack, idx []byte, first plumbing.Hash) {
	var p charPack
	for i := 0; i < minSampled+sampleStride; i++ {
		content := []byte(fmt.Sprintf("object %d\n", i))
		p.add(charID(string(content)), charEntryHeader(objBlob, uint64(len(content))), charStored(content))
	}
	pack = p.pack()
	ids := make([]plumbing.Hash, len(p.entries))
	for i, e := range p.entries {
		ids[i] = e.Hash
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	return pack, p.index(pack, charNoLimit), ids[0]
}

// TestCharSampledIndexTruncatedUnderTheReader pins what a lookup returns
// when an index that samples is cut short after the reader opened it: the
// lookup that loads the samples fails reading the ids, and so does a
// sampled lookup once they are loaded, wrapped as "search <pack>: ...".
func TestCharSampledIndexTruncatedUnderTheReader(t *testing.T) {
	pack, idx, first := charSampledPack()
	for _, tc := range []struct {
		name    string
		lookups int // lookups before the index is cut
	}{
		{"while loading the samples", sampleAfter},
		{"once sampled", sampleAfter + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectsDir, packDir := charObjectsDir(t)
			name := charInstall(t, packDir, "sampled", pack, idx)
			r := charReader(t, objectsDir)
			for i := 0; i < tc.lookups; i++ {
				if ok, err := r.Has(first); !ok || err != nil {
					t.Fatalf("lookup %d: Has(%s) = %v, %v", i+1, first, ok, err)
				}
			}
			if err := os.Truncate(filepath.Join(packDir, name+".idx"), idxNamesStart); err != nil {
				t.Fatal(err)
			}
			ok, err := r.Has(first)
			if ok {
				t.Fatalf("Has(%s) = true with a cut index", first)
			}
			charWantError(t, "Has", err, fmt.Sprintf("search %s: %sread index names: EOF", name, charCorrupt), true, false)
		})
	}
}

// TestCharSampledIndexOutOfOrder pins the one check a lookup makes on the
// order of the ids: when an index of more than minSampled objects loads its
// samples, after sampleAfter lookups, samples out of order make that lookup
// fail as corrupt, wrapped as "search <pack>: ...". The lookups before it
// search a part of the index the damage does not reach, and succeed.
func TestCharSampledIndexOutOfOrder(t *testing.T) {
	pack, idx, first := charSampledPack()
	// Swap the second and the third samples, the ids at positions
	// sampleStride and 2·sampleStride, far from the first id's fan-out slot.
	a, b := idxNamesStart+sampleStride*hashLen, idxNamesStart+2*sampleStride*hashLen
	var tmp [hashLen]byte
	copy(tmp[:], idx[a:])
	copy(idx[a:a+hashLen], idx[b:b+hashLen])
	copy(idx[b:], tmp[:])

	objectsDir, packDir := charObjectsDir(t)
	name := charInstall(t, packDir, "sampled", pack, idx)
	r := charReader(t, objectsDir)
	for i := 0; i < sampleAfter; i++ {
		if ok, err := r.Has(first); !ok || err != nil {
			t.Fatalf("lookup %d: Has(%s) = %v, %v", i+1, first, ok, err)
		}
	}
	ok, err := r.Has(first) // loads the samples
	if ok {
		t.Fatalf("Has(%s) = true with samples out of order", first)
	}
	charWantError(t, "Has", err, fmt.Sprintf("search %s: %sindex names are not sorted", name, charCorrupt), true, false)
}
