package packread

// Helpers of the characterization tests. They build packs and indexes byte by
// byte, following gitformat-pack(5), so that the tests control every field of
// both files and run where git is not installed. charGitAgrees proves, where
// git is installed, that a pack built this way is a pack as git understands
// it.

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/adler32"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// charNoLimit is the offset above which git stores an index entry in the
// 64-bit table when it is not asked for a lower limit.
const charNoLimit = 0x7fffffff

// charEntryHeader returns the bytes that start a pack entry: its type and the
// size of its inflated data.
//
// Time: O(k) | Space: O(k), where k is the length of the encoding: four
// bits of the size in the first byte, seven in each other, ten bytes at
// most.
func charEntryHeader(typ int, size uint64) []byte {
	b := byte(typ)<<4 | byte(size&0x0f)
	size >>= 4
	var out []byte
	for size != 0 {
		out = append(out, b|0x80)
		b = byte(size & 0x7f)
		size >>= 7
	}
	return append(out, b)
}

// charOfsBase returns the second field of an OFS_DELTA entry: how many bytes
// before the entry its base starts.
//
// Time: O(k²) | Space: O(k), where k is the length of the encoding, ten
// bytes at most: each byte is prepended.
func charOfsBase(rel uint64) []byte {
	out := []byte{byte(rel & 0x7f)}
	for rel >>= 7; rel != 0; rel >>= 7 {
		rel--
		out = append([]byte{0x80 | byte(rel&0x7f)}, out...)
	}
	return out
}

// charZlib compresses data the way git stores an object or a delta.
//
// Time: O(n) | Space: O(n), where n is len(data).
func charZlib(data []byte) []byte {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	_, _ = w.Write(data)
	_ = w.Close()
	return buf.Bytes()
}

// charStored returns a zlib stream that holds data in one stored block. Its
// bytes do not depend on a compressor, so a test can damage a chosen field:
// two header bytes, the block header, the length and its complement, the
// data, and the Adler-32 of the data. data must be shorter than 64 KiB, the
// most one stored block holds.
//
// Time: O(n) | Space: O(n), where n is len(data).
func charStored(data []byte) []byte {
	out := []byte{0x78, 0x01, 0x01}
	out = binary.LittleEndian.AppendUint16(out, uint16(len(data)))
	out = binary.LittleEndian.AppendUint16(out, ^uint16(len(data)))
	out = append(out, data...)
	return binary.BigEndian.AppendUint32(out, adler32.Checksum(data))
}

// charDeltaSize returns a size as the header of a delta stores it.
//
// Time: O(k) | Space: O(k), where k is the length of the encoding: seven
// bits a byte, ten bytes at most.
func charDeltaSize(v uint64) []byte {
	var out []byte
	for ; v >= 0x80; v >>= 7 {
		out = append(out, byte(v)|0x80)
	}
	return append(out, byte(v))
}

// charDelta returns delta instructions: the size of the base, the size of the
// target, and the operations that build the target.
//
// Time: O(n) | Space: O(n), where n is the total length of ops.
func charDelta(baseSize, targetSize int, ops ...[]byte) []byte {
	out := append(charDeltaSize(uint64(baseSize)), charDeltaSize(uint64(targetSize))...)
	for _, op := range ops {
		out = append(out, op...)
	}
	return out
}

// charCopy returns the operation that copies size bytes of the base, from
// off, with the shortest encoding (the one git writes).
//
// Time: O(1) | Space: O(1): one command byte and at most seven arguments.
func charCopy(off, size int) []byte {
	cmd := byte(0x80)
	var args []byte
	for i := 0; i < 4; i++ {
		if b := byte(off >> (8 * i)); b != 0 {
			cmd |= 1 << i
			args = append(args, b)
		}
	}
	if size != 0x10000 {
		for i := 0; i < 3; i++ {
			if b := byte(size >> (8 * i)); b != 0 {
				cmd |= 0x10 << i
				args = append(args, b)
			}
		}
	}
	return append([]byte{cmd}, args...)
}

// charInsert returns the operations that add data to the target, at most 127
// bytes each.
//
// Time: O(n) | Space: O(n), where n is len(data).
func charInsert(data []byte) []byte {
	var out []byte
	for len(data) > 0 {
		n := min(len(data), 127)
		out = append(out, byte(n))
		out = append(out, data[:n]...)
		data = data[n:]
	}
	return out
}

// charPack assembles a version 2 pack, and the entries of its index, one
// entry after the other. Not safe for concurrent use.
type charPack struct {
	body    bytes.Buffer // the entries, without the 12-byte header
	entries []IndexEntry // in the order they were added
}

// next returns the offset the next entry will have.
func (p *charPack) next() int64 { return int64(packHeaderLen + p.body.Len()) }

// add appends an entry made of the given parts and records it under id. It
// returns the offset of the entry.
//
// Time: O(s) | Space: O(s), where s is the total length of parts, copied
// into the body and summed into the entry's CRC-32.
func (p *charPack) add(id plumbing.Hash, parts ...[]byte) int64 {
	offset := p.next()
	crc := crc32.NewIEEE()
	for _, part := range parts {
		p.body.Write(part)
		crc.Write(part)
	}
	p.entries = append(p.entries, IndexEntry{Hash: id, Offset: offset, CRC: crc.Sum32()})
	return offset
}

// whole stores content as a whole object of the given pack type, under the id
// git gives it.
//
// Time: O(n) | Space: O(n), where n is len(content), hashed and compressed.
func (p *charPack) whole(typ int, content []byte) (plumbing.Hash, int64) {
	id := plumbing.ComputeHash(objectType(typ), content)
	return id, p.add(id, charEntryHeader(typ, uint64(len(content))), charZlib(content))
}

// ofsDelta stores delta as an OFS_DELTA entry whose base is the entry at
// base, under id, the id of the object it builds.
//
// Time: O(n) | Space: O(n), where n is len(delta), compressed.
func (p *charPack) ofsDelta(id plumbing.Hash, base int64, delta []byte) int64 {
	return p.add(id, charEntryHeader(objOfsDelta, uint64(len(delta))), charOfsBase(uint64(p.next()-base)), charZlib(delta))
}

// refDelta stores delta as a REF_DELTA entry whose base is the object base,
// under id, the id of the object it builds.
//
// Time: O(n) | Space: O(n), where n is len(delta), compressed.
func (p *charPack) refDelta(id, base plumbing.Hash, delta []byte) int64 {
	return p.add(id, charEntryHeader(objRefDelta, uint64(len(delta))), base[:], charZlib(delta))
}

// pack returns the pack file: the header, the entries, and the SHA-1 of both.
//
// Time: O(b) | Space: O(b), where b is the size of the body, copied and
// hashed.
func (p *charPack) pack() []byte {
	out := make([]byte, 0, packHeaderLen+p.body.Len()+packTrailerLen)
	out = append(out, "PACK"...)
	out = binary.BigEndian.AppendUint32(out, 2)
	out = binary.BigEndian.AppendUint32(out, uint32(len(p.entries)))
	out = append(out, p.body.Bytes()...)
	sum := sha1.Sum(out)
	return append(out, sum[:]...)
}

// index returns the index of pack, the bytes p.pack returned (see charIndex).
//
// Time: O(n·log n) | Space: O(n), as charIndex.
func (p *charPack) index(pack []byte, off32Limit int64) []byte {
	return charIndex(p.entries, pack[len(pack)-packTrailerLen:], off32Limit)
}

// charIndex returns a version 2 index of entries for a pack that ends with
// packSum. Like git, it stores an offset in the 64-bit table when the offset
// does not fit 31 bits or is above off32Limit, and it ends the file with the
// SHA-1 of everything before. The result is byte for byte what git
// index-pack writes (charGitAgrees checks it), unlike buildIndex.
//
// Time: O(n·log n) | Space: O(n), where n is len(entries), sorted by id.
func charIndex(entries []IndexEntry, packSum []byte, off32Limit int64) []byte {
	sorted := append([]IndexEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool { return bytes.Compare(sorted[i].Hash[:], sorted[j].Hash[:]) < 0 })
	out := append([]byte(idxMagic), 0, 0, 0, 2)
	var fanout [256]uint32
	for _, e := range sorted {
		for b := int(e.Hash[0]); b < 256; b++ {
			fanout[b]++
		}
	}
	for _, n := range fanout {
		out = binary.BigEndian.AppendUint32(out, n)
	}
	for _, e := range sorted {
		out = append(out, e.Hash[:]...)
	}
	for _, e := range sorted {
		out = binary.BigEndian.AppendUint32(out, e.CRC)
	}
	var large []int64
	for _, e := range sorted {
		if e.Offset < idxLargeOffset && e.Offset <= off32Limit {
			out = binary.BigEndian.AppendUint32(out, uint32(e.Offset))
			continue
		}
		out = binary.BigEndian.AppendUint32(out, idxLargeOffset|uint32(len(large)))
		large = append(large, e.Offset)
	}
	for _, off := range large {
		out = binary.BigEndian.AppendUint64(out, uint64(off))
	}
	out = append(out, packSum...)
	sum := sha1.Sum(out)
	return append(out, sum[:]...)
}

// charObjectsDir returns an empty objects directory and its pack directory,
// under a directory the test removes when it ends. It fails the test when
// they cannot be created.
//
// Time: O(1) | Space: O(1): two directories.
func charObjectsDir(t testing.TB) (objectsDir, packDir string) {
	t.Helper()
	objectsDir = filepath.Join(t.TempDir(), "objects")
	packDir = filepath.Join(objectsDir, "pack")
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		t.Fatal(err)
	}
	return objectsDir, packDir
}

// charInstall writes a pack and its index under packDir as pack-<name>.pack
// and pack-<name>.idx, and returns the name the reader gives the pack. It
// fails the test when a file cannot be written.
//
// Time: O(p + x) | Space: O(1), where p and x are the sizes of the pack and
// of the index.
func charInstall(t testing.TB, packDir, name string, pack, idx []byte) string {
	t.Helper()
	base := "pack-" + name
	charWriteFile(t, filepath.Join(packDir, base+".pack"), pack)
	charWriteFile(t, filepath.Join(packDir, base+".idx"), idx)
	return base
}

// charWriteFile writes a file a test may write again or truncate later: its
// mode is 0644, where git writes its packs read-only. It fails the test
// when the file cannot be written.
//
// Time: O(n) | Space: O(1), where n is len(data).
func charWriteFile(t testing.TB, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// charReader returns a reader of objectsDir. The test closes it when it ends,
// before its temporary directory is removed: Windows does not delete a file
// that is open. Call it after the directory was created with t.TempDir.
func charReader(t testing.TB, objectsDir string) *Reader {
	t.Helper()
	r := NewReader(objectsDir)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// charObject is an object a test expects to read.
type charObject struct {
	id      plumbing.Hash
	typ     plumbing.ObjectType
	content []byte
}

// charWantObject reads want.id through Object and Has and fails the test
// unless the reader returns exactly the wanted object.
//
// Time: O(m) | Space: O(1), plus the two lookups, where m is the size of
// the object.
func charWantObject(t testing.TB, r *Reader, want charObject) {
	t.Helper()
	got, err := r.Object(want.id)
	if err != nil {
		t.Fatalf("Object(%s): %v", want.id, err)
	}
	if got.Hash() != want.id || got.Type() != want.typ || !bytes.Equal(got.Bytes(), want.content) ||
		got.Size() != int64(len(want.content)) {
		t.Fatalf("Object(%s) = %s %s, %d bytes %q; want %s, %d bytes %q", want.id,
			got.Hash(), got.Type(), got.Size(), charShort(got.Bytes()), want.typ, len(want.content), charShort(want.content))
	}
	if ok, err := r.Has(want.id); err != nil || !ok {
		t.Fatalf("Has(%s) = %v, %v; want true", want.id, ok, err)
	}
}

// charShort keeps a failure message readable when an object is large: it
// returns b, or a copy of its first 80 bytes followed by "...".
//
// Time: O(1) | Space: O(1): at most 83 bytes are copied.
func charShort(b []byte) []byte {
	if len(b) > 80 {
		return append(append([]byte(nil), b[:80]...), "..."...)
	}
	return b
}

// charWantError fails the test unless err has exactly the wanted text and
// the wanted classification: corrupt data (IsCorrupt), unsupported data
// (ErrUnsupported), or neither. Such an error is never ErrNotFound: the
// caller must not take a damaged pack for a missing object.
func charWantError(t testing.TB, what string, err error, text string, corrupt, unsupported bool) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: no error, want %q", what, text)
	}
	if err.Error() != text {
		t.Fatalf("%s:\n got %q\nwant %q", what, err.Error(), text)
	}
	if IsCorrupt(err) != corrupt || errors.Is(err, ErrUnsupported) != unsupported {
		t.Fatalf("%s: IsCorrupt = %v, is ErrUnsupported = %v; want %v, %v (%v)",
			what, IsCorrupt(err), errors.Is(err, ErrUnsupported), corrupt, unsupported, err)
	}
	if errors.Is(err, ErrNotFound) {
		t.Fatalf("%s: %v is ErrNotFound", what, err)
	}
}

// charGitAgrees installs pack in a bare repository and checks that git
// writes the index idx for it, byte for byte, and that the reader returns
// every object as git cat-file prints it. It skips when git is not installed.
//
// Time: O(B) | Space: O(B), plus git index-pack and cat-file, where B is the
// total size of the objects of pack.
func charGitAgrees(t *testing.T, pack, idx []byte, off32Limit int64) {
	t.Helper()
	dir := newRepo(t)
	packDir := filepath.Join(dir, "objects", "pack")
	base := filepath.Join(packDir, "pack-"+hex.EncodeToString(pack[len(pack)-packTrailerLen:]))
	charWriteFile(t, base+".pack", pack)
	runGit(t, dir, nil, "index-pack", fmt.Sprintf("--index-version=2,%d", off32Limit), "-o", base+".idx", base+".pack")
	gitIdx, err := os.ReadFile(base + ".idx")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gitIdx, idx) {
		t.Fatalf("git index-pack wrote another index than the handmade one:\n git %x\nhand %x", gitIdx, idx)
	}
	want := allObjects(t, dir)
	if entries, _, err := ReadIndexEntries(base + ".idx"); err != nil || len(entries) != len(want) {
		t.Fatalf("the index has %d entries (%v), git lists %d objects", len(entries), err, len(want))
	}
	checkAllObjects(t, charReader(t, filepath.Join(dir, "objects")), want)
}
