package packread

import (
	"bufio"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/go-git/go-git/v5/plumbing"
)

// The pack file, version 2 or 3 (gitformat-pack(5)), as this file reads it:
//
//	"PACK" | version uint32 | object count uint32 | entries | SHA-1 of all before
//
// The integers of the header are big-endian. An entry starts with a header.
// Its first byte holds, from the top bit down, a continuation flag, the
// 3-bit entry type and the low 4 bits of the inflated size; while a byte's
// flag is set, the next byte holds a flag and the next 7 bits of the size,
// least significant first. The size is that of the inflated data: the object
// for a whole entry, the delta instructions for a delta. An OFS_DELTA goes on
// with the distance back from its own offset to its base's, in 7-bit groups
// with the same flag but most significant first, and biased: each further
// byte adds one to the value so far before shifting it, so that every
// distance has a single encoding. A REF_DELTA goes on with the 20-byte id of
// its base. The zlib stream of the data follows.

// Pack entry types: the 3-bit type field of an entry header. 5 is reserved
// and 0 invalid.
const (
	objCommit   = 1
	objTree     = 2
	objBlob     = 3
	objTag      = 4
	objOfsDelta = 6 // a delta against the entry a distance back in the same pack
	objRefDelta = 7 // a delta against the object with a given id
)

// The sizes of a pack's header and trailer, and the bounds of reading an
// entry.
const (
	packHeaderLen  = 12      // "PACK", version, object count
	packTrailerLen = hashLen // SHA-1 of everything before it
	// maxHeaderLen covers the type and size (at most 10 bytes) and either an
	// OFS_DELTA distance (at most 10 bytes) or a REF_DELTA base id.
	maxHeaderLen = 10 + hashLen
	// exactAllocLimit is the largest object inflated into a buffer of its
	// declared size (4 MiB).
	exactAllocLimit = 4 << 20
)

// The corruption errors of an entry header whose text has no variable part
// (see corruptText): entrySize and ofsDistance return them.
const (
	errTruncatedHeader   corruptText = "truncated object header"
	errSizeOverflows     corruptText = "object size overflows"
	errDistanceOverflows corruptText = "delta base offset overflows"
)

// packFile reads the entries of one open .pack with positioned reads: it
// parses entry headers and inflates zlib streams.
//
// Invariants: the file starts with a version 2 or 3 header whose object
// count is its index's, and size is its size when opened, so an entry lies
// before size - packTrailerLen.
// Concurrency: positioned reads only, and no state of its own between two
// calls; the Reader's mutex serializes the inflater its entries go through.
type packFile struct {
	f    *os.File
	size int64
}

// inflater is the zlib state the packs of one Reader share: every entry of
// every pack is inflated through it, one at a time.
//
// Invariants: the zero value is ready; br and zr are made by the first
// inflate and reset by the others, whatever pack they read.
// Concurrency: not safe for concurrent use; the Reader's mutex serializes
// it.
// Why it belongs to the Reader and not to a pack: a zlib reader holds a
// 32 KiB window and its tables, and the buffer in front of it 16 KiB. A
// write adds a pack, so a state kept per pack was made again for the first
// entry read from each new one: about 60 KiB on every write of a resident
// process, and on every pack a one-shot process read from.
type inflater struct {
	sec   io.SectionReader // the stream being inflated, from the entry's data to the trailer of its pack
	br    *bufio.Reader    // buffers sec for zr
	zr    io.ReadCloser    // the zlib reader
	extra [1]byte          // the probe for data past the declared size
}

// openPackFile opens the pack at path and checks its header against idx.
//
// Guarantees: the file is closed unless a packFile is returned.
// Errors: os.Open's and Stat's, as they are (os.ErrNotExist when the pack
// was deleted); ErrUnsupported, bare, for a version other than 2 and 3;
// corruption for a short header (its cause in the text, out of the chain:
// see errCorrupt), a bad signature, an object count other than idx's, or a
// file too short for a header and a trailer.
//
// Time: O(1) | Space: O(1): one open, one stat and one 12-byte read.
func openPackFile(path string, idx *packIndex) (_ *packFile, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	var head [packHeaderLen]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return nil, fmt.Errorf("%w: read pack header: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	if string(head[:4]) != "PACK" {
		return nil, fmt.Errorf("%w: bad pack signature", errCorrupt)
	}
	if v := binary.BigEndian.Uint32(head[4:8]); v != 2 && v != 3 {
		return nil, ErrUnsupported
	}
	if n := binary.BigEndian.Uint32(head[8:12]); n != idx.count {
		return nil, fmt.Errorf("%w: pack has %d objects, index %d", errCorrupt, n, idx.count)
	}
	if st.Size() < packHeaderLen+packTrailerLen {
		return nil, fmt.Errorf("%w: pack too small", errCorrupt)
	}
	return &packFile{f: f, size: st.Size()}, nil
}

// close closes the file; closing twice is a no-op.
//
// Errors: the file's Close error.
//
// Time: O(1) | Space: O(1): one system call.
func (p *packFile) close() error {
	if p.f == nil {
		return nil
	}
	err := p.f.Close()
	p.f = nil
	return err
}

// entryHeader is the decoded header of the entry at an offset.
type entryHeader struct {
	typ        int           // an entry type: whole or delta
	size       int64         // inflated size: of the object, or of the delta for a delta entry
	dataStart  int64         // offset of the zlib stream
	baseOffset int64         // OFS_DELTA: offset of the base's entry
	baseHash   plumbing.Hash // REF_DELTA: id of the base
}

// header parses the header of the entry at offset (see the layout above)
// from one positioned read, in three steps: the size (entrySize) and the
// type, then the base of a delta, an OFS_DELTA's distance (ofsDistance) or
// a REF_DELTA's id, then the bound of the data.
//
// Guarantees: typ is a whole or a delta type; size is at most
// maxObjectSize; an OFS_DELTA's baseOffset lies after the pack header and
// before offset; dataStart lies before the trailer.
// Errors, in the order of the checks, so that the first defect of an entry
// names it: corruption for an offset outside the entries, a failed read
// (its cause in the text, out of the chain: see errCorrupt), a truncated
// header or a size that overflows 64 bits; ErrUnsupported for a size above
// maxObjectSize; corruption for an unknown type, a truncated or overflowing
// distance, a base at the entry itself or before the first entry, a truncated
// base id, or data that starts at the trailer.
// Why every bound: the offset comes from an index or from another entry, so
// a damaged pack can point anywhere, and nothing after this re-checks it.
//
// Time: O(1) | Space: O(1): one read of at most maxHeaderLen bytes.
func (p *packFile) header(offset int64) (entryHeader, error) {
	limit := p.size - packTrailerLen
	if offset < packHeaderLen || offset >= limit {
		return entryHeader{}, fmt.Errorf("%w: object offset %d out of range", errCorrupt, offset)
	}
	var buf [maxHeaderLen]byte
	n, err := p.f.ReadAt(buf[:], offset)
	if n == 0 && err != nil {
		return entryHeader{}, fmt.Errorf("%w: read object header: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	// ReadAt fails whenever it reads less than asked, so b holds a byte at
	// least; the entry may end before the buffer does.
	b := buf[:n]
	size, pos, err := entrySize(b)
	if err != nil {
		return entryHeader{}, err
	}
	if size > maxObjectSize {
		return entryHeader{}, fmt.Errorf("%w: object of %d bytes", ErrUnsupported, size)
	}
	typ := int(b[0]>>4) & 7
	h := entryHeader{typ: typ, size: int64(size)}
	switch typ {
	case objCommit, objTree, objBlob, objTag:
	case objOfsDelta:
		var rel uint64
		if rel, pos, err = ofsDistance(b, pos); err != nil {
			return entryHeader{}, err
		}
		if rel == 0 || rel > uint64(offset) {
			return entryHeader{}, fmt.Errorf("%w: delta base offset %d out of range", errCorrupt, rel)
		}
		h.baseOffset = offset - int64(rel)
		if h.baseOffset < packHeaderLen {
			return entryHeader{}, fmt.Errorf("%w: delta base before pack header", errCorrupt)
		}
	case objRefDelta:
		if pos+hashLen > len(b) {
			return entryHeader{}, fmt.Errorf("%w: truncated delta base hash", errCorrupt)
		}
		copy(h.baseHash[:], b[pos:pos+hashLen])
		pos += hashLen
	default:
		return entryHeader{}, fmt.Errorf("%w: unknown object type %d", errCorrupt, typ)
	}
	h.dataStart = offset + int64(pos)
	if h.dataStart >= limit {
		return entryHeader{}, fmt.Errorf("%w: object data out of range", errCorrupt)
	}
	return h, nil
}

// entrySize decodes the inflated size of the entry whose header starts b:
// its low 4 bits share the first byte with the type, and its next bits
// follow 7 a byte, least significant first, for as long as the top bit of a
// byte is set. It returns the size and the position after it.
//
// Requires: b holds a byte at least.
// Guarantees: the size is not checked: header bounds it before it checks
// the type, so that an oversized entry of any type is unsupported rather
// than corrupt.
// Errors: errTruncatedHeader when b ends while the top bit is set,
// errSizeOverflows on an eleventh byte.
// Known gap: a tenth byte, which git refuses, shifts by 60 and loses its
// bits above bit 63, so a size of 2^64 or more passes for its low bits;
// inflate then finds the stream longer or shorter than that size.
// Concurrency: pure; safe from any goroutine.
// Why constant errors and the type left to header: they keep it within the
// compiler's inlining budget, so that header, which decodes every entry
// read, pays no call for it (a call cost about 4 ns an entry, half of the
// decoding).
//
// Time: O(1) | Space: O(1): at most 10 bytes are read.
func entrySize(b []byte) (uint64, int, error) {
	c, pos := b[0], 1
	size := uint64(c & 0x0f)
	for shift := uint(4); c&0x80 != 0; shift += 7 {
		if pos >= len(b) {
			return 0, 0, errTruncatedHeader
		}
		if shift > 60 {
			return 0, 0, errSizeOverflows
		}
		c = b[pos]
		pos++
		size |= uint64(c&0x7f) << shift
	}
	return size, pos, nil
}

// ofsDistance decodes the distance back from an OFS_DELTA entry to its base,
// which starts at b[pos]: 7 bits a byte, most significant first, for as long
// as the top bit of a byte is set, each byte after the first adding one to
// the value so far before the shift (see the layout above). It returns the
// distance and the position after it.
//
// Errors: errTruncatedHeader when b ends while the top bit is set,
// errDistanceOverflows when the distance would pass 2^63 (on a ninth or a
// tenth byte).
// Concurrency: pure; safe from any goroutine.
// Why constant errors: as for entrySize, header inlines it.
//
// Time: O(1) | Space: O(1): at most 10 bytes are read.
func ofsDistance(b []byte, pos int) (uint64, int, error) {
	var rel uint64
	for i := pos; i < len(b); i++ {
		c := b[i]
		if i > pos {
			if rel > (1<<56)-1 { // (rel+1)<<7 would pass 2^63
				return 0, 0, errDistanceOverflows
			}
			rel = (rel + 1) << 7
		}
		rel |= uint64(c & 0x7f)
		if c&0x80 == 0 {
			return rel, i + 1, nil
		}
	}
	return 0, 0, errTruncatedHeader
}

// inflate decompresses the zlib stream at h.dataStart into exactly h.size
// bytes, through z, and checks that the stream ends there, which also
// verifies its Adler-32 checksum.
//
// Guarantees: the result's capacity is its length, so whoever keeps it (the
// base cache, the caller's object cache) holds what it counts.
// Errors: corruption for a bad zlib header, a stream shorter or longer than
// h.size, or a checksum mismatch; the cause stays in the text, out of the
// chain (see errCorrupt). A checksum error that comes with the last bytes
// is reported by the final probe.
// Why the readers are reused: see inflater; keeping the section reader and
// the probe byte in z spares two more heap allocations per entry.
// Why two ways to fill the result: up to exactAllocLimit it has its declared
// size from the start; above, it grows with the data actually inflated
// (inflateLarge), so that a corrupt size field cannot allocate hundreds of
// megabytes up front.
//
// Time: O(c + e) | Space: O(e), where c is the compressed size and e is
// h.size.
func (p *packFile) inflate(z *inflater, h entryHeader) ([]byte, error) {
	z.sec = *io.NewSectionReader(p.f, h.dataStart, p.size-packTrailerLen-h.dataStart)
	if z.br == nil {
		z.br = bufio.NewReaderSize(&z.sec, 16<<10)
	} else {
		z.br.Reset(&z.sec)
	}
	if z.zr == nil {
		zr, err := zlib.NewReader(z.br)
		if err != nil {
			return nil, fmt.Errorf("%w: zlib: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
		}
		z.zr = zr
	} else if err := z.zr.(zlib.Resetter).Reset(z.br, nil); err != nil {
		return nil, fmt.Errorf("%w: zlib: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	var out []byte
	if h.size <= exactAllocLimit {
		out = make([]byte, h.size)
		if _, err := io.ReadFull(z.zr, out); err != nil {
			return nil, fmt.Errorf("%w: inflate %d bytes: %v", errCorrupt, h.size, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
		}
	} else {
		var err error
		if out, err = z.inflateLarge(h.size); err != nil {
			return nil, err
		}
	}
	if n, err := z.zr.Read(z.extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		if err == nil || errors.Is(err, io.EOF) {
			err = errors.New("stream longer than declared size")
		}
		return nil, fmt.Errorf("%w: inflate: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	return out, nil
}

// inflateLarge reads the first size bytes of z's zlib stream into a buffer
// that starts at exactAllocLimit bytes and doubles each time it fills, but
// never beyond size.
//
// Requires: size > exactAllocLimit, and inflate positioned z.zr.
// Guarantees: the result has length and capacity size.
// Errors: corruption when the stream ends (EOF) or fails before size bytes;
// its text gives the bytes inflated by then. An error that comes with the
// last byte is left to inflate's probe, which reads it again: zlib keeps
// its error.
// Concurrency: as inflate, whose zlib reader it drains; the Reader's mutex
// serializes it.
// Why the buffer stops at size: a buffer that doubles past it would hold up
// to twice the object, which every cache counting the object's length would
// miss. Why not slices.Grow: append rounds a capacity up to its size class.
//
// Time: O(e) | Space: O(e), where e is size: the doublings copy fewer than
// 2·e bytes in all, and at most two buffers, together under 2·e bytes, are
// alive at once.
func (z *inflater) inflateLarge(size int64) ([]byte, error) {
	out := make([]byte, exactAllocLimit)
	n := 0 // bytes inflated into out
	for int64(n) < size {
		if n == len(out) {
			grown := make([]byte, min(2*int64(n), size))
			copy(grown, out)
			out = grown
		}
		m, err := z.zr.Read(out[n:])
		n += m
		if err != nil && int64(n) < size {
			return nil, fmt.Errorf("%w: inflate %d of %d bytes: %v", errCorrupt, n, size, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
		}
	}
	return out, nil
}

// objectType maps a pack entry type to go-git's object type. go-git numbers
// the whole types as the pack format does, so they convert; a delta has the
// type of its base, never its own, so 6 and 7, like every other number, are
// invalid here.
func objectType(t int) plumbing.ObjectType {
	if t < objCommit || t > objTag {
		return plumbing.InvalidObject
	}
	return plumbing.ObjectType(t)
}

// applyDelta builds a target object from base and a delta (gitformat-pack(5),
// "Deltified representation"):
//
//	base size, target size  7-bit groups, least significant first, the top
//	                        bit set on every byte but the last
//	then, to the end of the delta, instructions:
//	1xxxxxxx  copy: bits 0-3 say which of 4 offset bytes follow, bits 4-6
//	          which of 3 size bytes, each least significant first; absent
//	          bytes are zero, and a size of 0 means 0x10000
//	0nnnnnnn  insert the next n bytes of the delta (n from 1 to 127)
//	00000000  reserved
//
// It reads the two sizes (deltaSizes), then runs the instructions into a
// target allocated to its declared size.
//
// Guarantees: the result has exactly the declared target size, and its
// capacity is its length; every copy lies within base and every insert
// within the delta.
// Errors: deltaSizes' (a truncated or overflowing size, a base of another
// size, ErrUnsupported for a target above maxObjectSize); corruption for a
// reserved instruction, a truncated copy, a copy or insert out of range, or
// a target of another size.
// Concurrency: pure; safe from any goroutine.
// Why the target is allocated whole: its size is declared and capped, and
// appending into exact capacity copies nothing twice.
// Why one loop decodes a copy: its seven argument bytes are one
// little-endian field, offset in bytes 0-3 and size in bytes 4-6, and bit i
// of the instruction says whether byte i is present.
//
// Time: O(t + l) | Space: O(t), where t is the target size and l the length
// of the delta.
func applyDelta(base, delta []byte) ([]byte, error) {
	dstSize, pos, err := deltaSizes(base, delta)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, dstSize)
	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		if cmd&0x80 == 0 { // insert the next cmd bytes; 0 is reserved
			n := int(cmd)
			if n == 0 {
				return nil, fmt.Errorf("%w: reserved delta opcode", errCorrupt)
			}
			if pos+n > len(delta) || uint64(len(out)+n) > dstSize {
				return nil, fmt.Errorf("%w: delta insert out of range", errCorrupt)
			}
			out = append(out, delta[pos:pos+n]...)
			pos += n
			continue
		}
		var arg uint64 // byte i of the copy's arguments at bits 8i to 8i+7
		for i := uint(0); i < 7; i++ {
			if cmd&(1<<i) == 0 {
				continue
			}
			if pos >= len(delta) { // byte i belongs to the offset (0-3) or the size (4-6)
				return nil, fmt.Errorf("%w: truncated copy %s", errCorrupt, [2]string{"offset", "size"}[i/4])
			}
			arg |= uint64(delta[pos]) << (8 * i)
			pos++
		}
		off, size := arg&0xffffffff, arg>>32
		if size == 0 {
			size = 0x10000
		}
		// off < 2^32 and size < 2^24: the sum cannot wrap.
		if off+size > uint64(len(base)) || uint64(len(out))+size > dstSize {
			return nil, fmt.Errorf("%w: delta copy out of range", errCorrupt)
		}
		out = append(out, base[off:off+size]...)
	}
	if uint64(len(out)) != dstSize {
		return nil, fmt.Errorf("%w: delta produced %d bytes, want %d", errCorrupt, len(out), dstSize)
	}
	return out, nil
}

// deltaSizes reads the header of delta: the size of the base, which must be
// len(base), then the size of the target, each 7 bits a byte, least
// significant first, for as long as the top bit of a byte is set. It
// returns the target size and the position of the first instruction.
//
// Guarantees: the target size is at most maxObjectSize.
// Errors: corruption when delta ends inside a size, on a size's eleventh
// byte, and for a base of another size, checked before the target size is
// read; ErrUnsupported for a target above maxObjectSize, refused before
// anything is allocated for it.
// Known gap, pinned by a test: a size's tenth byte shifts by 63 and loses
// its bits above bit 63, so a base size of 2^64 or more passes for its low
// bits.
// Concurrency: pure; safe from any goroutine.
// Why one loop for both sizes: they share their encoding, and it keeps the
// decoding in this frame, where a helper per size would add two calls to
// every delta applied.
//
// Time: O(1) | Space: O(1): at most 22 bytes are read.
func deltaSizes(base, delta []byte) (uint64, int, error) {
	var size [2]uint64 // of the base, then of the target
	pos := 0
	for k := range size {
		for shift := uint(0); ; shift += 7 {
			if pos >= len(delta) {
				return 0, 0, fmt.Errorf("%w: truncated delta header", errCorrupt)
			}
			c := delta[pos]
			pos++
			if shift > 63 {
				return 0, 0, fmt.Errorf("%w: delta size overflows", errCorrupt)
			}
			size[k] |= uint64(c&0x7f) << shift
			if c&0x80 == 0 {
				break
			}
		}
		if k == 0 && size[0] != uint64(len(base)) {
			return 0, 0, fmt.Errorf("%w: delta base size %d, have %d", errCorrupt, size[0], len(base))
		}
	}
	if size[1] > maxObjectSize {
		return 0, 0, fmt.Errorf("%w: delta target of %d bytes", ErrUnsupported, size[1])
	}
	return size[1], pos, nil
}
