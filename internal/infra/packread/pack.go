package packread

import (
	"bufio"
	"bytes"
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

// packFile reads the entries of one open .pack with positioned reads: it
// parses entry headers and inflates zlib streams.
//
// Invariants: the file starts with a version 2 or 3 header whose object
// count is its index's, and size is its size when opened, so an entry lies
// before size - packTrailerLen.
// Concurrency: not safe for concurrent use (inflate reuses sec, br, zr and
// extra); the Reader's mutex serializes it.
type packFile struct {
	f     *os.File
	size  int64
	sec   io.SectionReader // the stream inflate reads, from the entry's data to the trailer
	br    *bufio.Reader    // buffers sec for zr; made by the first inflate
	zr    io.ReadCloser    // the zlib reader; made by the first inflate, reset by the others
	extra [1]byte          // inflate's probe for data past the declared size
}

// openPackFile opens the pack at path and checks its header against idx.
//
// Guarantees: the file is closed unless a packFile is returned.
// Errors: os.Open's and Stat's, as they are (os.ErrNotExist when the pack
// was deleted); ErrUnsupported, bare, for a version other than 2 and 3;
// corruption for a short header, a bad signature, an object count other than
// idx's, or a file too short for a header and a trailer.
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
		return nil, fmt.Errorf("%w: read pack header: %v", errCorrupt, err)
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
// from one positioned read.
//
// Guarantees: typ is a whole or a delta type; size is at most
// maxObjectSize; an OFS_DELTA's baseOffset lies after the pack header and
// before offset; dataStart lies before the trailer.
// Errors: ErrUnsupported for a size above maxObjectSize; corruption for an
// offset outside the entries, a failed read, a truncated header, a size or
// distance that overflows 64 bits, an unknown type, or a base or data out of
// range.
// Why every bound: the offset comes from an index or from another entry, so
// a damaged pack can point anywhere, and nothing after this re-checks it. A
// size's tenth byte shifts by 60 and loses its bits above bit 63; an
// eleventh is an overflow.
//
// Time: O(1) | Space: O(1).
func (p *packFile) header(offset int64) (entryHeader, error) {
	limit := p.size - packTrailerLen
	if offset < packHeaderLen || offset >= limit {
		return entryHeader{}, fmt.Errorf("%w: object offset %d out of range", errCorrupt, offset)
	}
	var buf [maxHeaderLen]byte
	n, err := p.f.ReadAt(buf[:], offset)
	if n == 0 && err != nil {
		return entryHeader{}, fmt.Errorf("%w: read object header: %v", errCorrupt, err)
	}
	// ReadAt fails whenever it reads less than asked, so b holds a byte at
	// least; the entry may end before the buffer does.
	b, pos := buf[:n], 1
	next := func() (byte, error) {
		if pos >= len(b) {
			return 0, fmt.Errorf("%w: truncated object header", errCorrupt)
		}
		c := b[pos]
		pos++
		return c, nil
	}

	c := b[0]
	h := entryHeader{typ: int(c>>4) & 7}
	size := uint64(c & 0x0f)
	for shift := uint(4); c&0x80 != 0; shift += 7 {
		if c, err = next(); err != nil {
			return entryHeader{}, err
		}
		if shift > 60 {
			return entryHeader{}, fmt.Errorf("%w: object size overflows", errCorrupt)
		}
		size |= uint64(c&0x7f) << shift
	}
	if size > maxObjectSize {
		return entryHeader{}, fmt.Errorf("%w: object of %d bytes", ErrUnsupported, size)
	}
	h.size = int64(size)

	switch h.typ {
	case objCommit, objTree, objBlob, objTag:
	case objOfsDelta:
		if c, err = next(); err != nil {
			return entryHeader{}, err
		}
		rel := uint64(c & 0x7f)
		for c&0x80 != 0 {
			if c, err = next(); err != nil {
				return entryHeader{}, err
			}
			if rel > (1<<56)-1 { // (rel+1)<<7 would pass 2^63
				return entryHeader{}, fmt.Errorf("%w: delta base offset overflows", errCorrupt)
			}
			rel = ((rel + 1) << 7) | uint64(c&0x7f)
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
		return entryHeader{}, fmt.Errorf("%w: unknown object type %d", errCorrupt, h.typ)
	}
	h.dataStart = offset + int64(pos)
	if h.dataStart >= limit {
		return entryHeader{}, fmt.Errorf("%w: object data out of range", errCorrupt)
	}
	return h, nil
}

// inflate decompresses the zlib stream at h.dataStart into exactly h.size
// bytes, and checks that the stream ends there, which also verifies its
// Adler-32 checksum.
//
// Errors: corruption for a bad zlib header, a stream shorter or longer than
// h.size, or a checksum mismatch; the cause stays in the text, out of the
// chain.
// Why the readers are reused: a zlib reader holds a 32 KiB window and its
// tables, so making one per entry would dominate the cost of small objects;
// keeping the section reader and the probe byte in p spares two more heap
// allocations per entry.
// Why two ways to fill the result: up to exactAllocLimit it has its declared
// size from the start; above, it grows with the data actually inflated, so
// that a corrupt size field cannot allocate hundreds of megabytes up front.
//
// Time: O(c + e) | Space: O(e), where c is the compressed size and e is
// h.size.
func (p *packFile) inflate(h entryHeader) ([]byte, error) {
	p.sec = *io.NewSectionReader(p.f, h.dataStart, p.size-packTrailerLen-h.dataStart)
	if p.br == nil {
		p.br = bufio.NewReaderSize(&p.sec, 16<<10)
	} else {
		p.br.Reset(&p.sec)
	}
	if p.zr == nil {
		zr, err := zlib.NewReader(p.br)
		if err != nil {
			return nil, fmt.Errorf("%w: zlib: %v", errCorrupt, err)
		}
		p.zr = zr
	} else if err := p.zr.(zlib.Resetter).Reset(p.br, nil); err != nil {
		return nil, fmt.Errorf("%w: zlib: %v", errCorrupt, err)
	}
	var out []byte
	if h.size <= exactAllocLimit {
		out = make([]byte, h.size)
		if _, err := io.ReadFull(p.zr, out); err != nil {
			return nil, fmt.Errorf("%w: inflate %d bytes: %v", errCorrupt, h.size, err)
		}
	} else {
		buf := bytes.NewBuffer(make([]byte, 0, exactAllocLimit))
		if n, err := io.CopyN(buf, p.zr, h.size); err != nil {
			return nil, fmt.Errorf("%w: inflate %d of %d bytes: %v", errCorrupt, n, h.size, err)
		}
		out = buf.Bytes()
	}
	if n, err := p.zr.Read(p.extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		if err == nil || errors.Is(err, io.EOF) {
			err = errors.New("stream longer than declared size")
		}
		return nil, fmt.Errorf("%w: inflate: %v", errCorrupt, err)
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
// Guarantees: the result has exactly the declared target size; every copy
// lies within base and every insert within the delta.
// Errors: ErrUnsupported for a target above maxObjectSize; corruption for a
// truncated or overflowing size, a base of another size, a reserved
// instruction, a copy or insert out of range, or a target of another size.
// Known gap, pinned by a test: a size's tenth byte shifts by 63 and loses its
// bits above bit 63, so a base size of 2^64 or more passes for its low bits.
// Concurrency: pure; safe from any goroutine.
// Why the target is allocated whole: its size is declared and capped, and
// appending into exact capacity copies nothing twice.
//
// Time: O(t + l) | Space: O(t), where t is the target size and l the length
// of the delta.
func applyDelta(base, delta []byte) ([]byte, error) {
	pos := 0
	varint := func() (uint64, error) {
		var v uint64
		for shift := uint(0); ; shift += 7 {
			if pos >= len(delta) {
				return 0, fmt.Errorf("%w: truncated delta header", errCorrupt)
			}
			c := delta[pos]
			pos++
			if shift > 63 {
				return 0, fmt.Errorf("%w: delta size overflows", errCorrupt)
			}
			v |= uint64(c&0x7f) << shift
			if c&0x80 == 0 {
				return v, nil
			}
		}
	}
	srcSize, err := varint()
	if err != nil {
		return nil, err
	}
	if srcSize != uint64(len(base)) {
		return nil, fmt.Errorf("%w: delta base size %d, have %d", errCorrupt, srcSize, len(base))
	}
	dstSize, err := varint()
	if err != nil {
		return nil, err
	}
	if dstSize > maxObjectSize {
		return nil, fmt.Errorf("%w: delta target of %d bytes", ErrUnsupported, dstSize)
	}
	out := make([]byte, 0, dstSize)
	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		switch {
		case cmd&0x80 != 0: // copy
			var off, size uint64
			for i := uint(0); i < 4; i++ {
				if cmd&(1<<i) != 0 {
					if pos >= len(delta) {
						return nil, fmt.Errorf("%w: truncated copy offset", errCorrupt)
					}
					off |= uint64(delta[pos]) << (8 * i)
					pos++
				}
			}
			for i := uint(0); i < 3; i++ {
				if cmd&(0x10<<i) != 0 {
					if pos >= len(delta) {
						return nil, fmt.Errorf("%w: truncated copy size", errCorrupt)
					}
					size |= uint64(delta[pos]) << (8 * i)
					pos++
				}
			}
			if size == 0 {
				size = 0x10000
			}
			// off < 2^32 and size < 2^24: the sum cannot wrap.
			if off+size > uint64(len(base)) || uint64(len(out))+size > dstSize {
				return nil, fmt.Errorf("%w: delta copy out of range", errCorrupt)
			}
			out = append(out, base[off:off+size]...)
		case cmd != 0: // insert
			n := int(cmd)
			if pos+n > len(delta) || uint64(len(out)+n) > dstSize {
				return nil, fmt.Errorf("%w: delta insert out of range", errCorrupt)
			}
			out = append(out, delta[pos:pos+n]...)
			pos += n
		default:
			return nil, fmt.Errorf("%w: reserved delta opcode", errCorrupt)
		}
	}
	if uint64(len(out)) != dstSize {
		return nil, fmt.Errorf("%w: delta produced %d bytes, want %d", errCorrupt, len(out), dstSize)
	}
	return out, nil
}
