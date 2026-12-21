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

// Pack object types (gitformat-pack(5)).
const (
	objCommit   = 1
	objTree     = 2
	objBlob     = 3
	objTag      = 4
	objOfsDelta = 6
	objRefDelta = 7
)

const (
	packHeaderLen  = 12
	packTrailerLen = 20
	// maxHeaderLen covers the type/size varint (at most 10 bytes) plus an
	// OFS_DELTA base varint (at most 10 bytes) or a REF_DELTA base hash.
	maxHeaderLen = 10 + 20
	// exactAllocLimit is the largest object inflated into a buffer of its
	// declared size.
	exactAllocLimit = 4 << 20
)

// packFile reads objects from one .pack using its index.
type packFile struct {
	f    *os.File
	size int64
	idx  *packIndex
	zr   io.ReadCloser // reused zlib reader
	br   *bufio.Reader
}

func openPackFile(path string, idx *packIndex) (*packFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	var head [packHeaderLen]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: read pack header: %v", errCorrupt, err)
	}
	if string(head[:4]) != "PACK" {
		_ = f.Close()
		return nil, fmt.Errorf("%w: bad pack signature", errCorrupt)
	}
	if v := binary.BigEndian.Uint32(head[4:8]); v != 2 && v != 3 {
		_ = f.Close()
		return nil, errUnsupported
	}
	if n := binary.BigEndian.Uint32(head[8:12]); n != idx.count {
		_ = f.Close()
		return nil, fmt.Errorf("%w: pack has %d objects, index %d", errCorrupt, n, idx.count)
	}
	if st.Size() < packHeaderLen+packTrailerLen {
		_ = f.Close()
		return nil, fmt.Errorf("%w: pack too small", errCorrupt)
	}
	return &packFile{f: f, size: st.Size(), idx: idx}, nil
}

func (p *packFile) close() error {
	if p.f == nil {
		return nil
	}
	err := p.f.Close()
	p.f = nil
	return err
}

// entryHeader is the decoded header of the object at an offset.
type entryHeader struct {
	typ        int
	size       int64 // inflated size (delta size for delta entries)
	dataStart  int64
	baseOffset int64         // OFS_DELTA
	baseHash   plumbing.Hash // REF_DELTA
}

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
	b := buf[:n]
	pos := 0
	next := func() (byte, error) {
		if pos >= len(b) {
			return 0, fmt.Errorf("%w: truncated object header", errCorrupt)
		}
		c := b[pos]
		pos++
		return c, nil
	}

	c, err := next()
	if err != nil {
		return entryHeader{}, err
	}
	h := entryHeader{typ: int(c>>4) & 7}
	size := uint64(c & 0x0f)
	shift := uint(4)
	for c&0x80 != 0 {
		if c, err = next(); err != nil {
			return entryHeader{}, err
		}
		if shift > 60 {
			return entryHeader{}, fmt.Errorf("%w: object size overflows", errCorrupt)
		}
		size |= uint64(c&0x7f) << shift
		shift += 7
	}
	if size > maxObjectSize {
		return entryHeader{}, fmt.Errorf("%w: object of %d bytes", errUnsupported, size)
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
			if rel > (1<<56)-1 {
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
		if pos+20 > len(b) {
			return entryHeader{}, fmt.Errorf("%w: truncated delta base hash", errCorrupt)
		}
		copy(h.baseHash[:], b[pos:pos+20])
		pos += 20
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
// bytes and checks that the stream ends there (Adler-32 verified).
func (p *packFile) inflate(h entryHeader) ([]byte, error) {
	section := io.NewSectionReader(p.f, h.dataStart, p.size-packTrailerLen-h.dataStart)
	if p.br == nil {
		p.br = bufio.NewReaderSize(section, 16<<10)
	} else {
		p.br.Reset(section)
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
		// Grow with the data actually inflated: a corrupt size field must
		// not allocate hundreds of megabytes up front.
		buf := bytes.NewBuffer(make([]byte, 0, exactAllocLimit))
		if n, err := io.CopyN(buf, p.zr, h.size); err != nil {
			return nil, fmt.Errorf("%w: inflate %d of %d bytes: %v", errCorrupt, n, h.size, err)
		}
		out = buf.Bytes()
	}
	var extra [1]byte
	if n, err := p.zr.Read(extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		if err == nil || errors.Is(err, io.EOF) {
			err = errors.New("stream longer than declared size")
		}
		return nil, fmt.Errorf("%w: inflate: %v", errCorrupt, err)
	}
	return out, nil
}

func objectType(t int) plumbing.ObjectType {
	switch t {
	case objCommit:
		return plumbing.CommitObject
	case objTree:
		return plumbing.TreeObject
	case objBlob:
		return plumbing.BlobObject
	case objTag:
		return plumbing.TagObject
	default:
		return plumbing.InvalidObject
	}
}

// applyDelta reconstructs a target from base and a git delta (gitformat-pack:
// "Deltified representation").
func applyDelta(base, delta []byte) ([]byte, error) {
	pos := 0
	varint := func() (uint64, error) {
		var v uint64
		var shift uint
		for {
			if pos >= len(delta) {
				return 0, fmt.Errorf("%w: truncated delta header", errCorrupt)
			}
			c := delta[pos]
			pos++
			if shift > 63 {
				return 0, fmt.Errorf("%w: delta size overflows", errCorrupt)
			}
			v |= uint64(c&0x7f) << shift
			shift += 7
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
		return nil, fmt.Errorf("%w: delta target of %d bytes", errUnsupported, dstSize)
	}
	out := make([]byte, 0, dstSize)
	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		switch {
		case cmd&0x80 != 0:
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
			if off+size < off || off+size > uint64(len(base)) || uint64(len(out))+size > dstSize {
				return nil, fmt.Errorf("%w: delta copy out of range", errCorrupt)
			}
			out = append(out, base[off:off+size]...)
		case cmd != 0:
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
