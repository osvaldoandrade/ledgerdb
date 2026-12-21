package packread

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"sort"

	"github.com/go-git/go-git/v5/plumbing"
)

// Pack index (.idx) version 2 layout, see gitformat-pack(5):
//
//	magic "\377tOc" | version (2) | fan-out[256] uint32
//	names[count] 20 bytes | crc32[count] | offset32[count] | offset64[large]
//	pack checksum (20) | idx checksum (20)
const (
	idxMagic       = "\xfftOc"
	idxHeaderLen   = 8
	idxFanoutLen   = 256 * 4
	idxNamesStart  = idxHeaderLen + idxFanoutLen
	idxTrailerLen  = 40
	idxEntryFixed  = 20 + 4 + 4 // name, crc32, offset32
	idxLargeOffset = 0x80000000

	// After sampleAfter lookups an index keeps every sampleStride-th name in
	// memory (20 bytes per 256 objects: 0.5 MiB for 6.5M objects), so each
	// further lookup reads one block of names instead of probing the table
	// O(log n) times. Short-lived processes never pay for it.
	sampleStride = 256
	sampleAfter  = 256
	// sampleChunk is the read size used to build the samples.
	sampleChunk = 1 << 20
)

// packIndex answers hash → pack offset lookups with positioned reads of the
// .idx file: the fan-out table (1 KiB) is read on open, names and offsets are
// read only where the binary search probes. Nothing proportional to the number
// of objects is loaded, except the optional samples.
type packIndex struct {
	f       *os.File
	size    int64
	modTime int64
	count   uint32
	fanout  [256]uint32
	lookups int

	samples []byte // names at positions 0, sampleStride, 2*sampleStride, ...
	block   []byte // scratch: one block of names
	scratch [20]byte
}

func openPackIndex(path string) (*packIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	idx, err := newPackIndex(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return idx, nil
}

func newPackIndex(f *os.File) (*packIndex, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	head := make([]byte, idxNamesStart)
	if _, err := f.ReadAt(head, 0); err != nil {
		return nil, fmt.Errorf("%w: read index header: %v", errCorrupt, err)
	}
	if string(head[:4]) != idxMagic {
		// Version 1 indexes have no magic; git has not written them since
		// 2007. Leave them to the caller's reader.
		return nil, errUnsupported
	}
	if v := binary.BigEndian.Uint32(head[4:8]); v != 2 {
		return nil, errUnsupported
	}
	idx := &packIndex{f: f, size: st.Size(), modTime: st.ModTime().UnixNano()}
	for i := 0; i < 256; i++ {
		idx.fanout[i] = binary.BigEndian.Uint32(head[idxHeaderLen+4*i:])
		if i > 0 && idx.fanout[i] < idx.fanout[i-1] {
			return nil, fmt.Errorf("%w: index fan-out is not monotonic", errCorrupt)
		}
	}
	idx.count = idx.fanout[255]
	minSize := int64(idxNamesStart) + int64(idx.count)*idxEntryFixed + idxTrailerLen
	if idx.size < minSize || (idx.size-minSize)%8 != 0 {
		return nil, fmt.Errorf("%w: index size %d does not match %d objects", errCorrupt, idx.size, idx.count)
	}
	return idx, nil
}

// matches reports whether the file at path is still the one this index was
// opened from (same size and modification time).
func (x *packIndex) matches(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Size() == x.size && st.ModTime().UnixNano() == x.modTime
}

func (x *packIndex) close() error {
	if x.f == nil {
		return nil
	}
	err := x.f.Close()
	x.f = nil
	return err
}

func (x *packIndex) off32Start() int64 {
	return int64(idxNamesStart) + int64(x.count)*24 // names + crc32
}

func (x *packIndex) off64Start() int64 {
	return x.off32Start() + int64(x.count)*4
}

func (x *packIndex) largeCount() int64 {
	return (x.size - idxTrailerLen - x.off64Start()) / 8
}

func (x *packIndex) readAt(p []byte, off int64, what string) error {
	if _, err := x.f.ReadAt(p, off); err != nil {
		return fmt.Errorf("%w: read index %s: %v", errCorrupt, what, err)
	}
	return nil
}

func (x *packIndex) nameAt(pos uint32) ([]byte, error) {
	if err := x.readAt(x.scratch[:], idxNamesStart+int64(pos)*20, "name"); err != nil {
		return nil, err
	}
	return x.scratch[:], nil
}

func (x *packIndex) offsetAt(pos uint32) (int64, error) {
	var buf [8]byte
	if err := x.readAt(buf[:4], x.off32Start()+int64(pos)*4, "offset"); err != nil {
		return 0, err
	}
	raw := binary.BigEndian.Uint32(buf[:4])
	if raw&idxLargeOffset == 0 {
		return int64(raw), nil
	}
	i := int64(raw &^ idxLargeOffset)
	if i >= x.largeCount() {
		return 0, fmt.Errorf("%w: large offset entry %d out of range", errCorrupt, i)
	}
	if err := x.readAt(buf[:], x.off64Start()+i*8, "large offset"); err != nil {
		return 0, err
	}
	off := binary.BigEndian.Uint64(buf[:])
	if off >= 1<<62 {
		return 0, fmt.Errorf("%w: large offset %d out of range", errCorrupt, off)
	}
	return int64(off), nil
}

// find returns the pack offset of h, or ok=false when the pack does not
// contain it.
func (x *packIndex) find(h plumbing.Hash) (int64, bool, error) {
	x.lookups++
	if x.samples == nil && x.lookups > sampleAfter && x.count > 4*sampleStride {
		if err := x.loadSamples(); err != nil {
			return 0, false, err
		}
	}
	if x.samples != nil {
		return x.findSampled(h)
	}

	var lo uint32
	if h[0] > 0 {
		lo = x.fanout[h[0]-1]
	}
	hi := x.fanout[h[0]]
	for lo < hi {
		mid := lo + (hi-lo)/2
		name, err := x.nameAt(mid)
		if err != nil {
			return 0, false, err
		}
		switch cmp := bytes.Compare(name, h[:]); {
		case cmp == 0:
			off, err := x.offsetAt(mid)
			return off, err == nil, err
		case cmp < 0:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return 0, false, nil
}

// loadSamples reads the name table sequentially once and keeps every
// sampleStride-th name.
func (x *packIndex) loadSamples() error {
	n := (int64(x.count) + sampleStride - 1) / sampleStride
	samples := make([]byte, 0, n*20)
	chunk := make([]byte, sampleChunk-sampleChunk%(sampleStride*20))
	total := int64(x.count) * 20
	for start := int64(0); start < total; start += int64(len(chunk)) {
		part := chunk
		if rest := total - start; rest < int64(len(part)) {
			part = part[:rest]
		}
		if err := x.readAt(part, idxNamesStart+start, "names"); err != nil {
			return err
		}
		for at := 0; at < len(part); at += sampleStride * 20 {
			samples = append(samples, part[at:at+20]...)
		}
	}
	for i := 20; i < len(samples); i += 20 {
		if bytes.Compare(samples[i-20:i], samples[i:i+20]) >= 0 {
			return fmt.Errorf("%w: index names are not sorted", errCorrupt)
		}
	}
	x.samples = samples
	return nil
}

// findSampled binary searches the in-memory samples for the block that may
// hold h, then reads that block (at most sampleStride names) in one call.
func (x *packIndex) findSampled(h plumbing.Hash) (int64, bool, error) {
	numSamples := len(x.samples) / 20
	// Largest s with samples[s] <= h.
	s := sort.Search(numSamples, func(i int) bool {
		return bytes.Compare(x.samples[i*20:i*20+20], h[:]) > 0
	}) - 1
	if s < 0 {
		return 0, false, nil
	}
	start := uint32(s) * sampleStride
	end := start + sampleStride
	if end > x.count {
		end = x.count
	}
	need := int(end-start) * 20
	if cap(x.block) < need {
		x.block = make([]byte, sampleStride*20)
	}
	block := x.block[:need]
	if err := x.readAt(block, idxNamesStart+int64(start)*20, "names"); err != nil {
		return 0, false, err
	}
	i := sort.Search(int(end-start), func(i int) bool {
		return bytes.Compare(block[i*20:i*20+20], h[:]) >= 0
	})
	if i == int(end-start) || !bytes.Equal(block[i*20:i*20+20], h[:]) {
		return 0, false, nil
	}
	off, err := x.offsetAt(start + uint32(i))
	return off, err == nil, err
}

// IndexEntry is one object of a pack index.
type IndexEntry struct {
	Hash   plumbing.Hash
	Offset int64
	CRC    uint32
}

// ReadIndexEntries returns every entry of the version 2 pack index at path,
// sorted by hash, and the pack checksum the index records. It loads the whole
// index: use it for maintenance, not for lookups.
func ReadIndexEntries(path string) ([]IndexEntry, plumbing.Hash, error) {
	idx, err := openPackIndex(path)
	if err != nil {
		return nil, plumbing.ZeroHash, err
	}
	defer func() { _ = idx.close() }()
	count := int64(idx.count)
	names := make([]byte, count*20)
	if err := idx.readAt(names, idxNamesStart, "names"); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	crcs := make([]byte, count*4)
	if err := idx.readAt(crcs, idxNamesStart+count*20, "crc32"); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	off32 := make([]byte, count*4)
	if err := idx.readAt(off32, idx.off32Start(), "offsets"); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	off64 := make([]byte, idx.largeCount()*8)
	if len(off64) > 0 {
		if err := idx.readAt(off64, idx.off64Start(), "large offsets"); err != nil {
			return nil, plumbing.ZeroHash, err
		}
	}
	var checksum plumbing.Hash
	if err := idx.readAt(checksum[:], idx.size-idxTrailerLen, "pack checksum"); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	entries := make([]IndexEntry, count)
	for i := int64(0); i < count; i++ {
		e := &entries[i]
		copy(e.Hash[:], names[i*20:])
		if i > 0 && bytes.Compare(names[(i-1)*20:i*20], names[i*20:i*20+20]) >= 0 {
			return nil, plumbing.ZeroHash, fmt.Errorf("%w: index names are not sorted", errCorrupt)
		}
		e.CRC = binary.BigEndian.Uint32(crcs[i*4:])
		raw := binary.BigEndian.Uint32(off32[i*4:])
		if raw&idxLargeOffset == 0 {
			e.Offset = int64(raw)
			continue
		}
		j := int64(raw &^ idxLargeOffset)
		if j >= int64(len(off64)/8) {
			return nil, plumbing.ZeroHash, fmt.Errorf("%w: large offset entry %d out of range", errCorrupt, j)
		}
		off := binary.BigEndian.Uint64(off64[j*8:])
		if off >= 1<<62 {
			return nil, plumbing.ZeroHash, fmt.Errorf("%w: large offset %d out of range", errCorrupt, off)
		}
		e.Offset = int64(off)
	}
	return entries, checksum, nil
}
