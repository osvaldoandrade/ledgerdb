package packread

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/go-git/go-git/v5/plumbing"
)

// The pack index, version 2 (gitformat-pack(5)), as this file reads it. The
// integers are big-endian; n is the number of objects.
//
//	offset    length  content
//	0         4       magic "\377tOc"
//	4         4       version, 2
//	8         256·4   fan-out: entry b counts the ids whose first byte is at
//	                  most b, so entry 255 is n, and the ids that start with
//	                  byte b sit at positions [fan-out[b-1], fan-out[b]),
//	                  from 0 for b = 0
//	1032      n·20    ids (SHA-1), sorted
//	1032+20n  n·4     CRC-32 of each entry's bytes in the pack
//	1032+24n  n·4     offset of each entry in the pack; with the high bit
//	                  set, the other 31 bits are the position of the offset
//	                  in the 64-bit table instead
//	1032+28n  m·8     64-bit offsets, for the m entries whose offset does not
//	                  fit in 31 bits (or exceeds a lower limit the writer
//	                  chose)
//	end-40    20      checksum of the pack (the pack's trailer)
//	end-20    20      checksum of the index
//
// Position i of every table describes the same object. m is not stored: it
// follows from the file size, which openPackIndex checks leaves a whole
// number of 64-bit entries.
const (
	idxMagic       = "\xfftOc"
	idxHeaderLen   = 8 // magic and version
	idxFanoutLen   = 256 * 4
	idxNamesStart  = idxHeaderLen + idxFanoutLen
	idxTrailerLen  = 2 * hashLen     // checksums of the pack and of the index
	idxEntryFixed  = hashLen + 4 + 4 // id, CRC-32, 31-bit offset
	idxLargeOffset = 0x80000000      // the high bit of a 31-bit offset entry
	hashLen        = 20              // an object id: SHA-1, the only hash of version 2
	// maxLargeOffset bounds a 64-bit offset: a pack of 4 EiB is a damaged
	// index, and the bound keeps an offset, and the arithmetic on it, within
	// int64.
	maxLargeOffset = 1 << 62
)

// Once an index has served sampleAfter lookups it keeps every
// sampleStride-th id in memory (20 bytes per 256 objects: 0.5 MiB for 6.5M
// objects), so each further lookup reads one block of ids instead of probing
// the table O(log n) times. Short-lived processes never pay for it, and an
// index of at most minSampled objects never samples.
const (
	sampleStride   = 256
	sampleAfter    = 256
	minSampled     = 4 * sampleStride
	sampleBlockLen = sampleStride * hashLen // bytes of one block of ids
	sampleChunk    = 1 << 20                // bytes loadSamples reads at a time
)

// packIndex answers id → pack offset lookups with positioned reads of an
// open .idx file: the fan-out table (1 KiB) is read on open, ids and offsets
// only where a search probes. Nothing proportional to the number of objects
// is loaded, but the samples of a busy index.
//
// Invariants (checked by openPackIndex): the file has version 2, its fan-out
// never decreases and ends with count, and its size fits count objects and a
// whole number of 64-bit offsets. Loaded samples are strictly increasing.
// Concurrency: not safe for concurrent use (lookups, block and scratch
// change on every find); the Reader's mutex serializes it.
type packIndex struct {
	f       *os.File
	size    int64  // file size when opened
	modTime int64  // file modification time when opened, Unix nanoseconds
	count   uint32 // objects, fanout[255]
	fanout  [256]uint32
	lookups int // finds served, which decides when to sample

	samples []byte        // ids at positions 0, sampleStride, 2·sampleStride, ...; nil until loaded
	block   []byte        // scratch: one block of ids, for findSampled
	scratch [hashLen]byte // scratch: the id nameAt read
}

// openPackIndex opens the index at path and checks its header, its fan-out
// and its size.
//
// Guarantees: the file is closed unless an index is returned.
// Errors: os.Open's and Stat's, as they are (os.ErrNotExist when the index
// was deleted); corruption for a short header; those of load.
//
// Time: O(1) | Space: O(1): one open, one stat and one 1 KiB read.
func openPackIndex(path string) (_ *packIndex, err error) {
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
	head := make([]byte, idxNamesStart)
	if _, err := f.ReadAt(head, 0); err != nil {
		return nil, fmt.Errorf("%w: read index header: %v", errCorrupt, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	idx := &packIndex{f: f, size: st.Size(), modTime: st.ModTime().UnixNano()}
	if err := idx.load(head); err != nil {
		return nil, err
	}
	return idx, nil
}

// load reads the header and the fan-out of an index from head, its first
// idxNamesStart bytes, into x, and checks them against the size of the
// file: the checks of an index that both of its readers make, a lookup
// (openPackIndex) and a merge (ReadIndexEntries).
//
// Requires: x.size is the size of the file; len(head) >= idxNamesStart.
// Guarantees: x.fanout and x.count are set when it returns nil.
// Errors, in this order: ErrUnsupported, bare, for a version 1 index (it
// has no magic; git has not written one since 2007) or a version other than
// 2; corruption for a decreasing fan-out, then for a size that does not fit
// the object count.
//
// Time: O(1) | Space: O(1): 256 numbers.
func (x *packIndex) load(head []byte) error {
	if string(head[:4]) != idxMagic || binary.BigEndian.Uint32(head[4:8]) != 2 {
		return ErrUnsupported
	}
	for i := range x.fanout {
		x.fanout[i] = binary.BigEndian.Uint32(head[idxHeaderLen+4*i:])
		if i > 0 && x.fanout[i] < x.fanout[i-1] {
			return fmt.Errorf("%w: index fan-out is not monotonic", errCorrupt)
		}
	}
	x.count = x.fanout[255]
	minSize := int64(idxNamesStart) + int64(x.count)*idxEntryFixed + idxTrailerLen
	if x.size < minSize || (x.size-minSize)%8 != 0 {
		return fmt.Errorf("%w: index size %d does not match %d objects", errCorrupt, x.size, x.count)
	}
	return nil
}

// matches reports whether the file at path is still the one this index was
// opened from: same size and same modification time.
//
// Time: O(1) | Space: O(1): one stat.
func (x *packIndex) matches(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Size() == x.size && st.ModTime().UnixNano() == x.modTime
}

// close closes the file; closing twice is a no-op.
//
// Errors: the file's Close error.
//
// Time: O(1) | Space: O(1): one system call.
func (x *packIndex) close() error {
	if x.f == nil {
		return nil
	}
	err := x.f.Close()
	x.f = nil
	return err
}

// off32Start is the file offset of the table of 31-bit offsets.
func (x *packIndex) off32Start() int64 {
	return int64(idxNamesStart) + int64(x.count)*(hashLen+4)
}

// off64Start is the file offset of the table of 64-bit offsets.
func (x *packIndex) off64Start() int64 {
	return x.off32Start() + int64(x.count)*4
}

// largeCount is the number of 64-bit offsets, m in the layout.
func (x *packIndex) largeCount() int64 {
	return (x.size - idxTrailerLen - x.off64Start()) / 8
}

// readAt fills p from offset off of the index; what names the part read in
// the error.
//
// Errors: corruption for a short read (the file was truncated) or an I/O
// error. The cause stays in the text, out of the chain, so errors.Is sees
// the corruption alone, never an I/O sentinel such as io.EOF.
//
// Time: O(len(p)) | Space: O(1): one positioned read.
func (x *packIndex) readAt(p []byte, off int64, what string) error {
	if _, err := x.f.ReadAt(p, off); err != nil {
		return fmt.Errorf("%w: read index %s: %v", errCorrupt, what, err) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	return nil
}

// nameAt returns the id at position pos. The result is x.scratch: it is
// valid until the next call.
//
// Errors: readAt's.
//
// Time: O(1) | Space: O(1): one 20-byte read.
func (x *packIndex) nameAt(pos uint32) ([]byte, error) {
	if err := x.readAt(x.scratch[:], idxNamesStart+int64(pos)*hashLen, "name"); err != nil {
		return nil, err
	}
	return x.scratch[:], nil
}

// offsetAt returns the pack offset of the entry at position pos: it reads
// the entry's 31-bit table entry and decodes it (decodeOffset), reading the
// 64-bit entry it points to from the file.
//
// Errors: readAt's; decodeOffset's.
//
// Time: O(1) | Space: O(1): one read, two for a 64-bit offset.
func (x *packIndex) offsetAt(pos uint32) (int64, error) {
	var buf [4]byte
	if err := x.readAt(buf[:], x.off32Start()+int64(pos)*4, "offset"); err != nil {
		return 0, err
	}
	return x.decodeOffset(binary.BigEndian.Uint32(buf[:]), nil)
}

// decodeOffset returns the pack offset that raw, an entry of the 31-bit
// table, stands for: raw itself when its high bit is clear; otherwise the
// entry of the 64-bit table at the position its other 31 bits give. large
// is that whole table when the caller has read it (ReadIndexEntries), or nil
// to read the one entry from the file (a lookup).
//
// Requires: large is nil or holds the largeCount() entries of the table.
// Errors: corruption for a position beyond the table and for an offset of
// maxLargeOffset or more; readAt's when the entry is read from the file.
// Concurrency: it reads only fields fixed at open, into a buffer of its
// own, so it adds nothing to the index's rule (see packIndex).
// Why one decoder for both readers: a lookup and pack compaction must agree
// on every entry, a damaged one included.
//
// Time: O(1) | Space: O(1): one 8-byte read when large is nil and the high
// bit is set, none otherwise.
func (x *packIndex) decodeOffset(raw uint32, large []byte) (int64, error) {
	if raw&idxLargeOffset == 0 {
		return int64(raw), nil
	}
	i := int64(raw &^ idxLargeOffset)
	if i >= x.largeCount() {
		return 0, fmt.Errorf("%w: large offset entry %d out of range", errCorrupt, i)
	}
	var buf [8]byte
	entry := buf[:]
	if large != nil {
		entry = large[i*8 : i*8+8]
	} else if err := x.readAt(entry, x.off64Start()+i*8, "large offset"); err != nil {
		return 0, err
	}
	off := binary.BigEndian.Uint64(entry)
	if off >= maxLargeOffset {
		return 0, fmt.Errorf("%w: large offset %d out of range", errCorrupt, off)
	}
	return int64(off), nil
}

// find returns the pack offset of h, or ok=false when the pack does not
// hold it.
//
// A fresh index binary searches the ids between the fan-out bounds of h's
// first byte, one read per probe. Once it has served sampleAfter lookups, an
// index of more than minSampled objects loads its samples and searches them
// in memory instead, then reads the one block of ids that can hold h.
//
// Errors: readAt's and offsetAt's; loadSamples' when the samples are out of
// order.
// Why sample late: a short-lived process (one CLI command) makes a few
// lookups, which a handful of reads answer; a resident one makes many, and
// pays for the samples once.
//
// Time: O(log n) reads, or O(log n) in memory and two reads once sampled |
// Space: O(1), where n is the number of objects; loading the samples costs
// O(n) time and O(n/sampleStride) space once.
func (x *packIndex) find(h plumbing.Hash) (int64, bool, error) {
	x.lookups++
	if x.samples == nil && x.lookups > sampleAfter && x.count > minSampled {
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

// loadSamples reads the table of ids once, in sampleChunk reads, and keeps
// every sampleStride-th id, starting with the first.
//
// Guarantees: x.samples is set only when the samples are strictly
// increasing.
// Errors: readAt's; corruption when the sampled ids are not sorted.
// Why chunks of whole blocks: a chunk starts on a block boundary, so the
// first id of each block of the chunk is a sample.
//
// Time: O(n) | Space: O(n/sampleStride), plus one chunk, where n is the
// number of objects.
func (x *packIndex) loadSamples() error {
	n := (int64(x.count) + sampleStride - 1) / sampleStride
	samples := make([]byte, 0, n*hashLen)
	chunk := make([]byte, sampleChunk-sampleChunk%sampleBlockLen)
	total := int64(x.count) * hashLen
	for start := int64(0); start < total; start += int64(len(chunk)) {
		part := chunk[:min(int64(len(chunk)), total-start)]
		if err := x.readAt(part, idxNamesStart+start, "names"); err != nil {
			return err
		}
		for at := 0; at < len(part); at += sampleBlockLen {
			samples = append(samples, part[at:at+hashLen]...)
		}
	}
	for i := hashLen; i < len(samples); i += hashLen {
		if bytes.Compare(samples[i-hashLen:i], samples[i:i+hashLen]) >= 0 {
			return fmt.Errorf("%w: index names are not sorted", errCorrupt)
		}
	}
	x.samples = samples
	return nil
}

// findSampled finds the block of sampleStride ids that can hold h with a
// binary search of the samples, the largest sample at most h, then reads
// that block in one call and binary searches it.
//
// Errors: readAt's and offsetAt's.
//
// Time: O(log n) | Space: O(1) (the block buffer is reused), where n is the
// number of objects: two reads, three for a 64-bit offset.
func (x *packIndex) findSampled(h plumbing.Hash) (int64, bool, error) {
	numSamples := len(x.samples) / hashLen
	s := sort.Search(numSamples, func(i int) bool {
		return bytes.Compare(x.samples[i*hashLen:i*hashLen+hashLen], h[:]) > 0
	}) - 1
	if s < 0 {
		return 0, false, nil // h sorts before the first id
	}
	start := uint32(s) * sampleStride
	end := min(start+sampleStride, x.count)
	if x.block == nil {
		x.block = make([]byte, sampleBlockLen)
	}
	block := x.block[:int(end-start)*hashLen]
	if err := x.readAt(block, idxNamesStart+int64(start)*hashLen, "names"); err != nil {
		return 0, false, err
	}
	i := sort.Search(int(end-start), func(i int) bool {
		return bytes.Compare(block[i*hashLen:i*hashLen+hashLen], h[:]) >= 0
	})
	if i == int(end-start) || !bytes.Equal(block[i*hashLen:i*hashLen+hashLen], h[:]) {
		return 0, false, nil
	}
	off, err := x.offsetAt(start + uint32(i))
	return off, err == nil, err
}

// IndexEntry is one object of a pack index: its id, the offset of its entry
// in the pack, and the CRC-32 of the entry's bytes (header and zlib stream).
type IndexEntry struct {
	Hash   plumbing.Hash
	Offset int64
	CRC    uint32
}

// ReadIndexEntries returns every entry of the version 2 pack index at path,
// sorted by id, and the pack checksum the index records. It reads the whole
// index into memory, in one read, and is the one reader that verifies it:
// pack compaction uses it, which copies what the index says into a new pack
// with checksums of its own; lookups use a Reader.
//
// Guarantees: the index is whole: its last 20 bytes are the SHA-1 of
// everything before them, so no id, CRC-32 or offset returned was damaged
// since the index was written.
// Errors, in the order of the checks: os.Open's and Stat's, as they are;
// corruption for a header that cannot be read or is cut short; load's
// (ErrUnsupported, bare, for a version 1 index); corruption for a read that
// failed past the header, which names the table it ended in (tableAt), for
// ids out of order or a 64-bit offset whose position or value is out of
// range (decodeOffset's), the entries checked in index order, the id before
// the offset, so the first damaged entry names the error; then corruption
// for an index that does not match its own checksum.
// Concurrency: opens its own file; safe to call from any goroutine.
// Why the checksum is compared last: an index that fails an older check
// keeps the error that check always gave it; the checksum catches the
// damage none of them sees, such as an id that still sorts.
// Why one read: the tables are the whole file but its first kilobyte, and
// the checksum covers every byte, so the file is read once and hashed
// where it lies, without a buffer per table.
//
// Time: O(n) | Space: O(n), where n is the number of objects: one read and
// one SHA-1 of the file, 1072 bytes and 28 more an object.
func ReadIndexEntries(path string) ([]IndexEntry, plumbing.Hash, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, plumbing.ZeroHash, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return nil, plumbing.ZeroHash, err
	}
	idx := packIndex{size: st.Size()}
	raw := make([]byte, idx.size)
	n, readErr := f.ReadAt(raw, 0)
	if n < idxNamesStart {
		if readErr == nil {
			readErr = io.EOF // the file ends inside its header
		}
		return nil, plumbing.ZeroHash, fmt.Errorf("%w: read index header: %v", errCorrupt, readErr) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	if err := idx.load(raw); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	if readErr != nil {
		return nil, plumbing.ZeroHash, fmt.Errorf("%w: read index %s: %v", errCorrupt, idx.tableAt(int64(n)), readErr) //nolint:errorlint // the cause stays text, out of the chain: see errCorrupt
	}
	count := int64(idx.count)
	names := raw[idxNamesStart : idxNamesStart+count*hashLen]
	crcs := raw[idxNamesStart+count*hashLen : idx.off32Start()]
	off32 := raw[idx.off32Start():idx.off64Start()]
	off64 := raw[idx.off64Start() : idx.size-idxTrailerLen]
	entries := make([]IndexEntry, count)
	for i := int64(0); i < count; i++ {
		e := &entries[i]
		name := names[i*hashLen : i*hashLen+hashLen]
		copy(e.Hash[:], name)
		if i > 0 && bytes.Compare(names[(i-1)*hashLen:i*hashLen], name) >= 0 {
			return nil, plumbing.ZeroHash, fmt.Errorf("%w: index names are not sorted", errCorrupt)
		}
		e.CRC = binary.BigEndian.Uint32(crcs[i*4:])
		if e.Offset, err = idx.decodeOffset(binary.BigEndian.Uint32(off32[i*4:]), off64); err != nil {
			return nil, plumbing.ZeroHash, err
		}
	}
	if sum := sha1.Sum(raw[:idx.size-hashLen]); !bytes.Equal(sum[:], raw[idx.size-hashLen:]) {
		return nil, plumbing.ZeroHash, fmt.Errorf("%w: index does not match its checksum", errCorrupt)
	}
	return entries, plumbing.Hash(raw[idx.size-idxTrailerLen : idx.size-hashLen]), nil
}

// tableAt names the table of the index that holds offset at: the one a
// read of the whole file that ended there did not finish, which
// ReadIndexEntries reports as the reads of one table at a time reported it.
//
// Requires: load succeeded, and at >= idxNamesStart.
//
// Time: O(1) | Space: O(1).
func (x *packIndex) tableAt(at int64) string {
	for _, table := range [...]struct {
		end  int64
		name string
	}{
		{idxNamesStart + int64(x.count)*hashLen, "names"},
		{x.off32Start(), "crc32"},
		{x.off64Start(), "offsets"},
		{x.size - idxTrailerLen, "large offsets"},
	} {
		if at < table.end {
			return table.name
		}
	}
	return "pack checksum"
}
