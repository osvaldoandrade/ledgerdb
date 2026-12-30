package objstore

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1" //nolint:gosec // git pack and index trailers are SHA-1 checksums
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// Pack compaction.
//
// Every write adds one small pack (packwrite.go). Compaction keeps their
// number bounded without waiting for maintenance: once the repository has
// CompactTriggerPacks packs below compactMaxPackBytes, the smallest ones are
// merged so the rest form a geometric progression (factor 2, the policy of
// `git repack --geometric=2`), which bounds the number of packs by
// O(log size) and rewrites each object O(log size) times.
//
// Write packs hold whole objects, so merging them copies the compressed
// entries as they are (no inflate, no deflate), checking each entry against
// the CRC32 its index records. Entries stored as deltas (packs from fetch)
// are resolved and stored whole. Delta compression of the history is left to
// maintenance (git repack), which also merges the packs compaction leaves
// alone (compactMaxPackBytes and above).
//
// Compaction only adds a pack and then deletes packs whose objects it holds,
// so it needs no exclusive lock: writers and readers keep running (a reader
// that loses a deleted pack rescans and finds the merged one). It holds the
// repository lock shared, so maintenance (exclusive) never runs at the same
// time, and its own lock so two processes never compact together.
//
// A merge that fails because of a pack it read (a corrupt entry, an index
// that is not its pack's) would fail the same way at every write. The packs
// it tried are therefore noted in the compaction lock file, which only the
// holder of the lock reads and writes, and while they are all still there,
// unchanged, compaction is skipped: the failure was reported once
// (gitrepo.RuntimeOptions.CompactionFailed), and maintenance (git repack) or a
// person replaces the pack. The file is empty again after the next merge
// that succeeds.
//
// This file is the merge: which packs are due (MergeDuePacks), and how they
// become one (MergePacks). When a compaction runs, on which goroutine, and
// the deletion of the packs a merge replaced are the runtime's (package
// gitrepo), which holds the handles that must close a pack before Windows
// lets it go.
const (
	// CompactTriggerPacks is the number of packs, and of packs below
	// compactMaxPackBytes, from which a compaction merges: the runtime
	// counts the pack files of a repository against it after every write
	// (CountPackFiles), before it takes a lock.
	CompactTriggerPacks = 24
	// compactMaxPackBytes is the size from which a pack is left to
	// maintenance: compaction neither counts nor merges it.
	compactMaxPackBytes = 256 << 20
	// CompactLockFile is the name, in the git directory, of the file whose
	// advisory lock lets one compaction run at a time (TryCompactionLock),
	// and which holds the note of a merge that failed.
	CompactLockFile = "ledgerdb-compact.lock"
	// compactCheckEntries is how many entries of a source pack a merge
	// copies between two looks at its context.
	compactCheckEntries = 256
	// compactNoteLimit bounds what is read of the note of a failed merge: a
	// line of about 80 bytes per pack, of at most a few dozen packs.
	compactNoteLimit = 1 << 16
)

// Pack is a pack of the repository, as ListPacks found it.
type Pack struct {
	Base  string // path without extension
	Size  int64  // size of the .pack file
	mtime int64  // modification time of the .pack file, Unix nanoseconds
}

// ListPacks returns the packs under packDir that have an index and are not
// kept (.keep, .promisor) or cruft packs (.mtimes: unreachable objects with
// their own expiry times, which a merge would reset), sorted by size.
//
// Guarantees: nil and no error when packDir does not exist; a pack removed
// while it is listed is left out.
// Errors: the error reading packDir, as it is.
// Why exported, with MergePacks: MergeDuePacks is their one caller in
// production; outside this package only tests of the runtime's compaction
// (package gitrepo) call them, to list and merge the packs of a store
// themselves: TestMergePacksResolvesDeltaEntries and
// TestMergePacksRejectsCorruptEntries among them.
//
// Time: O(e·log e) | Space: O(e), where e is the number of files in packDir.
func ListPacks(packDir string) ([]Pack, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	var packs []Pack
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".pack")
		if !ok || !IsPackBaseName(name) || !names[name+".idx"] || names[name+".keep"] || names[name+".promisor"] ||
			names[name+".mtimes"] {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue // removed while listing
		}
		packs = append(packs, Pack{Base: filepath.Join(packDir, name), Size: info.Size(), mtime: info.ModTime().UnixNano()})
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].Size < packs[j].Size })
	return packs, nil
}

// CountPackFiles counts pack-*.pack names without stat calls (the per-write
// trigger check). An unreadable directory counts as empty.
//
// Time: O(e·log e) | Space: O(e), where e is the number of files in packDir,
// which os.ReadDir sorts.
func CountPackFiles(packDir string) int {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		return 0
	}
	n := 0
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "pack-") && strings.HasSuffix(entry.Name(), ".pack") {
			n++
		}
	}
	return n
}

// selectGeometricRollup returns the packs (among those below
// compactMaxPackBytes, sorted by size) to merge so the remaining ones form a
// geometric progression with factor 2. It follows git's geometry_find_split.
//
// Requires: packs sorted by size, smallest first (ListPacks).
// Guarantees: a prefix of the small packs of at least two packs, or nil
// when the small packs already form the progression.
//
// Time: O(n) | Space: O(n), where n is len(packs).
func selectGeometricRollup(packs []Pack) []Pack {
	var candidates []Pack
	for _, p := range packs {
		if p.Size < compactMaxPackBytes {
			candidates = append(candidates, p)
		}
	}
	n := len(candidates)
	if n < 2 {
		return nil
	}
	i := n - 1
	for ; i > 0; i-- {
		if candidates[i].Size < 2*candidates[i-1].Size {
			break
		}
	}
	split := i
	if split > 0 {
		split++
	}
	var total int64
	for _, p := range candidates[:split] {
		total += p.Size
	}
	for split < n && candidates[split].Size < 2*total {
		total += candidates[split].Size
		split++
	}
	if split < 2 {
		return nil
	}
	return candidates[:split]
}

// MergeDuePacks is what a compaction does once it holds its locks: it lists
// the packs of gitDir, and when CompactTriggerPacks of them are small
// (below compactMaxPackBytes) it merges the ones selectGeometricRollup
// picks into one pack (MergePacks), flushing with ops when sync is set. It
// returns the packs the merged one replaces, which the caller deletes, or
// none when nothing was due. lock is the compaction lock the caller holds:
// the note of a failed merge is read from it and written to it.
//
// Guarantees: when it returns packs, the merged pack is in place (and,
// synced, ordered) and holds every object of theirs; no pack was deleted.
// The packs of a merge that failed because of what it read
// (mergeSourceError) are noted in the lock file, and while every one of
// them is still there, unchanged, nothing is merged and nothing fails
// again: (nil, nil). A merge that succeeds empties the note.
// Errors: those of ListPacks and MergePacks, ctx.Err() among them when ctx
// ended during the merge.
// Concurrency: the caller holds the repository lock shared, so that
// maintenance does not run meanwhile, and the compaction lock, which is
// lock, so that no other compaction does.
// Why apart from the runtime's compaction: choosing and merging need
// nothing of a process, and deleting does (the handle a pack must be
// closed under on Windows, and the hook a test fails a deletion with).
//
// Time: O(e·log e + M + D + m·log m) | Space: O(e + m + L), where e is the
// number of files in objects/pack, M the bytes of the packs merged, m their
// objects, D the size of the objects their deltas resolve to and L that of
// the largest entry or resolved object (see MergePacks).
func MergeDuePacks(ctx context.Context, gitDir string, lock LockFile, sync bool, ops Ops) ([]Pack, error) {
	packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil {
		return nil, err
	}
	small := 0
	for _, p := range packs {
		if p.Size < compactMaxPackBytes {
			small++
		}
	}
	if small < CompactTriggerPacks {
		return nil, nil
	}
	rollup := selectGeometricRollup(packs)
	if len(rollup) < 2 {
		return nil, nil
	}
	note := readFailedNote(lock)
	if failedBefore(note, rollup) {
		return nil, nil
	}
	if _, err := MergePacks(ctx, gitDir, rollup, sync, ops); err != nil {
		var source mergeSourceError
		if errors.As(err, &source) {
			writeFailedNote(lock, failedNote(rollup))
		}
		return nil, err
	}
	if note != nil {
		writeFailedNote(lock, nil)
	}
	return rollup, nil
}

// failedNote renders the packs of a merge that failed as the note kept in
// the compaction lock file: one line per pack, "<name> <size> <mtime>", the
// size in bytes and the time in Unix nanoseconds of its .pack file.
//
// Time: O(n) | Space: O(n), where n is len(packs).
func failedNote(packs []Pack) []byte {
	var note []byte
	for _, p := range packs {
		note = fmt.Appendf(note, "%s %d %d\n", filepath.Base(p.Base), p.Size, p.mtime)
	}
	return note
}

// readFailedNote returns the note of the compaction lock file: the packs of
// the last merge that failed because of what it read, as failedNote wrote
// them, or nil when the file is empty, as it is in a repository whose
// merges succeed.
//
// Requires: lock is the compaction lock, held: its holder alone reads and
// writes the note.
// Guarantees: nil too for a note that cannot be read or is longer than
// compactNoteLimit: a compaction is then tried, and says itself what is
// wrong.
//
// Time: O(n) | Space: O(n), where n is the size of the note; one stat for an
// empty file.
func readFailedNote(lock LockFile) []byte {
	info, err := lock.file.Stat()
	if err != nil || info.Size() == 0 || info.Size() > compactNoteLimit {
		return nil
	}
	note := make([]byte, info.Size())
	if _, err := lock.file.ReadAt(note, 0); err != nil {
		return nil
	}
	return note
}

// failedBefore reports whether a merge of rollup is known to fail: note
// names the packs of a merge that failed, and every one of them is in
// rollup with the size and the time it had then. A write that added a pack
// since does not change that, because the merge would read the same packs
// again; a pack repacked, replaced or removed does.
//
// Guarantees: false for an empty note.
//
// Time: O(n) | Space: O(n), where n is the number of packs.
func failedBefore(note []byte, rollup []Pack) bool {
	if len(note) == 0 {
		return false
	}
	current := make(map[string]struct{}, len(rollup))
	for _, p := range rollup {
		current[string(failedNote([]Pack{p}))] = struct{}{}
	}
	for _, line := range bytes.SplitAfter(note, []byte("\n")) {
		if _, ok := current[string(line)]; len(line) > 0 && !ok {
			return false
		}
	}
	return true
}

// writeFailedNote replaces the content of the compaction lock file with
// note: the packs of the merge that just failed, or nothing after a merge
// that succeeded where an earlier one had failed.
//
// Requires: lock is the compaction lock, held.
// Guarantees: best effort: a note that cannot be written only means that
// the next compaction tries the merge again and reports it again.
//
// Time: O(n) | Space: O(1), where n is len(note): a truncation and a write.
func writeFailedNote(lock LockFile, note []byte) {
	if err := lock.file.Truncate(0); err == nil && len(note) > 0 {
		_, _ = lock.file.WriteAt(note, 0)
	}
}

// TryCompactionLock takes the compaction lock of gitDir without waiting: an
// exclusive advisory lock on ledgerdb-compact.lock in the git directory,
// which two compactions, in any processes, never hold together. Like
// ledgerdb.lock, the file is never removed. It is empty but after a merge
// that failed, whose packs its holder notes in it (failedBefore).
//
// Guarantees: (zero, false, nil) when another compaction holds it; the file
// is created empty when missing.
// Errors: the error of the open, wrapped; the error of the lock call, as it
// is.
//
// Time: O(1) | Space: O(1): two or three system calls.
func TryCompactionLock(gitDir string) (LockFile, bool, error) {
	lock, err := openLockFile(filepath.Join(gitDir, CompactLockFile))
	if err != nil {
		return LockFile{}, false, fmt.Errorf("open compaction lock: %w", err)
	}
	acquired, err := tryLockFile(lock.file, true)
	if err != nil || !acquired {
		_ = lock.file.Close()
		return LockFile{}, false, err
	}
	return lock, true, nil
}

// mergeSourceError marks the failure of a merge that one of the packs it
// read explains: an index or a pack that cannot be read, that do not belong
// together, an entry that fails its checksum or does not resolve. The text
// is the cause's. MergeDuePacks notes the packs of such a merge, since
// merging them again would fail again; a failure of the pack being written
// (no space, a flush that fails) or a cancelled context is not marked, and
// the next write simply tries again.
type mergeSourceError struct{ error }

// Unwrap exposes the cause to errors.Is and errors.As.
func (e mergeSourceError) Unwrap() error { return e.error }

// mergeEntry is one object of the merged pack.
type mergeEntry struct {
	hash   plumbing.Hash
	offset int64
	crc    uint32
}

// mergeSource is a pack being merged, with its index entries sorted by
// offset: the order of its entries in the pack, in which they are copied.
type mergeSource struct {
	pack    Pack
	entries []packread.IndexEntry
}

// MergePacks writes one pack holding every object of packs and returns its
// base path. The sources are not touched; the caller deletes them once the
// merged pack is in place (in synced durability it is persisted, and its
// renames ordered, before MergePacks returns).
//
// Guarantees: a failure before the pack is in place removes the temporary
// files (see publishPack); a failed flush comes after both renames.
// Errors: ctx.Err() itself, looked at once per source pack and every
// compactCheckEntries entries; those of readMergeSources and
// writeMergedPack, which are mergeSourceError when a source explains them;
// those of writeTempPackFile and publishPack. Other errors name the failed
// step.
// Concurrency: see MergeDuePacks, whose caller holds the locks it needs.
//
// Time: O(M + D + m·log m) | Space: O(m + L), where M is the total size of
// the packs, m the number of their objects, D the size of the objects their
// deltas resolve to and L that of the largest entry or resolved object (see
// copyPackEntries).
func MergePacks(ctx context.Context, gitDir string, packs []Pack, sync bool, ops Ops) (string, error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	sources, objects, err := readMergeSources(ctx, packs)
	if err != nil {
		return "", err
	}
	if int64(objects) > 1<<32-1 {
		return "", errors.New("merged pack would hold too many objects")
	}

	tmp, err := os.CreateTemp(packDir, "tmp_pack_")
	if err != nil {
		return "", fmt.Errorf("create pack file: %w", err)
	}
	tmpPath := tmp.Name()
	staged := false
	defer func() {
		if !staged {
			_ = tmp.Close()
			removeReadOnly(tmpPath)
		}
	}()
	checksum, merged, err := writeMergedPack(ctx, tmp, filepath.Join(gitDir, "objects"), sources, objects)
	if err != nil {
		return "", err
	}
	if sync {
		if err := ops.Writeout(tmp); err != nil {
			return "", fmt.Errorf("sync pack file: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("close pack file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o444); err != nil {
		return "", fmt.Errorf("protect pack file: %w", err)
	}
	tmpIdx, err := writeTempPackFile(packDir, "tmp_idx_", encodePackIndex(merged, checksum), sync, ops)
	if err != nil {
		return "", err
	}
	// From here publishPack owns both temporary files.
	staged = true
	base, err := publishPack(packDir, tmpPath, tmpIdx, checksum, sync, ops)
	if err != nil {
		return "", err
	}
	if sync {
		// The merged pack must be in place before any source disappears.
		if err := ops.Barrier(base + ".pack"); err != nil {
			return "", fmt.Errorf("flush pack: %w", err)
		}
	}
	return base, nil
}

// readMergeSources reads the index of every pack, checks that each pack is
// the one its index describes, and counts the distinct objects of them all.
//
// Errors: ctx.Err() itself, looked at before each pack; an error reading an
// index, wrapped, and the errors of checkPackTrailer, both as
// mergeSourceError.
//
// Time: O(m·log m) | Space: O(m), where m is the number of objects of the
// packs.
func readMergeSources(ctx context.Context, packs []Pack) ([]mergeSource, int, error) {
	sources := make([]mergeSource, 0, len(packs))
	unique := make(map[plumbing.Hash]struct{})
	for _, p := range packs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		entries, checksum, err := packread.ReadIndexEntries(p.Base + ".idx")
		if err != nil {
			return nil, 0, mergeSourceError{fmt.Errorf("read %s: %w", filepath.Base(p.Base), err)}
		}
		if err := checkPackTrailer(p.Base+".pack", checksum); err != nil {
			return nil, 0, mergeSourceError{err}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Offset < entries[j].Offset })
		for _, e := range entries {
			unique[e.Hash] = struct{}{}
		}
		sources = append(sources, mergeSource{pack: p, entries: entries})
	}
	return sources, len(unique), nil
}

// writeMergedPack streams to tmp a version 2 pack that holds every object of
// sources once: the header, the entries in the order of the sources, and the
// SHA-1 trailer. It returns the trailer and the entries of the index.
//
// Requires: objects is the number of distinct objects of sources
// (readMergeSources).
// Errors: ctx.Err() itself, looked at before each source; the errors of
// copyPackEntries. Other errors name the failed step: copies that do not
// add up to objects, a write that fails.
//
// Time: O(M + D) | Space: O(m + L), where M is the total size of the
// sources, m the number of objects, D the size of the objects their deltas
// resolve to and L that of the largest entry or resolved object (see
// copyPackEntries); writes go through a 256 KiB buffer.
func writeMergedPack(ctx context.Context, tmp *os.File, objectsDir string, sources []mergeSource, objects int) (plumbing.Hash, []mergeEntry, error) {
	sum := sha1.New() //nolint:gosec // pack trailer
	buf := bufio.NewWriterSize(io.MultiWriter(tmp, sum), 256<<10)
	out := &countingWriter{w: buf}
	header := packHeader(uint32(objects))
	if _, err := out.Write(header[:]); err != nil {
		return plumbing.ZeroHash, nil, err
	}

	reader := packread.NewReader(objectsDir)
	defer func() { _ = reader.Close() }()
	written := make(map[plumbing.Hash]struct{}, objects)
	merged := make([]mergeEntry, 0, objects)
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			return plumbing.ZeroHash, nil, err
		}
		if err := copyPackEntries(ctx, out, src.pack, src.entries, reader, written, &merged); err != nil {
			return plumbing.ZeroHash, nil, err
		}
	}
	if len(merged) != objects {
		return plumbing.ZeroHash, nil, fmt.Errorf("merged %d objects, expected %d", len(merged), objects)
	}
	if err := buf.Flush(); err != nil {
		return plumbing.ZeroHash, nil, fmt.Errorf("write pack file: %w", err)
	}
	var checksum plumbing.Hash
	copy(checksum[:], sum.Sum(nil))
	if _, err := tmp.Write(checksum[:]); err != nil {
		return plumbing.ZeroHash, nil, fmt.Errorf("write pack file: %w", err)
	}
	return checksum, merged, nil
}

// copyPackEntries appends the objects of one source pack that are not merged
// yet. Whole-object entries are copied byte for byte (after checking their
// CRC32); delta entries are resolved through reader and stored whole.
//
// Requires: entries are the index entries of src, sorted by offset.
// Guarantees: each object is written once across calls (written records
// them) and gets its entry in merged.
// Errors: ctx.Err() itself, looked at every compactCheckEntries entries;
// what the source explains, as mergeSourceError: an index that does not
// tile the pack, an object that fails its CRC check, a read of the pack or
// a delta that does not resolve, each naming the pack or the object, and
// the errors of opening the pack and of its stat as they are; write and
// compression errors as they are, unmarked.
//
// Time: O(B + D) | Space: O(L), where B is the size of src, D the size of
// the objects its deltas resolve to, and L the size of its largest entry or
// resolved object.
func copyPackEntries(ctx context.Context, out *countingWriter, src Pack, entries []packread.IndexEntry, reader *packread.Reader,
	written map[plumbing.Hash]struct{}, merged *[]mergeEntry) error {
	f, err := os.Open(src.Base + ".pack")
	if err != nil {
		return mergeSourceError{err}
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return mergeSourceError{err}
	}
	dataEnd := info.Size() - 20
	in := bufio.NewReaderSize(io.NewSectionReader(f, 12, dataEnd-12), 256<<10)
	pos := int64(12)
	var raw []byte
	for i, e := range entries {
		if i%compactCheckEntries == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		end := dataEnd
		if i+1 < len(entries) {
			end = entries[i+1].Offset
		}
		if e.Offset != pos || end <= e.Offset {
			return mergeSourceError{fmt.Errorf("pack %s: entry %s at %d does not follow %d", filepath.Base(src.Base), e.Hash, e.Offset, pos)}
		}
		size := int(end - e.Offset)
		if cap(raw) < size {
			raw = make([]byte, size)
		}
		raw = raw[:size]
		if _, err := io.ReadFull(in, raw); err != nil {
			return mergeSourceError{fmt.Errorf("read pack %s: %w", filepath.Base(src.Base), err)}
		}
		pos = end
		if _, dup := written[e.Hash]; dup {
			continue
		}
		if crc32.ChecksumIEEE(raw) != e.CRC {
			return mergeSourceError{fmt.Errorf("pack %s: object %s fails its CRC check", filepath.Base(src.Base), e.Hash)}
		}
		offset := out.n
		crc := e.CRC
		switch typ := raw[0] >> 4 & 7; typ {
		case 1, 2, 3, 4:
			if _, err := out.Write(raw); err != nil {
				return err
			}
		default:
			obj, err := reader.Object(e.Hash)
			if err != nil {
				return mergeSourceError{fmt.Errorf("resolve %s: %w", e.Hash, err)}
			}
			var entry bytes.Buffer
			crc, err = appendPackEntry(&entry, PackObject{Hash: e.Hash, Type: obj.Type(), Data: obj.Bytes()})
			if err != nil {
				return err
			}
			if _, err := out.Write(entry.Bytes()); err != nil {
				return err
			}
		}
		written[e.Hash] = struct{}{}
		*merged = append(*merged, mergeEntry{hash: e.Hash, offset: offset, crc: crc})
	}
	return nil
}

// checkPackTrailer verifies that the pack at path ends with checksum (the
// value its index records), so an index is never paired with another pack.
//
// Errors: one that names the pack when it is below the 32 bytes of a header
// and a trailer, or ends with another checksum; open, stat and read errors
// as they are.
//
// Time: O(1) | Space: O(1): an open, a stat and one read of 20 bytes.
func checkPackTrailer(path string, checksum plumbing.Hash) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	var trailer plumbing.Hash
	if info.Size() < 32 {
		return fmt.Errorf("pack %s is truncated", filepath.Base(path))
	}
	if _, err := f.ReadAt(trailer[:], info.Size()-20); err != nil {
		return err
	}
	if trailer != checksum {
		return fmt.Errorf("pack %s does not match its index", filepath.Base(path))
	}
	return nil
}

// countingWriter counts the bytes written through it: the offset of the next
// entry of the pack being merged.
type countingWriter struct {
	w io.Writer
	n int64
}

// Write writes p to the underlying writer and counts what it took.
//
// Errors: the underlying writer's, as they are.
//
// Time: O(len(p)) | Space: O(1).
func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// encodePackIndex builds a version 2 index for entries of the pack whose
// trailer is checksum.
//
// Layout (gitformat-pack(5)): the magic "\377tOc" and the version, 2; the
// fan-out table, whose entry b counts the ids whose first byte is at most b;
// the ids in ascending order; their CRC-32s; their offsets on 31 bits, or,
// with the top bit set, the position of the offset in the table of 64-bit
// offsets that follows; the pack's checksum; the SHA-1 of everything before.
//
// Requires: the hashes of entries are distinct.
// Guarantees: entries is not modified: the index sorts a copy. Every
// number is big endian.
// Why one buffer: its size is known up front (offsets of 2 GiB and more,
// rare, grow it once), so the index costs one allocation besides the copy.
//
// Time: O(n·log n) | Space: O(n), where n is len(entries).
func encodePackIndex(entries []mergeEntry, checksum plumbing.Hash) []byte {
	sorted := append([]mergeEntry(nil), entries...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i].hash[:], sorted[j].hash[:]) < 0 })
	var fanout [256]uint32
	for _, e := range sorted {
		fanout[e.hash[0]]++
	}
	idx := make([]byte, 0, 8+4*len(fanout)+28*len(sorted)+2*len(checksum))
	idx = append(idx, "\xfftOc"...)
	idx = binary.BigEndian.AppendUint32(idx, 2)
	var upTo uint32
	for _, n := range fanout {
		upTo += n
		idx = binary.BigEndian.AppendUint32(idx, upTo)
	}
	for _, e := range sorted {
		idx = append(idx, e.hash[:]...)
	}
	for _, e := range sorted {
		idx = binary.BigEndian.AppendUint32(idx, e.crc)
	}
	var large uint32
	for _, e := range sorted {
		if e.offset < 1<<31 {
			idx = binary.BigEndian.AppendUint32(idx, uint32(e.offset))
			continue
		}
		idx = binary.BigEndian.AppendUint32(idx, 1<<31|large)
		large++
	}
	for _, e := range sorted {
		if e.offset >= 1<<31 {
			idx = binary.BigEndian.AppendUint64(idx, uint64(e.offset))
		}
	}
	idx = append(idx, checksum[:]...)
	sum := sha1.Sum(idx) //nolint:gosec // index trailer
	return append(idx, sum[:]...)
}
