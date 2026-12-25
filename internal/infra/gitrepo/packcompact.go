package gitrepo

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
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// Pack compaction.
//
// Every write adds one small pack (packwrite.go). Compaction keeps their
// number bounded without waiting for maintenance: once the repository has
// compactTriggerPacks packs below compactMaxPackBytes, the smallest ones are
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
const (
	compactTriggerPacks = 24
	compactMaxPackBytes = 256 << 20
	compactLockFile     = "ledgerdb-compact.lock"
)

// packOnDisk is a pack of the repository.
type packOnDisk struct {
	base string // path without extension
	size int64  // size of the .pack file
}

// listPacks returns the packs under packDir that have an index and are not
// kept (.keep, .promisor) or cruft packs (.mtimes: unreachable objects with
// their own expiry times, which a merge would reset), sorted by size.
func listPacks(packDir string) ([]packOnDisk, error) {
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
	var packs []packOnDisk
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".pack")
		if !ok || !isPackBaseName(name) || !names[name+".idx"] || names[name+".keep"] || names[name+".promisor"] ||
			names[name+".mtimes"] {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue // removed while listing
		}
		packs = append(packs, packOnDisk{base: filepath.Join(packDir, name), size: info.Size()})
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].size < packs[j].size })
	return packs, nil
}

// countPackFiles counts pack-*.pack names without stat calls (the per-write
// trigger check).
func countPackFiles(packDir string) int {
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
func selectGeometricRollup(packs []packOnDisk) []packOnDisk {
	var candidates []packOnDisk
	for _, p := range packs {
		if p.size < compactMaxPackBytes {
			candidates = append(candidates, p)
		}
	}
	n := len(candidates)
	if n < 2 {
		return nil
	}
	i := n - 1
	for ; i > 0; i-- {
		if candidates[i].size < 2*candidates[i-1].size {
			break
		}
	}
	split := i
	if split > 0 {
		split++
	}
	var total int64
	for _, p := range candidates[:split] {
		total += p.size
	}
	for split < n && candidates[split].size < 2*total {
		total += candidates[split].size
		split++
	}
	if split < 2 {
		return nil
	}
	return candidates[:split]
}

// compactPacksIfDue merges small packs when there are enough of them. It never
// waits: if maintenance or another compaction is running, the next write
// tries again. Errors are not reported to the writer (its data is safe in its
// own pack); a failed merge leaves every pack in place.
func compactPacksIfDue(ctx context.Context, repoPath, gitDir string, sync bool, ops durabilityOps) (int, error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	if countPackFiles(packDir) < compactTriggerPacks {
		return 0, nil
	}
	lock, err := LockRepoShared(ctx, repoPath, 0)
	if err != nil {
		return 0, nil
	}
	defer func() { _ = lock.Unlock() }()
	compactLock, ok, err := tryCompactionLock(gitDir)
	if err != nil || !ok {
		return 0, err
	}
	defer compactLock.release()

	packs, err := listPacks(packDir)
	if err != nil {
		return 0, err
	}
	small := 0
	for _, p := range packs {
		if p.size < compactMaxPackBytes {
			small++
		}
	}
	if small < compactTriggerPacks {
		return 0, nil
	}
	rollup := selectGeometricRollup(packs)
	if len(rollup) < 2 {
		return 0, nil
	}
	if _, err := mergePacks(gitDir, rollup, sync, ops); err != nil {
		return 0, err
	}
	if runtime.GOOS == "windows" {
		// Windows cannot delete files this process still has open: close
		// them and delete while holding the handle, so no lookup of this
		// process reopens a pack in between. The next operation reloads the
		// pack list. Elsewhere open descriptors keep working and the next
		// refresh drops them.
		if repo, release, err := acquireRepo(repoPath); err == nil {
			closePackDescriptors(repo)
			removed := removePacks(rollup)
			release()
			return removed, nil
		}
	}
	return removePacks(rollup), nil
}

// removePacks deletes packs a merge replaced and returns how many went away.
// A pack whose .pack file another process keeps open (Windows) stays, with
// its index (see removePack), until a later compaction merges it again and
// deletes it: its objects are also in the merged pack, and an object stored
// in two packs is harmless.
func removePacks(packs []packOnDisk) int {
	removed := 0
	for _, p := range packs {
		if removePack(p.base) == nil {
			removed++
		}
	}
	return removed
}

// Long-lived processes (the Go SDK, serve) compact in the background so a
// merge never adds to the latency of the write that triggered it; one-shot
// CLI processes compact inline before exiting.
var (
	backgroundCompaction atomic.Bool
	compactions          = struct {
		sync.Mutex
		running map[string]bool
		again   map[string]bool
		wg      sync.WaitGroup
	}{running: make(map[string]bool), again: make(map[string]bool)}
)

// SetBackgroundCompaction makes writes in this process schedule pack
// compaction on a background goroutine instead of running it inline. Call
// WaitBackgroundCompaction before the process (or a test) removes the
// repository.
func SetBackgroundCompaction(enabled bool) {
	backgroundCompaction.Store(enabled)
}

// WaitBackgroundCompaction blocks until scheduled compactions finished.
func WaitBackgroundCompaction() {
	compactions.wg.Wait()
}

// scheduleCompaction runs compactPacksIfDue for repoPath on a background
// goroutine, at most one per repository: a request while one runs makes it
// run once more when it finishes.
func scheduleCompaction(repoPath, gitDir string, synced bool) {
	compactions.Lock()
	if compactions.running[repoPath] {
		compactions.again[repoPath] = true
		compactions.Unlock()
		return
	}
	compactions.running[repoPath] = true
	compactions.wg.Add(1)
	compactions.Unlock()
	go func() {
		defer compactions.wg.Done()
		for {
			_, _ = compactPacksIfDue(context.Background(), repoPath, gitDir, synced, platformDurabilityOps)
			compactions.Lock()
			if !compactions.again[repoPath] {
				delete(compactions.running, repoPath)
				compactions.Unlock()
				return
			}
			compactions.again[repoPath] = false
			compactions.Unlock()
		}
	}()
}

type compactionLock struct{ file *os.File }

func tryCompactionLock(gitDir string) (*compactionLock, bool, error) {
	f, err := os.OpenFile(filepath.Join(gitDir, compactLockFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, false, fmt.Errorf("open compaction lock: %w", err)
	}
	acquired, err := tryLockFile(f, true)
	if err != nil || !acquired {
		_ = f.Close()
		return nil, false, err
	}
	return &compactionLock{file: f}, true, nil
}

func (l *compactionLock) release() {
	_ = unlockFile(l.file)
	_ = l.file.Close()
}

// mergeEntry is one object of the merged pack.
type mergeEntry struct {
	hash   plumbing.Hash
	offset int64
	crc    uint32
}

// mergePacks writes one pack holding every object of packs and returns its
// base path. The sources are not touched; the caller deletes them once the
// merged pack is in place (in synced durability it is persisted, and its
// renames ordered, before mergePacks returns).
func mergePacks(gitDir string, packs []packOnDisk, sync bool, ops durabilityOps) (string, error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	type source struct {
		pack    packOnDisk
		entries []packread.IndexEntry // sorted by offset
	}
	sources := make([]source, 0, len(packs))
	unique := make(map[plumbing.Hash]struct{})
	for _, p := range packs {
		entries, checksum, err := packread.ReadIndexEntries(p.base + ".idx")
		if err != nil {
			return "", fmt.Errorf("read %s: %w", filepath.Base(p.base), err)
		}
		if err := checkPackTrailer(p.base+".pack", checksum); err != nil {
			return "", err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Offset < entries[j].Offset })
		for _, e := range entries {
			unique[e.Hash] = struct{}{}
		}
		sources = append(sources, source{pack: p, entries: entries})
	}
	if len(unique) > 1<<32-1 {
		return "", errors.New("merged pack would hold too many objects")
	}

	tmp, err := os.CreateTemp(packDir, "tmp_pack_")
	if err != nil {
		return "", fmt.Errorf("create pack file: %w", err)
	}
	tmpPath := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	sum := sha1.New() //nolint:gosec // pack trailer
	out := &countingWriter{w: bufio.NewWriterSize(io.MultiWriter(tmp, sum), 256<<10)}
	var header [12]byte
	copy(header[:], "PACK")
	binary.BigEndian.PutUint32(header[4:], 2)
	binary.BigEndian.PutUint32(header[8:], uint32(len(unique)))
	if _, err := out.Write(header[:]); err != nil {
		return "", err
	}

	reader := packread.NewReader(filepath.Join(gitDir, "objects"))
	defer func() { _ = reader.Close() }()
	written := make(map[plumbing.Hash]struct{}, len(unique))
	merged := make([]mergeEntry, 0, len(unique))
	for _, src := range sources {
		if err := copyPackEntries(out, src.pack, src.entries, reader, written, &merged); err != nil {
			return "", err
		}
	}
	if len(merged) != len(unique) {
		return "", fmt.Errorf("merged %d objects, expected %d", len(merged), len(unique))
	}
	if err := out.w.(*bufio.Writer).Flush(); err != nil {
		return "", fmt.Errorf("write pack file: %w", err)
	}
	var checksum plumbing.Hash
	copy(checksum[:], sum.Sum(nil))
	if _, err := tmp.Write(checksum[:]); err != nil {
		return "", fmt.Errorf("write pack file: %w", err)
	}
	if sync {
		if err := ops.writeout(tmp); err != nil {
			return "", fmt.Errorf("sync pack file: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("close pack file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o444); err != nil {
		return "", fmt.Errorf("protect pack file: %w", err)
	}

	idx := encodePackIndex(merged, checksum)
	tmpIdx, err := writeTempPackFile(packDir, "tmp_idx_", idx, sync, ops)
	if err != nil {
		return "", err
	}
	if sync {
		if err := ops.barrier(tmpIdx); err != nil {
			removeReadOnly(tmpIdx)
			return "", fmt.Errorf("flush pack: %w", err)
		}
	}
	base := filepath.Join(packDir, "pack-"+checksum.String())
	if err := renameIntoPlace(tmpIdx, base+".idx"); err != nil {
		return "", err
	}
	if err := renameIntoPlace(tmpPath, base+".pack"); err != nil {
		return "", err
	}
	ok = true
	if sync {
		if err := ops.dir(packDir); err != nil {
			return "", fmt.Errorf("sync pack directory: %w", err)
		}
		// The merged pack must be in place before any source disappears.
		if err := ops.barrier(base + ".pack"); err != nil {
			return "", fmt.Errorf("flush pack: %w", err)
		}
	}
	return base, nil
}

// copyPackEntries appends the objects of one source pack that are not merged
// yet. Whole-object entries are copied byte for byte (after checking their
// CRC32); delta entries are resolved through reader and stored whole.
func copyPackEntries(out *countingWriter, src packOnDisk, entries []packread.IndexEntry, reader *packread.Reader,
	written map[plumbing.Hash]struct{}, merged *[]mergeEntry) error {
	f, err := os.Open(src.base + ".pack")
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	dataEnd := info.Size() - 20
	in := bufio.NewReaderSize(io.NewSectionReader(f, 12, dataEnd-12), 256<<10)
	pos := int64(12)
	var raw []byte
	for i, e := range entries {
		end := dataEnd
		if i+1 < len(entries) {
			end = entries[i+1].Offset
		}
		if e.Offset != pos || end <= e.Offset {
			return fmt.Errorf("pack %s: entry %s at %d does not follow %d", filepath.Base(src.base), e.Hash, e.Offset, pos)
		}
		size := int(end - e.Offset)
		if cap(raw) < size {
			raw = make([]byte, size)
		}
		raw = raw[:size]
		if _, err := io.ReadFull(in, raw); err != nil {
			return fmt.Errorf("read pack %s: %w", filepath.Base(src.base), err)
		}
		pos = end
		if _, dup := written[e.Hash]; dup {
			continue
		}
		if crc32.ChecksumIEEE(raw) != e.CRC {
			return fmt.Errorf("pack %s: object %s fails its CRC check", filepath.Base(src.base), e.Hash)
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
				return fmt.Errorf("resolve %s: %w", e.Hash, err)
			}
			var entry bytes.Buffer
			crc, err = appendPackEntry(&entry, packObject{hash: e.Hash, typ: obj.Type(), data: obj.Bytes()})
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

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// encodePackIndex builds a version 2 index for entries of the pack whose
// trailer is checksum.
func encodePackIndex(entries []mergeEntry, checksum plumbing.Hash) []byte {
	sorted := append([]mergeEntry(nil), entries...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i].hash[:], sorted[j].hash[:]) < 0 })
	var idx bytes.Buffer
	idx.WriteString("\xfftOc")
	_ = binary.Write(&idx, binary.BigEndian, uint32(2))
	var fanout [256]uint32
	for _, e := range sorted {
		fanout[e.hash[0]]++
	}
	for i := 1; i < 256; i++ {
		fanout[i] += fanout[i-1]
	}
	_ = binary.Write(&idx, binary.BigEndian, fanout)
	for _, e := range sorted {
		idx.Write(e.hash[:])
	}
	for _, e := range sorted {
		_ = binary.Write(&idx, binary.BigEndian, e.crc)
	}
	var large []int64
	for _, e := range sorted {
		if e.offset < 1<<31 {
			_ = binary.Write(&idx, binary.BigEndian, uint32(e.offset))
			continue
		}
		_ = binary.Write(&idx, binary.BigEndian, uint32(1<<31|len(large)))
		large = append(large, e.offset)
	}
	for _, off := range large {
		_ = binary.Write(&idx, binary.BigEndian, uint64(off))
	}
	idx.Write(checksum[:])
	h := sha1.New() //nolint:gosec // index trailer
	_, _ = h.Write(idx.Bytes())
	idx.Write(h.Sum(nil))
	return idx.Bytes()
}
