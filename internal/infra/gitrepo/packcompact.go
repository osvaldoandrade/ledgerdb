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
//
// A merge that fails because of a pack it read (a corrupt entry, an index
// that is not its pack's) would fail the same way at every write. The packs
// it tried are therefore noted in the compaction lock file, which only the
// holder of the lock reads and writes, and while they are all still there,
// unchanged, compaction is skipped: the failure was reported once
// (RuntimeOptions.CompactionFailed), and maintenance (git repack) or a
// person replaces the pack. The file is empty again after the next merge
// that succeeds.
const (
	compactTriggerPacks = 24
	compactMaxPackBytes = 256 << 20
	compactLockFile     = "ledgerdb-compact.lock"
	// compactCheckEntries is how many entries of a source pack a merge
	// copies between two looks at its context.
	compactCheckEntries = 256
	// compactNoteLimit bounds what is read of the note of a failed merge: a
	// line of about 80 bytes per pack, of at most a few dozen packs.
	compactNoteLimit = 1 << 16
)

// packOnDisk is a pack of the repository.
type packOnDisk struct {
	base  string // path without extension
	size  int64  // size of the .pack file
	mtime int64  // modification time of the .pack file, Unix nanoseconds
}

// listPacks returns the packs under packDir that have an index and are not
// kept (.keep, .promisor) or cruft packs (.mtimes: unreachable objects with
// their own expiry times, which a merge would reset), sorted by size.
//
// Guarantees: nil and no error when packDir does not exist; a pack removed
// while it is listed is left out.
// Errors: the error reading packDir, as it is.
//
// Time: O(e·log e) | Space: O(e), where e is the number of files in packDir.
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
		packs = append(packs, packOnDisk{base: filepath.Join(packDir, name), size: info.Size(), mtime: info.ModTime().UnixNano()})
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].size < packs[j].size })
	return packs, nil
}

// countPackFiles counts pack-*.pack names without stat calls (the per-write
// trigger check). An unreadable directory counts as empty.
//
// Time: O(e) | Space: O(e), where e is the number of files in packDir.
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
//
// Requires: packs sorted by size, smallest first (listPacks).
// Guarantees: a prefix of the small packs of at least two packs, or nil
// when the small packs already form the progression.
//
// Time: O(n) | Space: O(n), where n is len(packs).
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

// compactPacksIfDue merges small packs when there are enough of them, with
// the flush primitives of rt. It never waits: if maintenance or another
// compaction is running, the next write tries again. Its error never
// reaches the writer (its data is safe in its own pack; see compact, which
// reports it); a failed merge leaves every pack in place.
//
// Guarantees: it returns the number of packs it deleted; the merged pack is
// in place (and, synced, ordered) before the first deletion. A pack it
// cannot delete stays, whole, for a later compaction (see removePacks). The
// packs of a merge that failed because of what it read are noted in the
// compaction lock file, and while every one of them is still there,
// unchanged, nothing is merged and nothing fails again: (0, nil).
// Errors: the errors of tryCompactionLock, listPacks and mergePacks,
// ctx.Err() among them when ctx ended during the merge; a repository lock it
// cannot take, busy or not, and a busy compaction lock are (0, nil).
// Concurrency: holds the repository lock shared and the compaction lock
// exclusively, both without waiting, so it runs beside writers and readers
// but never beside maintenance or another compaction; on Windows it also
// takes the handle of repoPath to close its files before deleting.
//
// Time: O(e·log e + M) | Space: O(e + m), where e is the number of files in
// objects/pack, M the bytes of the packs merged and m their objects; below
// the trigger it costs one directory read.
func (rt *Runtime) compactPacksIfDue(ctx context.Context, repoPath, gitDir string, sync bool) (int, error) {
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
	defer func() { _ = compactLock.release() }()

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
	note := readFailedNote(compactLock)
	if failedBefore(note, rollup) {
		return 0, nil
	}
	if _, err := mergePacks(ctx, gitDir, rollup, sync, rt.durability); err != nil {
		var source mergeSourceError
		if errors.As(err, &source) {
			writeFailedNote(compactLock, failedNote(rollup))
		}
		return 0, err
	}
	if note != nil {
		writeFailedNote(compactLock, nil)
	}
	if runtime.GOOS == "windows" {
		// Windows cannot delete files this process still has open: close
		// them and delete while holding the handle, so no lookup of this
		// process reopens a pack in between. The next operation reloads the
		// pack list. Elsewhere open descriptors keep working and the next
		// refresh drops them.
		if repo, release, err := rt.acquireRepo(repoPath); err == nil {
			closePackDescriptors(repo)
			removed := rt.removePacks(rollup)
			release()
			return removed, nil
		}
	}
	return rt.removePacks(rollup), nil
}

// compact runs one compaction of the repository at repoPath, when one is
// due, and hands its failure to the owner of the runtime
// (RuntimeOptions.CompactionFailed): a write never fails for it, so nobody
// else would learn of it.
//
// Guarantees: a compaction that ctx ended is not a failure and is not
// reported: it left every pack in place, and the next write tries again.
// Concurrency: as compactPacksIfDue; the hook runs on this goroutine.
//
// Time: O(e·log e + M) | Space: O(e + m), as compactPacksIfDue.
func (rt *Runtime) compact(ctx context.Context, repoPath, gitDir string, sync bool) {
	_, err := rt.compactPacksIfDue(ctx, repoPath, gitDir, sync)
	if report := rt.options.CompactionFailed; err != nil && ctx.Err() == nil && report != nil {
		report(repoPath, err)
	}
}

// failedNote renders the packs of a merge that failed as the note kept in
// the compaction lock file: one line per pack, "<name> <size> <mtime>", the
// size in bytes and the time in Unix nanoseconds of its .pack file.
//
// Time: O(n) | Space: O(n), where n is len(packs).
func failedNote(packs []packOnDisk) []byte {
	var note []byte
	for _, p := range packs {
		note = fmt.Appendf(note, "%s %d %d\n", filepath.Base(p.base), p.size, p.mtime)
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
func readFailedNote(lock lockFile) []byte {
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
func failedBefore(note []byte, rollup []packOnDisk) bool {
	if len(note) == 0 {
		return false
	}
	current := make(map[string]struct{}, len(rollup))
	for _, p := range rollup {
		current[string(failedNote([]packOnDisk{p}))] = struct{}{}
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
func writeFailedNote(lock lockFile, note []byte) {
	if err := lock.file.Truncate(0); err == nil && len(note) > 0 {
		_, _ = lock.file.WriteAt(note, 0)
	}
}

// removePacks deletes packs a merge replaced and returns how many went away.
// A pack whose .pack file another process keeps open (Windows) stays, with
// its index (see removePack), until a later compaction merges it again and
// deletes it: its objects are also in the merged pack, and an object stored
// in two packs is harmless.
//
// Time: O(n) | Space: O(1), where n is len(packs).
func (rt *Runtime) removePacks(packs []packOnDisk) int {
	removed := 0
	for _, p := range packs {
		if rt.removePack(p.base) == nil {
			removed++
		}
	}
	return removed
}

// SetBackgroundCompaction makes the writes of rt schedule pack compaction on
// a background goroutine instead of running it inline, or run it inline
// again. Long-lived processes (the Go SDK, serve) turn it on, so a merge
// never adds to the latency of the write that triggered it; one-shot CLI
// processes compact inline before exiting. Call WaitBackgroundCompaction
// before the process (or a test) removes the repository.
//
// Concurrency: an atomic store; writes that finish afterwards see the new
// value. Compactions already scheduled run to their end.
func (rt *Runtime) SetBackgroundCompaction(enabled bool) {
	rt.background.Store(enabled)
}

// WaitBackgroundCompaction blocks until no compaction goroutine of rt runs.
//
// Concurrency: safe from any goroutine, any number at once, and while writes
// schedule compactions: a compaction scheduled while it waits is waited for
// too, since it returns only when it finds the registry empty.
//
// Time: O(1) | Space: O(1), besides the wait.
func (rt *Runtime) WaitBackgroundCompaction() {
	rt.waitCompactions("")
}

// WaitCompaction blocks until the background compaction of the repository
// of s, if one runs, has ended: what a client that closes waits for, without
// waiting for the compactions the other repositories of the process keep
// scheduling.
//
// Concurrency: as WaitBackgroundCompaction; a compaction a write of this
// repository schedules while it waits is waited for too.
//
// Time: O(1) | Space: O(1), besides the wait.
func (s *Store) WaitCompaction() {
	if key, err := repoCacheKey(s.repoPath); err == nil {
		s.rt.waitCompactions(key)
	}
}

// waitCompactions blocks until the goroutine that compacts the repository
// under key has ended, or, for an empty key, until none runs at all.
//
// Concurrency: holds the registry's lock but while it sleeps on the
// registry's condition, which every goroutine signals as it ends; it looks
// again each time it wakes, so a goroutine that started meanwhile keeps it
// waiting. The sync.WaitGroup this replaces could not be waited on while
// writes kept adding to it from zero.
//
// Time: O(1) | Space: O(1) per wake-up.
func (rt *Runtime) waitCompactions(key string) {
	c := &rt.compactions
	c.Lock()
	defer c.Unlock()
	for {
		_, running := c.running[key]
		if !running && (key != "" || len(c.running) == 0) {
			return
		}
		c.idle.Wait()
	}
}

// stopCompactions cancels the context of the compaction goroutines of rt
// and waits for them all to end. The next goroutine gets a new context, so
// the runtime compacts again afterwards.
//
// Guarantees: a merge in flight stops at its next look at the context
// (once per source pack and every compactCheckEntries entries) and leaves
// every pack in place; a round a write asks for while this waits runs under
// the new context, to its end, and is waited for too.
// Concurrency: as waitCompactions; Close calls it.
//
// Time: O(1) | Space: O(1), besides the wait.
func (rt *Runtime) stopCompactions() {
	c := &rt.compactions
	c.Lock()
	if c.stop != nil {
		c.stop()
		c.ctx, c.stop = nil, nil
	}
	c.Unlock()
	rt.waitCompactions("")
}

// compactionContext returns the context the compaction goroutines of rt run
// under, making it when there is none: before the first goroutine, and
// after Close cancelled the one before.
//
// Requires: the registry's lock.
//
// Time: O(1) | Space: O(1).
func (rt *Runtime) compactionContext() context.Context {
	c := &rt.compactions
	if c.ctx == nil {
		c.ctx, c.stop = context.WithCancel(context.Background())
	}
	return c.ctx
}

// scheduleCompaction runs compact for the repository at repoPath on a
// background goroutine, at most one per repository: a request while one
// runs makes it run once more when it finishes. The registry keys on the
// key of the repository's handle (repoCacheKey), so whatever the handle
// cache takes for one repository has one goroutine, and Store.WaitCompaction
// finds it under the same key.
//
// Guarantees: every request is followed by a round that starts after it, so
// the write that made the last request is never left uncompacted; and that
// round syncs when the request did: a round flushes its merged pack before
// it deletes the sources whenever one of the writes it answers synced,
// whoever started the goroutine. A blank path has no key and schedules
// nothing: no write succeeds on one.
// Concurrency: takes the registry's lock briefly. The goroutine belongs to
// rt: the registry counts it, WaitBackgroundCompaction and
// Store.WaitCompaction await its end, and Close cancels its context and
// awaits it.
//
// Time: O(1) | Space: O(1) for the caller; the goroutine costs what
// compactPacksIfDue costs, once per round.
func (rt *Runtime) scheduleCompaction(repoPath, gitDir string, synced bool) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return
	}
	c := &rt.compactions
	c.Lock()
	defer c.Unlock()
	if next, running := c.running[key]; running {
		c.running[key] = compactionRequest{again: true, synced: next.synced || synced}
		return
	}
	if c.running == nil {
		c.running = make(map[string]compactionRequest)
	}
	c.running[key] = compactionRequest{}
	go rt.compactInBackground(rt.compactionContext(), key, repoPath, gitDir, synced)
}

// compactInBackground is the goroutine scheduleCompaction starts for one
// repository: it runs compact, and once more for as long as a write asked
// again meanwhile, each round under the context of the runtime as it is
// then and synced as the writes it answers were.
//
// Guarantees: when it returns its entry is gone from the registry and the
// waiters have been woken.
// Concurrency: owns the registry entry under key until it removes it; takes
// the registry's lock between rounds, never during one.
//
// Time: one compactPacksIfDue per round | Space: O(1) besides it.
func (rt *Runtime) compactInBackground(ctx context.Context, key, repoPath, gitDir string, synced bool) {
	c := &rt.compactions
	for {
		rt.compact(ctx, repoPath, gitDir, synced)
		c.Lock()
		next := c.running[key]
		if !next.again {
			delete(c.running, key)
			c.idle.Broadcast()
			c.Unlock()
			return
		}
		c.running[key] = compactionRequest{}
		ctx, synced = rt.compactionContext(), next.synced
		c.Unlock()
	}
}

// tryCompactionLock takes the compaction lock of gitDir without waiting: an
// exclusive advisory lock on ledgerdb-compact.lock in the git directory,
// which two compactions, in any processes, never hold together. Like
// ledgerdb.lock, the file is never removed. It is empty but after a merge
// that failed, whose packs its holder notes in it (failedBefore).
//
// Guarantees: (zero, false, nil) when another compaction holds it; the file
// is created empty when missing.
// Errors: "open compaction lock: ..." wrapping the error of the open; the
// error of the lock call, as it is.
//
// Time: O(1) | Space: O(1): two or three system calls.
func tryCompactionLock(gitDir string) (lockFile, bool, error) {
	lock, err := openLockFile(filepath.Join(gitDir, compactLockFile))
	if err != nil {
		return lockFile{}, false, fmt.Errorf("open compaction lock: %w", err)
	}
	acquired, err := tryLockFile(lock.file, true)
	if err != nil || !acquired {
		_ = lock.file.Close()
		return lockFile{}, false, err
	}
	return lock, true, nil
}

// mergeSourceError marks the failure of a merge that one of the packs it
// read explains: an index or a pack that cannot be read, that do not belong
// together, an entry that fails its checksum or does not resolve. The text
// is the cause's. compactPacksIfDue notes the packs of such a merge, since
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
	pack    packOnDisk
	entries []packread.IndexEntry
}

// mergePacks writes one pack holding every object of packs and returns its
// base path. The sources are not touched; the caller deletes them once the
// merged pack is in place (in synced durability it is persisted, and its
// renames ordered, before mergePacks returns).
//
// Guarantees: a failure before the pack is in place removes the temporary
// files (see publishPack); a failed flush comes after both renames.
// Errors: ctx.Err() itself, looked at once per source pack and every
// compactCheckEntries entries; those of readMergeSources and
// writeMergedPack, which are mergeSourceError when a source explains them;
// "merged pack would hold too many objects"; "create pack file: ...", "sync
// pack file: ...", "close pack file: ...", "protect pack file: ...", "flush
// pack: ..." wrapping their cause; those of writeTempPackFile and
// publishPack.
// Concurrency: see compactPacksIfDue, which holds the locks it needs.
//
// Time: O(M + m·log m) | Space: O(m), where M is the total size of the
// packs and m the number of their objects.
func mergePacks(ctx context.Context, gitDir string, packs []packOnDisk, sync bool, ops durabilityOps) (string, error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	sources, objects, err := readMergeSources(ctx, packs)
	if err != nil {
		return "", err
	}
	if objects > 1<<32-1 {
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
		if err := ops.barrier(base + ".pack"); err != nil {
			return "", fmt.Errorf("flush pack: %w", err)
		}
	}
	return base, nil
}

// readMergeSources reads the index of every pack, checks that each pack is
// the one its index describes, and counts the distinct objects of them all.
//
// Errors: ctx.Err() itself, looked at before each pack; "read <pack>: ..."
// wrapping an error reading an index, and the errors of checkPackTrailer,
// both as mergeSourceError.
//
// Time: O(m·log m) | Space: O(m), where m is the number of objects of the
// packs.
func readMergeSources(ctx context.Context, packs []packOnDisk) ([]mergeSource, int, error) {
	sources := make([]mergeSource, 0, len(packs))
	unique := make(map[plumbing.Hash]struct{})
	for _, p := range packs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		entries, checksum, err := packread.ReadIndexEntries(p.base + ".idx")
		if err != nil {
			return nil, 0, mergeSourceError{fmt.Errorf("read %s: %w", filepath.Base(p.base), err)}
		}
		if err := checkPackTrailer(p.base+".pack", checksum); err != nil {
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
// Errors: ctx.Err() itself, looked at before each source; "merged <n>
// objects, expected <objects>" when the copies do not add up; "write pack
// file: ..." wrapping a write error; the errors of copyPackEntries.
//
// Time: O(M) | Space: O(m), where M is the total size of the sources and m
// the number of objects; writes go through a 256 KiB buffer.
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
// what the source explains, as mergeSourceError: "pack <name>: entry <hash>
// at <offset> does not follow <pos>" when the index does not tile the pack,
// "pack <name>: object <hash> fails its CRC check", "read pack <name>: ..."
// and "resolve <hash>: ..." wrapping their cause, and the errors of opening
// the pack and of its stat as they are; write and compression errors as
// they are, unmarked.
//
// Time: O(B + D) | Space: O(L), where B is the size of src, D the size of
// the objects its deltas resolve to, and L the size of its largest entry or
// resolved object.
func copyPackEntries(ctx context.Context, out *countingWriter, src packOnDisk, entries []packread.IndexEntry, reader *packread.Reader,
	written map[plumbing.Hash]struct{}, merged *[]mergeEntry) error {
	f, err := os.Open(src.base + ".pack")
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
			return mergeSourceError{fmt.Errorf("pack %s: entry %s at %d does not follow %d", filepath.Base(src.base), e.Hash, e.Offset, pos)}
		}
		size := int(end - e.Offset)
		if cap(raw) < size {
			raw = make([]byte, size)
		}
		raw = raw[:size]
		if _, err := io.ReadFull(in, raw); err != nil {
			return mergeSourceError{fmt.Errorf("read pack %s: %w", filepath.Base(src.base), err)}
		}
		pos = end
		if _, dup := written[e.Hash]; dup {
			continue
		}
		if crc32.ChecksumIEEE(raw) != e.CRC {
			return mergeSourceError{fmt.Errorf("pack %s: object %s fails its CRC check", filepath.Base(src.base), e.Hash)}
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
//
// Errors: "pack <name> is truncated" below the 32 bytes of a header and a
// trailer; "pack <name> does not match its index"; open, stat and read
// errors as they are.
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
