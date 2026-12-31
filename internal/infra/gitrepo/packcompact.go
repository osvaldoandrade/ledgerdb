package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// compactPacksIfDue merges small packs when there are enough of them
// (objstore.MergeDuePacks), with the flush primitives of rt, and deletes
// the packs the merge replaced. It never waits: if maintenance or another
// compaction is running, the next write tries again. Its error never
// reaches the writer (its data is safe in its own pack; see compact, which
// reports it); a failed merge leaves every pack in place.
//
// Guarantees: the merged pack is in place (and, synced, ordered) before the
// first deletion. A pack it cannot delete stays, whole, for a later
// compaction (see removePacks). The packs of a merge that failed because of
// what it read are noted in the compaction lock file, and while every one
// of them is still there, unchanged, nothing is merged and nothing fails
// again: no error. A panic of a compaction that was due ends here, as its
// error: it never reaches the write that is committed, nor ends the
// process from the goroutine of a background compaction.
// Errors: those of objstore.LockGitDirShared but domain.ErrRepoBusy, of
// objstore.TryCompactionLock and of objstore.MergeDuePacks, ctx.Err() among
// them when ctx ended during the merge; one without a sentinel, which
// quotes the value, for a panic. A busy repository lock (maintenance holds
// it) and a busy compaction lock are no error.
// Concurrency: holds the repository lock shared and the compaction lock
// exclusively, both without waiting, so it runs beside writers and readers
// but never beside maintenance or another compaction; on Windows it also
// takes the handle of repoPath to close its files before deleting.
// Why the repository lock is taken through gitDir: the write that asks for
// the compaction has the directory from its handle, and resolving the path
// again is a stat (objstore.LockGitDirShared).
//
// Time: O(e·log e + n) | Space: O(e), plus the merge, which costs what
// objstore.MergeDuePacks says, where e is the number of files in
// objects/pack, listed sorted to count the packs, and n the number of packs
// the merge replaced, deleted here; below the trigger it costs that one
// listing.
func (rt *Runtime) compactPacksIfDue(ctx context.Context, repoPath, gitDir string, sync bool) (err error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	if objstore.CountPackFiles(packDir) < objstore.CompactTriggerPacks {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("compaction panicked: %v", r)
		}
	}()
	lock, err := objstore.LockGitDirShared(ctx, gitDir, 0)
	if err != nil {
		if errors.Is(err, domain.ErrRepoBusy) {
			return nil
		}
		return err
	}
	defer func() { _ = lock.Unlock() }()
	compactLock, ok, err := objstore.TryCompactionLock(gitDir)
	if err != nil || !ok {
		return err
	}
	defer func() { _ = compactLock.Release() }()

	rollup, err := objstore.MergeDuePacks(ctx, gitDir, compactLock, sync, rt.durability)
	if err != nil || len(rollup) == 0 {
		return err
	}
	if runtime.GOOS == "windows" {
		// Windows cannot delete files this process still has open: close
		// them and delete while holding the handle, so no lookup of this
		// process reopens a pack in between. The next operation reloads the
		// pack list. Elsewhere open descriptors keep working and the next
		// refresh drops them. The handle is given back as the function
		// ends, a deletion that panics included.
		if repo, release, err := rt.acquireRepo(repoPath); err == nil {
			defer release()
			closePackDescriptors(repo)
		}
	}
	rt.removePacks(rollup)
	return nil
}

// compact runs one compaction of the repository at repoPath, when one is
// due, and hands its failure to the owner of the runtime
// (RuntimeOptions.CompactionFailed): a write never fails for it, so nobody
// else would learn of it.
//
// Guarantees: a compaction that ctx ended is not a failure and is not
// reported: it left every pack in place, and the next write tries again.
// Every other failure is reported: a merge that failed, a lock that could
// not be taken for another reason than being held, a panic.
// Concurrency: as compactPacksIfDue; the hook runs on this goroutine.
//
// Time: see compactPacksIfDue.
func (rt *Runtime) compact(ctx context.Context, repoPath, gitDir string, sync bool) {
	err := rt.compactPacksIfDue(ctx, repoPath, gitDir, sync)
	if report := rt.options.CompactionFailed; err != nil && ctx.Err() == nil && report != nil {
		report(repoPath, err)
	}
}

// removePacks deletes packs a merge replaced and returns how many went away.
// A pack whose .pack file another process keeps open (Windows) stays, with
// its index (see removePack), until a later compaction merges it again and
// deletes it: its objects are also in the merged pack, and an object stored
// in two packs is harmless.
//
// Time: O(n) | Space: O(1), where n is len(packs).
func (rt *Runtime) removePacks(packs []objstore.Pack) int {
	removed := 0
	for _, p := range packs {
		if rt.removePack(p.Base) == nil {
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
// waiting.
// Why a condition and not a sync.WaitGroup: a WaitGroup must not be waited
// on while writes keep adding to it from zero.
//
// Time: O(w) | Space: O(1), where w is the number of wake-ups: one for each
// compaction goroutine that ends while it waits.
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
// (objstore looks once per source pack and every compactCheckEntries
// entries) and leaves every pack in place; a round a write asks for while
// this waits runs under the new context, to its end, and is waited for too.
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

// removePack deletes a pack and its companion files: the .pack first, so
// go-git (which lists packs by .pack) stops seeing it before its index goes,
// while git and packread skip an index whose pack is missing.
//
// When the .pack cannot be deleted (Windows refuses to delete a file that
// another process has open), removePack returns that error and deletes
// nothing else: the pack stays complete, so compaction keeps listing it and
// a later one merges it again and deletes it then. Deleting its index anyway
// would leave a pack file that no reader opens and no compaction lists, on
// disk for good. Once the .pack is gone the pack counts as removed: an index
// another process keeps open stays behind, unused by any reader, until
// maintenance deletes it (see maint.RemoveOrphanPacks).
//
// Errors: the error deleting the .pack, as it is; a .pack already gone is
// not one, and errors on the companions are dropped.
// Concurrency: the caller makes sure no reader of this process holds the
// files open on Windows (compaction closes them under the handle).
//
// Time: O(1) | Space: O(1): six unlinks at most.
func (rt *Runtime) removePack(base string) error {
	for _, ext := range []string{".pack", ".idx", ".rev", ".bitmap", ".mtimes", ".promisor"} {
		path := base + ext
		if runtime.GOOS == "windows" {
			_ = os.Chmod(path, 0o644)
		}
		if err := rt.removePackFile(path); err != nil && ext == ".pack" && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// removePackFile deletes one file of a pack, after the removePackFile hook of
// rt, which tests set to make the deletion fail.
//
// Errors: the hook's error, or the error of os.Remove, as it is
// (os.ErrNotExist for a file already gone).
//
// Time: O(1) | Space: O(1): one unlink.
func (rt *Runtime) removePackFile(path string) error {
	if hook := rt.hooks.removePackFile; hook != nil {
		if err := hook(path); err != nil {
			return err
		}
	}
	return os.Remove(path)
}
