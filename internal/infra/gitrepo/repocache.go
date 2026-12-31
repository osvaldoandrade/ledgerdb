package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/helper/chroot"
	"github.com/go-git/go-billy/v5/helper/polyfill"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// gitDirOf returns the directory that holds refs/ and objects/ for repo.
//
// Errors: one without a sentinel when repo does not use filesystem storage.
// Requires: the caller holds the handle of repo.
func gitDirOf(repo *git.Repository) (string, error) {
	fsStorage, ok := fsStorageOf(repo)
	if !ok {
		return "", errors.New("ref update requires filesystem storage")
	}
	return fsStorage.Filesystem().Root(), nil
}

// repoHandle is a go-git repository bound to one path, shared by every
// store, maintainer and inspector of a runtime bound to that path.
//
// Packed objects are read by packread, not by go-git (reindexingStorage says
// why). Handles are cached per path all the same, so long-lived processes
// (the Go SDK, `index watch`, `serve`) keep decoded objects, open pack files
// and the pack reader's sampled indexes across operations.
//
// go-git's filesystem storage is not safe for concurrent use, so each handle
// is held by one operation at a time: callers hold it for the whole local
// operation, from take to release. Network operations (fetch, push, clone)
// must not use the cache; they open their own handle so they never hold the
// lock during network I/O.
//
// Invariants: closeIdle never changes once the handle is cached;
// repo is nil until the first take opens it and again after
// invalidateRepo; storage is nil whenever repo is, and also when repo does
// not use filesystem storage. A handle that left the cache
// (dropIdleHandles) is empty and held by nobody: no operation can reach it.
// Concurrency: mu guards repo and storage, and everything read through
// them.
type repoHandle struct {
	// mu is held by the operation that has the handle.
	mu handleLock
	// waiters counts the operations that wait for mu, so that a scan knows
	// when to yield and the cache never drops a handle somebody is about to
	// take.
	waiters atomic.Int32
	repo    *git.Repository
	storage *reindexingStorage
	// closeIdle is the switch of the runtime that owns the handle
	// (Runtime.SetClosePackFilesWhenIdle), read each time an operation
	// releases the handle.
	closeIdle *atomic.Bool
	// takes counts the takes of the handle; seen is the count dropIdleHandles
	// last saw, and seenAt when it first saw it: a handle whose count stood
	// still for handleIdleGrace is idle. All three belong to the cache lock
	// of the runtime.
	takes, seen uint64
	seenAt      time.Time
}

// handleLock is the lock of a handle: a mutex whose wait can end with a
// context, which sync.Mutex's cannot. It is a channel of one slot that
// holds a token while the lock is held: locking is a send, unlocking a
// receive, and the operations that wait are the senders the channel
// queues.
//
// Invariants: made with room for one token (newHandleLock); the zero value
// never locks.
// Concurrency: safe from any goroutine. Those that wait are served in the
// order they came, so a reader that keeps taking the handle in a loop does
// not keep another one out: it queues behind it at its next turn.
// Why not a sync.Mutex that is tried, with a channel for those who wait: it
// costs a free handle the same, a few nanoseconds less, but its waiters
// are woken to try again and lose to whoever arrives meanwhile, with
// nothing that bounds how often; measured from one goroutine and from ten
// at once, a read costs the same through either.
type handleLock chan struct{}

// newHandleLock returns a lock nobody holds.
func newHandleLock() handleLock { return make(handleLock, 1) }

// TryLock takes the lock when nobody holds it, and reports whether it did;
// it never waits.
func (l handleLock) TryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

// Lock takes the lock, after those that waited before the caller.
func (l handleLock) Lock() { l <- struct{}{} }

// LockContext is Lock for a caller whose wait ends with ctx.
//
// Errors: ctx.Err() itself when ctx ends first; the lock is not held then.
func (l handleLock) LockContext(ctx context.Context) error {
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Unlock gives the lock to the caller that waited longest, or leaves it
// free.
//
// Requires: the caller holds the lock.
func (l handleLock) Unlock() { <-l }

// maxCachedHandles is how many handles a runtime caches before it looks for
// idle ones to drop, and handleIdleGrace how long a handle must have gone
// untaken to be one (dropIdleHandles). Together they bound what a process
// that works on many repositories keeps, pack files and decoded objects, to
// the repositories it used in the last minute, or to 64 when those are
// fewer; a process that works on fewer never drops a handle.
//
// Why not the 64 used last, whatever their age: a process that goes round
// more repositories than that would open one again at every operation,
// where it found every handle cached.
const (
	maxCachedHandles = 64
	handleIdleGrace  = time.Minute
)

// handleAcrossGit reports whether an operation that runs git gc, repack,
// prune or fsck keeps the handle of the repository while git runs, and
// whether a scan keeps it from its first stream to its last: on Windows
// only. There a reader of this process would open a pack file git is about
// to replace, and Windows refuses to delete a file that is open; and the
// tests of that platform close the pack files at every release
// (SetClosePackFilesWhenIdle), which a scan that released between two
// streams would pay for each of them. Elsewhere a file that is deleted
// stays readable through its descriptor, and a reader whose pack is gone
// lists the directory again (reindexingStorage), exactly as it does when
// another process repacks.
const handleAcrossGit = runtime.GOOS == "windows"

// take returns the handle of rt for repoPath, held by the caller alone. The
// caller reads the repository through h.repo and calls h.release exactly
// once, when it no longer touches the repository or any object read through
// it.
//
// Requires: repoPath is spelled as every other caller on the repository
// spells it (the path the driver resolved): the cache keys on the path as
// given (repoCacheKey).
// Guarantees: the handle sees the packs on disk as they are now: a handle
// opened earlier reloads its pack indexes when the pack files changed since
// its last operation (refreshPacks), and again, whatever the directory
// says, when a lookup misses. A take that opens a repository drops the
// handles that went idle from a cache that passed maxCachedHandles
// (dropIdleHandles).
// Errors: repoCacheKey's for a blank path; ctx.Err() itself when ctx ends
// while another operation holds the handle; git.ErrRepositoryNotExists,
// wrapped, when repoPath holds no repository, and the error of os or go-git,
// wrapped, otherwise (see objstore.OpenStableRepo). On error nothing is held.
// Concurrency: takes the cache lock of rt for a map lookup, then holds the
// handle until release: the operations of one runtime on one path run one
// at a time. With the uncached hook every call gets a handle of its own and
// waits for nobody.
//
// Time: O(1) | Space: O(1) while objects/pack is quiet: one stat. O(p·log p)
// | O(p) when it changed lately, where p is the number of files in
// objects/pack, which refreshPacks then lists and os.ReadDir sorts. The
// first call on a path also opens the repository (objstore.OpenStableRepo),
// lists the same files once (installReindexingStorage) and, in a cache
// past its bound, looks at every cached handle (dropIdleHandles). This is
// the cost of taking the handle, which the operations that take it add to
// their own and refer to here; a handle another operation holds adds the
// wait for it.
func (rt *Runtime) take(ctx context.Context, repoPath string) (*repoHandle, error) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return nil, err
	}

	if rt.hooks.uncached {
		repo, err := objstore.OpenStableRepo(key)
		if err != nil {
			// objstore.OpenStableRepo already says "open git repo".
			return nil, err
		}
		// Same storage stack as cached handles, so tests that emulate
		// separate processes exercise the production read path. Nothing
		// reuses the handle: its files close with the operation.
		own := &repoHandle{mu: newHandleLock(), repo: repo, storage: rt.installReindexingStorage(repo), closeIdle: new(atomic.Bool)}
		own.closeIdle.Store(true)
		own.mu.Lock()
		return own, nil
	}

	h, err := rt.lockHandle(ctx, key, true)
	if err != nil {
		return nil, err
	}
	if h.repo == nil {
		// objstore.OpenStableRepo, not git.PlainOpen: a reindex racing a
		// writer's temp files in objects/pack must not leave the long-lived
		// handle with an empty pack index.
		repo, err := objstore.OpenStableRepo(key)
		if err != nil {
			h.release()
			return nil, err
		}
		h.storage, h.repo = rt.installReindexingStorage(repo), repo
		rt.dropIdleHandles()
		return h, nil
	}

	if h.storage != nil {
		h.storage.refreshPacks(false)
	}
	return h, nil
}

// acquireRepo is take for the callers that end their wait with no context:
// it returns the repository of the handle and its release as a function.
//
// Guarantees and errors: those of take, but for the wait, which nothing
// ends.
// Why it stays beside take: the write, the sync and the truncate take the
// handle through it, and so do the tests that open a repository as the
// runtime does; an operation that has a context takes the handle with it.
//
// Time: see take | Space: O(1): the release is one closure.
func (rt *Runtime) acquireRepo(repoPath string) (*git.Repository, func(), error) {
	h, err := rt.take(context.Background(), repoPath)
	if err != nil {
		return nil, nil, err
	}
	return h.repo, h.release, nil
}

// lockHandle returns the handle cached for key, held by the caller. With
// create a key without a handle gets one, empty; without it such a key
// yields nil and no error.
//
// Guarantees: a handle it returns is in the cache, and stays there until
// its release: the lookup and the claim on the handle (holding it, or
// counting among those who wait) are one step under the cache lock, so
// dropIdleHandles never drops a handle somebody is about to use.
// Errors: ctx.Err() itself when ctx ends before the handle is free; nothing
// is held then.
// Concurrency: takes the cache lock of rt, never while it waits. A handle
// that is free is taken without a wait and without a second lock; the
// operations that find it held get it in the order they came.
//
// Time: O(1) | Space: O(1) for a handle that is free, plus the wait for one
// that is not.
func (rt *Runtime) lockHandle(ctx context.Context, key string, create bool) (*repoHandle, error) {
	rt.handles.Lock()
	h := rt.handles.byPath[key]
	if h == nil {
		if !create {
			rt.handles.Unlock()
			return nil, nil
		}
		h = &repoHandle{mu: newHandleLock(), closeIdle: &rt.closeIdle}
		rt.handles.byPath[key] = h
	}
	h.takes++
	held := h.mu.TryLock()
	if !held {
		h.waiters.Add(1)
	}
	rt.handles.Unlock()
	if held {
		return h, nil
	}
	err := h.mu.LockContext(ctx)
	h.waiters.Add(-1)
	if err != nil {
		return nil, err
	}
	return h, nil
}

// release ends the caller's hold of the handle: the pack files are closed
// first when the runtime closes them between operations, and the operation
// that waited longest, if any, has the handle next.
//
// Requires: the caller holds h, and touches nothing read through it
// afterwards.
//
// Time: O(1) | Space: O(1); O(f) when the pack files are closed, where f is
// the number of files the handle keeps open.
func (h *repoHandle) release() {
	if h.closeIdle.Load() && h.repo != nil {
		closePackDescriptors(h.repo)
	}
	h.mu.Unlock()
}

// yield lets the operations that wait for the handle have it, when there
// are any, and takes it back after them: a scan calls it between two units
// of its work, so that a read or a write of the same process waits for one
// unit, not for the scan.
//
// Requires: the caller holds h, and reads on only through what it took from
// the handle before (its repository, the trees it decoded): the handle may
// come back emptied, or opened again (invalidateRepo; never
// dropIdleHandles: a scan that yields counts among the waiters).
// Guarantees: the handle is held again when yield returns. Nothing happens
// while nobody waits, and nothing on Windows (handleAcrossGit).
// Concurrency: the wait for the handle to come back ends with no context:
// it lasts the operations that waited before the caller, and a scan looks
// at its own context between two units anyway.
//
// Time: O(1) | Space: O(1) while nobody waits: one atomic load. Otherwise
// the time of the operations that get the handle before the caller has it
// back.
func (h *repoHandle) yield() {
	if handleAcrossGit || h.waiters.Load() == 0 {
		return
	}
	h.waiters.Add(1)
	h.release()
	h.mu.Lock()
	h.waiters.Add(-1)
}

// dropIdleHandles closes, and drops from the cache of rt, the handles that
// went idle, once the cache holds more than maxCachedHandles: those nobody
// took since an earlier call looked at them, at least handleIdleGrace ago.
// The next take of such a path opens the repository again.
//
// Guarantees: a handle somebody holds or waits for is never dropped, nor
// one taken within handleIdleGrace; a handle dropped keeps no file open.
// A cache within its bound is not looked at.
// Concurrency: takes the cache lock to choose and to drop, and each handle
// it drops; the files are closed outside the cache lock.
// Why the calls keep the time, and not the takes: a take would read the
// clock for every operation; here it is read when a repository is opened
// in a cache past its bound, and a handle is idle when two such readings,
// handleIdleGrace apart, find its count of takes where it was.
//
// Time: O(c + f) | Space: O(d), where c is the number of cached handles,
// all looked at when the cache is past its bound (one comparison
// otherwise), d the number dropped and f the number of files they kept
// open.
func (rt *Runtime) dropIdleHandles() {
	rt.handles.Lock()
	if len(rt.handles.byPath) <= maxCachedHandles {
		rt.handles.Unlock()
		return
	}
	now := time.Now()
	var idle []*repoHandle
	for key, h := range rt.handles.byPath {
		if h.takes != h.seen {
			h.seen, h.seenAt = h.takes, now
		}
		if now.Sub(h.seenAt) < handleIdleGrace || h.waiters.Load() != 0 || !h.mu.TryLock() {
			continue
		}
		delete(rt.handles.byPath, key)
		idle = append(idle, h)
	}
	rt.handles.Unlock()
	for _, h := range idle {
		if h.repo != nil {
			closePackDescriptors(h.repo)
		}
		h.repo, h.storage = nil, nil
		h.mu.Unlock()
	}
}

// closeForGit closes the pack files the handle of repoPath keeps open, for
// a git that is about to replace them (gc, repack, prune), and returns what
// the caller runs once that git is gone.
//
// Guarantees: on Windows the handle is held until the function returned is
// called, so that no reader of this process opens a pack git must delete
// (handleAcrossGit); elsewhere the handle is free again when closeForGit
// returns, the function does nothing, and the operations of the process on
// the repository run beside git as those of another process do.
// Errors: those of take; nothing is held then.
//
// Time: O(p + f) | Space: O(1), where p is the cost of taking the handle
// (see take) and f the number of files it kept open.
func (rt *Runtime) closeForGit(ctx context.Context, repoPath string) (func(), error) {
	h, err := rt.take(ctx, repoPath)
	if err != nil {
		return nil, err
	}
	closePackDescriptors(h.repo)
	if handleAcrossGit {
		return h.release, nil
	}
	h.release()
	return func() {}, nil
}

// installReindexingStorage replaces the storage of a freshly opened
// repository with the handle storage stack: same git directory, a bounded set
// of open packfile descriptors (by default go-git reopens the packfile for
// every object read, which dominated read-heavy operations such as state index
// syncs), direct pack reads (see reindexingStorage) and the reindex-and-retry
// wrapper. It returns nil when the repository does not use filesystem storage.
// The storage reports to the hooks of rt, and reads every object through
// go-git when rt's goGitOnly switch is on.
//
// Requires: repo was just opened and nothing else uses it yet.
// Guarantees: the direct reader is on only for an objects directory of the
// operating system's filesystem, and it knows whether alternates exist, so
// that a miss in the local packs is final only without them.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack, which stampPacks lists; two stat calls besides. The object
// cache it creates is bounded by go-git's default size.
func (rt *Runtime) installReindexingStorage(repo *git.Repository) *reindexingStorage {
	fsStorage, ok := repo.Storer.(*filesystem.Storage)
	if !ok {
		return nil
	}
	objects := cache.NewObjectLRUDefault()
	tuned := filesystem.NewStorageWithOptions(fsStorage.Filesystem(), objects,
		filesystem.Options{MaxOpenDescriptors: maxOpenPackDescriptors})
	packDir := filepath.Join(tuned.Filesystem().Root(), "objects", "pack")
	wrapped := &reindexingStorage{Storage: tuned, packDir: packDir, stamp: stampPacks(packDir, packStamp{}, time.Now()), objects: objects, hooks: &rt.hooks}
	if dir, ok := osObjectsDir(tuned.Filesystem()); ok && !rt.hooks.goGitOnly {
		wrapped.objectsDir = dir
		wrapped.packs = packread.NewReader(dir)
		_, err := os.Stat(filepath.Join(dir, "info", "alternates"))
		wrapped.alternates = err == nil
	}
	repo.Storer = wrapped
	return wrapped
}

// osObjectsDir returns the objects directory of a storage backed by the
// operating system's filesystem (not an in-memory one).
//
// Guarantees: false when fs is not the operating system's or objects/ is not
// a directory there; the direct pack reader needs both.
//
// Time: O(w) | Space: O(1), where w is the number of wrappers around fs; one
// stat call.
func osObjectsDir(fs billy.Filesystem) (string, bool) {
	if !isOSFilesystem(fs) {
		return "", false
	}
	dir := filepath.Join(fs.Root(), "objects")
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return "", false
	}
	return dir, true
}

// isOSFilesystem reports whether fs reads the operating system's filesystem at
// fs.Root(): osfs (bound or chrooted), possibly wrapped by
// objstore.StableDirFS.
//
// Why it unwraps: go-billy and objstore.OpenStableRepo stack wrappers that
// keep the root; any other filesystem may map paths elsewhere, so the direct
// reader must not trust its root.
//
// Time: O(w) | Space: O(1), where w is the number of wrappers around fs.
func isOSFilesystem(fs billy.Basic) bool {
	for {
		switch v := fs.(type) {
		case objstore.StableDirFS:
			fs = v.Filesystem
		case *chroot.ChrootHelper:
			fs = v.Underlying()
		case *polyfill.Polyfill:
			fs = v.Underlying()
		case *osfs.ChrootOS, *osfs.BoundOS: //nolint:staticcheck // osfs.New still returns ChrootOS by default
			return true
		default:
			return false
		}
	}
}

// maxOpenPackDescriptors bounds the packfiles go-git keeps open in a cached
// handle: past it, go-git closes the one it opened first, and reopens a
// closed one when a read needs it. It bounds go-git's own pack reads
// (fallbacks, and the storer methods reindexingStorage does not override);
// the direct reader has a bound of its own.
const maxOpenPackDescriptors = 16

// SetClosePackFilesWhenIdle makes the handles of rt close their pack files
// whenever an operation releases them, or keep them open again. Off in a new
// runtime: an open pack index answers the next lookup without reopening the
// file and keeps its sampled names. A process that holds pack files open
// stops other processes from deleting them on Windows; this process deletes
// its own (compaction, maintenance) after closing them. Tests on Windows turn
// it on: Windows cannot remove a temporary repository whose files a cached
// handle keeps open.
//
// Concurrency: an atomic store; operations releasing a handle afterwards see
// the new value.
func (rt *Runtime) SetClosePackFilesWhenIdle(enabled bool) { rt.closeIdle.Store(enabled) }

// closePackDescriptors closes the packfiles a cached handle keeps open. The
// storage reopens them on demand. Maintenance calls it while holding the
// handle so Windows can delete packs that repack/gc replace.
//
// Requires: the caller holds the handle of repo (or repo is its own).
// Guarantees: errors closing a file are dropped: the descriptor is gone
// either way, and the next lookup reopens what it needs.
//
// Time: O(f) | Space: O(1), where f is the number of files the storage and
// the direct reader keep open.
func closePackDescriptors(repo *git.Repository) {
	if wrapped, ok := repo.Storer.(*reindexingStorage); ok && wrapped.packs != nil {
		_ = wrapped.packs.Close()
	}
	if storage, ok := fsStorageOf(repo); ok {
		_ = storage.Close()
	}
}

// reindexingStorage wraps the filesystem storage of a handle.
//
// Reads of packed objects bypass go-git: go-git decodes every pack index of
// the repository, and builds an offset-to-hash map of every packed object, the
// first time it reads or looks for one packed object, so a process that reads
// one document would pay time and memory proportional to the age of the
// database (hundreds of milliseconds and of megabytes after a year of
// writes). The packread reader binary searches the indexes on disk instead.
// Loose objects are still read by go-git, and anything the direct reader does
// not handle (alternates, unsupported or unreadable packs) falls back to
// go-git, which stays the reference implementation.
//
// go-git loads pack indexes once; when another process repacks (moving loose
// objects into a new pack and deleting the loose copies) or compacts packs, an
// object lookup made through the stale indexes misses, or finds the pack it
// names deleted. Then, if the set of packfiles changed, the indexes are
// reloaded and the lookup is retried, for as long as the set keeps changing
// (at most maxPackRefreshes times, like the direct reader's rescans). All
// access to a cached handle happens while the handle is held.
//
// Invariants: packs and objectsDir are set together, or neither is (go-git
// reads every object); packDir is objects/pack of the storage, and stamp
// what was seen of its pack files when go-git last loaded its indexes, or
// since without a change (stampPacks).
// Concurrency: every method requires the handle (see repoHandle); only the
// counters may be read without it.
type reindexingStorage struct {
	*filesystem.Storage
	packDir string
	stamp   packStamp

	objects    cache.Object     // shared with go-git's loose object reads
	objectsDir string           // "" when packs are read by go-git only
	packs      *packread.Reader // nil when packs are read by go-git only
	alternates bool             // objects/info/alternates exists
	hooks      *testHooks       // the hooks of the runtime that opened it

	// Counters for tests and diagnostics: objects served by packread, and
	// lookups handed to go-git because packread could not answer.
	packReads atomic.Int64
	fallbacks atomic.Int64
}

// EncodedObject implements storer.EncodedObjectStorer.
//
// Errors: plumbing.ErrObjectNotFound when no pack and no loose file holds h,
// or when it holds h with a type other than t (t = plumbing.AnyObject takes
// any); go-git's error when the lookup fell back to it.
// Requires: the caller holds the handle.
//
// Time: O(p·log n + d) | Space: O(d), where p is the number of packs, n the
// number of objects of the largest and d the size of the object and of its
// delta bases (see packread.Reader.Object); a fallback adds go-git's lookup
// and at most maxPackRefreshes reloads of its indexes.
func (s *reindexingStorage) EncodedObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	if s.packs != nil {
		obj, err := s.directObject(h)
		switch {
		case err == nil:
			if t != plumbing.AnyObject && obj.Type() != t {
				return nil, plumbing.ErrObjectNotFound
			}
			return obj, nil
		case errors.Is(err, plumbing.ErrObjectNotFound) && !s.alternates:
			return nil, err
		}
		// Alternates, or data the direct reader does not handle: go-git
		// decides.
		s.fellBack(h, err)
	}
	var obj plumbing.EncodedObject
	err := s.retryStale(func() (err error) {
		obj, err = s.Storage.EncodedObject(t, h)
		return err
	})
	return obj, err
}

// retryStale runs lookup, a lookup of go-git, and runs it again for as long
// as it fails the way a stale pack list explains (packsMayHaveChanged) and
// the pack files did change since the list was loaded, at most
// maxPackRefreshes times: the one retry of the three lookups go-git answers.
//
// Guarantees: the result of the last run; before each run after the first
// the indexes were reloaded, and the goGitRetry hook called.
// Requires: the caller holds the handle.
//
// Time: O((f+1)·(l + p·log p)) | Space: O(p), where l is the cost of the
// lookup, f ≤ maxPackRefreshes the number of reloads and p the number of
// files in objects/pack, listed (refreshPacks) after each lookup that
// failed the way a stale list explains.
func (s *reindexingStorage) retryStale(lookup func() error) error {
	err := lookup()
	for refreshes := 0; refreshes < maxPackRefreshes && packsMayHaveChanged(err) && s.refreshPacks(true); refreshes++ {
		if hook := s.hooks.goGitRetry; hook != nil {
			hook()
		}
		err = lookup()
	}
	return err
}

// maxPackRefreshes bounds how often one go-git lookup reloads the pack
// indexes. A reload follows a failed lookup only when the set of packfiles
// changed since the last load, so the bound is reached only while packs keep
// being replaced: a lookup that raced two compactions found the pack named by
// the indexes it had just reloaded deleted as well.
const maxPackRefreshes = 8

// fellBack counts a lookup the direct reader handed to go-git and reports it
// to the fallback hook.
//
// Requires: the handle, for the hook; the counter is atomic.
func (s *reindexingStorage) fellBack(h plumbing.Hash, err error) {
	s.fallbacks.Add(1)
	if hook := s.hooks.fallback; hook != nil {
		hook(h, err)
	}
}

// packsMayHaveChanged reports whether a go-git lookup failed in a way a
// stale pack list explains: the object is in a pack added since the list was
// loaded, or the pack the list points to was deleted by a repack, a gc or a
// compaction (go-git reopens packs by name when it closed them).
//
// Time: O(d) | Space: O(1), where d is the depth of err's wrapping chain.
func packsMayHaveChanged(err error) bool {
	return errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, dotgit.ErrPackfileNotFound)
}

// directObject reads h from the object cache, the packs (through packread)
// or a loose file (through go-git). Packs come first, as in git: a write
// stores its objects in a pack even when a loose copy exists, so a loose copy
// an older non-syncing writer left torn by a power loss is shadowed by the
// intact packed one.
//
// Requires: s.packs is set, and the caller holds the handle.
// Guarantees: an object read from a pack enters the object cache, so the
// next read of it costs a map lookup.
// Errors: plumbing.ErrObjectNotFound when neither a pack nor a loose file
// holds h; packread's other errors as they are (unsupported or corrupt data),
// which make the caller fall back to go-git; go-git's errors for a loose
// object.
//
// Time: O(p·log n + d) | Space: O(d), as for EncodedObject; a cached object
// costs O(1), a miss in the packs one lstat.
func (s *reindexingStorage) directObject(h plumbing.Hash) (plumbing.EncodedObject, error) {
	if obj, ok := s.objects.Get(h); ok {
		return obj, nil
	}
	obj, err := s.packs.Object(h)
	switch {
	case err == nil:
		s.packReads.Add(1)
		s.objects.Put(obj)
		return obj, nil
	case errors.Is(err, packread.ErrNotFound):
		if s.isLoose(h) {
			return s.Storage.EncodedObject(plumbing.AnyObject, h)
		}
		return nil, plumbing.ErrObjectNotFound
	default:
		return nil, err
	}
}

// HasEncodedObject implements storer.EncodedObjectStorer. It never answers
// from the object cache: it says what is on disk. Only tests ask it: a write
// knows what it staged (objstore.Batch), and
// TestCharacterizationStorageFindsPackedAndLooseObjects pins the answers.
//
// Errors: plumbing.ErrObjectNotFound when no pack index and no loose file
// lists h; go-git's error when the lookup fell back to it.
// Requires: the caller holds the handle.
//
// Time: O(p·log n) | Space: O(1), where p is the number of packs and n the
// number of objects of the largest; a fallback adds go-git's lookup and at
// most maxPackRefreshes reloads of its indexes.
func (s *reindexingStorage) HasEncodedObject(h plumbing.Hash) error {
	if s.packs != nil {
		found, err := s.packs.Has(h)
		switch {
		case err == nil && found:
			return nil
		case err == nil && s.isLoose(h):
			return nil
		case err == nil && !s.alternates:
			return plumbing.ErrObjectNotFound
		}
		s.fellBack(h, err)
	}
	return s.retryStale(func() error { return s.Storage.HasEncodedObject(h) })
}

// EncodedObjectSize implements storer.EncodedObjectStorer. The direct reader
// answers it by reading the whole object, which then sits in the object
// cache for the read that usually follows.
//
// Errors: those of EncodedObject.
// Requires: the caller holds the handle.
//
// Time: O(p·log n + d) | Space: O(d), as for EncodedObject.
func (s *reindexingStorage) EncodedObjectSize(h plumbing.Hash) (int64, error) {
	if s.packs != nil {
		obj, err := s.directObject(h)
		switch {
		case err == nil:
			return obj.Size(), nil
		case errors.Is(err, plumbing.ErrObjectNotFound) && !s.alternates:
			return 0, err
		}
		s.fellBack(h, err)
	}
	var size int64
	err := s.retryStale(func() (err error) {
		size, err = s.Storage.EncodedObjectSize(h)
		return err
	})
	return size, err
}

// isLoose reports whether objects/<xx>/<rest> exists for h. Any error, a
// missing file included, counts as absent: go-git, which reads the file,
// reports what is wrong with it.
//
// Requires: s.objectsDir is set.
//
// Time: O(1) | Space: O(1): one lstat call.
func (s *reindexingStorage) isLoose(h plumbing.Hash) bool {
	hex := h.String()
	_, err := os.Lstat(filepath.Join(s.objectsDir, hex[:2], hex[2:]))
	return err == nil
}

// refreshPacks reloads the pack indexes when the packfiles on disk changed and
// reports whether it did.
//
// Without certain, the check an operation makes when it takes the handle, a
// directory that proves it did not change is not listed (packStamp.quiet):
// such a check costs one stat. With certain, the check a lookup makes after
// it missed, the files are always listed, which also catches a file rewritten
// in place under its name, something the directory does not show.
//
// Guarantees: go-git and the direct reader both see the new set; the direct
// reader keeps the packs that did not change open. An error refreshing the
// direct reader is dropped: its next lookup lists the directory again.
// Requires: the caller holds the handle.
//
// Time: O(1) for a quiet directory, else O(p·log p) | Space: O(p), where p
// is the number of files in objects/pack, which os.ReadDir sorts; a reload
// adds the direct reader's listing (packread.Reader.Refresh).
func (s *reindexingStorage) refreshPacks(certain bool) bool {
	if !certain && s.stamp.quiet(s.packDir) {
		return false
	}
	now := time.Now()
	stamp := stampPacks(s.packDir, s.stamp, now)
	changed := stamp.digest != s.stamp.digest
	s.stamp = stamp
	if !changed {
		return false
	}
	s.Reindex()
	if s.packs != nil {
		_ = s.packs.Refresh()
	}
	return true
}

// fsStorageOf returns the filesystem storage behind a repository handle,
// unwrapping the cache's reindexing wrapper.
//
// Guarantees: false for any other storage (an in-memory repository).
func fsStorageOf(repo *git.Repository) (*filesystem.Storage, bool) {
	switch storage := repo.Storer.(type) {
	case *reindexingStorage:
		return storage.Storage, true
	case *filesystem.Storage:
		return storage, true
	default:
		return nil, false
	}
}

// invalidateRepo drops the handle rt caches for repoPath. Use it after
// replacing or deleting a repository directory (restore, re-clone).
//
// Requires: repoPath is spelled as the stores of the repository spell it:
// another spelling of the same directory names no handle (repoCacheKey).
// Guarantees: the next take of the path opens the repository again;
// the files the old handle kept open are closed. A blank path has no cache
// key, hence no handle, and is ignored.
// Concurrency: takes the cache lock of rt for the lookup, then the handle,
// so it waits for the operation in progress on the path, with no context to
// end the wait: its callers run after the directory changed, and must not
// leave the old handle behind.
//
// Time: O(f) | Space: O(1), where f is the number of files the handle keeps
// open.
func (rt *Runtime) invalidateRepo(repoPath string) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return
	}
	h, _ := rt.lockHandle(context.Background(), key, false)
	if h == nil {
		return
	}
	if h.repo != nil {
		closePackDescriptors(h.repo)
	}
	h.repo, h.storage = nil, nil
	h.release()
}

// repoCacheKey returns the key of repoPath in the handle cache: the path as
// given.
//
// Guarantees: the key is repoPath itself, neither trimmed, resolved nor
// cleaned, so two spellings of one directory are two keys, and two handles.
// The driver resolves the path once (filepath.Abs, which also cleans it, and
// keeps symbolic links), so the stores of one repository are given one
// spelling and share one key: the absolute, cleaned path. A link and its
// target stay two keys.
// Errors: one without a sentinel for a blank path (white space only, as
// strings.TrimSpace defines it), its text pinned by
// TestCharacterizationMissingRepositoryErrors: no repository is opened
// there, whatever the working directory holds.
// Why no resolution here: the adapter would otherwise ask for the working
// directory on every operation; the driver does it once per command, request
// or client.
//
// Time: O(l) | Space: O(1), where l is len(repoPath): the blank check.
func repoCacheKey(repoPath string) (string, error) {
	if strings.TrimSpace(repoPath) == "" {
		return "", errors.New("open git repo: empty path")
	}
	return repoPath, nil
}

// packDirSettle is how long after its last change a listing of objects/pack
// must run before the time of the directory alone proves that nothing was
// added or removed since: filesystems with coarse timestamps can change a
// directory twice within one tick. It is the pack reader's margin for the
// same question.
const packDirSettle = 2 * time.Second

// packStamp is what a handle remembers of the pack files of its repository,
// to tell whether they changed: a digest of the name, size and modification
// time of every .pack and .idx, and the times that let the next check skip
// the listing.
//
// Names alone are not enough: go-git (fetch) writes pack-X.idx before
// renaming pack-X.pack into place, and two fetches of the same objects
// rewrite the same pack-X.idx in place. A reindex in between sees a missing
// pack or a half-written index and keeps it until the next Reindex, so any
// later change to either file must trigger one.
//
// Invariants: digest is of the files as stampPacks listed them at listed;
// newest is the latest modification time among them, the zero time without
// files; dirTime is the modification time of the directory read just before
// that listing, the zero time when it was not read. The zero value is the
// stamp before any listing, which is not settled.
type packStamp struct {
	digest  uint64
	listed  time.Time
	newest  time.Time
	dirTime time.Time
}

// settled reports whether, at now, the listing holds pack files and every
// one of them is older than packDirSettle: the directory was not written to
// lately, as far as the listing saw, so its own time is worth reading. A
// directory without a pack file is listed each time, which costs what
// asking for its time would.
func (p packStamp) settled(now time.Time) bool {
	return !p.newest.IsZero() && now.Sub(p.newest) > packDirSettle
}

// quiet reports whether the stamp still describes packDir at now, without
// listing it: the directory has the modification time it had when it was
// listed, and that listing ran more than packDirSettle after it, so that a
// change since would show as another time.
//
// Guarantees: true means that no file was added, removed or renamed; a file
// rewritten in place does not show (see refreshPacks). The directory is not
// even asked while the stamp does not hold its time, which is while a file
// of the listing before was younger than packDirSettle: a directory that
// was written to that lately cannot prove anything yet, and a burst of
// writes pays no stat for the question.
//
// Time: O(1) | Space: O(1): one stat at most.
func (p packStamp) quiet(packDir string) bool {
	if p.dirTime.IsZero() || p.listed.Sub(p.dirTime) <= packDirSettle {
		return false
	}
	info, err := os.Stat(packDir)
	return err == nil && info.ModTime().Equal(p.dirTime)
}

// stampPacks lists packDir at now and returns the stamp of its pack files,
// previous being the stamp before it. The digest is FNV-1a (64 bits) over
// the name, the size and the modification time of every .pack and .idx, in
// the order of the listing, which os.ReadDir sorts by name.
//
// Guarantees: a directory that cannot be read has the digest of an empty
// one; a file that disappears while it is listed is left out, and the next
// stamp sees the change. The time of the directory is read, before the
// listing, only when previous was settled; a change between the two
// readings then shows at the next check as a newer time.
// Why a digest and not the listing itself: the stamp is compared on every
// operation of a handle, and a digest is one integer where the listing would
// be a string built with one formatted piece per file, sorted and joined.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in packDir:
// one directory read, which os.ReadDir sorts, and one lstat per .pack and
// .idx; one stat more for a directory nothing was written to lately.
func stampPacks(packDir string, previous packStamp, now time.Time) packStamp {
	const offset, prime = 14695981039346656037, 1099511628211
	stamp := packStamp{digest: offset, listed: now}
	if previous.settled(now) {
		if dir, err := os.Stat(packDir); err == nil {
			stamp.dirTime = dir.ModTime()
		}
	}
	entries, err := os.ReadDir(packDir)
	if err != nil {
		return stamp
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".pack") && !strings.HasSuffix(name, ".idx") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		for i := 0; i < len(name); i++ {
			stamp.digest = (stamp.digest ^ uint64(name[i])) * prime
		}
		for _, v := range [2]uint64{uint64(info.Size()), uint64(info.ModTime().UnixNano())} {
			for i := 0; i < 8; i++ {
				stamp.digest = (stamp.digest ^ (v & 0xff)) * prime
				v >>= 8
			}
		}
		if info.ModTime().After(stamp.newest) {
			stamp.newest = info.ModTime()
		}
	}
	return stamp
}
