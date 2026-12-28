package gitrepo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/helper/chroot"
	"github.com/go-git/go-billy/v5/helper/polyfill"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// repoHandle is a go-git repository bound to one path, shared by every
// store, maintainer and inspector of a runtime bound to that path.
//
// go-git decodes every pack index (.idx) into memory the first time it reads a
// packed object, which made every call pay O(total objects in the repository);
// packed objects are therefore read by packread instead (see
// reindexingStorage). Handles are still cached per path so long-lived processes
// (the Go SDK, `index watch`, `serve`) keep decoded objects, open pack files
// and the pack reader's sampled indexes across operations.
//
// go-git's filesystem storage is not safe for concurrent use, so each handle is
// guarded by a mutex: callers hold it for the whole local operation through
// acquireRepo/release. Network operations (fetch, push, clone) must not use the
// cache; they open their own handle so they never hold the lock during network
// I/O.
//
// Invariants: key and closeIdle never change once the handle is cached;
// repo is nil until the first acquireRepo opens it and again after
// invalidateRepo; storage is nil whenever repo is, and also when repo does
// not use filesystem storage.
// Concurrency: mu guards repo and storage, and everything read through
// them.
type repoHandle struct {
	mu      sync.Mutex
	key     string
	repo    *git.Repository
	storage *reindexingStorage
	// closeIdle is the switch of the runtime that owns the handle
	// (Runtime.SetClosePackFilesWhenIdle), read each time an operation
	// releases the handle.
	closeIdle *atomic.Bool
}

// acquireRepo returns the handle of rt for repoPath, locked for exclusive use
// by the caller. release must be called exactly once when the caller no
// longer touches the repository or any object read through it.
//
// Requires: repoPath is spelled as every other caller on the repository
// spells it (the path the driver resolved): the cache keys on the path as
// given (repoCacheKey).
// Guarantees: the handle sees the packs on disk as they are now: a handle
// opened earlier reloads its pack indexes when the set of pack files changed
// since its last operation (refreshPacks).
// Errors: "open git repo: empty path" for a blank path; "open git repo: ..."
// wrapping git.ErrRepositoryNotExists when repoPath holds no repository,
// and the cause otherwise (see openStableRepo). On error nothing is held.
// Concurrency: takes the cache lock of rt for a map lookup, then the
// handle's mutex until release: the operations of one runtime on one path
// run one at a time. With the uncached hook every call gets a handle of its
// own and holds no lock.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack, which refreshPacks lists on every call; the first call on a
// path also opens the repository.
func (rt *Runtime) acquireRepo(repoPath string) (*git.Repository, func(), error) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return nil, nil, err
	}

	if rt.hooks.uncached {
		repo, err := openStableRepo(key)
		if err != nil {
			// openStableRepo already says "open git repo".
			return nil, nil, err
		}
		// Same storage stack as cached handles, so tests that emulate
		// separate processes exercise the production read path. Nothing
		// reuses the handle: its files close with the operation.
		rt.installReindexingStorage(repo)
		return repo, func() { closePackDescriptors(repo) }, nil
	}

	rt.handles.Lock()
	handle, ok := rt.handles.byPath[key]
	if !ok {
		handle = &repoHandle{key: key, closeIdle: &rt.closeIdle}
		rt.handles.byPath[key] = handle
	}
	rt.handles.Unlock()

	handle.mu.Lock()
	release := func() {
		if handle.closeIdle.Load() && handle.repo != nil {
			closePackDescriptors(handle.repo)
		}
		handle.mu.Unlock()
	}

	if handle.repo == nil {
		// openStableRepo, not git.PlainOpen: a reindex racing a writer's
		// temp files in objects/pack must not leave the long-lived handle
		// with an empty pack index.
		repo, err := openStableRepo(key)
		if err != nil {
			release()
			return nil, nil, err
		}
		handle.storage = rt.installReindexingStorage(repo)
		handle.repo = repo
		return handle.repo, release, nil
	}

	// A repack, gc or fetch from another process (or another handle) may have
	// added or removed packfiles. Re-read the pack indexes when the set changed.
	if handle.storage != nil {
		handle.storage.refreshPacks()
	}
	return handle.repo, release, nil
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
// Time: O(1) | Space: O(1): two stat calls; the object cache it creates is
// bounded by go-git's default size.
func (rt *Runtime) installReindexingStorage(repo *git.Repository) *reindexingStorage {
	fsStorage, ok := repo.Storer.(*filesystem.Storage)
	if !ok {
		return nil
	}
	objects := cache.NewObjectLRUDefault()
	tuned := filesystem.NewStorageWithOptions(fsStorage.Filesystem(), objects,
		filesystem.Options{MaxOpenDescriptors: maxOpenPackDescriptors})
	wrapped := &reindexingStorage{Storage: tuned, stamp: storagePackStamp(tuned), objects: objects, hooks: &rt.hooks}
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

// isOSFilesystem reports whether fs reads the operating system's filesystem
// at fs.Root(): osfs (bound or chrooted), possibly wrapped by stableDirFS.
//
// Why it unwraps: go-billy and openStableRepo stack wrappers that keep the
// root; any other filesystem may map paths elsewhere, so the direct reader
// must not trust its root.
//
// Time: O(w) | Space: O(1), where w is the number of wrappers around fs.
func isOSFilesystem(fs billy.Basic) bool {
	for {
		switch v := fs.(type) {
		case stableDirFS:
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
// one document paid time and memory proportional to the age of the database
// (hundreds of milliseconds and of megabytes after a year of writes). The
// packread reader binary searches the indexes on disk instead. Loose objects
// are still read by go-git, and anything the direct reader does not handle
// (alternates, unsupported or unreadable packs) falls back to go-git, which
// stays the reference implementation.
//
// go-git loads pack indexes once; when another process repacks (moving loose
// objects into a new pack and deleting the loose copies) or compacts packs, an
// object lookup made through the stale indexes misses, or finds the pack it
// names deleted. Then, if the set of packfiles changed, the indexes are
// reloaded and the lookup is retried, for as long as the set keeps changing
// (at most maxPackRefreshes times, like the direct reader's rescans). All
// access to a cached handle happens under the handle mutex.
//
// Invariants: packs and objectsDir are set together, or neither is (go-git
// reads every object); stamp is storagePackStamp of the pack files when
// go-git last loaded its indexes.
// Concurrency: every method requires the handle's mutex (see repoHandle);
// only the counters may be read without it.
type reindexingStorage struct {
	*filesystem.Storage
	stamp string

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
// Requires: the handle's mutex.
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
	obj, err := s.Storage.EncodedObject(t, h)
	for refreshes := 0; refreshes < maxPackRefreshes && packsMayHaveChanged(err) && s.refreshPacks(); refreshes++ {
		if hook := s.hooks.goGitRetry; hook != nil {
			hook()
		}
		obj, err = s.Storage.EncodedObject(t, h)
	}
	return obj, err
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
// Requires: the handle's mutex, for the hook; the counter is atomic.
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
// Requires: s.packs is set, and the caller holds the handle's mutex.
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
// from the object cache: writers use it to decide whether an object must be
// written, so it must reflect what is on disk.
//
// Errors: plumbing.ErrObjectNotFound when no pack index and no loose file
// lists h; go-git's error when the lookup fell back to it.
// Requires: the handle's mutex.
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
	err := s.Storage.HasEncodedObject(h)
	for refreshes := 0; refreshes < maxPackRefreshes && packsMayHaveChanged(err) && s.refreshPacks(); refreshes++ {
		err = s.Storage.HasEncodedObject(h)
	}
	return err
}

// EncodedObjectSize implements storer.EncodedObjectSizer. The direct reader
// answers it by reading the whole object, which then sits in the object
// cache for the read that usually follows.
//
// Errors: those of EncodedObject.
// Requires: the handle's mutex.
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
	size, err := s.Storage.EncodedObjectSize(h)
	for refreshes := 0; refreshes < maxPackRefreshes && packsMayHaveChanged(err) && s.refreshPacks(); refreshes++ {
		size, err = s.Storage.EncodedObjectSize(h)
	}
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
// Guarantees: go-git and the direct reader both see the new set; the direct
// reader keeps the packs that did not change open. An error refreshing the
// direct reader is dropped: its next lookup lists the directory again.
// Requires: the handle's mutex.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack; a reload adds the direct reader's listing.
func (s *reindexingStorage) refreshPacks() bool {
	stamp := storagePackStamp(s.Storage)
	if stamp == s.stamp {
		return false
	}
	s.Reindex()
	if s.packs != nil {
		// Keeps unchanged packs open and catches an index rewritten in
		// place under the same name.
		_ = s.packs.Refresh()
	}
	s.stamp = stamp
	return true
}

// fsStorageOf returns the filesystem storage behind a repository handle,
// unwrapping the cache's reindexing wrapper.
//
// Guarantees: false for any other storage (an in-memory repository).
//
// Time: O(1) | Space: O(1).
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
// Guarantees: the next acquireRepo of the path opens the repository again;
// the files the old handle kept open are closed. A blank path has no cache
// key, hence no handle, and is ignored.
// Concurrency: takes the cache lock of rt for the lookup, then the handle's
// mutex, so it waits for the operation in progress on the path; never both
// at once.
//
// Time: O(f) | Space: O(1), where f is the number of files the handle keeps
// open.
func (rt *Runtime) invalidateRepo(repoPath string) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return
	}
	rt.handles.Lock()
	handle, ok := rt.handles.byPath[key]
	rt.handles.Unlock()
	if !ok {
		return
	}
	handle.mu.Lock()
	if handle.repo != nil {
		closePackDescriptors(handle.repo)
	}
	handle.repo = nil
	handle.storage = nil
	handle.mu.Unlock()
}

// repoCacheKey returns the key of repoPath in the handle cache: the path as
// given.
//
// Guarantees: the key is repoPath itself, neither trimmed, resolved nor
// cleaned, so two spellings of one directory are two keys, and two handles.
// The driver resolves the path once (filepath.Abs, which also cleans it, and
// keeps symbolic links), so the stores of one repository are given one
// spelling and share one key: the absolute, cleaned path, the key the cache
// computed itself before the drivers did. A link and its target stay two
// keys.
// Errors: "open git repo: empty path" for a blank path (white space only, as
// strings.TrimSpace defines it): no repository is opened there, whatever
// the working directory holds.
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

// storagePackStamp returns a cheap signature of the pack files on disk: name,
// size and modification time of every .pack and .idx. Names alone are not
// enough: go-git (fetch) writes pack-X.idx before renaming pack-X.pack into
// place, and two fetches of the same objects rewrite the same pack-X.idx in
// place. A reindex in between sees a missing pack or a half-written index and
// keeps it until the next Reindex, so any later change to either file must
// trigger one.
//
// Guarantees: "" when objects/pack cannot be read; a file that disappears
// while it is listed is left out, and the next call sees the change.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack: one directory read, one lstat per .pack and .idx, a sort.
func storagePackStamp(storage *filesystem.Storage) string {
	packDir := storage.Filesystem().Join("objects", "pack")
	root := storage.Filesystem().Root()
	entries, err := os.ReadDir(filepath.Join(root, packDir))
	if err != nil {
		return ""
	}
	stamps := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".pack") && !strings.HasSuffix(name, ".idx") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			// Removed while listing (repack): the next acquire sees the change.
			continue
		}
		stamps = append(stamps, fmt.Sprintf("%s:%d:%d", name, info.Size(), info.ModTime().UnixNano()))
	}
	sort.Strings(stamps)
	return strings.Join(stamps, "|")
}
