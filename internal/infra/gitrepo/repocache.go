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

// repoHandle is a process-wide go-git repository bound to one path.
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
type repoHandle struct {
	mu      sync.Mutex
	key     string
	repo    *git.Repository
	storage *reindexingStorage
}

var repoCache = struct {
	sync.Mutex
	handles map[string]*repoHandle
}{handles: make(map[string]*repoHandle)}

// repoCacheDisabled makes acquireRepo open an independent, unlocked handle per
// call. Tests use it to simulate writers in separate processes, which is the
// only way concurrent writers still race on refs/heads/main.
var repoCacheDisabled bool

// acquireRepo returns the cached repository for repoPath, locked for exclusive
// use by the caller. release must be called exactly once when the caller no
// longer touches the repository or any object read through it.
func acquireRepo(repoPath string) (*git.Repository, func(), error) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return nil, nil, err
	}

	if repoCacheDisabled {
		repo, err := openStableRepo(key)
		if err != nil {
			return nil, nil, fmt.Errorf("open git repo: %w", err)
		}
		// Same storage stack as cached handles, so tests that emulate
		// separate processes exercise the production read path. Nothing
		// reuses the handle: its files close with the operation.
		installReindexingStorage(repo)
		return repo, func() { closePackDescriptors(repo) }, nil
	}

	repoCache.Lock()
	handle, ok := repoCache.handles[key]
	if !ok {
		handle = &repoHandle{key: key}
		repoCache.handles[key] = handle
	}
	repoCache.Unlock()

	handle.mu.Lock()
	release := func() {
		if closePackFilesWhenIdle.Load() && handle.repo != nil {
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
			return nil, nil, fmt.Errorf("open git repo: %w", err)
		}
		handle.storage = installReindexingStorage(repo)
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
func installReindexingStorage(repo *git.Repository) *reindexingStorage {
	fsStorage, ok := repo.Storer.(*filesystem.Storage)
	if !ok {
		return nil
	}
	objects := cache.NewObjectLRUDefault()
	tuned := filesystem.NewStorageWithOptions(fsStorage.Filesystem(), objects,
		filesystem.Options{MaxOpenDescriptors: maxOpenPackDescriptors})
	wrapped := &reindexingStorage{Storage: tuned, stamp: storagePackStamp(tuned), objects: objects}
	if dir, ok := osObjectsDir(tuned.Filesystem()); ok && !directPacksDisabled {
		wrapped.objectsDir = dir
		wrapped.packs = packread.NewReader(dir)
		_, err := os.Stat(filepath.Join(dir, "info", "alternates"))
		wrapped.alternates = err == nil
	}
	repo.Storer = wrapped
	return wrapped
}

// directPacksDisabled turns the direct pack reader off (go-git reads every
// object), for tests that compare both paths.
var directPacksDisabled bool

// osObjectsDir returns the objects directory of a storage backed by the
// operating system's filesystem (not an in-memory one).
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

// maxOpenPackDescriptors bounds the packfiles a cached handle keeps open.
const maxOpenPackDescriptors = 16

// closePackFilesWhenIdle makes a cached handle close its pack files whenever
// an operation releases it. Off by default: an open pack index answers the
// next lookup without reopening the file and keeps its sampled names. A
// process that holds pack files open stops other processes from deleting them
// on Windows; this process deletes its own (compaction, maintenance) after
// closing them.
var closePackFilesWhenIdle atomic.Bool

// SetClosePackFilesWhenIdle turns closePackFilesWhenIdle on or off. Test
// binaries on Windows turn it on: Windows cannot remove a temporary
// repository whose files a cached handle keeps open.
func SetClosePackFilesWhenIdle(enabled bool) { closePackFilesWhenIdle.Store(enabled) }

// closePackDescriptors closes the packfiles a cached handle keeps open. The
// storage reopens them on demand. Maintenance calls it while holding the
// handle so Windows can delete packs that repack/gc replace.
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
type reindexingStorage struct {
	*filesystem.Storage
	stamp string

	objects    cache.Object     // shared with go-git's loose object reads
	objectsDir string           // "" when packs are read by go-git only
	packs      *packread.Reader // nil when packs are read by go-git only
	alternates bool             // objects/info/alternates exists

	// Counters for tests and diagnostics: objects served by packread, and
	// lookups handed to go-git because packread could not answer.
	packReads atomic.Int64
	fallbacks atomic.Int64
}

// EncodedObject implements storer.EncodedObjectStorer.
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
		if testHookGoGitRetry != nil {
			testHookGoGitRetry()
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

// Test hooks: testHookGoGitRetry runs before each go-git lookup retried after
// a reload of the pack indexes; testHookFallback sees each lookup the direct
// reader handed to go-git, with the direct reader's error.
var (
	testHookGoGitRetry func()
	testHookFallback   func(h plumbing.Hash, err error)
)

// fellBack counts a lookup the direct reader handed to go-git.
func (s *reindexingStorage) fellBack(h plumbing.Hash, err error) {
	s.fallbacks.Add(1)
	if testHookFallback != nil {
		testHookFallback(h, err)
	}
}

// packsMayHaveChanged reports whether a go-git lookup failed in a way a
// stale pack list explains: the object is in a pack added since the list was
// loaded, or the pack the list points to was deleted by a repack, a gc or a
// compaction (go-git reopens packs by name when it closed them).
func packsMayHaveChanged(err error) bool {
	return errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, dotgit.ErrPackfileNotFound)
}

// directObject reads h from the object cache, the packs (through packread)
// or a loose file (through go-git). Packs come first, as in git: a write
// stores its objects in a pack even when a loose copy exists, so a loose copy
// an older non-syncing writer left torn by a power loss is shadowed by the
// intact packed one.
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

// EncodedObjectSize implements storer.EncodedObjectSizer.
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

func (s *reindexingStorage) isLoose(h plumbing.Hash) bool {
	hex := h.String()
	_, err := os.Lstat(filepath.Join(s.objectsDir, hex[:2], hex[2:]))
	return err == nil
}

// refreshPacks reloads the pack indexes when the packfiles on disk changed and
// reports whether it did.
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

// invalidateRepo drops the cached handle for repoPath. Use it after replacing
// or deleting a repository directory (restore, re-clone).
func invalidateRepo(repoPath string) {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		return
	}
	repoCache.Lock()
	handle, ok := repoCache.handles[key]
	repoCache.Unlock()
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

func repoCacheKey(repoPath string) (string, error) {
	repoPath = strings.TrimSpace(repoPath)
	if repoPath == "" {
		return "", errors.New("open git repo: empty path")
	}
	abs, err := filepath.Abs(repoPath)
	if err != nil {
		return "", fmt.Errorf("open git repo: %w", err)
	}
	return filepath.Clean(abs), nil
}

// storagePackStamp returns a cheap signature of the pack files on disk: name,
// size and modification time of every .pack and .idx. Names alone are not
// enough: go-git (fetch) writes pack-X.idx before renaming pack-X.pack into
// place, and two fetches of the same objects rewrite the same pack-X.idx in
// place. A reindex in between sees a missing pack or a half-written index and
// keeps it until the next Reindex, so any later change to either file must
// trigger one.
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
