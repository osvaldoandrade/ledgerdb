package gitrepo

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Runtime is the state one process shares between its git stores,
// maintainers and inspectors: the cache of repository handles, the switch
// and the registry of background compaction, the fetch locks, the git
// binary with its environment and its version, the lock timeouts, the flush
// primitives of writes and of the small files, and the hooks that only
// tests set.
//
// A composition root creates one per process with NewRuntime and makes from
// it every Store, Maintainer and Inspector, each bound to one repository
// path. Two values made from one runtime and bound to one path share one
// handle, and are put in line by it, exactly as one process requires (see
// repoHandle); two runtimes on one path behave like two processes. The
// operations whose repository is an argument, not a bound path (Clone,
// RestoreBundle, ForgetRepo, DetectStreamFormat, ResolveManifest), are
// methods of the runtime itself. The state used to live in package
// variables, which gave a store made anywhere in the process the same cache;
// a runtime makes that sharing explicit and lets each test build the process
// it needs.
//
// Invariants: a runtime comes from NewRuntime, which makes its maps and sets
// its timeouts and flush primitives: in the zero value the first handle
// cached would panic on a nil map, a contended lock would fail at once with
// ErrRepoBusy, and the first synced write would call a nil flush primitive.
// The maps of handles and of compactions are never nil. A handle, once
// cached, stays cached for the life of the runtime (invalidateRepo empties
// it, never removes it).
// Concurrency: every method may be called from any goroutine. The handle
// cache, the compaction registry, the fetch locks and the git version have
// locks of their own, and the switches are atomic. The git program, the
// timeouts, the flush primitives and the hooks are plain fields: a test
// sets them before it starts the operations that read them, on a runtime of
// its own or, on a shared one, restoring them with t.Cleanup.
type Runtime struct {
	// handles maps the path of a repository, as the stores were given it
	// (the driver resolved it), to its handle (see repoCacheKey).
	handles struct {
		sync.Mutex
		byPath map[string]*repoHandle
	}

	// background makes writes schedule their pack compaction on a goroutine
	// instead of running it inline (SetBackgroundCompaction); compactions
	// is the registry of the scheduled ones, by repository path as given
	// (scheduleCompaction).
	background  atomic.Bool
	compactions struct {
		sync.Mutex
		running map[string]bool
		again   map[string]bool
		wg      sync.WaitGroup
	}

	// closeIdle makes a handle close its pack files whenever an operation
	// releases it (SetClosePackFilesWhenIdle).
	closeIdle atomic.Bool

	// fetchLocks maps a repository path, as given, to the *sync.Mutex that
	// serializes its fetches (lockFetch).
	fetchLocks sync.Map

	// git is the binary every git process of the runtime starts and the
	// environment it starts from (runGit). The zero value is production's:
	// "git" from PATH and the environment of this process, read when a
	// command runs. A test gives its runtime a git of its own.
	git gitProgram

	// versionCache holds the first `git version` that succeeded
	// (detectGitVersion); a failure is not cached.
	versionCache struct {
		sync.Mutex
		version *gitVersion
	}

	// writeLockTimeout bounds how long a write waits for maintenance, which
	// holds the repository lock exclusively, before failing with
	// ErrRepoBusy; gcLockTimeout bounds how long gc waits for the writes in
	// flight. Tests shorten them.
	writeLockTimeout time.Duration
	gcLockTimeout    time.Duration

	// durability holds the flush primitives of every write of the runtime:
	// object batches, compaction and ref updates. Tests replace them to
	// observe the protocol.
	durability durabilityOps

	// files writes the small files next to a repository (db.yaml, the
	// collection files, the maintenance record) and holds the two flush
	// primitives of those writes. The zero value is production's, the
	// primitives of the platform; tests replace them to count the flushes.
	files platform.FileWriter

	hooks testHooks
}

// The lock timeouts of a new runtime (see Runtime.writeLockTimeout and
// gcLockTimeout): what a write, and gc, wait for the repository lock before
// they fail with domain.ErrRepoBusy.
const (
	defaultWriteLockTimeout = 30 * time.Second
	defaultGCLockTimeout    = 2 * time.Minute
)

// testHooks are the points where a test observes or steers a runtime. In
// production every hook is nil and every switch false, and checking one
// costs one test of a field.
//
// Concurrency: a hook runs on the goroutine of the operation that reaches
// it, often while the operation holds the handle of its repository or a ref
// lock, so a hook must not call back into the runtime for the same
// repository.
type testHooks struct {
	// goGitClone runs in place of go-git's clone in cloneMain: tests make
	// the in-process clone fail with it.
	goGitClone func(url, path string) error
	// removePackFile runs before removePackFile deletes a file; an error it
	// returns stands for the deletion's error, the way Windows refuses to
	// delete a file that another process has open.
	removePackFile func(path string) error
	// goGitRetry runs before each go-git lookup retried after a reload of
	// the pack indexes; fallback sees each lookup the direct pack reader
	// handed to go-git, with the direct reader's error.
	goGitRetry func()
	fallback   func(h plumbing.Hash, err error)
	// beforePush runs between integrate and push in a sync (tests move the
	// remote there); beforeMainMove runs after a fetch or a sync decided how
	// to move local main and right before the compare-and-swap (tests land
	// a concurrent local write there).
	beforePush     func(attempt int)
	beforeMainMove func()
	// casRetry runs each time a write retries its compare-and-swap because
	// refs/heads/main moved (or was locked) after it read the base;
	// beforeRefUpdate runs after a write stored its objects and right before
	// refs/heads/main moves.
	casRetry        func(attempt int)
	beforeRefUpdate func()
	// uncached makes acquireRepo open an independent, unlocked handle per
	// call, the only way concurrent writers of one test still race on
	// refs/heads/main, as writers in separate processes do. goGitOnly turns
	// the direct pack reader off, so that go-git reads every object, for
	// tests that compare both paths.
	uncached  bool
	goGitOnly bool
}

// NewRuntime returns a runtime that behaves as the package did before the
// runtime existed, with nothing changed: no handle cached yet, compaction
// inline, pack files kept open between operations, writes that wait up to 30
// seconds for maintenance and gc up to two minutes for writes, the git of
// PATH in the environment of the process, the flush primitives of the
// platform and no hook.
//
// Concurrency: the result is not shared yet; the caller hands it to the
// values it makes.
//
// Time: O(1) | Space: O(1).
func NewRuntime() *Runtime {
	rt := &Runtime{
		writeLockTimeout: defaultWriteLockTimeout,
		gcLockTimeout:    defaultGCLockTimeout,
		durability:       platformDurabilityOps,
	}
	rt.handles.byPath = make(map[string]*repoHandle)
	rt.compactions.running = make(map[string]bool)
	rt.compactions.again = make(map[string]bool)
	return rt
}

// Close waits for the background compactions of the runtime, then closes
// the pack files every cached handle keeps open. The runtime stays usable:
// a handle reopens its files on its next operation.
//
// Guarantees: when Close returns, no compaction the runtime scheduled before
// the call is running, and no handle keeps a file open unless an operation
// acquired it since. Errors closing a file are dropped: the descriptor is
// gone either way.
//
// The owner of a runtime that ends before its process does calls it (the CLI
// gives each command it executes a runtime of its own, shared by the requests
// of serve, and closes it when the command ends), so that no file stays open
// for the garbage collector to find: Windows cannot delete a repository whose
// files a process keeps open.
//
// Concurrency: takes the cache lock to list the handles, then each handle's
// lock in turn, after the operation that holds it ends; never both at once.
//
// Time: O(h + f) | Space: O(h), where h is the number of cached handles and
// f the number of files they keep open.
func (rt *Runtime) Close() {
	rt.WaitBackgroundCompaction()
	rt.handles.Lock()
	handles := make([]*repoHandle, 0, len(rt.handles.byPath))
	for _, handle := range rt.handles.byPath {
		handles = append(handles, handle)
	}
	rt.handles.Unlock()
	for _, handle := range handles {
		handle.mu.Lock()
		if handle.repo != nil {
			closePackDescriptors(handle.repo)
		}
		handle.mu.Unlock()
	}
}
