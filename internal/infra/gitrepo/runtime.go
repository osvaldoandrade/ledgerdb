package gitrepo

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/remote"
)

// Runtime is the state one process shares between its git stores,
// maintainers and inspectors: the cache of repository handles, the switch
// and the registry of background compaction, the remote side with its
// fetch locks, the git binary with its environment and its version, the
// lock timeouts, the flush primitives of writes and of the small files, and
// the hooks that only tests set.
//
// It is whole in this package, and the packages below take their part of
// it. The git program is a gitexec.Program, which the runtime holds and
// runs its git through. The remote side is a remote.Origin, which owns the
// fetch locks and is lent the git program and the flush primitives. The
// flush primitives are an objstore.Ops, handed to every call of objstore
// that flushes. What is left is this package's alone, because it hangs on
// the handles: the cache, the registry of compactions, the timeouts of the
// repository lock and the hooks.
//
// A composition root creates one per process with NewRuntime and makes from
// it every Store, Maintainer and Inspector, each bound to one repository
// path. Two values made from one runtime and bound to one path share one
// handle, and are put in line by it, exactly as one process requires (see
// repoHandle); two runtimes on one path behave like two processes. The
// operations whose repository is an argument, not a bound path (Clone,
// RestoreBundle, ForgetRepo, DetectStreamFormat, ResolveManifest), are
// methods of the runtime itself. Why a value and not package variables:
// those would give a store made anywhere in the process the same cache; a
// runtime makes that sharing explicit and lets each test build the process
// it needs.
//
// Invariants: a runtime comes from NewRuntime, which makes the map of its
// handles, binds the condition of its compaction registry to the registry's
// lock, sets its timeouts and flush primitives and points its origin at its
// git and at those primitives: in the zero value the first handle cached
// would panic on a nil map, a wait for the compactions on a condition
// without a lock, a contended lock would fail at once with ErrRepoBusy, the
// first synced write would call a nil flush primitive, and the first fetch
// or push that needed git would find none. A runtime is not copied: its
// origin points into it.
// The map of handles is never nil. Past maxCachedHandles the handles that
// went idle are closed and dropped (dropIdleHandles); invalidateRepo
// empties a handle, and Close closes its files, and both leave it cached.
// Concurrency: every method may be called from any goroutine. The handle
// cache, the compaction registry, the origin (its fetch locks) and the git
// version have locks of their own, and the switches are atomic. The git
// program, the timeouts, the flush primitives and the hooks are plain
// fields: a test sets them before it starts the operations that read them,
// on a runtime of its own or, on a shared one, restoring them with
// t.Cleanup.
type Runtime struct {
	// handles maps the path of a repository, as the stores were given it
	// (the driver resolved it), to its handle (see repoCacheKey).
	handles struct {
		sync.Mutex
		byPath map[string]*repoHandle
	}

	// background makes writes schedule their pack compaction on a goroutine
	// instead of running it inline (SetBackgroundCompaction); compactions
	// is the registry of the goroutines that run them (scheduleCompaction).
	background  atomic.Bool
	compactions struct {
		sync.Mutex
		// idle is signalled, under the lock, each time a goroutine ends:
		// the waits loop on it until what they wait for is gone
		// (waitCompactions).
		idle sync.Cond
		// running holds one entry per repository whose goroutine runs,
		// under the key of its handle (repoCacheKey), with what the round
		// after the current one must do. Its length is the number of
		// goroutines in flight. The first schedule makes the map: a
		// process that compacts inline never needs it.
		running map[string]compactionRequest
		// ctx is the context of the goroutines, and stop cancels it. Both
		// are nil until the first goroutine starts and again once Close
		// stopped them: the goroutine that starts next makes a new pair.
		ctx  context.Context
		stop context.CancelFunc
	}

	// closeIdle makes a handle close its pack files whenever an operation
	// releases it (SetClosePackFilesWhenIdle).
	closeIdle atomic.Bool

	// origin is the remote side of the runtime (push, fetch, clone): it
	// starts the git of the runtime, flushes with its primitives and holds
	// the locks that put the fetches of one repository in line.
	origin remote.Origin

	// git is the binary every git process of the runtime starts and the
	// environment it starts from (gitexec.Program.Run). The zero value is
	// production's: "git" from PATH and the environment of this process,
	// read when a command runs. A test gives its runtime a git of its own.
	git gitexec.Program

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
	durability objstore.Ops

	// syncFile flushes one of the small files next to a repository (the
	// policy of a collection, the maintenance record, a repaired or cloned
	// db.yaml) to the device before it is renamed into place (persist.go).
	// Nil is production's, os.File.Sync; tests replace it to count the
	// flushes.
	syncFile func(*os.File) error

	// options are what the composition root chose (NewRuntime); never
	// written afterwards.
	options RuntimeOptions

	hooks testHooks
}

// RuntimeOptions are what a composition root chooses for a runtime. The
// zero value is a runtime that reports nothing.
type RuntimeOptions struct {
	// CompactionFailed, when set, receives the error of a pack compaction
	// that failed, with the path of the repository as its store was given
	// it. Compaction never fails the write that triggered it, so without
	// the hook nobody learns that the packs of a repository no longer
	// merge. It is called once per failed merge, not again while the packs
	// that failed are still there (see compactPacksIfDue), and not for a
	// compaction its context ended.
	//
	// Concurrency: called on the goroutine of the compaction: the writer's
	// when compaction is inline, the runtime's own when it runs in the
	// background, so it may run beside itself and must not call back into
	// the runtime for the same repository.
	CompactionFailed func(repoPath string, err error)
}

// compactionRequest is what the goroutine that compacts a repository must do
// once its current round ends.
type compactionRequest struct {
	// again is set by a write that asked for a compaction while one ran:
	// the goroutine runs one more round, so that the pack of that write is
	// looked at too.
	again bool
	// synced is whether any of those writes synced (full or ordered
	// durability): the round they asked for then flushes its merged pack
	// before it deletes the sources, whatever the round before it did.
	synced bool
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
	// beforePush is fired by nothing in production: the passes of a sync
	// are the use case's (internal/app/remote), and the sync the tests of
	// this package drive (sync_usecase_test.go) calls it between integrate
	// and push, where tests move the remote. beforeMainMove runs
	// after a fetch or a sync decided how to move local main and right
	// before the compare-and-swap (tests land a concurrent local write
	// there).
	beforePush     func(attempt int)
	beforeMainMove func()
	// casRetry runs each time a write retries its compare-and-swap because
	// refs/heads/main moved (or was locked) after it read the base;
	// beforeRefUpdate runs after a write stored its objects and right before
	// refs/heads/main moves.
	casRetry        func(attempt int)
	beforeRefUpdate func()
	// uncached makes take open an independent handle per call, one nobody
	// waits for: the only way concurrent writers of one test still race on
	// refs/heads/main, as writers in separate processes do. goGitOnly turns
	// the direct pack reader off, so that go-git reads every object, for
	// tests that compare both paths.
	uncached  bool
	goGitOnly bool
}

// NewRuntime returns a runtime in its initial state: no handle cached yet,
// compaction inline, pack files kept open between operations, writes that
// wait up to 30 seconds for maintenance and gc up to two minutes for writes,
// the git of PATH in the environment of the process, the flush primitives
// of the platform and no hook. options is optional: a root that has
// something to choose passes one RuntimeOptions, and none is the zero value.
//
// Concurrency: the result is not shared yet; the caller hands it to the
// values it makes.
// Why variadic: most runtimes (tests, benchmarks, tools) choose nothing, and
// a constructor they call without arguments stays the one way to make one.
func NewRuntime(options ...RuntimeOptions) *Runtime {
	rt := &Runtime{
		writeLockTimeout: defaultWriteLockTimeout,
		gcLockTimeout:    defaultGCLockTimeout,
		durability:       objstore.PlatformOps(),
	}
	if len(options) > 0 {
		rt.options = options[0]
	}
	rt.handles.byPath = make(map[string]*repoHandle)
	// The origin reads the git and the flush primitives of the runtime
	// where they are: tests replace both after this.
	rt.origin.Git, rt.origin.Ops = &rt.git, &rt.durability
	rt.compactions.idle.L = &rt.compactions.Mutex
	return rt
}

// Close stops the background compactions of the runtime, waits for their
// goroutines to end, then closes the pack files every cached handle keeps
// open. The runtime stays usable: a handle reopens its files on its next
// operation, and a write that comes later compacts again.
//
// Guarantees: when Close returns, no compaction goroutine of the runtime is
// running, and no handle keeps a file open unless an operation acquired it
// since. A merge it interrupted left every pack in place, and the next
// write that finds the packs due merges them. Errors closing a file are
// dropped: the descriptor is gone either way.
//
// The owner of a runtime that ends before its process does calls it (the CLI
// gives each command it executes a runtime of its own, shared by the requests
// of serve, and closes it when the command ends), so that no file stays open
// for the garbage collector to find: Windows cannot delete a repository whose
// files a process keeps open. An owner that wants the merges in flight to
// finish, not to stop, calls WaitBackgroundCompaction first, as serve does.
//
// Concurrency: takes the registry's lock to stop and await the compactions,
// then the cache lock to list the handles, then each handle in turn, after
// the operation that holds it ends; never two at once. A handle the cache
// dropped meanwhile (dropIdleHandles) holds no file, and is passed over.
//
// Time: O(h + f) | Space: O(h), where h is the number of cached handles and
// f the number of files they keep open; plus the wait for each merge in
// flight to reach its next check of the context.
func (rt *Runtime) Close() {
	rt.stopCompactions()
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
