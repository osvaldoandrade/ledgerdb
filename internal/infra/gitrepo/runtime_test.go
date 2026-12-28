package gitrepo

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// testRuntime is the runtime of the test process. The tests of this package
// share it to model one process, as they shared the package variables it
// replaces; a test that flips one of its switches or sets one of its hooks
// restores it with t.Cleanup.
//
// Sharing is the point: production has one runtime per process, and tests
// such as TestCharacterizationStoresShareOneRepository check what stores of
// one runtime share. The variable is never reassigned. A test that sets a
// hook, a timeout or the flush primitives (plain fields), or flips a switch,
// does not call t.Parallel: the serial tests run one at a time, and all of
// them end, cleanups included, before the parallel ones resume from
// t.Parallel, their first statement. So what a test sets is seen by that
// test alone, and the parallel tests, which only read those fields, find
// them as NewRuntime made them; the handle cache has its own locks and the
// switches are atomic, for the parallel tests and for the goroutines a test
// starts. On Windows, idle_close_windows_test.go turns on closing pack files
// when idle before any test runs.
var testRuntime = NewRuntime()

// NewStore returns a store of testRuntime bound to repoPath with the default
// options, so that the tests written before stores came from a runtime read
// as they did. repoPath is used as given, as a composition root binds the
// path its driver resolved: a test that spells one repository several ways
// resolves each spelling first (filepath.Abs), as the drivers do.
func NewStore(repoPath string) *Store { return testRuntime.NewStore(repoPath, StoreOptions{}) }

// TestNewRuntimeBehavesAsThePackageDid pins the configuration of a new
// runtime: what the package variables it replaces held when nothing changed
// them. A field left at its zero value would turn every wait for the
// repository lock into an immediate ErrRepoBusy, or every write into one
// that flushes nothing.
func TestNewRuntimeBehavesAsThePackageDid(t *testing.T) {
	t.Parallel()
	rt := NewRuntime()
	switch {
	case rt.writeLockTimeout != 30*time.Second || rt.gcLockTimeout != 2*time.Minute:
		t.Fatalf("lock timeouts %v and %v, want 30s for a write and 2m for gc", rt.writeLockTimeout, rt.gcLockTimeout)
	case rt.background.Load() || rt.closeIdle.Load():
		t.Fatal("a new runtime compacts in the background or closes pack files when idle")
	case rt.durability.writeout == nil || rt.durability.barrier == nil || rt.durability.dir == nil ||
		rt.durability.external == nil || rt.durability.fullDir == nil:
		t.Fatal("a new runtime lacks a flush primitive")
	case !reflect.ValueOf(rt.hooks).IsZero() || len(rt.handles.byPath) != 0:
		t.Fatal("a new runtime has a hook set or a handle cached")
	}
}

// TestRuntimesDoNotShareHandles pins what a runtime is: the stores of one
// runtime share the handle of a path, and the stores of another do not, as
// two processes would not. Close releases the files of the handles without
// forgetting them, and the runtime goes on working.
func TestRuntimesDoNotShareHandles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	first, second := NewRuntime(), NewRuntime()
	store, repo := charRepoWithDocs(t, "a")
	written := charHead(t, store, "a")

	if got := charHead(t, first.NewStore(repo, StoreOptions{}), "a"); got != written {
		t.Fatalf("a store of another runtime reads head %q, want %q", got, written)
	}
	cached := func(rt *Runtime) bool {
		key, err := repoCacheKey(repo)
		if err != nil {
			t.Fatal(err)
		}
		rt.handles.Lock()
		defer rt.handles.Unlock()
		handle, ok := rt.handles.byPath[key]
		return ok && handle.repo != nil
	}
	if !cached(first) || cached(second) {
		t.Fatalf("handle cached in the runtime that read: %v, in the other one: %v", cached(first), cached(second))
	}

	first.Close()
	if !cached(first) {
		t.Fatal("Close forgot the handle")
	}
	later := charPut(t, first.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed}), "a", 2)
	if got := charHead(t, store, "a"); got != later {
		t.Fatalf("after Close the runtime wrote head %q, the test runtime reads %q", later, got)
	}
	if streams, err := first.NewStore(repo, StoreOptions{}).ListDocStreams(ctx); err != nil || len(streams) != 1 {
		t.Fatalf("ListDocStreams after Close = %v, %v", streams, err)
	}
	first.Close()
}
