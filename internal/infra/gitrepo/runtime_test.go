package gitrepo

import (
	"context"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// newBareRepo creates an empty bare repository with go-git in a temporary
// directory and returns its path: a git directory and nothing else (no
// LedgerDB configuration, no db.yaml, no commit), for tests of refs, locks,
// packs and records. Fails the test with t.Fatalf when go-git cannot create
// it. The tests of package objstore, where the ref tests went, have the
// same helper.
//
// Time: O(1) | Space: O(1): one git init on disk.
func newBareRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if _, err := git.PlainInit(dir, true); err != nil {
		t.Fatalf("init: %v", err)
	}
	return dir
}

// hashOf returns a made-up object id, 39 zeros and the digit n+1: distinct
// ids for n from 0 to 8, which no object stands behind (the tests only
// compare and store them). The ref tests of package objstore have the same
// helper.
func hashOf(n int) plumbing.Hash {
	return plumbing.NewHash(strings.Repeat("0", 39) + string(rune('1'+n)))
}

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

// newTestRuntime returns a runtime that belongs to one test, whose git
// starts from the environment of the test process with env ("NAME=value")
// set over it. A test that must configure git (its configuration files, its
// identity, its prompts) gives the settings to such a runtime instead of
// calling t.Setenv: the environment of the process stays as it was, so the
// test can run beside others (t.Parallel), and it sets hooks, timeouts and
// flush primitives on its own runtime without restoring them. The
// environment is read when a command runs, so what a serial test still sets
// with t.Setenv is seen too.
//
// The settings reach the git processes the runtime starts (and those the
// test starts with gitCommand), and no other: a test in which git starts
// some other way (go-git runs git's upload-pack and receive-pack itself for
// a local remote) sets them in the process instead (processGitEnv).
//
// Guarantees: the runtime closes its pack files when idle exactly as
// testRuntime does (on Windows, where an open file cannot be removed with
// the test's directory), and is closed when tb ends. Everything else is as
// NewRuntime made it.
//
// Time: O(1) | Space: O(1).
func newTestRuntime(tb testing.TB, env ...string) *Runtime {
	tb.Helper()
	rt := NewRuntime()
	rt.SetClosePackFilesWhenIdle(testRuntime.closeIdle.Load())
	rt.git.Env = func() []string { return append(os.Environ(), env...) }
	tb.Cleanup(rt.Close)
	return rt
}

// gitSetenv sets env ("NAME=value") over the environment the git of rt
// starts from, after what it already sets: for the tests that give git one
// more setting than their helper does (a time zone, a global configuration
// of their own).
//
// Requires: rt came from newTestRuntime, and runs no git meanwhile.
//
// Time: O(1) | Space: O(1).
func gitSetenv(rt *Runtime, env ...string) {
	base := rt.git.Env
	rt.git.Env = func() []string { return append(base(), env...) }
}

// processGitEnv sets env ("NAME=value") in the environment of the test
// process for the rest of the test (tb.Setenv), so the test must not be
// parallel. It is for the tests in which a git process starts outside the
// runner: for a local remote go-git starts git's upload-pack and
// receive-pack itself, and they read the environment of the process, which
// no runtime can give them. The runner and gitCommand read it too.
//
// Time: O(v) | Space: O(1), where v is len(env).
func processGitEnv(tb testing.TB, env ...string) {
	tb.Helper()
	for _, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		tb.Setenv(name, value)
	}
}

// gitCommand returns git with args as a test runs it itself, to prepare a
// repository or to check one: the binary and the environment the runner of
// rt starts from. A test and the code it tests thus read one configuration;
// with testRuntime that is the environment of the test process, as it is.
//
// Time: O(v) | Space: O(v), where v is the number of variables.
func gitCommand(rt *Runtime, args ...string) *exec.Cmd {
	cmd := exec.Command(rt.git.Name(), args...)
	cmd.Env = rt.git.Environ()
	return cmd
}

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
	case rt.durability.Writeout == nil || rt.durability.Barrier == nil || rt.durability.Dir == nil ||
		rt.durability.External == nil || rt.durability.FullDir == nil:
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
	store, repo := charRepoWithDocs(t, testRuntime, "a")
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
