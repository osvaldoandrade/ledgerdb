package objstore

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// The helpers of the tests of this package. Its tests moved here from
// package gitrepo with the code they test, and what they shared with the
// tests that stayed there exists in both packages: syncCounter, packFilesIn,
// stagedTempFiles, gitIsolatedEnv and requireGitOnPath are copies, word for
// word; requireGit and gitCommand have the names and the use of gitrepo's,
// and hand around the environment of git where those hand around a runtime.
// newBareRepo and hashOf (refupdate_test.go) came with their file, and
// gitrepo keeps copies.

// syncCounter replaces the flush primitives to observe the protocol.
//
// It counts the calls of each primitive; with packDir and lockPath set it
// also records, at each barrier, whether a pack was already visible and
// whether the ref lock already held a 40-hex value, and at each full flush
// whether the lock was gone (the ref had moved). Nothing is flushed, so a
// test with it proves the order and the number of flushes, not durability.
// Concurrency: the counters and flags are atomic, so concurrent writes may
// share one; packDir and lockPath are set before the writes start.
type syncCounter struct {
	writeouts, barriers, dirs, externals, fullDirs atomic.Int64
	// packDir, when set, is checked at every barrier: no published pack may
	// be visible yet, and the ref lock (lockPath) must already hold its new
	// value.
	packDir          string
	lockPath         string
	visibleAtBarrier atomic.Bool
	lockAtBarrier    atomic.Bool
	fullDirAfterRef  atomic.Bool
}

// ops returns flush primitives that count their calls into c instead of
// flushing. They read c's fields when they run, so fields set after the
// table was installed still apply.
//
// Time: O(1) | Space: O(1) to build the table; a barrier lists packDir and
// reads lockPath when they are set, a full flush stats lockPath.
func (c *syncCounter) ops() Ops {
	return Ops{
		Writeout: func(*os.File) error { c.writeouts.Add(1); return nil },
		Barrier: func(string) error {
			c.barriers.Add(1)
			if c.packDir != "" {
				if packs, _ := filepath.Glob(filepath.Join(c.packDir, "pack-*.pack")); len(packs) > 0 {
					c.visibleAtBarrier.Store(true)
				}
			}
			if c.lockPath != "" {
				if data, err := os.ReadFile(c.lockPath); err == nil && len(strings.TrimSpace(string(data))) == 40 {
					c.lockAtBarrier.Store(true)
				}
			}
			return nil
		},
		Dir:      func(string) error { c.dirs.Add(1); return nil },
		External: func(string) error { c.externals.Add(1); return nil },
		FullDir: func(string) error {
			c.fullDirs.Add(1)
			if c.lockPath != "" {
				if _, err := os.Stat(c.lockPath); os.IsNotExist(err) {
					c.fullDirAfterRef.Store(true)
				}
			}
			return nil
		},
	}
}

// packFilesIn returns the paths of the files of objects/pack under gitDir
// whose names match pattern, a filepath.Match pattern such as "pack-*.pack"
// or "tmp_*". Fails the test on a malformed pattern.
//
// Time: O(e) | Space: O(m), where e is the number of entries in objects/pack
// and m the number that match.
func packFilesIn(t *testing.T, gitDir, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", pattern))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

// stagedTempFiles lists temporary files a batch may leave behind.
//
// They are the temporary loose objects (objects/??/tmp_obj_*) and the
// temporary pack files (objects/pack/tmp_*); a write that ended, well or
// not, leaves none.
//
// Time: O(e) | Space: O(m), where e is the number of entries of objects/ and
// its subdirectories and m the number of temporary files.
func stagedTempFiles(t *testing.T, gitDir string) []string {
	t.Helper()
	loose, err := filepath.Glob(filepath.Join(gitDir, "objects", "*", "tmp_obj_*"))
	if err != nil {
		t.Fatal(err)
	}
	return append(loose, packFilesIn(t, gitDir, "tmp_*")...)
}

// gitIsolatedEnv keeps the developer's global and system git configuration
// out of a git process: GIT_CONFIG_GLOBAL is the null device and
// GIT_CONFIG_NOSYSTEM is set. Read-only.
var gitIsolatedEnv = []string{"GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1"}

// requireGitOnPath skips the test when the git binary is not on PATH, and
// changes nothing else: unlike requireGit it leaves the environment alone,
// so the git these tests run reads the developer's configuration as it
// always did.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH,
// which exec.LookPath searches.
func requireGitOnPath(tb testing.TB) {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
}

// requireGit skips tests that shell out to the git CLI and returns the
// environment they run it in: that of the test process with gitIsolatedEnv
// set over it, so that the developer's global and system configuration
// cannot change what git writes. The environment of the process is not
// touched, so the test may call t.Parallel.
//
// Time: O(p) | Space: O(v), where p is the number of directories on PATH,
// which exec.LookPath searches, and v the number of variables.
func requireGit(tb testing.TB) []string {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
	return append(os.Environ(), gitIsolatedEnv...)
}

// gitCommand returns git with args as a test runs it itself, in the
// environment requireGit returned.
//
// Time: O(1) | Space: O(1).
func gitCommand(env []string, args ...string) *exec.Cmd {
	cmd := exec.Command("git", args...)
	cmd.Env = env
	return cmd
}
