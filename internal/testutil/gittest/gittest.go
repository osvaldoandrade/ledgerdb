// Package gittest holds what the tests of the git adapter's packages share
// (internal/infra/gitrepo and gitexec, objstore, remote and maint below it):
// an empty bare repository, made-up object ids, the listings of the files a
// write stages and publishes, a comparison of two lists of strings, a counter
// of the flush primitives of a write, and the shell scripts that stand for
// the git binary.
//
// It exists for tests only (see package testutil). It imports go-git, the
// standard library and nothing of the adapter: the tests of those packages
// live inside them, so a helper that named one of their types (the flush
// table objstore.Ops, the Runtime of gitrepo) would close an import cycle.
// That is why SyncCounter offers the five primitives as methods and each
// package builds its own table from them, and why the fake gits are returned
// as a path, for each package to wrap in the value its tests hand around.
//
// Concurrency: the functions share no state; SyncCounter says what it
// shares.
package gittest

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
)

// NewBareRepo creates an empty bare repository with go-git in a temporary
// directory of tb and returns its path: a git directory and nothing else (no
// LedgerDB configuration, no db.yaml, no commit), for tests of refs, locks,
// packs and records. It fails tb when go-git cannot create it.
//
// Time: O(1) | Space: O(1): one git init on disk.
func NewBareRepo(tb testing.TB) string {
	tb.Helper()
	dir := tb.TempDir()
	if _, err := git.PlainInit(dir, true); err != nil {
		tb.Fatalf("init: %v", err)
	}
	return dir
}

// HashOf returns a made-up object id, 39 zeros and the digit n+1: distinct
// ids for n from 0 to 8, which no object stands behind (the tests only
// compare and store them).
func HashOf(n int) plumbing.Hash {
	return plumbing.NewHash(strings.Repeat("0", 39) + string(rune('1'+n)))
}

// PackFilesIn returns the paths of the files of objects/pack under gitDir
// whose names match pattern, a filepath.Match pattern such as "pack-*.pack"
// or "tmp_*". It fails tb on a malformed pattern.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries in
// objects/pack, whose names filepath.Glob reads and sorts.
func PackFilesIn(tb testing.TB, gitDir, pattern string) []string {
	tb.Helper()
	matches, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", pattern))
	if err != nil {
		tb.Fatal(err)
	}
	return matches
}

// StagedTempFiles lists the temporary files a batch of objects may leave
// behind: the temporary loose objects (objects/??/tmp_obj_*) and the
// temporary pack files (objects/pack/tmp_*). A write that ended, well or
// not, leaves none.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of
// objects/ and its subdirectories, whose names filepath.Glob reads and
// sorts.
func StagedTempFiles(tb testing.TB, gitDir string) []string {
	tb.Helper()
	loose, err := filepath.Glob(filepath.Join(gitDir, "objects", "*", "tmp_obj_*"))
	if err != nil {
		tb.Fatal(err)
	}
	return append(loose, PackFilesIn(tb, gitDir, "tmp_*")...)
}

// EqualStrings fails tb when got and want differ, showing both one item per
// line under what. A nil list equals an empty one.
//
// Time: O(n) | Space: O(1) when they match, where n is len(want).
func EqualStrings(tb testing.TB, what string, got, want []string) {
	tb.Helper()
	if !slices.Equal(got, want) {
		tb.Fatalf("%s:\n got:\n  %s\nwant:\n  %s", what, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// SyncCounter stands for the flush primitives of a write, to observe the
// protocol: its five methods are the primitives, and each counts its calls
// instead of flushing. With PackDir and LockPath set it also records, at
// each barrier, whether a pack was already visible and whether the ref lock
// already held a 40-hex value, and at each full flush whether the lock was
// gone (the ref had moved). Nothing is flushed, so a test with it proves
// the order and the number of flushes, not durability.
//
// Invariants: used through its pointer; a package builds its flush table
// from the method values of one counter, which read the fields when they
// run, so fields set after the table was installed still apply.
// Concurrency: the counters and flags are atomic, so concurrent writes may
// share one; PackDir and LockPath are set before the writes start.
type SyncCounter struct {
	Writeouts, Barriers, Dirs, Externals, FullDirs atomic.Int64
	// PackDir, when set, is checked at every barrier: no published pack may
	// be visible yet, and the ref lock (LockPath) must already hold its new
	// value.
	PackDir          string
	LockPath         string
	VisibleAtBarrier atomic.Bool
	LockAtBarrier    atomic.Bool
	FullDirAfterRef  atomic.Bool
}

// Writeout counts the writeout of one file.
func (c *SyncCounter) Writeout(*os.File) error { c.Writeouts.Add(1); return nil }

// Barrier counts one barrier and records what it finds on disk: a published
// pack in PackDir, a 40-hex value in LockPath.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of
// PackDir, whose names filepath.Glob reads and sorts; O(1) when neither path
// is set.
func (c *SyncCounter) Barrier(string) error {
	c.Barriers.Add(1)
	if c.PackDir != "" {
		if packs, _ := filepath.Glob(filepath.Join(c.PackDir, "pack-*.pack")); len(packs) > 0 {
			c.VisibleAtBarrier.Store(true)
		}
	}
	if c.LockPath != "" {
		if data, err := os.ReadFile(c.LockPath); err == nil && len(strings.TrimSpace(string(data))) == 40 {
			c.LockAtBarrier.Store(true)
		}
	}
	return nil
}

// Dir counts the writeout of one directory.
func (c *SyncCounter) Dir(string) error { c.Dirs.Add(1); return nil }

// External counts the flush of one object another program wrote.
func (c *SyncCounter) External(string) error { c.Externals.Add(1); return nil }

// FullDir counts one full flush and records whether LockPath was gone, that
// is, whether the ref had already moved.
//
// Time: O(1), plus one stat system call when LockPath is set | Space: O(1).
func (c *SyncCounter) FullDir(string) error {
	c.FullDirs.Add(1)
	if c.LockPath != "" {
		if _, err := os.Stat(c.LockPath); os.IsNotExist(err) {
			c.FullDirAfterRef.Store(true)
		}
	}
	return nil
}

// fakeGitScript writes script as an executable named git in a new temporary
// directory of tb and returns its path and the path record, in the same
// directory, that the script was told to write to. It skips tb on Windows,
// which runs no shell script.
//
// Concurrency: no process is started while the script is open for writing
// (syscall.ForkLock, held as a reader, which a fork waits for). A child
// forked meanwhile by a test that runs in parallel would hold the
// descriptor until its own exec, and Linux refuses to run a file somebody
// has open for writing ("text file busy").
//
// Time: O(s) | Space: O(s), where s is the length of the script.
func fakeGitScript(tb testing.TB, record string, script func(record string) string) (bin, recordPath string) {
	tb.Helper()
	if runtime.GOOS == "windows" {
		tb.Skip("shell-script fake git is unix only")
	}
	dir := tb.TempDir()
	bin, recordPath = filepath.Join(dir, "git"), filepath.Join(dir, record)
	syscall.ForkLock.RLock()
	err := os.WriteFile(bin, []byte(script(recordPath)), 0o755)
	syscall.ForkLock.RUnlock()
	if err != nil {
		tb.Fatal(err)
	}
	return bin, recordPath
}

// FakeGit writes a shell script that stands for git and returns its path and
// that of the file it records to: the script writes its arguments there, one
// per line, then runs body. A test starts it in place of git, through the
// runner of its package. It skips tb on Windows.
//
// Time: O(b) | Space: O(b), where b is the length of body: one script
// written.
func FakeGit(tb testing.TB, body string) (bin, record string) {
	tb.Helper()
	return fakeGitScript(tb, "args", func(record string) string {
		return "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done > '" + record + "'\n" + body + "\n"
	})
}

// ReplyingGit writes a shell script that stands for git, which prints stdout
// and stderr and exits with exitCode (0 to 9), and returns its path and that
// of the file it records to.
//
// The script writes GIT_TERMINAL_PROMPT, GCM_INTERACTIVE,
// SSH_ASKPASS_REQUIRE, SSH_ASKPASS and its arguments to the record file, and
// what it reads on stdin to record+".stdin", so a test sees whether the code
// under test turns prompts off and what it handed git. It skips tb on
// Windows.
//
// Time: O(n) | Space: O(n), where n is the length of stdout and stderr: one
// script written.
func ReplyingGit(tb testing.TB, stdout, stderr string, exitCode int) (bin, record string) {
	tb.Helper()
	return fakeGitScript(tb, "record", func(record string) string {
		return "#!/bin/sh\n" +
			"echo \"prompt=$GIT_TERMINAL_PROMPT gcm=$GCM_INTERACTIVE askpass=$SSH_ASKPASS_REQUIRE:$SSH_ASKPASS args=$*\" > '" + record + "'\n" +
			"cat >> '" + record + ".stdin'\n" +
			"printf '%s' '" + stdout + "'\n" +
			"printf '%s' '" + stderr + "' >&2\n" +
			"exit " + string(rune('0'+exitCode)) + "\n"
	})
}
