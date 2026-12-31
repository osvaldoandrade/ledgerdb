package objstore

import (
	"os/exec"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// The helpers of the tests of this package. Its tests moved here from
// package gitrepo with the code they test; what they share with the tests
// that stayed there lives once, in internal/testutil/gittest (the flush
// counter, the listings of pack files, the bare repository, the made-up
// object ids) and internal/testutil (the isolation of git). What is left
// here is what names a type of this package, or differs on purpose.

// syncOps returns the flush primitives of counter as the table a batch or a
// compaction takes: each counts its calls into counter instead of flushing
// (see gittest.SyncCounter, which cannot name Ops itself: these tests are
// inside the package it would have to import). The table is the platform's
// with its primitives replaced, so it has deflate states of its own, as
// every table has. Package gitrepo has the same lines for its runtime.
//
// Time: O(1) | Space: O(1).
func syncOps(counter *gittest.SyncCounter) Ops {
	ops := PlatformOps()
	ops.Writeout, ops.Barrier, ops.Dir, ops.External, ops.FullDir = counter.Writeout, counter.Barrier, counter.Dir, counter.External, counter.FullDir
	return ops
}

// requireGit skips tests that shell out to the git CLI and returns the
// environment they run it in: that of the test process with
// testutil.IsolatedGitEnv set over it, so that the developer's global and
// system configuration cannot change what git writes. The environment of
// the process is not touched, so the test may call t.Parallel.
//
// Why not the helper of this name in package gitrepo: that one hands the
// isolation around as a runtime, whose git the tests there start; the tests
// of this package start git themselves (gitCommand) and have no runtime, so
// they hand around the environment.
//
// Time: O(p) | Space: O(v), where p is the number of directories on PATH,
// which exec.LookPath searches, and v the number of variables.
func requireGit(tb testing.TB) []string {
	tb.Helper()
	testutil.RequireGitOnPath(tb)
	return testutil.GitEnv()
}

// gitCommand returns git with args as a test runs it itself, in the
// environment requireGit returned. Package gitrepo has a helper of this
// name that takes the binary and the environment from a runtime instead.
//
// Time: O(1) | Space: O(1).
func gitCommand(env []string, args ...string) *exec.Cmd {
	cmd := exec.Command("git", args...)
	cmd.Env = env
	return cmd
}
