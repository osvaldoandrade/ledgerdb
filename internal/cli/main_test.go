// Package cli_test holds TestMain of the tests of package cli, and nothing
// else: the tests themselves live inside package cli, where they reach the
// unexported commands, the executor and the renderers.
//
// It is an external test package because TestMain needs the real
// dependencies of the commands, which only the composition root
// (internal/wire) builds, and internal/wire imports cli: a test inside
// package cli that imported it would close an import cycle. The test binary
// of package cli links both, so TestMain installs a factory of processes of
// the composition root (cli.SetTestDeps) before any test runs.
package cli_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/osvaldoandrade/ledgerdb/internal/wire"
)

// testClock is the clock of every process the tests of package cli run
// commands in: the wall clock, made strict (no two readings equal, each
// later than the one before). A transaction file is named after the clock
// reading of its write, and two writes of a document must not share one;
// with one strict clock for the whole test binary, an invocation need not
// wait for the wall clock to move past the one before it, which the
// characterization tests used to do before every command (up to 15 ms each
// on Windows, whose clock is that coarse).
//
// Invariants: written by nobody; the processes only read it (Now).
var testClock fakes.StrictClock

// TestMain gives the tests of package cli the real adapters: every process
// they run commands in is one of the composition root, as the ledgerdb
// binary makes it (see pkg/ledgerdb.Execute), but for its clock, which is
// testClock (wire.WithClock). closeIdle tells the git runtime of a process
// to close its pack files whenever an operation releases them (see
// newTestDeps).
//
// It also keeps the developer's global and system git configuration out of
// every git process a test starts, for the whole test binary
// (testutil.IsolateGitProcess): the commands start git themselves (gc,
// repack, bundle, the two ends of a fetch or a push), from tests that run in
// parallel too, and what a developer configured must not change what a test
// observes.
func TestMain(m *testing.M) {
	cli.SetTestDeps(func(closeIdle bool) (cli.Deps, func()) {
		process := wire.NewProcess(wire.WithClock(&testClock))
		process.Core.Git.SetClosePackFilesWhenIdle(closeIdle)
		return process.Deps(), process.Core.Close
	})
	if err := testutil.IsolateGitProcess(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}
