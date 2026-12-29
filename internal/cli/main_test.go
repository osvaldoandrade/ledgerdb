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
	"os"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/wire"
)

// TestMain gives the tests of package cli the real adapters: every process
// they run commands in is one of the composition root, as the ledgerdb
// binary makes it (see pkg/ledgerdb.Execute). closeIdle tells the git
// runtime of a process to close its pack files whenever an operation
// releases them (see newTestDeps).
func TestMain(m *testing.M) {
	cli.SetTestDeps(func(closeIdle bool) (cli.Deps, func()) {
		process := wire.NewProcess()
		process.Git.SetClosePackFilesWhenIdle(closeIdle)
		return process.Deps(), process.Close
	})
	os.Exit(m.Run())
}
