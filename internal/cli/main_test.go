package cli_test

import (
	"os"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/wire"
)

// TestMain gives the tests of package cli the real adapters: every process
// they run commands in is one of the composition root, as the ledgerdb
// binary makes it (see pkg/ledgerdb.Execute).
func TestMain(m *testing.M) {
	cli.SetTestDeps(func(closeIdle bool) (cli.Deps, func()) {
		process := wire.NewProcess()
		process.Git.SetClosePackFilesWhenIdle(closeIdle)
		return process.Deps(), process.Close
	})
	os.Exit(m.Run())
}
