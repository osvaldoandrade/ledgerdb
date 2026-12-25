package ledgerdb

import (
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/wire"
)

// Execute runs the LedgerDB CLI entrypoint: one invocation with the process
// arguments and standard streams, and returns the exit code the process ends
// with.
//
// It makes the composition root of the process (internal/wire), hands its
// dependencies to the CLI and closes it when the invocation ends, so that no
// repository file stays open after it, which Windows needs to delete one.
//
// Concurrency: one call at a time per process (see cli.Execute).
//
// Time: O(1) | Space: O(1) here, plus the command it runs.
func Execute() int {
	process := wire.NewProcess()
	defer process.Close()
	return cli.Execute(process.Deps())
}
