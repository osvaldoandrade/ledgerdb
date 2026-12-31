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
// Guarantees: the invocation reads the arguments, the standard streams and
// the environment of the process. It hands its logger to the composition
// root, and installs it as the default logger of the process (log/slog, and
// the standard log package behind it), once, in the pre-run of the command
// it runs; a program that embeds the CLI finds that logger installed when
// Execute returns.
// Concurrency: one call at a time per process (see cli.Execute).
//
// Time: O(1) | Space: O(1) here, plus the command it runs.
func Execute() int {
	process := wire.NewProcess()
	defer process.Core.Close()
	return cli.Execute(process.Deps())
}
