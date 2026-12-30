package wire

import (
	"io"
	"log/slog"

	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// LogHandler implements cli.Logging: the handler of the logger of an
// invocation, built by the platform (platform.NewLogHandler) from the values
// of --log-level and --log-format, on the stream the command gives it. It
// installs nothing: the CLI makes the logger of the invocation of the
// process the default logger of the process, once, and keeps the others (of
// the requests of serve, of the lines of a REPL) to themselves.
//
// Errors: those of platform.NewLogHandler, as they are, the level checked
// before the format.
// Concurrency: builds a value of its own; safe from any goroutine.
//
// Time: see platform.NewLogHandler.
func (*Process) LogHandler(level, format string, out io.Writer) (slog.Handler, error) {
	return platform.NewLogHandler(level, format, out)
}
