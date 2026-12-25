// Package platform holds the driven adapters that serve the whole process
// rather than one use case: RealClock, the clock behind the Clock ports of
// the use cases, and the logger (ConfigureLogger, with ParseLogLevel and
// ParseLogFormat for --log-level and --log-format), which the CLI configures
// before a command runs.
//
// Invariants: the package keeps no state of its own. Its one effect on the
// process is ConfigureLogger's: the logger it builds becomes log/slog's
// default, and the standard log package writes through it, so code that
// logs through either follows the flags. The characterization tests pin the
// flag values, the error texts, the shape of a log line and that effect.
//
// Concurrency: RealClock is safe for concurrent use. ConfigureLogger
// replaces process-wide defaults, so it belongs at start-up, before the
// goroutines that log.
//
// Why apart from internal/infra: the layer rules let the CLI, a driving
// adapter, import this package for its logger, and no package of
// internal/infra.
package platform
