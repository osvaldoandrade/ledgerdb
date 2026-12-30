// Package platform holds the driven adapters that serve the whole process
// rather than one use case: RealClock and MonotonicClock, the clocks behind
// the Clock ports of the use cases; the logger (NewLogHandler and
// ConfigureLogger, with ParseLogLevel and ParseLogFormat for --log-level and
// --log-format), which the composition root of the CLI hands to its
// commands; and the file primitives the adapters that write files share
// (atomicfile.go): WriteFileAtomic and OverwriteFilesAtomic, which replace a
// file, or several, by rename, SyncDir, and Persist, which says at which
// moments such a write flushes; and the retry of a file operation that
// Windows refuses while another handle holds the file (sharing.go:
// RetrySharing and the helpers over it).
//
// Invariants: the package keeps no state of its own. Its one effect on the
// process is ConfigureLogger's: the logger it builds becomes log/slog's
// default, and the standard log package writes through it, so code that
// logs through either follows the flags; NewLogHandler builds the handler of
// the same logger and installs nothing. The characterization tests pin the flag values, the
// error texts, the shape of a log line and that effect. A file is written
// and flushed only as the Persist its caller hands over says.
//
// Concurrency: the clocks are safe for concurrent use. ConfigureLogger
// replaces process-wide defaults, so it belongs at start-up, before the
// goroutines that log. The file primitives share no state; two writers of
// one file are serialized by their callers.
//
// Contexts: the file primitives take none, and that is the one exemption
// from the rule that I/O takes a context. Each is a bounded number of
// system calls on one small file or one directory, and the retry of a
// sharing violation sleeps 631 ms at most, on Windows only: there is no
// point in the middle of one at which stopping would leave less behind than
// finishing. A caller that must stop consults its context between two of
// them.
//
// Why apart from internal/infra: what is here belongs to no adapter of one
// port. The composition roots hand the clock and the logger to whoever asks
// for them, and the git adapter and the backup adapter write their files
// with the same primitives without importing each other.
package platform
