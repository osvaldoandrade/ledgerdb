package platform

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// LogFormat names a format of log records, as --log-format and
// LEDGERDB_LOG_FORMAT spell it.
type LogFormat string

// The log formats: slog's key=value text, the default, and one JSON object
// per record.
const (
	LogFormatText LogFormat = "text"
	LogFormatJSON LogFormat = "json"
)

// NewLogHandler returns the handler of a logger that writes records of
// levelValue and above to out, in formatValue. It installs nothing: the
// process keeps its default logger. The requests of a resident process and
// the lines of a REPL get their logger this way (slog.New of the handler),
// so that none of them replaces the logger of the process it runs in.
//
// Guarantees: records carry the keys time, level and msg first, then their
// attributes, without the source location.
// Errors: ParseLogLevel's, then ParseLogFormat's, as they are: the level is
// checked first.
// Concurrency: pure but for out, which the handler writes to under a lock of
// its own; safe from any goroutine.
// Why the handler and not the logger: the composition root hands it to the
// CLI through a method, and a method that named *slog.Logger would make the
// linker keep every exported method of that type in every binary.
//
// Time: O(n) | Space: O(n), where n is len(levelValue) + len(formatValue)
// (see ParseLogLevel and ParseLogFormat).
func NewLogHandler(levelValue, formatValue string, out io.Writer) (slog.Handler, error) {
	level, err := ParseLogLevel(levelValue)
	if err != nil {
		return nil, err
	}
	format, err := ParseLogFormat(formatValue)
	if err != nil {
		return nil, err
	}
	handlerOpts := &slog.HandlerOptions{Level: level}
	if format == LogFormatJSON {
		return slog.NewJSONHandler(out, handlerOpts), nil
	}
	return slog.NewTextHandler(out, handlerOpts), nil
}

// ConfigureLogger returns the logger of NewLogHandler, installed as the
// default logger of the process (slog.SetDefault): what a process does
// once, for the invocation it was started for.
//
// Guarantees: NewLogHandler's. On an error nothing is installed and the
// default logger stays as it was.
// Errors: NewLogHandler's.
// Concurrency: safe from any goroutine; the default logger is the process's,
// so the last call wins.
// Why the default is installed at all: the code that logs through a logger
// it was handed (serve) does not need it, but the default stays read.
// slog.SetDefault also makes the standard log package write through the
// logger, at level info, and net/http (the server errors of the metrics
// endpoint of `index watch`), golang.org/x/crypto/ssh (its debug output)
// and the hook of a failed pack compaction log there; without it their
// lines would bypass --log-level and --log-format. A characterization test
// pins it. The CLI does the same with the handler its composition root
// hands it (RootOptions.logging of internal/cli), so no code of the module
// calls this function but its tests, which pin that effect here.
//
// Time: see NewLogHandler.
func ConfigureLogger(levelValue, formatValue string, out io.Writer) (*slog.Logger, error) {
	handler, err := NewLogHandler(levelValue, formatValue, out)
	if err != nil {
		return nil, err
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)
	return logger, nil
}

// ParseLogLevel returns the slog level that value names: debug, info, warn
// (or warning) and error, in any case and with surrounding white space;
// blank means info.
//
// Errors: an error that quotes any other value, trimmed and in lower case,
// together with the level info.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(value).
func ParseLogLevel(value string) (slog.Level, error) {
	value = strings.TrimSpace(strings.ToLower(value))
	switch value {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid log level %q", value)
	}
}

// ParseLogFormat returns the format value names: text or json, in any case
// and with surrounding white space; blank means text.
//
// Errors: an error that quotes any other value, trimmed and in lower case,
// together with the format text.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(value).
func ParseLogFormat(value string) (LogFormat, error) {
	value = strings.TrimSpace(strings.ToLower(value))
	switch value {
	case "", string(LogFormatText):
		return LogFormatText, nil
	case string(LogFormatJSON):
		return LogFormatJSON, nil
	default:
		return LogFormatText, fmt.Errorf("invalid log format %q", value)
	}
}
