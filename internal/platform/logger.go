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

// ConfigureLogger returns a logger that writes records of levelValue and
// above to out, in formatValue, and installs it as the default logger of the
// process (slog.SetDefault).
//
// Guarantees: records carry the keys time, level and msg first, then their
// attributes, without the source location. On an error nothing is installed
// and the default logger stays as it was.
// Errors: ParseLogLevel's, then ParseLogFormat's, as they are: the level is
// checked first.
// Concurrency: safe from any goroutine; the default logger is the process's,
// so the last call wins.
// Why it still installs the default: the CLI passes the logger it gets to
// what logs (serve), but the default stays read. slog.SetDefault also makes
// the standard log package write through the logger, at level info, and
// net/http (the server errors of the metrics endpoint of `index watch`) and
// golang.org/x/crypto/ssh (its debug output) log there; without it their
// lines would bypass --log-level and --log-format. A characterization test
// pins it.
//
// Time: O(1) | Space: O(1).
func ConfigureLogger(levelValue, formatValue string, out io.Writer) (*slog.Logger, error) {
	level, err := ParseLogLevel(levelValue)
	if err != nil {
		return nil, err
	}
	format, err := ParseLogFormat(formatValue)
	if err != nil {
		return nil, err
	}

	handlerOpts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if format == LogFormatJSON {
		handler = slog.NewJSONHandler(out, handlerOpts)
	} else {
		handler = slog.NewTextHandler(out, handlerOpts)
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)
	return logger, nil
}

// ParseLogLevel returns the slog level that value names: debug, info, warn
// (or warning) and error, in any case and with surrounding white space;
// blank means info.
//
// Errors: `invalid log level "<value>"`, quoting value trimmed and in lower
// case, together with the level info.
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
// Errors: `invalid log format "<value>"`, quoting value trimmed and in lower
// case, together with the format text.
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
