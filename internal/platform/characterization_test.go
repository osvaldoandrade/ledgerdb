package platform

import (
	"bytes"
	"context"
	"errors"
	"log"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"
)

// keepGlobalLoggers puts back, when the test ends, the three pieces of
// process state ConfigureLogger replaces: slog's default logger and the
// writer and flags of the standard log package. The state is the process's,
// so a test that calls it must not run in parallel with another that logs or
// configures logging.
func keepGlobalLoggers(t *testing.T) {
	t.Helper()
	logger, writer, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
}

// logSample writes one record with an attribute of every common kind.
func logSample(logger *slog.Logger) {
	logger.Info("document stored",
		"collection", "users",
		"doc", "user 1",
		"attempt", 2,
		"took", 1500*time.Millisecond,
		"ok", true,
		slog.Group("request", slog.String("id", "r1")),
		"err", errors.New("boom"),
	)
}

// checkLogTime checks the time of a log line: it parses as RFC 3339, lies
// between the two readings taken around the call (the text format keeps
// milliseconds only), and carries the UTC offset of the local time zone, not
// UTC. A time that does not parse fails the test with t.Fatalf; the other
// checks report with t.Errorf.
func checkLogTime(t *testing.T, text string, before, after time.Time) {
	t.Helper()
	logged, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatalf("log time %q does not parse: %v", text, err)
	}
	if logged.Before(before.Truncate(time.Millisecond)) || logged.After(after) {
		t.Errorf("log time %v is not between %v and %v", logged, before, after)
	}
	_, offset := logged.Zone()
	if _, local := logged.Local().Zone(); offset != local {
		t.Errorf("log time %q has the UTC offset %d s, want the local one, %d s", text, offset, local)
	}
}

// TestLogFormatValues pins the two format names. They are the values of
// --log-format, so a refactor that renamed one would reject command lines
// and configuration that work today.
func TestLogFormatValues(t *testing.T) {
	if got, want := string(LogFormatText), "text"; got != want {
		t.Errorf("LogFormatText = %q, want %q", got, want)
	}
	if got, want := string(LogFormatJSON), "json"; got != want {
		t.Errorf("LogFormatJSON = %q, want %q", got, want)
	}
}

// TestParseLogLevelExactErrors pins the level parser of --log-level: the four
// names plus "warning", in any case and with surrounding white space, the
// empty value meaning info, and for anything else the error `invalid log
// level "<value>"`, which quotes the value after trimming and lower-casing,
// not as it was typed, and comes with the level info. Numbers and slog's own
// "INFO+2" notation are not accepted. A refactor that delegated to
// slog.Level.UnmarshalText would accept other spellings and report other
// errors; one that echoed the raw value would change the message.
func TestParseLogLevelExactErrors(t *testing.T) {
	tests := []struct {
		in      string
		want    slog.Level
		wantErr string
	}{
		{in: "", want: slog.LevelInfo},
		{in: "   ", want: slog.LevelInfo},
		{in: "info", want: slog.LevelInfo},
		{in: "INFO", want: slog.LevelInfo},
		{in: " Info ", want: slog.LevelInfo},
		{in: "debug", want: slog.LevelDebug},
		{in: "DEBUG", want: slog.LevelDebug},
		{in: "\tdebug\n", want: slog.LevelDebug},
		{in: "warn", want: slog.LevelWarn},
		{in: "warn ", want: slog.LevelWarn},
		{in: "warning", want: slog.LevelWarn},
		{in: "WARNING", want: slog.LevelWarn},
		{in: "error", want: slog.LevelError},
		{in: "ERROR", want: slog.LevelError},
		{in: "bad", want: slog.LevelInfo, wantErr: `invalid log level "bad"`},
		{in: "  BAD  ", want: slog.LevelInfo, wantErr: `invalid log level "bad"`},
		{in: "err", want: slog.LevelInfo, wantErr: `invalid log level "err"`},
		{in: "trace", want: slog.LevelInfo, wantErr: `invalid log level "trace"`},
		{in: "fatal", want: slog.LevelInfo, wantErr: `invalid log level "fatal"`},
		{in: "information", want: slog.LevelInfo, wantErr: `invalid log level "information"`},
		{in: "verbose", want: slog.LevelInfo, wantErr: `invalid log level "verbose"`},
		{in: "notice", want: slog.LevelInfo, wantErr: `invalid log level "notice"`},
		{in: "critical", want: slog.LevelInfo, wantErr: `invalid log level "critical"`},
		{in: "off", want: slog.LevelInfo, wantErr: `invalid log level "off"`},
		{in: "none", want: slog.LevelInfo, wantErr: `invalid log level "none"`},
		{in: "all", want: slog.LevelInfo, wantErr: `invalid log level "all"`},
		{in: "in fo", want: slog.LevelInfo, wantErr: `invalid log level "in fo"`},
		{in: "0", want: slog.LevelInfo, wantErr: `invalid log level "0"`},
		{in: "-4", want: slog.LevelInfo, wantErr: `invalid log level "-4"`},
		{in: "INFO+2", want: slog.LevelInfo, wantErr: `invalid log level "info+2"`},
	}
	for _, tc := range tests {
		got, err := ParseLogLevel(tc.in)
		if got != tc.want {
			t.Errorf("ParseLogLevel(%q) = %v, want %v", tc.in, got, tc.want)
		}
		if text := errorText(err); text != tc.wantErr {
			t.Errorf("ParseLogLevel(%q) error = %q, want %q", tc.in, text, tc.wantErr)
		}
	}
}

// TestParseLogFormatExactErrors pins the format parser of --log-format:
// "text" and "json" in any case and with surrounding white space, the empty
// value meaning text, and for anything else the error `invalid log format
// "<value>"`, quoting the trimmed, lower-cased value, together with the
// format text. A refactor that added a format, made the match case sensitive
// or echoed the raw value would change which command lines work and what
// they print.
func TestParseLogFormatExactErrors(t *testing.T) {
	tests := []struct {
		in      string
		want    LogFormat
		wantErr string
	}{
		{in: "", want: LogFormatText},
		{in: "  ", want: LogFormatText},
		{in: "text", want: LogFormatText},
		{in: "TEXT", want: LogFormatText},
		{in: " Text ", want: LogFormatText},
		{in: "json", want: LogFormatJSON},
		{in: "JSON", want: LogFormatJSON},
		{in: " json\n", want: LogFormatJSON},
		{in: "bad", want: LogFormatText, wantErr: `invalid log format "bad"`},
		{in: "  BAD  ", want: LogFormatText, wantErr: `invalid log format "bad"`},
		{in: "logfmt", want: LogFormatText, wantErr: `invalid log format "logfmt"`},
		{in: "yaml", want: LogFormatText, wantErr: `invalid log format "yaml"`},
		{in: "txt", want: LogFormatText, wantErr: `invalid log format "txt"`},
		{in: "plain", want: LogFormatText, wantErr: `invalid log format "plain"`},
		{in: "console", want: LogFormatText, wantErr: `invalid log format "console"`},
		{in: "pretty", want: LogFormatText, wantErr: `invalid log format "pretty"`},
		{in: "js on", want: LogFormatText, wantErr: `invalid log format "js on"`},
	}
	for _, tc := range tests {
		got, err := ParseLogFormat(tc.in)
		if got != tc.want {
			t.Errorf("ParseLogFormat(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if text := errorText(err); text != tc.wantErr {
			t.Errorf("ParseLogFormat(%q) error = %q, want %q", tc.in, text, tc.wantErr)
		}
	}
}

// TestConfigureLoggerTextLine pins the shape of a line in the text format,
// the default: slog's key=value form with the keys time, level and msg first,
// then the attributes in the order given, a value quoted only when it needs
// it, a duration as text, a group flattened to group.key, the time in the
// local zone with milliseconds, no source location, and one line per record.
// The format is chosen by its name in any case. Operators read and grep these
// lines, so a refactor that built the handler with other options (AddSource,
// a ReplaceAttr that renames keys or changes the time) or wrote its own
// format would change them.
func TestConfigureLoggerTextLine(t *testing.T) {
	keepGlobalLoggers(t)
	line := regexp.MustCompile(`^time=(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}(?:Z|[+-]\d{2}:\d{2})) level=INFO msg="document stored" collection=users doc="user 1" attempt=2 took=1.5s ok=true request.id=r1 err=boom\n$`)
	for _, format := range []string{"text", "", " TEXT "} {
		var out bytes.Buffer
		logger, err := ConfigureLogger("info", format, &out)
		if err != nil {
			t.Fatalf("ConfigureLogger(info, %q) error = %v", format, err)
		}
		before := time.Now()
		logSample(logger)
		after := time.Now()

		match := line.FindStringSubmatch(out.String())
		if match == nil {
			t.Fatalf("format %q wrote\n%q\nwant a line like\n%s", format, out.String(), line)
		}
		checkLogTime(t, match[1], before, after)
	}
}

// TestConfigureLoggerJSONLine pins the shape of a line in the JSON format:
// one object per line with the keys time, level and msg first, then the
// attributes in the order given, a duration as a number of nanoseconds, a
// group as a nested object, an error as its text, the time in the local zone
// with its fraction, and no source location. Log collectors parse these
// lines by key, so a refactor that renamed a key, changed the order of the
// first three or the type of a value would break them.
func TestConfigureLoggerJSONLine(t *testing.T) {
	keepGlobalLoggers(t)
	line := regexp.MustCompile(`^\{"time":"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2}))","level":"INFO","msg":"document stored","collection":"users","doc":"user 1","attempt":2,"took":1500000000,"ok":true,"request":\{"id":"r1"\},"err":"boom"\}\n$`)
	for _, format := range []string{"json", " JSON "} {
		var out bytes.Buffer
		logger, err := ConfigureLogger("info", format, &out)
		if err != nil {
			t.Fatalf("ConfigureLogger(info, %q) error = %v", format, err)
		}
		before := time.Now()
		logSample(logger)
		after := time.Now()

		match := line.FindStringSubmatch(out.String())
		if match == nil {
			t.Fatalf("format %q wrote\n%q\nwant a line like\n%s", format, out.String(), line)
		}
		checkLogTime(t, match[1], before, after)
	}
}

// TestConfigureLoggerLevelFilter pins which records each --log-level lets
// through, in both formats: the level is a minimum, exactly at slog's value
// for the name (one below it is already dropped), the empty level means
// info, and "warning" is "warn". A refactor that mapped a name to another
// threshold would flood or silence the logs of every deployment.
func TestConfigureLoggerLevelFilter(t *testing.T) {
	keepGlobalLoggers(t)
	levelOf := regexp.MustCompile(`level=(\w+)|"level":"(\w+)"`)
	tests := []struct {
		level   string
		minimum slog.Level
		want    string
	}{
		{"debug", slog.LevelDebug, "DEBUG INFO WARN ERROR"},
		{"info", slog.LevelInfo, "INFO WARN ERROR"},
		{"", slog.LevelInfo, "INFO WARN ERROR"},
		{"warn", slog.LevelWarn, "WARN ERROR"},
		{"warning", slog.LevelWarn, "WARN ERROR"},
		{"error", slog.LevelError, "ERROR"},
		{" ERROR ", slog.LevelError, "ERROR"},
	}
	for _, tc := range tests {
		for _, format := range []string{"text", "json"} {
			var out bytes.Buffer
			logger, err := ConfigureLogger(tc.level, format, &out)
			if err != nil {
				t.Fatalf("ConfigureLogger(%q, %s) error = %v", tc.level, format, err)
			}
			logger.Debug("d")
			logger.Info("i")
			logger.Warn("w")
			logger.Error("e")

			var levels []string
			for _, match := range levelOf.FindAllStringSubmatch(out.String(), -1) {
				levels = append(levels, match[1]+match[2])
			}
			if got := strings.Join(levels, " "); got != tc.want {
				t.Errorf("level %q, format %s: wrote the levels %q, want %q", tc.level, format, got, tc.want)
			}
			if lines := strings.Count(out.String(), "\n"); lines != len(levels) {
				t.Errorf("level %q, format %s: %d lines for %d records", tc.level, format, lines, len(levels))
			}
			ctx := context.Background()
			if !logger.Enabled(ctx, tc.minimum) || logger.Enabled(ctx, tc.minimum-1) {
				t.Errorf("level %q, format %s: the minimum is not exactly %v", tc.level, format, tc.minimum)
			}
		}
	}
}

// TestConfigureLoggerBecomesTheProcessDefault pins the side effect of
// ConfigureLogger: the logger it returns is installed as slog's default, so
// code that calls slog.Info, and code that still uses the standard log
// package, write through it, to the same writer, in the same format and
// under the same level. The log package's lines arrive at level info without
// its own timestamp (its flags are set to 0), and are dropped when the level
// is above info. A second call replaces the first. The default is read
// whatever logger the commands are handed: the standard log package writes
// through it, and net/http and golang.org/x/crypto/ssh log there (see
// ConfigureLogger). An invocation that is not the one of its process builds
// its logger on NewLogHandler, which installs nothing
// (TestNewLogHandlerInstallsNothing).
func TestConfigureLoggerBecomesTheProcessDefault(t *testing.T) {
	keepGlobalLoggers(t)
	jsonLine := func(rest string) *regexp.Regexp {
		return regexp.MustCompile(`^\{"time":"[^"]+","level":"INFO","msg":` + rest + `\}$`)
	}

	var out bytes.Buffer
	logger, err := ConfigureLogger("info", "json", &out)
	if err != nil {
		t.Fatalf("ConfigureLogger error = %v", err)
	}
	if slog.Default() != logger {
		t.Fatalf("slog.Default() is not the logger ConfigureLogger returned")
	}
	if flags := log.Flags(); flags != 0 {
		t.Errorf("log.Flags() = %d, want 0", flags)
	}
	slog.Info("through slog", "n", 1)
	slog.Debug("dropped")
	log.Print("through the log package")

	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("wrote %d lines, want 2:\n%s", len(lines), out.String())
	}
	if want := jsonLine(`"through slog","n":1`); !want.MatchString(lines[0]) {
		t.Errorf("slog.Info wrote %q, want a line like %s", lines[0], want)
	}
	if want := jsonLine(`"through the log package"`); !want.MatchString(lines[1]) {
		t.Errorf("log.Print wrote %q, want a line like %s", lines[1], want)
	}

	// A second call replaces the first: new writer, new format, new level.
	var second bytes.Buffer
	warnLogger, err := ConfigureLogger("warn", "text", &second)
	if err != nil {
		t.Fatalf("second ConfigureLogger error = %v", err)
	}
	if slog.Default() != warnLogger {
		t.Fatalf("slog.Default() is not the logger of the second call")
	}
	out.Reset()
	log.Print("dropped: the log package writes at level info")
	slog.Info("dropped")
	slog.Warn("kept")
	if out.Len() != 0 {
		t.Errorf("the first writer still got %q", out.String())
	}
	if want := regexp.MustCompile(`^time=\S+ level=WARN msg=kept\n$`); !want.MatchString(second.String()) {
		t.Errorf("the second writer got %q, want a line like %s", second.String(), want)
	}
}

// TestNewLogHandlerInstallsNothing checks the logger of an invocation that
// is not the one of its process (a request of serve, a line of the REPL):
// built on the handler of NewLogHandler, it writes to its own stream, at its
// own level and in its own format, and the default logger of the process,
// with the standard log package behind it, stays as it was. Its errors are
// those of ConfigureLogger.
func TestNewLogHandlerInstallsNothing(t *testing.T) {
	keepGlobalLoggers(t)
	var process bytes.Buffer
	installed, err := ConfigureLogger("info", "text", &process)
	if err != nil {
		t.Fatalf("ConfigureLogger error = %v", err)
	}

	var request bytes.Buffer
	handler, err := NewLogHandler("warn", "json", &request)
	if err != nil {
		t.Fatalf("NewLogHandler error = %v", err)
	}
	if slog.Default() != installed {
		t.Fatalf("NewLogHandler replaced the default logger")
	}
	logger := slog.New(handler)
	logger.Info("dropped: below the level of the request")
	logger.Warn("to the request", "n", 1)
	slog.Info("to the process")
	log.Print("through the log package")

	if want := regexp.MustCompile(`^\{"time":"[^"]+","level":"WARN","msg":"to the request","n":1\}\n$`); !want.MatchString(request.String()) {
		t.Errorf("the logger of the request wrote %q, want a line like %s", request.String(), want)
	}
	if lines := strings.Split(strings.TrimSuffix(process.String(), "\n"), "\n"); len(lines) != 2 ||
		!strings.HasSuffix(lines[0], `level=INFO msg="to the process"`) || !strings.HasSuffix(lines[1], `level=INFO msg="through the log package"`) {
		t.Errorf("the default logger wrote %q, want the two records of the process", process.String())
	}

	if handler, err := NewLogHandler("loud", "xml", &request); handler != nil || errorText(err) != `invalid log level "loud"` {
		t.Errorf("NewLogHandler with a bad level = %v, %v; want no handler and the error of the level", handler, err)
	}
	if handler, err := NewLogHandler("info", "xml", &request); handler != nil || errorText(err) != `invalid log format "xml"` {
		t.Errorf("NewLogHandler with a bad format = %v, %v; want no handler and the error of the format", handler, err)
	}
}

// TestConfigureLoggerRejectsBadSettings pins what happens when a setting is
// invalid: no logger, the parser's error as it is, the level checked before
// the format, nothing written, and the default logger left as it was. The
// CLI prints this error and exits, so a refactor that wrapped it, checked the
// format first, or installed a fallback logger before failing would change
// the message or the state the process is left in.
func TestConfigureLoggerRejectsBadSettings(t *testing.T) {
	keepGlobalLoggers(t)
	before := slog.Default()
	tests := []struct {
		name    string
		level   string
		format  string
		wantErr string
	}{
		{"bad level", "loud", "json", `invalid log level "loud"`},
		{"bad format", "info", "xml", `invalid log format "xml"`},
		{"both bad: the level is reported", "loud", "xml", `invalid log level "loud"`},
		{"the level is echoed trimmed and in lower case", "  LOUD ", "text", `invalid log level "loud"`},
		{"the format is echoed trimmed and in lower case", "info", " XML\n", `invalid log format "xml"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			logger, err := ConfigureLogger(tc.level, tc.format, &out)
			if logger != nil {
				t.Errorf("logger = %v, want nil", logger)
			}
			if text := errorText(err); text != tc.wantErr {
				t.Errorf("error = %q, want %q", text, tc.wantErr)
			}
			if slog.Default() != before {
				t.Errorf("the default logger was replaced")
			}
			if out.Len() != 0 {
				t.Errorf("wrote %q", out.String())
			}
		})
	}
}

// TestRealClockNowIsTheWallClockInUTC pins the production clock: Now is the
// current wall clock time, in UTC. Transactions take their timestamp from it,
// new manifests their creation time and maintenance runs their start and end,
// so a refactor that returned local time would change the zone those times
// carry, and one that returned a cached or truncated time would give
// transactions written close together the same timestamp.
func TestRealClockNowIsTheWallClockInUTC(t *testing.T) {
	before := time.Now()
	got := RealClock{}.Now()
	after := time.Now()

	if got.Location() != time.UTC {
		t.Errorf("Now() location = %v, want UTC", got.Location())
	}
	if got.Before(before) || got.After(after) {
		t.Errorf("Now() = %v, want a time between %v and %v", got, before, after)
	}
}

// errorText returns the text of err, or "" for a nil error, so a table can
// hold the expected text of both outcomes in one column.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
