package cli

import (
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"
)

// The escape sequences of the text styles: bold or dim, and a foreground
// colour of the 256-colour palette. A styled text ends with ansiReset.
const (
	ansiReset   = "\x1b[0m"
	ansiBold    = "\x1b[1m"
	ansiDim     = "\x1b[2m"
	ansiRed     = "\x1b[38;5;196m"
	ansiGreen   = "\x1b[38;5;82m"
	ansiYellow  = "\x1b[38;5;214m"
	ansiMagenta = "\x1b[38;5;201m"
	ansiCyan    = "\x1b[38;5;51m"
)

// renderer styles the text output of a command: with colour on, each style
// wraps a text in its escape sequences; with colour off, every style returns
// the text unchanged, so the same code writes for a terminal and for a
// program.
//
// Invariants: color is decided once per output stream (newRenderer); the zero
// renderer writes without colour.
// Concurrency: a plain value; safe from any goroutine.
type renderer struct {
	color bool
}

// newRenderer returns the renderer of the output stream out, in colour when
// colorEnabled says so, in the environment env reads.
//
// Time: O(1) | Space: O(1), plus one stat system call when out is a file.
func newRenderer(out io.Writer, asJSON bool, env func(string) string) renderer {
	return renderer{color: colorEnabled(out, asJSON, env)}
}

// colorEnabled reports whether the text written to out is coloured: only
// when out is a terminal (a file that is a character device, with TERM set
// and not "dumb"), never with --json, and never when NO_COLOR is set to
// anything but blanks (https://no-color.org). env reads the two variables:
// the environment of the invocation (invocation.Env).
//
// Requires: env is not nil when out is a file and asJSON is false; it is
// not called otherwise.
// Concurrency: as safe as env; safe from any goroutine for the environment
// of a process.
// Why only a terminal: a pipe, a file or a buffer (serve, the tests) is read
// by a program, which escape sequences would confuse.
//
// Time: O(1) | Space: O(1), plus one stat system call when out is a file.
func colorEnabled(out io.Writer, asJSON bool, env func(string) string) bool {
	file, ok := out.(*os.File)
	if asJSON || !ok || strings.TrimSpace(env("NO_COLOR")) != "" {
		return false
	}
	info, err := file.Stat()
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	term := strings.TrimSpace(env("TERM"))
	return term != "" && term != "dumb"
}

// spinnerEnabled reports whether a spinner is drawn on out while a command
// works: under the same conditions as colour (colorEnabled), so that a
// program that reads the output sees neither.
//
// Why a name of its own: the commands ask for the spinner and for colour
// separately, which keeps either rule free to change alone.
//
// Time: O(1) | Space: O(1), plus one stat system call when out is a file.
func spinnerEnabled(out io.Writer, asJSON bool, env func(string) string) bool {
	return colorEnabled(out, asJSON, env)
}

// wrap returns value between the escape sequence code and the reset
// sequence, or value unchanged when colour is off or value is empty: an
// empty text gets no sequences, which would print nothing.
//
// Time: O(n) | Space: O(n) with colour on, where n is len(value).
func (r renderer) wrap(code, value string) string {
	if !r.color || value == "" {
		return value
	}
	return code + value + ansiReset
}

// key styles the key of a "key: value" line and a heading: bold cyan.
func (r renderer) key(value string) string { return r.wrap(ansiBold+ansiCyan, value) }

// ok styles a success: bold green.
func (r renderer) ok(value string) string { return r.wrap(ansiBold+ansiGreen, value) }

// warn styles a warning, or what deserves a look: bold yellow.
func (r renderer) warn(value string) string { return r.wrap(ansiBold+ansiYellow, value) }

// err styles a failure: bold red.
func (r renderer) err(value string) string { return r.wrap(ansiBold+ansiRed, value) }

// accent styles what a command is busy with, or a name to notice: bold
// magenta.
func (r renderer) accent(value string) string { return r.wrap(ansiBold+ansiMagenta, value) }

// dim styles a secondary detail: dim.
func (r renderer) dim(value string) string { return r.wrap(ansiDim, value) }

// wordStyles is the one table of the words the text output styles by what
// they say: the status of a doctor check ("ok", "warn", "critical"), of a
// maintenance run and of each of its steps ("ok", "failed", "skipped"), and
// the operation of a transaction ("put", "patch", "merge", "delete"). The
// words are those of doctorapp.Status, domain.MaintenanceOK and
// MaintenanceFailed, maintenanceapp.StepOK, StepSkipped and StepFailed, and
// domain.TxOp.String.
//
// Invariants: never written. An array of constants and method expressions,
// so the linker lays it out and nothing runs for it at start-up.
var wordStyles = [...]struct {
	word  string
	style func(renderer, string) string
}{
	{"ok", renderer.ok},
	{"warn", renderer.warn},
	{"critical", renderer.err},
	{"failed", renderer.err},
	{"skipped", renderer.dim},
	{"put", renderer.ok},
	{"patch", renderer.warn},
	{"merge", renderer.accent},
	{"delete", renderer.err},
}

// styled returns text in the style wordStyles gives word, or in fallback for
// a word the table does not have. text is what is printed for word: the
// word itself, or the word padded to its column, so that the padding is
// counted before the escape sequences are added and the columns of a
// terminal stay aligned.
//
// Time: O(w + n) | Space: O(n) with colour on, where w is the number of
// words of the table and n is len(text).
func (r renderer) styled(word, text string, fallback func(renderer, string) string) string {
	for _, s := range wordStyles {
		if s.word == word {
			return s.style(r, text)
		}
	}
	return fallback(r, text)
}

// bar returns a progress bar of width cells between brackets ("[===---]"),
// the share ratio of them filled with "=", rounded to the nearest cell, and
// the rest with "-". ratio is clamped to [0, 1]; a width of 0 or less draws
// 20 cells. A bar carries no colour.
//
// Requires: ratio is not NaN; the callers divide by a total they checked is
// not 0.
//
// Time: O(w) | Space: O(w), where w is the number of cells.
func (renderer) bar(width int, ratio float64) string {
	if width <= 0 {
		width = 20
	}
	filled := int(math.Round(min(max(ratio, 0), 1) * float64(width)))
	return "[" + strings.Repeat("=", filled) + strings.Repeat("-", width-filled) + "]"
}

// withSpinner runs fn and returns its error. With enabled, it draws a spinner
// on out while fn runs: every 120ms a carriage return, the next of the frames
// | / - \, a space and label; once fn returned, a carriage return and the
// sequence that erases the line, so that what the command prints next starts
// on a clean line.
//
// Requires: with enabled, out is a terminal (spinnerEnabled) and label holds
// no newline.
// Concurrency: fn runs on a goroutine of its own, which withSpinner owns and
// whose end it always awaits; only withSpinner writes to out meanwhile.
// Why no context: fn works under the context of its command and returns soon
// once it is cancelled. Returning before fn would leave it running with
// nobody to await it, and a frame on the line the command writes next; a
// loop that also waited for a context would spin once it is done.
//
// Time: O(t) | Space: O(1), where t is how long fn runs: one frame per 120ms.
func withSpinner(out io.Writer, enabled bool, label string, fn func() error) error {
	if !enabled {
		return fn()
	}
	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()

	frames := []string{"|", "/", "-", "\\"}
	ticker := time.NewTicker(120 * time.Millisecond)
	defer ticker.Stop()
	for frame := 0; ; frame++ {
		select {
		case err := <-done:
			_, _ = io.WriteString(out, "\r\x1b[2K")
			return err
		case <-ticker.C:
			_, _ = fmt.Fprintf(out, "\r%s %s", frames[frame%len(frames)], label)
		}
	}
}
