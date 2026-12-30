// Package testutil holds the helpers the tests of several packages share:
// bounded waits, a line diff for failure messages, the comparison with a
// golden file, the isolation of a test from the developer's git
// configuration and from the temporary directory of the process.
//
// The packages below it hold what needs more than the standard library:
// fakes (clocks, id generators, codecs), memstore (a stream store in
// memory), gittest (bare repositories and the files of the git adapter),
// backupfix (the fixtures of backup archives) and apirender (the exported
// API of a package as text).
//
// It exists for tests only: no production package imports it or a package
// below it, which internal/archtest enforces (violation refuses every import
// of internal/testutil from a ring).
//
// Concurrency: no helper keeps state of its own; each says what it does to
// the process (environment variables) and therefore which tests may call it.
// Why a package and not _test.go files: Go shares no test helper between the
// tests of two packages, so each package would carry its own copy.
package testutil

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// waitLimit bounds every wait of WaitFor, WaitForValue and Receive: far more
// than any condition of a test needs, so that a machine busy with other work
// does not fail one, and little enough that a condition that never comes
// fails its test long before the timeout of the test binary would name
// every test at once.
const waitLimit = time.Minute

// WaitFor polls done until it reports true, and fails tb, naming what, when
// it has not within a minute.
//
// Guarantees: done is called from the calling goroutine only, at least once,
// and once more after a pause when the time is up, in case the whole process
// was stalled and the goroutine it waits for is only now getting to run.
// Why polling: the conditions it serves are states of another goroutine or
// of a file that offer no channel to wait on; where the code under test has
// a hook, a test waits on the hook instead.
//
// Time: O(w/δ · c) | Space: O(1), where w is the time until done reports
// true (a minute and a pause at most), δ the polling interval, which grows
// from 1 ms to 10 ms, and c the cost of one call of done.
func WaitFor(tb testing.TB, what string, done func() bool) {
	tb.Helper()
	WaitForValue(tb, what, func() (struct{}, bool) { return struct{}{}, done() })
}

// WaitForValue polls probe until it returns a value and true, returns that
// value, and fails tb, naming what, when none came within a minute.
//
// Guarantees: as WaitFor, of which it is the form for a condition that
// yields what the test goes on with (the address a server bound, the line a
// watcher wrote).
//
// Time: see WaitFor, with probe in the place of done.
func WaitForValue[T any](tb testing.TB, what string, probe func() (T, bool)) T {
	tb.Helper()
	deadline := time.Now().Add(waitLimit)
	for pause := time.Millisecond; ; pause = min(2*pause, 10*time.Millisecond) {
		if value, ok := probe(); ok {
			return value
		}
		if time.Now().After(deadline) {
			time.Sleep(100 * time.Millisecond)
			if value, ok := probe(); ok {
				return value
			}
			tb.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(pause)
	}
}

// WaitGroup waits for the goroutines of wg to end, and fails tb, naming
// what, when they have not within a minute (waitLimit): a goroutine that a
// bug blocks then fails its own test with what it waited for, instead of
// holding the whole test binary until its timeout. It is the bounded form of
// wg.Wait(), as Receive is that of a receive.
//
// Guarantees: when it returns, every goroutine of wg has ended. When it
// fails tb, they have not, and the goroutine that watches wg stays behind
// with them until the process ends.
// Concurrency: called from the goroutine of the test (it may fail the
// test); wg is not added to meanwhile.
//
// Time: O(w) | Space: O(1), where w is the time the goroutines take, a
// minute at most: one goroutine, one channel and one timer.
func WaitGroup(tb testing.TB, what string, wg *sync.WaitGroup) {
	tb.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	Receive(tb, what, done)
}

// Receive returns the next value of ch, and fails tb, naming what, when none
// came within a minute (waitLimit): the bounded form of `<-ch` for a test
// that waits on a hook, on the end of a goroutine or on the result of a call
// it started. A closed channel yields the zero value at once, as a receive
// does.
//
// Concurrency: called from the goroutine of the test (it may fail the
// test).
//
// Time: O(w) | Space: O(1), where w is the time until a value comes, a
// minute at most: one timer.
func Receive[T any](tb testing.TB, what string, ch <-chan T) T {
	tb.Helper()
	timeout := time.NewTimer(waitLimit)
	defer timeout.Stop()
	var value T
	select {
	case value = <-ch:
	case <-timeout.C:
		tb.Fatalf("timed out waiting for %s", what)
	}
	return value
}

// diffLimit is the number of changed lines Diff lists before it only counts
// them: enough to see what changed, without burying the failure of a test
// under a file that changed everywhere.
const diffLimit = 60

// Diff lists the lines that differ between want, the pinned text, and got,
// the current one, for a failure message: "-" for a pinned line that is
// gone, "+" for a line that is new, in the order of the texts, each group
// of changes under the heading it belongs to.
//
// heading reports whether a line opens a block (a step of a transcript, a
// section of a page); the nearest one above a group of changes, in want, is
// printed before it with the number of the first changed line. A nil
// heading groups nothing: every group is printed under its line number.
//
// Guarantees: "" when want and got are equal; at most diffLimit changed
// lines, then how many more there are.
// Concurrency: pure but for heading; safe from any goroutine.
//
// Time: O(n + a·b) | Space: O(n + a·b), where n is the number of lines of
// want and got, and a and b those of each that lie between the prefix and
// the suffix they share (the table of the longest common subsequence).
func Diff(want, got string, heading func(line string) bool) string { //nolint:funlen // test support: the shared prefix, the LCS table and the walk back use the same indexes
	pinned := strings.Split(want, "\n")
	now := strings.Split(got, "\n")
	// The lines both share at the start and at the end need no comparison.
	start := 0
	for start < len(pinned) && start < len(now) && pinned[start] == now[start] {
		start++
	}
	endPinned, endNow := len(pinned), len(now)
	for endPinned > start && endNow > start && pinned[endPinned-1] == now[endNow-1] {
		endPinned--
		endNow--
	}
	a, b := pinned[start:endPinned], now[start:endNow]

	// lcs[i][j] is the length of the longest common subsequence of a[i:] and
	// b[j:].
	lcs := make([][]int32, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int32, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			switch {
			case a[i] == b[j]:
				lcs[i][j] = lcs[i+1][j+1] + 1
			case lcs[i+1][j] >= lcs[i][j+1]:
				lcs[i][j] = lcs[i+1][j]
			default:
				lcs[i][j] = lcs[i][j+1]
			}
		}
	}

	var out strings.Builder
	lines, lastBlock, inGroup := 0, "", false
	emit := func(sign string, index int, text string) {
		lines++
		if lines > diffLimit {
			return
		}
		if !inGroup {
			// The block this group of changes is in.
			block := fmt.Sprintf("line %d", index+1)
			for k := min(index, len(pinned)-1); heading != nil && k >= 0; k-- {
				if heading(pinned[k]) {
					block = fmt.Sprintf("%s (line %d)", pinned[k], index+1)
					break
				}
			}
			if block != lastBlock {
				fmt.Fprintf(&out, "  %s\n", block)
				lastBlock = block
			}
			inGroup = true
		}
		fmt.Fprintf(&out, "    %s %s\n", sign, text)
	}
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			inGroup = false
			i++
			j++
		case j == len(b) || (i < len(a) && lcs[i+1][j] >= lcs[i][j+1]):
			emit("-", start+i, a[i])
			i++
		default:
			emit("+", start+i, b[j])
			j++
		}
	}
	if lines > diffLimit {
		fmt.Fprintf(&out, "    ... %d more changed line(s)\n", lines-diffLimit)
	}
	return out.String()
}

// EqualText fails tb, naming what, unless got equals want: with the number
// of the first line that differs and both lines, quoted so that a difference
// in blanks or control characters shows, and then the whole of got, which
// reads better than two long texts side by side. The characterization tests
// of several packages compare the text they pin with it.
//
// Guarantees: it returns only when the texts are equal; otherwise it ends
// the test (tb.Fatalf), so it is called from the goroutine of the test.
//
// Time: O(g + w) | Space: O(g + w), where g and w are the lengths of got and
// want; equal texts cost one comparison and no allocation.
func EqualText(tb testing.TB, what, got, want string) {
	tb.Helper()
	if got == want {
		return
	}
	gotLines, wantLines := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(gotLines) || i < len(wantLines); i++ {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			tb.Fatalf("%s differs at line %d:\n got: %q\nwant: %q\n\nfull text:\n%s", what, i+1, g, w, got)
		}
	}
	tb.Fatalf("%s differs:\n%s", what, got)
}

// CheckGolden compares got with the golden file at path, or, when update is
// set, rewrites the file with got. It returns the pinned text and whether
// got equals it, and leaves the failure to its caller, which knows what the
// file pins and how to regenerate it.
//
// Guarantees: with update the file and its missing directories are written
// and the result is (got, true). Otherwise the file is only read; its CRLF
// line endings read as LF, because a Windows checkout may convert them.
// Errors: it fails tb when the file cannot be read (it names -update, the
// flag golden tests regenerate with) or written.
//
// Time: O(n) | Space: O(n), where n is the size of got and of the file.
func CheckGolden(tb testing.TB, path, got string, update bool) (want string, same bool) {
	tb.Helper()
	if update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			tb.Fatalf("create the directory of %s: %v", path, err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			tb.Fatalf("write %s: %v", path, err)
		}
		return got, true
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("read the golden file (create it with -update): %v", err)
	}
	want = strings.ReplaceAll(string(raw), "\r\n", "\n")
	return want, got == want
}

// IsolatedGitEnv keeps the developer's global and system git configuration
// out of a git process: GIT_CONFIG_GLOBAL is the null device (git reads it
// since 2.32; an older git ignores the variable and reads the file it always
// read) and GIT_CONFIG_NOSYSTEM is set. A test appends it to the environment
// of a git it starts itself, or of the runtime it gives the git adapter.
// Read-only.
var IsolatedGitEnv = []string{"GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1"}

// GitEnv returns the environment of the test process with IsolatedGitEnv set
// over it: what a test hands a git process, or a runtime of the git adapter,
// that must not read the developer's configuration. The environment of the
// process is not touched, so a parallel test may call it.
//
// Time: O(v) | Space: O(v), where v is the number of variables.
func GitEnv() []string {
	return append(os.Environ(), IsolatedGitEnv...)
}

// RequireGitOnPath skips tb when no git binary is on PATH, and changes
// nothing else: for a test whose every git process gets its environment from
// the test (GitEnv, or a runtime of the git adapter), which may therefore be
// parallel.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH,
// which exec.LookPath searches.
func RequireGitOnPath(tb testing.TB) {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
}

// RequireGit skips tb when no git binary is on PATH and keeps the
// developer's global and system git configuration out of every git process
// the test starts, whoever starts it (the code under test, go-git's file
// transport, the test itself): it sets IsolatedGitEnv in the environment of
// the process until the test ends.
//
// Requires: a test that is not parallel, and has no parallel parent: it sets
// the environment with tb.Setenv, which panics otherwise.
// Why the whole process: a command of the CLI or a client of the SDK starts
// git from inside the code under test, where no test can hand it an
// environment; what a developer configured (a commit template, hooks, gc or
// fsync settings, a credential helper) would otherwise decide what such a
// test writes and how long it takes.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH
// (see RequireGitOnPath).
func RequireGit(tb testing.TB) {
	tb.Helper()
	RequireGitOnPath(tb)
	for _, kv := range IsolatedGitEnv {
		key, value, _ := strings.Cut(kv, "=")
		tb.Setenv(key, value)
	}
}

// IsolateGitProcess is RequireGit's isolation for a whole test binary: it
// sets IsolatedGitEnv in the environment of the process, for good. A
// TestMain calls it before the tests run when the tests of its package let
// the code under test start git from many of them, parallel ones included,
// which no per-test Setenv could serve.
//
// Errors: that of os.Setenv, which fails only on a malformed variable.
//
// Time: O(1) | Space: O(1).
func IsolateGitProcess() error {
	for _, kv := range IsolatedGitEnv {
		key, value, _ := strings.Cut(kv, "=")
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("isolate git: %w", err)
		}
	}
	return nil
}

// IsolateTemp points the temporary directory of the process at a new
// directory of the test and returns it, so that whatever the code under test
// creates with os.MkdirTemp("", ...) or os.CreateTemp("", ...) lands under
// t.TempDir: a test can then prove that nothing is written there, or left
// behind. Call it on the test that runs the operation; a subtest started
// afterwards would create its own temporary root inside the returned
// directory.
//
// Requires: a test that is not parallel: it sets TMPDIR, TMP and TEMP with
// t.Setenv until the test ends.
//
// Time: O(1), one temporary directory | Space: O(1).
func IsolateTemp(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, base)
	}
	return base
}
