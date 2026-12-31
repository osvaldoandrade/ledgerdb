package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCharacterizationHelp pins the help cobra renders for the root command,
// for a command that only groups others (with --help, and when it is run
// without a subcommand) and for a command with flags of its own: the usage
// line, the list of commands with "completion" and "help", the flags with
// their defaults, and the global flags.
//
// The golden copy of the CLI reference (internal/tools/clidoc) pins the text
// of every command and flag; this pins how the CLI itself presents them. The
// order of the list is cobra's (by name), whatever the order of the table
// the commands are built from (CommandTree).
func TestCharacterizationHelp(t *testing.T) {
	charIsolate(t)
	// The help shows the defaults of a user with no variable set.
	t.Setenv("LEDGERDB_DURABILITY", "")
	tr := newCharTranscript(t, "help")
	root := tr.ok("the root command", "--help")
	tr.ok("a command group", "maintenance", "--help")
	tr.ok("a command with flags", "index", "sync", "--help")
	tr.ok("the help command", "help", "doc", "log")

	// The root command without arguments prints its help too.
	if bare := tr.invoke(); bare.Code != 0 || bare.Stderr != "" || bare.Stdout != root.Stdout {
		t.Errorf("no arguments: exit %d, stderr %q, stdout:\n%s\nwant the help of --help", bare.Code, bare.Stderr, bare.Stdout)
	}
	// So does a command group run without a subcommand. It loads the manifest
	// of --repo first (see TestCharacterizationDamagedManifest).
	group := tr.invoke("--repo", t.TempDir(), "maintenance")
	withFlag := tr.invoke("maintenance", "--help")
	if group.Code != 0 || group.Stderr != "" || group.Stdout != withFlag.Stdout {
		t.Errorf("a command group without a subcommand: exit %d, stderr %q, stdout:\n%s\nwant the help of --help:\n%s",
			group.Code, group.Stderr, group.Stdout, withFlag.Stdout)
	}
	tr.finish()
}

// charProcess runs Execute the way main does (through pkg/ledgerdb.Execute,
// on the dependencies of a process it closes afterwards): with the arguments
// in os.Args and the standard streams of the process, here replaced by
// files, and an empty stdin.
//
// Time: O(c) | Space: O(o), as charProcessWithInput.
func charProcess(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return charProcessWithInput(t, "", args...)
}

// charProcessWithInput is charProcess with input as the standard input. It
// returns the exit code and what the run wrote to stdout and stderr, and
// fails the test when a file of the streams cannot be made or read.
//
// Requires: a test that does not run in parallel with others: os.Args and
// the standard streams belong to the process, and are swapped for the run
// and restored after it.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its input and output.
func charProcessWithInput(t *testing.T, input string, args ...string) (int, string, string) {
	t.Helper()
	dir := t.TempDir()
	stdin, err := os.Open(charWriteFile(t, filepath.Join(dir, "stdin"), input))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close() }()
	stdout, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	savedArgs, savedIn, savedOut, savedErr := os.Args, os.Stdin, os.Stdout, os.Stderr
	os.Args, os.Stdin, os.Stdout, os.Stderr = append([]string{"ledgerdb"}, args...), stdin, stdout, stderr
	code := func() int {
		defer func() { os.Args, os.Stdin, os.Stdout, os.Stderr = savedArgs, savedIn, savedOut, savedErr }()
		deps, closeProcess := newTestDeps(false)
		defer closeProcess()
		return Execute(deps)
	}()
	if err := stdout.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stderr.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := os.ReadFile(stdout.Name())
	if err != nil {
		t.Fatal(err)
	}
	errOut, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	return code, string(out), string(errOut)
}

// TestCharacterizationExecute pins the entry point cmd/ledgerdb calls through
// pkg/ledgerdb: Execute reads the arguments of the process, writes results to
// its stdout and errors to its stderr, and returns the exit code instead of
// exiting. Output to a file carries no colour.
//
// Every other test runs invocations on buffers (cliInvokeForTest,
// executeArgs). main reaches this function through pkg/ledgerdb.Execute,
// which hands it the Deps of a process of the composition root, as
// charProcess does; whatever changes on that path, the process must still
// behave like this.
func TestCharacterizationExecute(t *testing.T) {
	charIsolate(t)
	repo := filepath.Join(t.TempDir(), "ledger")

	code, stdout, stderr := charProcess(t, "version")
	if want := "Version: " + charBuildVersion + "\nCommit: " + charBuildCommit + "\nDate: " + charBuildDate + "\n"; code != 0 || stdout != want || stderr != "" {
		t.Errorf("version: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "--version")
	if code != 0 || stdout != charBuildVersion+"\n" || stderr != "" {
		t.Errorf("--version: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "--repo", repo, "init", "--name", "demo")
	if code != 0 || stdout != "" || stderr != "" {
		t.Errorf("init: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "--repo", repo, "status")
	if code != 0 || !strings.HasPrefix(stdout, "Path: "+repo+"\nBare: true\nHead: (none)\nManifest: demo (v2)\n") || stderr != "" {
		t.Errorf("status: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "--repo", repo, "doc", "get", "tasks", "missing")
	if code != ExitNotFound || stdout != "" || stderr != "Error (not_found): document not found\n" {
		t.Errorf("doc get of a missing document: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "--repo", repo, "--json", "doc", "get", "tasks", "missing")
	if want := "{\n  \"code\": 3,\n  \"kind\": \"not_found\",\n  \"message\": \"document not found\",\n  \"retryable\": false\n}\n"; code != ExitNotFound || stdout != "" || stderr != want {
		t.Errorf("doc get --json of a missing document: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = charProcess(t, "nosuchcmd")
	if code != ExitInvalid || stdout != "" || stderr != "Error (validation): unknown command \"nosuchcmd\" for \"ledgerdb\"\n" {
		t.Errorf("an unknown command: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	// Without arguments the root command prints its help and succeeds.
	code, stdout, stderr = charProcess(t)
	if code != 0 || !strings.HasPrefix(stdout, "LedgerDB CLI\n\nUsage:\n  ledgerdb [command]\n") || stderr != "" {
		t.Errorf("no arguments: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}

	// serve on the streams of the process: requests on stdin, one response
	// line each on stdout and nothing else, exit 0 at the end of stdin.
	requests := `{"id":1,"args":["doc","put","tasks","t1","--payload","{\"title\": \"one\"}"]}` + "\n" +
		`{"id":2,"args":["doc","get","tasks","t1"]}` + "\n"
	code, stdout, stderr = charProcessWithInput(t, requests, "--repo", repo, "serve", "--stdio", "--auto-maintenance=false")
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if code != 0 || stderr != "" || len(lines) != 2 ||
		!strings.HasPrefix(lines[0], `{"id":1,"exit_code":0,"stdout":"Commit: `) ||
		lines[1] != `{"id":2,"exit_code":0,"stdout":"{\"title\":\"one\"}\n","stderr":""}` {
		t.Errorf("serve --stdio: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	// The interactive REPL reads the same standard input.
	code, stdout, stderr = charProcessWithInput(t, "doc get tasks t1\n\\q\n", "--repo", repo, "repl")
	if want := "LedgerDB REPL. Type \\h for help, \\q or exit to quit.\n" + repo + "> {\"title\":\"one\"}\n" + repo + "> "; code != 0 || stdout != want || stderr != "" {
		t.Errorf("repl: exit %d, stdout %q, stderr %q; want stdout %q", code, stdout, stderr, want)
	}
}

// TestCharacterizationColors pins the escape sequences of each style of the
// text output, the progress bar, and when colour and the spinner are on:
// only for a terminal (a character device, with TERM set and not "dumb"),
// never with --json, and never when NO_COLOR is set to anything.
//
// The tests capture output in buffers and files, where colour is always off,
// so nothing else pins the styles a person sees in a terminal. They belong to
// the output helpers of ui.go, which every text writer goes through.
func TestCharacterizationColors(t *testing.T) {
	plain, colored := renderer{}, renderer{color: true}
	styles := []struct {
		name  string
		style func(renderer, string) string
		code  string
	}{
		{"key", renderer.key, "\x1b[1m\x1b[38;5;51m"},
		{"ok", renderer.ok, "\x1b[1m\x1b[38;5;82m"},
		{"warn", renderer.warn, "\x1b[1m\x1b[38;5;214m"},
		{"err", renderer.err, "\x1b[1m\x1b[38;5;196m"},
		{"accent", renderer.accent, "\x1b[1m\x1b[38;5;201m"},
		{"dim", renderer.dim, "\x1b[2m"},
	}
	for _, s := range styles {
		if got, want := s.style(colored, "text"), s.code+"text\x1b[0m"; got != want {
			t.Errorf("%s with colour = %q, want %q", s.name, got, want)
		}
		if got := s.style(plain, "text"); got != "text" {
			t.Errorf("%s without colour = %q, want the text alone", s.name, got)
		}
		if got := s.style(colored, ""); got != "" {
			t.Errorf("%s of an empty text = %q, want nothing", s.name, got)
		}
	}
	// The operations of a log line each have their style.
	for op, want := range map[string]string{
		"put":    colored.ok("put"),
		"patch":  colored.warn("patch"),
		"merge":  colored.accent("merge"),
		"delete": colored.err("delete"),
		"other":  colored.dim("other"),
	} {
		if got := colorOp(colored, op); got != want {
			t.Errorf("colorOp(%q) = %q, want %q", op, got, want)
		}
	}

	for _, tc := range []struct {
		width int
		ratio float64
		want  string
	}{
		{24, 0, "[------------------------]"},
		{24, 0.5, "[============------------]"},
		{24, 1, "[========================]"},
		{4, 0.6, "[==--]"},
		{4, 2, "[====]"},
		{4, -1, "[----]"},
		{0, 1, "[====================]"},
	} {
		if got := plain.bar(tc.width, tc.ratio); got != tc.want {
			t.Errorf("bar(%d, %v) = %q, want %q", tc.width, tc.ratio, got, tc.want)
		}
	}

	// Sizes and times of the text output.
	for size, want := range map[int64]string{
		-1: "0 B", 0: "0 B", 1: "1 B", 1023: "1023 B", 1024: "1.0 KiB", 1536: "1.5 KiB",
		1 << 20: "1.0 MiB", 5 << 30: "5.0 GiB", 1 << 40: "1.0 TiB",
	} {
		if got := humanBytes(size); got != want {
			t.Errorf("humanBytes(%d) = %q, want %q", size, got, want)
		}
	}
	if got := formatTimestamp(0); got != "(never)" {
		t.Errorf("formatTimestamp(0) = %q, want (never)", got)
	}
	// 2026-01-02T03:04:05.999999999Z: UTC whatever the local zone, and cut to
	// the second.
	if got := formatTimestamp(1767323045999999999); got != "2026-01-02T03:04:05Z" {
		t.Errorf("formatTimestamp = %q, want 2026-01-02T03:04:05Z", got)
	}

	// When colour and the spinner are on.
	var buffer bytes.Buffer
	file, err := os.Create(filepath.Join(t.TempDir(), "output"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	device, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = device.Close() }()

	// The environment of each check holds the variables it names and no
	// other: nothing is set in the test process.
	env := testEnv{"TERM": "xterm-256color"}.get
	if colorEnabled(&buffer, false, env) || spinnerEnabled(&buffer, false, env) {
		t.Error("a buffer is not a terminal: no colour, no spinner")
	}
	if colorEnabled(file, false, env) || spinnerEnabled(file, false, env) {
		t.Error("a file is not a terminal: no colour, no spinner")
	}
	info, err := device.Stat()
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		t.Skipf("%s is not reported as a character device here (%v), so nothing stands in for a terminal", os.DevNull, err)
	}
	if !colorEnabled(device, false, env) || !spinnerEnabled(device, false, env) {
		t.Error("a character device with TERM set is a terminal: colour and spinner")
	}
	if colorEnabled(device, true, env) || spinnerEnabled(device, true, env) {
		t.Error("--json turns colour and the spinner off")
	}
	env = testEnv{"TERM": "dumb"}.get
	if colorEnabled(device, false, env) || spinnerEnabled(device, false, env) {
		t.Error("TERM=dumb turns colour and the spinner off")
	}
	if colorEnabled(device, false, noEnv) || spinnerEnabled(device, false, noEnv) {
		t.Error("an empty TERM turns colour and the spinner off")
	}
	env = testEnv{"TERM": "xterm-256color", "NO_COLOR": "0"}.get
	if colorEnabled(device, false, env) || spinnerEnabled(device, false, env) {
		t.Error("NO_COLOR set to anything, even 0, turns colour and the spinner off")
	}
	env = testEnv{"TERM": "xterm-256color", "NO_COLOR": "  "}.get
	if !colorEnabled(device, false, env) || !spinnerEnabled(device, false, env) {
		t.Error("a blank NO_COLOR counts as not set")
	}
}

// TestCharacterizationSpinner pins what the spinner writes while a command
// works: nothing when it is off; when it is on, every 120ms a carriage
// return, the next of the frames | / - \ and the label, and at the end a
// carriage return and the sequence that erases the line. The result of the
// work is returned as it is.
//
// The spinner wraps the use case call of every long command (integrity
// verify, index sync, backup, backup verify, restore, truncate, maintenance,
// sync, and the automatic sync around writes) on stderr, through spin
// (cmd_steps.go); index watch draws its own with withSpinner.
func TestCharacterizationSpinner(t *testing.T) {
	failure := errors.New("the work failed")
	// drawn returns what the spinner writes for a number of frames.
	drawn := func(frames int) string {
		out := ""
		for i := 0; i < frames; i++ {
			out += "\r" + string(`|/-\`[i%4]) + " working"
		}
		return out + "\r\x1b[2K"
	}

	var quiet bytes.Buffer
	if err := withSpinner(&quiet, false, "working", func() error { return failure }); !errors.Is(err, failure) || quiet.Len() != 0 {
		t.Fatalf("spinner off: error %v, output %q; want the error of the work and no output", err, quiet.String())
	}

	// The work lasts until five frames are on the screen: one full turn and
	// the first frame again.
	out := &serveLogBuffer{}
	err := withSpinner(out, true, "working", func() error {
		deadline := time.Now().Add(30 * time.Second)
		for strings.Count(out.String(), "working") < 5 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("spinner on: error %v, want the error of the work", err)
	}
	got := out.String()
	if frames := strings.Count(got, "working"); frames < 5 || got != drawn(frames) {
		t.Fatalf("spinner output %q, want %q", got, drawn(max(frames, 5)))
	}

	// Work that ends before the first frame leaves only the erased line. (A
	// machine busy enough to delay the work by 120ms draws a frame first.)
	var fast bytes.Buffer
	if err := withSpinner(&fast, true, "working", func() error { return nil }); err != nil || fast.String() != drawn(strings.Count(fast.String(), "working")) {
		t.Fatalf("fast work: error %v, output %q, want %q", err, fast.String(), drawn(0))
	}
}
