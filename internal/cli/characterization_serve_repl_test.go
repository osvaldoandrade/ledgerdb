package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// charServeSession drives "ledgerdb serve --stdio" and records its protocol
// lines as they are on the wire: "> " is a request line written to its stdin,
// "< " the response line read from its stdout.
//
// Concurrency: used from the goroutine of its test; serve runs on the
// goroutine of the harness.
type charServeSession struct {
	t     *testing.T
	h     *serveHarness
	scrub *charScrubber
	lines []string   // the recorded lines, in order
	rules []charRule // applied to every response and to stderr
}

// exchange sends one request line and records it with the response line,
// once the clock has moved past the previous request (charNextTick). It
// fails the test, with what serve logged, when no response comes.
//
// Time: O(g + c + n) | Space: O(n), where g is the step of the wall clock, c
// the cost of the command and n the length of the two lines, plus their
// scrubbing (charScrubber.scrubJSONLine).
func (s *charServeSession) exchange(request string) {
	s.t.Helper()
	charNextTick()
	s.h.send([]byte(request))
	raw, err := s.h.out.ReadBytes('\n')
	if err != nil {
		s.t.Fatalf("read response to %s: %v (stderr: %s)", request, err, s.h.stderr.String())
	}
	s.lines = append(s.lines,
		"> "+s.scrub.scrubJSONLine(request),
		"< "+s.scrub.scrubJSONLine(strings.TrimSuffix(string(raw), "\n"), s.rules...))
}

// skipped sends a line serve does not answer, and records what it was.
//
// Time: O(n) | Space: O(n), where n is len(line).
func (s *charServeSession) skipped(line, description string) {
	s.t.Helper()
	s.h.send([]byte(line))
	s.lines = append(s.lines, "# "+description+": no answer")
}

// finish closes stdin, which ends serve, and returns the session: its lines,
// the exit code of serve and what it logged on stderr. It fails the test
// when serve has not exited 30 seconds later (serveHarness.close).
//
// Time: O(l + e) | Space: O(l + e), where l is the size of the recorded lines
// and e that of stderr.
func (s *charServeSession) finish() string {
	s.t.Helper()
	code := s.h.close()
	var b strings.Builder
	b.WriteString(strings.Join(s.lines, "\n") + "\n")
	fmt.Fprintf(&b, "exit: %d\n", code)
	charWriteStream(&b, "stderr", s.scrub.scrub(s.h.stderr.String(), s.rules...))
	return b.String()
}

// charServeHeader opens the transcripts of serve. It is part of their golden
// files, so a change to it fails them until they are regenerated.
const charServeHeader = `# Characterization transcript of "ledgerdb serve --stdio", written by the
# tests in internal/cli/characterization_serve_repl_test.go. Do not edit it by
# hand.
#
# "> " is a line written to the stdin of serve, "< " the line serve answered
# with on stdout, byte for byte but for the placeholders (<sha1:N>, <ulid:N>
# and the like: see the other transcripts). After the last line of a session
# comes the exit code of serve once its stdin is closed, and what it wrote to
# stderr ("$" ends each line).
#
# After an intentional change, regenerate with:
#   go test ./internal/cli -run TestCharacterization -update

`

// TestCharacterizationServeProtocol pins the JSON Lines protocol of
// "ledgerdb serve --stdio" byte for byte: the order of the keys of a
// response, how stdout and stderr of a command travel inside it, the id
// echoed whatever its JSON type, the index_sync object after a write, and the
// answer to requests that cannot run: a command that fails, a command that
// does not exist, a command serve refuses (repl, index watch, serve), a
// request that would read the protocol stream, and lines that are not a
// request at all. A blank line gets no answer, and the end of stdin ends
// serve with exit code 0.
//
// The serve tests of cmd_serve_test.go decode the responses and check
// fields; none compares a whole line. serve runs every other command
// in-process, each on a fresh command tree on the Deps of its process, and
// it is the process the SDKs keep open: a refactor of any part of that path
// could change the wire format, which is therefore pinned here in full.
func TestCharacterizationServeProtocol(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "index.db")
	if code, _, stderr := charInvoke(t, "--repo", repo, "init", "--name", "demo"); code != 0 {
		t.Fatalf("init: exit %d: %s", code, stderr)
	}

	s := &charServeSession{t: t, scrub: newCharScrubber()}
	s.scrub.path("<repo>", repo)
	s.scrub.path("<db>", db)
	s.scrub.keep(charBuildCommit)
	s.scrub.keep(charBuildDate)
	s.h = startServe(t, "--repo", repo, "--index-db", db, "--auto-maintenance=false")

	// Requests that run. A write is followed by the index write-through.
	s.exchange(`{"id":1,"args":["doc","put","notes","n1","--payload","{\"text\": \"hello\"}"]}`)
	s.exchange(`{"id":"two","args":["--json","doc","get","notes","n1"]}`)
	s.exchange(`{"id":{"k":[3]},"args":["doc","get","notes","n1"]}`)
	s.exchange(`{"args":["version"]}`)
	s.exchange(`{"id":5,"args":["--json","doc","delete","notes","n1"],"stdin":"ignored by commands that do not read it"}`)

	// Requests that fail like the command would.
	s.exchange(`{"id":6,"args":["doc","get","notes","n1"]}`)
	s.exchange(`{"id":7,"args":["--json","doc","get","notes","missing"]}`)
	s.exchange(`{"id":8,"args":["nosuchcmd"]}`)
	s.exchange(`{"id":9,"args":["--json","doc","get"]}`)

	// Commands serve refuses.
	s.exchange(`{"id":10,"args":["repl"]}`)
	s.exchange(`{"id":11,"args":["--json","index","watch","--db","x.db"]}`)
	s.exchange(`{"id":12,"args":["--json","serve","--stdio"]}`)
	s.exchange(`{"id":13,"args":["--json","doc","put","notes","n2","--file","/dev/stdin"]}`)

	// Lines that are not a request. A blank line is skipped.
	s.exchange(`{"id": 14, "args": [`)
	s.exchange(`{"id":15}`)
	// Pinned as is: the message quotes the Go type of the request, so it
	// changes if that type is renamed.
	s.exchange(`{"id":16,"args":"status"}`)
	s.exchange(`null`)
	s.skipped(`   `, "a line of three spaces")
	s.exchange(`{"id":17,"args":["--json","doc","get","notes","n1"]}`)
	charCompareGolden(t, "serve_stdio.golden", charServeHeader+s.finish())
}

// TestCharacterizationServeLogs pins what serve writes to stderr, the only
// place the CLI logs: the record of a failed index write-through in the text
// format, in the JSON format (--log-format, LEDGERDB_LOG_FORMAT), and its
// absence above the level (--log-level, LEDGERDB_LOG_LEVEL). The response
// reports the failure in index_sync and the command still succeeds.
//
// The logger is configured by the pre-run of serve (RootOptions.configure)
// and handed to the server (newServer), which makes it the default again
// after every request, whose own pre-run configures another: a refactor of
// that hand-over changes what this test reads.
func TestCharacterizationServeLogs(t *testing.T) {
	// logRecord hides the time of a log record, which slog writes in local
	// time, and the quotes its text format puts around a path with a space
	// in it (the temporary directory of some machines).
	logRecord := []charRule{
		{regexp.MustCompile(`time=\S+`), "time=<time>"},
		{regexp.MustCompile(`"time":"[^"]*"`), `"time":"<time>"`},
		{regexp.MustCompile(`db="<db>"`), "db=<db>"},
	}
	work := t.TempDir()
	// A file that is not a SQLite database makes every write-through fail.
	db := charWriteFile(t, filepath.Join(work, "not-a-database.db"), strings.Repeat("this is not a SQLite database\n", 40))
	cases := []struct {
		name string
		env  map[string]string
		args []string
	}{
		{name: "defaults: a text record"},
		{name: "--log-format json", args: []string{"--log-format", "json"}},
		{name: "LEDGERDB_LOG_FORMAT=json", env: map[string]string{"LEDGERDB_LOG_FORMAT": "json"}},
		{name: "--log-level error: nothing below it", args: []string{"--log-level", "error"}},
		{name: "LEDGERDB_LOG_LEVEL=error: nothing below it", env: map[string]string{"LEDGERDB_LOG_LEVEL": "error"}},
		{name: "a flag wins over its variable", env: map[string]string{"LEDGERDB_LOG_LEVEL": "error", "LEDGERDB_LOG_FORMAT": "json"}, args: []string{"--log-level", "warn", "--log-format", "text"}},
	}
	var sessions []string
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			charIsolate(t)
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			repo := filepath.Join(t.TempDir(), "ledger")
			if code, _, stderr := charInvoke(t, "--repo", repo, "init", "--name", "demo"); code != 0 {
				t.Fatalf("init: exit %d: %s", code, stderr)
			}
			s := &charServeSession{t: t, scrub: newCharScrubber(), rules: logRecord}
			s.scrub.path("<repo>", repo)
			s.scrub.path("<db>", db)
			s.h = startServe(t, append([]string{"--repo", repo, "--index-db", db, "--auto-maintenance=false"}, tc.args...)...)
			s.exchange(`{"id":1,"args":["doc","put","notes","n1","--payload","{}"]}`)
			sessions = append(sessions, "== "+tc.name+"\n"+s.finish())
		})
	}
	charCompareGolden(t, "serve_logs.golden", charServeHeader+strings.Join(sessions, "\n"))
}

// TestCharacterizationRepl pins the REPL: with --script it runs a file line
// by line, splitting each line like a shell would (single quotes, double
// quotes with \" and \\, a backslash before a space), with the --repo and
// --json of the repl command applied to every line that does not set its
// own. A line that fails, a command that does not exist and a line that does
// not parse are reported on stderr and the script goes on; "exit" ends it.
//
// Pinned as is: the script exits 0 although lines failed, and a line that
// starts with "#" is not a comment: it runs as a command and fails.
//
// The REPL builds a fresh command tree for every line (dispatchReplCommand)
// and renders errors itself, apart from the executor: two places a refactor
// of the executor has to keep in step with it.
func TestCharacterizationRepl(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	other := filepath.Join(work, "other")
	script := filepath.Join(work, "session.ledgerdb")

	tr := newCharTranscript(t, "repl")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<other>", other)
	tr.scrub.path("<script>", script)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", other, "init", "--name", "other")

	lines := []string{
		`doc put notes n1 --payload '{"text": "hello world"}'`,
		`doc get notes n1`,
		``,
		`doc get notes missing`,
		`nosuchcmd`,
		`doc gte notes n1`,
		`# not a comment`,
		`help`,
		`\h`,
		`doc put notes n2 --payload "{\"text\": \"double \\\\ quoted\"}"`,
		`doc get notes n2`,
		`doc get notes with\ space`,
		`doc get notes 'unterminated`,
		`--json doc get notes n1`,
		// Single quotes keep the backslashes of a Windows path.
		`--repo '` + other + `' status`,
		`status`,
		`exit`,
		`doc get notes n1`,
	}
	charWriteFile(t, script, strings.Join(lines, "\n")+"\n")
	tr.note("the script", "script", strings.Join(lines, "\n")+"\n")
	tr.ok("repl --script", "--repo", repo, "repl", "--script", script)

	// With --json on the repl command every line prints JSON, errors included.
	short := []string{`doc get notes n1`, `doc get notes missing`, `--json=false doc get notes n1`, `nosuchcmd`, `quit`, `status`}
	charWriteFile(t, script, strings.Join(short, "\n")+"\n")
	tr.note("a second script", "script", strings.Join(short, "\n")+"\n")
	tr.ok("repl --script with --json", "--repo", repo, "--json", "repl", "--script", script)

	// Pinned as is: a line of more than 1 MiB ends the REPL with an internal
	// error (exit 1), after the lines before it ran. serve takes such lines.
	long := []string{`doc get notes n1`, `doc put notes big --payload '{"text": "` + strings.Repeat("x", 1<<20) + `"}'`, `status`}
	charWriteFile(t, script, strings.Join(long, "\n")+"\n")
	tr.fails("repl --script with a line longer than 1 MiB", ExitInternal, "--repo", repo, "repl", "--script", script)

	// A script that cannot be opened is an internal error; the rest of the
	// message is the operating system's.
	if res := tr.invoke("--repo", repo, "repl", "--script", filepath.Join(work, "missing")); res.Code != ExitInternal ||
		res.Stdout != "" || !strings.HasPrefix(res.Stderr, "Error (internal): open script: open ") {
		t.Errorf("repl --script with a file that does not exist: exit %d, stdout %q, stderr %q", res.Code, res.Stdout, res.Stderr)
	}
	tr.finish()
}

// charStdin makes content the standard input of the process for the rest of
// the test, through a file, and restores the previous one when the test
// ends. It fails the test when the file cannot be written or opened.
//
// Requires: a test that does not run in parallel with others, since
// os.Stdin belongs to the process.
//
// Time: O(n) | Space: O(n), where n is len(content).
func charStdin(t *testing.T, content string) {
	t.Helper()
	path := charWriteFile(t, filepath.Join(t.TempDir(), "stdin"), content)
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open stdin file: %v", err)
	}
	saved := os.Stdin
	os.Stdin = file
	t.Cleanup(func() {
		os.Stdin = saved
		_ = file.Close()
	})
}

// TestCharacterizationReplInteractive pins the interactive REPL: the banner,
// the prompt (the --repo value, or "ledgerdb" for the current directory)
// written before every line and once more before the end of input, the help
// of \h, and \q.
//
// Pinned as is: the interactive REPL reads the standard input of the process
// and not the input stream of the command, which is why serve refuses it. The
// test therefore replaces os.Stdin; the input given to the command is empty.
// A command tree that is handed its streams by a composition root could give
// the REPL the command's input instead: it would then end at once here.
func TestCharacterizationReplInteractive(t *testing.T) {
	charIsolate(t)
	repo := filepath.Join(t.TempDir(), "ledger")

	tr := newCharTranscript(t, "repl_interactive")
	tr.scrub.path("<repo>", repo)
	tr.setup("--repo", repo, "init", "--name", "demo")

	charStdin(t, "version\n\\h\n\n\\q\nversion\n")
	tr.ok("repl with --repo, ended by \\q", "--repo", repo, "repl")

	// Without --repo the prompt is "ledgerdb> ", and the end of input ends
	// the REPL after one more prompt.
	t.Chdir(repo)
	charStdin(t, "--version\n")
	tr.ok("repl in the current directory, ended by the end of input", "repl")
	tr.finish()
}
