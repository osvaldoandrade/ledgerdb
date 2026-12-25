package cli

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The characterization tests pin what the CLI does today, byte for byte: the
// text a person reads on stdout and stderr and the exit code of every command.
// They exist so that a refactor of how commands are built and wired cannot
// change what a user sees without a test failing. Where the contract tests
// (contract_test.go) store the shape of the JSON output, these store the
// output itself.
//
// Every test runs the real command tree in-process through cliInvokeForTest,
// the way the binary does, and records each invocation in a transcript that
// is compared with a golden file under testdata/characterization. Values that
// change from run to run (hashes, transaction ids, timestamps, temporary
// paths, sizes, durations) are replaced by placeholders; everything else must
// match exactly. After an intentional change, regenerate the files with:
//
//	go test ./internal/cli -run TestCharacterization -update
//
// and review the diff: every changed line is a change a user will see.
//
// A behaviour that looks like a bug is pinned as it is and marked "Pinned
// as is" in the test that records it, so that fixing it is a decision and
// not a side effect.
//
// charGoldenDir is absolute, resolved while the working directory still is
// the package directory: some tests change it (schema scaffold and the
// default paths of backup and restore are relative to it).
var charGoldenDir = func() string {
	dir, err := filepath.Abs(filepath.Join("testdata", "characterization"))
	if err != nil {
		panic(err)
	}
	return dir
}()

// charBuild* stand in for the values release builds stamp into the binary, so
// that "version" and the "Written By" line of a backup do not depend on how
// the test binary was built.
const (
	charBuildVersion = "v0.0.0-characterization"
	charBuildCommit  = "c0ffee0123456789c0ffee0123456789c0ffee01"
	charBuildDate    = "2026-01-02T03:04:05Z"
)

// charIsolate gives a test fixed build metadata and the environment of a user
// who has set one LEDGERDB_* variable: LEDGERDB_DURABILITY=relaxed. No output
// depends on the durability, and a write that flushes the device for every
// file is many times slower when other processes do the same, as test runs
// side by side do. A test that pins the defaults clears the variable.
//
// For the same reason the git commands a test starts (gc, repack, the two
// ends of a fetch or a push) are told not to flush either: core.fsync=none,
// passed in GIT_CONFIG_* variables, which git reads since 2.31 and older
// versions ignore.
func charIsolate(t *testing.T) {
	t.Helper()
	isolateCLIEnv(t)
	t.Setenv("LEDGERDB_DURABILITY", "relaxed")
	charGitConfig(t)
	// git never prompts in a test: a transport that wants credentials fails.
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	setBuildInfo(t, charBuildVersion, charBuildCommit, charBuildDate)
}

// charGitConfig sets git configuration for the git commands a test starts,
// without touching any configuration file: core.fsync=none, then settings as
// key and value pairs.
func charGitConfig(t *testing.T, settings ...string) {
	t.Helper()
	settings = append([]string{"core.fsync", "none"}, settings...)
	for i := 0; i < len(settings); i += 2 {
		n := strconv.Itoa(i / 2)
		t.Setenv("GIT_CONFIG_KEY_"+n, settings[i])
		t.Setenv("GIT_CONFIG_VALUE_"+n, settings[i+1])
	}
	t.Setenv("GIT_CONFIG_COUNT", strconv.Itoa(len(settings)/2))
}

// charRequireGit skips the test when the git binary is missing or older than
// major.minor. Commands that shell out to git (stats, backup, maintenance,
// and every transport to a local remote) cannot run without it, and the
// repack strategy "maintenance run" names in its output depends on the
// version (geometric from 2.33, full-cruft from 2.37).
func charRequireGit(t *testing.T, major, minor int) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	out, err := exec.Command("git", "version").Output()
	if err != nil {
		t.Skipf("git version: %v", err)
	}
	match := regexp.MustCompile(`([0-9]+)\.([0-9]+)`).FindStringSubmatch(string(out))
	if match == nil {
		t.Skipf("unrecognized git version %q", strings.TrimSpace(string(out)))
	}
	gotMajor, _ := strconv.Atoi(match[1])
	gotMinor, _ := strconv.Atoi(match[2])
	if gotMajor < major || (gotMajor == major && gotMinor < minor) {
		t.Skipf("git %d.%d is older than %d.%d: the output pinned here names what newer versions do", gotMajor, gotMinor, major, minor)
	}
}

// charResult is the raw outcome of one invocation.
type charResult struct {
	Code   int
	Stdout string
	Stderr string
}

// charRule is one more replacement a step applies to its output, for values
// that only that command prints (sizes, durations).
type charRule struct {
	re   *regexp.Regexp
	repl string
}

var (
	// charSizes replaces sizes printed by humanBytes ("15.5 KiB") and by
	// doctor ("0.0 MiB"): they depend on how well the random parts of a
	// transaction compress.
	// A size of exactly "0 B" is kept: nothing is nothing on every platform.
	charSizes = charRule{regexp.MustCompile(`\b(?:[1-9][0-9]* B|[0-9]+\.[0-9] (?:KiB|MiB|GiB))\b`), "<size>"}
	// charMaintenanceTotal and charMaintenanceStep replace the durations of
	// "maintenance run": "in 81ms" on the first line, and the third column
	// of each step line.
	charMaintenanceTotal = charRule{regexp.MustCompile(`(?m)^(Maintenance \S+ \(\S+\) in )\S+$`), "${1}<duration>"}
	charMaintenanceStep  = charRule{regexp.MustCompile(`(?m)^(  \S+ +(?:ok|skipped|failed) +)[0-9][0-9a-zµ.]*`), "${1}<duration>"}
	// charBundleSize replaces the byte count of the git bundle in a backup.
	charBundleSize = charRule{regexp.MustCompile(`(?m)^(Bundle Size: )[0-9]+$`), "${1}<bytes>"}
	// charJSONDurations and charJSONSizes replace the numbers of JSON output
	// that depend on timing and on compression. A size of 0 is kept.
	charJSONDurations = charRule{regexp.MustCompile(`"(duration_ms)": [0-9]+`), `"${1}": <n>`}
	charJSONSizes     = charRule{regexp.MustCompile(`"(disk_bytes|size_bytes|size_pack_kb|loose_bytes|pack_bytes|idx_bytes|bundle_size)": [1-9][0-9]*`), `"${1}": <n>`}
	// charJSONClock replaces the JSON times that are clock readings of the
	// command itself. They are written with nanoseconds and without trailing
	// zeros, so their length changes from run to run.
	charJSONClock = charRule{regexp.MustCompile(`"(checked_at|started_at|finished_at|last_run_at|last_success_at|ts)":( ?)"[^"]*"`), `"${1}":${2}"<time>"`}
)

// charJSON are the rules of a step that prints JSON.
var charJSON = []charRule{charJSONDurations, charJSONSizes, charJSONClock}

// charScrubber replaces the volatile parts of CLI output by placeholders.
//
// Paths the test registered become their name (<repo>). Hashes, transaction
// ids and nanosecond timestamps become <class:N>, numbered per class in the
// order they first appear in a test: the same value always gets the same
// number, so a golden file still shows that "status" reports the commit the
// last write returned, or that a log entry names its parent. Wall clock times
// become <rfc3339> or <rfc3339nano>, which keeps their precision and their
// UTC designator pinned without pinning the instant.
type charScrubber struct {
	// paths maps a path as the CLI may print it to its placeholder.
	paths map[string]string
	// values maps a volatile value to its placeholder.
	values map[string]string
	// counters holds the last number given in each class.
	counters map[string]int
	// shorts maps the first 12 digits of a commit hash to its number: doctor,
	// diff and integrity verify abbreviate commits.
	shorts map[string]int
	// kept lists fixed texts that look like volatile values and are shown as
	// they are.
	kept []string
}

func newCharScrubber() *charScrubber {
	return &charScrubber{
		paths:    map[string]string{},
		values:   map[string]string{},
		counters: map[string]int{},
		shorts:   map[string]int{},
	}
}

// charValueClasses are the volatile values that are numbered. Group 1 of each
// expression is the value.
var charValueClasses = []struct {
	class string
	re    *regexp.Regexp
}{
	// A transaction hash, or the hash of a backup's bundle.
	{"sha256", regexp.MustCompile(`\b([0-9a-f]{64})\b`)},
	// A git object: a commit, or the blob "inspect blob" decodes.
	{"sha1", regexp.MustCompile(`\b([0-9a-f]{40})\b`)},
	// A transaction id (ULID).
	{"ulid", regexp.MustCompile(`\b([0-7][0-9A-HJKMNP-TV-Z]{25})\b`)},
	// The name of a ref that preserves local commits of a sync conflict.
	{"stamp-nano", regexp.MustCompile(`\b([0-9]{8}T[0-9]{6}\.[0-9]{9}Z)\b`)},
	// A transaction timestamp in Unix nanoseconds, alone or as the prefix of
	// a transaction file name.
	{"nanos", regexp.MustCompile(`\b(1[0-9]{18})(?:\b|_)`)},
	// The opaque cursor of a "doc log" page, in text and in JSON.
	{"cursor", regexp.MustCompile(`next-cursor: (\S+)`)},
	{"cursor", regexp.MustCompile(`"next_cursor": "([^"]+)"`)},
}

var (
	charShortHash = regexp.MustCompile(`\b[0-9a-f]{12}\b`)
	charTime      = regexp.MustCompile(`\b[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})`)
	charStamp     = regexp.MustCompile(`\b[0-9]{8}T[0-9]{6}Z\b`)
)

// clone returns a copy that can be scrubbed with independently of s.
func (s *charScrubber) clone() *charScrubber {
	c := newCharScrubber()
	for key, value := range s.paths {
		c.paths[key] = value
	}
	for key, value := range s.values {
		c.values[key] = value
	}
	for key, value := range s.counters {
		c.counters[key] = value
	}
	for key, value := range s.shorts {
		c.shorts[key] = value
	}
	c.kept = append(c.kept, s.kept...)
	return c
}

// path registers a directory or file the test created. The CLI prints paths
// the way the operating system writes them, so the separator that follows the
// path is replaced with it: <repo>/db.yaml reads the same on every platform.
// The JSON forms cover Windows, where a backslash is escaped in JSON output
// and once more in a serve response.
func (s *charScrubber) path(placeholder, path string) {
	forms := []string{path}
	if resolved := charResolveSymlinks(path); resolved != path {
		// macOS: /var is a link to /private/var, and the working directory
		// is reported resolved.
		forms = append(forms, resolved)
	}
	sep := string(filepath.Separator)
	for _, form := range forms {
		escaped, sepEscaped := form, sep
		for i := 0; i < 3; i++ {
			s.paths[escaped+sepEscaped] = placeholder + "/"
			s.paths[escaped] = placeholder
			escaped = strings.ReplaceAll(escaped, `\`, `\\`)
			sepEscaped = strings.ReplaceAll(sepEscaped, `\`, `\\`)
		}
	}
}

// literal registers a fixed text and what stands for it in the golden files.
func (s *charScrubber) literal(text, placeholder string) {
	s.paths[text] = placeholder
}

// keep registers a fixed text that has the form of a volatile value, such as
// the commit and the date a test stamps as build metadata: it is not replaced.
func (s *charScrubber) keep(text string) {
	s.kept = append(s.kept, text)
}

// protect hides the kept texts from the replacements, and restore brings them
// back. \x01 does not occur in CLI output.
func (s *charScrubber) protect(text string) string {
	for i, kept := range s.kept {
		text = strings.ReplaceAll(text, kept, "\x01"+strconv.Itoa(i)+"\x01")
	}
	return text
}

func (s *charScrubber) restore(text string) string {
	for i, kept := range s.kept {
		text = strings.ReplaceAll(text, "\x01"+strconv.Itoa(i)+"\x01", kept)
	}
	return text
}

// charResolveSymlinks resolves the links in the part of path that exists.
func charResolveSymlinks(path string) string {
	rest := ""
	for dir := path; ; {
		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			return filepath.Join(resolved, rest)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return path
		}
		rest = filepath.Join(filepath.Base(dir), rest)
		dir = parent
	}
}

// scrubArg returns a command line argument with its paths and numbered values
// replaced. A time in an argument is an input of the test and is kept.
func (s *charScrubber) scrubArg(arg string) string {
	return s.restore(s.numbered(charReplaceAll(s.protect(arg), s.paths)))
}

// numbered replaces the values of charValueClasses, numbering the new ones.
func (s *charScrubber) numbered(text string) string {
	for _, class := range charValueClasses {
		for _, match := range class.re.FindAllStringSubmatch(text, -1) {
			s.learn(class.class, match[1])
		}
	}
	return charReplaceAll(text, s.values)
}

// scrub returns output with every volatile part replaced. rules run after the
// paths and before the numbered values.
func (s *charScrubber) scrub(text string, rules ...charRule) string {
	text = charReplaceAll(s.protect(text), s.paths)
	for _, rule := range rules {
		text = rule.re.ReplaceAllString(text, rule.repl)
	}
	text = s.numbered(text)
	text = charShortHash.ReplaceAllStringFunc(text, func(short string) string {
		number, known := s.shorts[short]
		if !known {
			// A commit no output has shown in full yet.
			s.counters["sha1"]++
			number = s.counters["sha1"]
			s.shorts[short] = number
		}
		return fmt.Sprintf("<sha1:%d|12>", number)
	})
	text = charTime.ReplaceAllStringFunc(text, func(value string) string {
		match := charTime.FindStringSubmatch(value)
		placeholder := "rfc3339"
		if match[1] != "" {
			placeholder += "nano"
		}
		if match[2] != "Z" {
			// Not UTC: a local time, which no command prints today.
			placeholder += ":local"
		}
		return "<" + placeholder + ">"
	})
	return s.restore(charStamp.ReplaceAllString(text, "<stamp>"))
}

// learn gives value the next number of its class, unless it has one.
func (s *charScrubber) learn(class, value string) {
	if _, known := s.values[value]; known {
		return
	}
	number := 0
	if class == "sha1" {
		// The abbreviation may have been printed first.
		number = s.shorts[value[:12]]
	}
	if number == 0 {
		s.counters[class]++
		number = s.counters[class]
	}
	if class == "sha1" {
		s.shorts[value[:12]] = number
	}
	s.values[value] = fmt.Sprintf("<%s:%d>", class, number)
}

// charReplaceAll replaces every key of replacements found in text by its
// value, preferring the longest key where two overlap.
func charReplaceAll(text string, replacements map[string]string) string {
	if len(replacements) == 0 {
		return text
	}
	keys := make([]string, 0, len(replacements))
	for key := range replacements {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) > len(keys[j])
		}
		return keys[i] < keys[j]
	})
	pairs := make([]string, 0, 2*len(keys))
	for _, key := range keys {
		pairs = append(pairs, key, replacements[key])
	}
	return strings.NewReplacer(pairs...).Replace(text)
}

// scrubJSONLine scrubs one line of JSON whose strings hold CLI output, such
// as a serve response. An escaped newline ends in the letter n, which would
// hide the start of a value that begins a line of that output, so a marker
// separates them while the line is scrubbed.
func (s *charScrubber) scrubJSONLine(line string, rules ...charRule) string {
	const marker = "\x00"
	marked := strings.ReplaceAll(line, `\n`, `\n`+marker)
	return strings.ReplaceAll(s.scrub(marked, rules...), marker, "")
}

// charNextTick returns once the wall clock has moved on.
//
// A transaction is named after the wall clock reading of its write
// (<unix nanoseconds>_<op>.txpb), and LedgerDB assumes two writes to a
// document never share one. Where the clock is coarse (Windows advances it in
// steps of up to 15 ms) two invocations of a test can fall into one step, so
// every invocation waits for the clock to pass the previous one first.
func charNextTick() {
	for start := time.Now().UnixNano(); time.Now().UnixNano() == start; {
		time.Sleep(50 * time.Microsecond)
	}
}

// charInvoke runs one CLI invocation in-process, like cliInvokeForTest, once
// the clock has moved past the previous one.
func charInvoke(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	charNextTick()
	return cliInvokeForTest(t, args...)
}

// charTranscript records the invocations of one test for its golden file.
type charTranscript struct {
	t     *testing.T
	name  string
	scrub *charScrubber
	steps []string
}

func newCharTranscript(t *testing.T, name string) *charTranscript {
	t.Helper()
	tr := &charTranscript{t: t, name: name, scrub: newCharScrubber()}
	// The build metadata is fixed (charIsolate): show it as it is printed.
	tr.scrub.keep(charBuildCommit)
	tr.scrub.keep(charBuildDate)
	return tr
}

// invoke runs one CLI invocation in-process.
func (tr *charTranscript) invoke(args ...string) charResult {
	tr.t.Helper()
	code, stdout, stderr := charInvoke(tr.t, args...)
	return charResult{Code: code, Stdout: stdout, Stderr: stderr}
}

// setup runs an invocation that prepares the test and is not recorded. It
// must succeed. Its output still goes through the scrubber, so that a hash it
// prints is known when a recorded step abbreviates it.
func (tr *charTranscript) setup(args ...string) charResult {
	tr.t.Helper()
	res := tr.invoke(args...)
	if res.Code != 0 {
		tr.t.Fatalf("setup: ledgerdb %s: exit %d\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.Code, res.Stdout, res.Stderr)
	}
	tr.scrub.scrub(res.Stdout + res.Stderr)
	return res
}

// step runs and records one invocation that must exit with wantCode.
func (tr *charTranscript) step(title string, wantCode int, rules []charRule, args ...string) charResult {
	tr.t.Helper()
	res := tr.invoke(args...)
	tr.record(title, args, res, rules...)
	if res.Code != wantCode {
		tr.t.Fatalf("%s: ledgerdb %s: exit %d, want %d\nstdout: %s\nstderr: %s", title, strings.Join(args, " "), res.Code, wantCode, res.Stdout, res.Stderr)
	}
	return res
}

// ok runs and records an invocation that must succeed.
func (tr *charTranscript) ok(title string, args ...string) charResult {
	tr.t.Helper()
	return tr.step(title, 0, nil, args...)
}

// json runs and records an invocation that must succeed and prints JSON.
func (tr *charTranscript) json(title string, args ...string) charResult {
	tr.t.Helper()
	return tr.step(title, 0, charJSON, args...)
}

// fails runs and records an invocation that must exit with wantCode.
func (tr *charTranscript) fails(title string, wantCode int, args ...string) charResult {
	tr.t.Helper()
	return tr.step(title, wantCode, nil, args...)
}

// record appends one invocation to the transcript.
func (tr *charTranscript) record(title string, args []string, res charResult, rules ...charRule) {
	tr.t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "== %s\n", title)
	shown := make([]string, len(args))
	for i, arg := range args {
		shown[i] = charQuoteArg(tr.scrub.scrubArg(arg))
	}
	fmt.Fprintf(&b, "$ ledgerdb %s\n", strings.Join(shown, " "))
	fmt.Fprintf(&b, "exit: %d\n", res.Code)
	charWriteStream(&b, "stdout", tr.scrub.scrub(res.Stdout, rules...))
	charWriteStream(&b, "stderr", tr.scrub.scrub(res.Stderr, rules...))
	tr.steps = append(tr.steps, b.String())
}

// note appends a block that is not an invocation: a file the test wrote or
// one a command left behind.
func (tr *charTranscript) note(title, label, content string, rules ...charRule) {
	var b strings.Builder
	fmt.Fprintf(&b, "== %s\n", title)
	charWriteStream(&b, label, tr.scrub.scrub(content, rules...))
	tr.steps = append(tr.steps, b.String())
}

// section appends a heading that says in which setting the next steps run.
func (tr *charTranscript) section(title string) {
	tr.steps = append(tr.steps, "== "+title+"\n")
}

// attempt runs fn, which records steps and reports whether to keep them.
// When it does not, the steps and the numbers they used are dropped and fn
// runs again. It serves the one-in-a-million runs where a timestamp that is
// pinned with its fraction of a second happens to have none.
func (tr *charTranscript) attempt(fn func() bool) {
	tr.t.Helper()
	for try := 1; ; try++ {
		steps, scrub := len(tr.steps), tr.scrub.clone()
		if fn() {
			return
		}
		if try == 5 {
			tr.t.Fatalf("no acceptable attempt in %d", try)
		}
		tr.steps, tr.scrub = tr.steps[:steps], scrub
	}
}

// finish compares the transcript with its golden file.
func (tr *charTranscript) finish() {
	tr.t.Helper()
	charCompareGolden(tr.t, tr.name+".golden", charTranscriptHeader+strings.Join(tr.steps, "\n"))
}

const charTranscriptHeader = `# Characterization transcript of the ledgerdb CLI, written by the tests in
# internal/cli/characterization*_test.go. Do not edit it by hand.
#
# Each block is one invocation: its arguments, its exit code and what it wrote
# to stdout and stderr (a stream that stayed empty is left out). Every line of
# output ends with "$"; a last line without a newline ends with "%". A tab is
# written \t, a carriage return \r and a backslash \\.
#
# Values that change from run to run are replaced by placeholders:
#   <repo>, <db>, ...          a temporary path of the test
#   <sha1:N>, <sha256:N>       a git object id; a transaction or bundle hash
#   <ulid:N>, <nanos:N>        a transaction id; its time in Unix nanoseconds
#   <cursor:N>, <stamp-nano:N> a doc log cursor; the time in a conflicts ref
#   <rfc3339>, <rfc3339nano>   a UTC time without, and with, a fraction
#   <stamp>                    the time in a file or branch name
#   <size>, <bytes>, <duration>, <n>, <time>, <port>
#                              a size, a duration, a count, a clock reading
#                              or a port that depends on the run
# The same number is the same value, and |12 marks a hash cut to 12 digits.
# Everything else is compared exactly. Other texts in angle brackets, such as
# <path> or <flat|sharded>, are the CLI's own.
#
# After an intentional change, regenerate with:
#   go test ./internal/cli -run TestCharacterization -update

`

// charWriteStream writes one output stream: nothing when it is empty,
// otherwise a label and one encoded line per line of output.
func charWriteStream(b *strings.Builder, label, text string) {
	if text == "" {
		return
	}
	b.WriteString(label + ":\n")
	lines := strings.SplitAfter(text, "\n")
	for _, line := range lines {
		if line == "" {
			continue // what follows the final newline
		}
		end := "%"
		if strings.HasSuffix(line, "\n") {
			line, end = strings.TrimSuffix(line, "\n"), "$"
		}
		b.WriteString("  " + charEncodeLine(line) + end + "\n")
	}
}

// charEncodeLine makes control characters visible, so that a golden file is
// printable text whatever a command wrote.
func charEncodeLine(line string) string {
	var b strings.Builder
	for _, r := range line {
		switch {
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\r':
			b.WriteString(`\r`)
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, `\x%02x`, r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

var charBareArg = regexp.MustCompile(`^[A-Za-z0-9_./:=<>|@,+-]+$`)

// charQuoteArg shows an argument the way a shell would need it written.
func charQuoteArg(arg string) string {
	if charBareArg.MatchString(arg) {
		return arg
	}
	return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
}

// charCompareGolden compares got with a golden file, or rewrites the file
// when the tests run with -update.
func charCompareGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join(charGoldenDir, name)
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create golden dir: %v", err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatalf("write golden %s: %v", path, err)
		}
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (create it with -update): %v", err)
	}
	// A checkout may convert line endings (git autocrlf on Windows); the
	// encoding of the transcripts leaves no carriage return of their own.
	want := strings.ReplaceAll(string(data), "\r\n", "\n")
	if got == want {
		return
	}
	t.Errorf("testdata/characterization/%s: the CLI no longer behaves as pinned.\n%s\n"+
		"If the change is intended, regenerate with: go test ./internal/cli -run TestCharacterization -update",
		name, charDiff(want, got))
}

// charDiff lists the lines that differ between the pinned text and the
// current one: "-" for a pinned line that is gone, "+" for a line that is new,
// each group under the block (step) it belongs to.
func charDiff(want, got string) string {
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

	const limit = 60
	var out strings.Builder
	lines, lastBlock, inGroup := 0, "", false
	emit := func(sign string, index int, text string) {
		lines++
		if lines > limit {
			return
		}
		if !inGroup {
			// The block this group of changes is in.
			block := "the header"
			for k := min(index, len(pinned)-1); k >= 0; k-- {
				if strings.HasPrefix(pinned[k], "== ") {
					block = pinned[k]
					break
				}
			}
			if block != lastBlock {
				fmt.Fprintf(&out, "  %s (line %d)\n", block, index+1)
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
	if lines > limit {
		fmt.Fprintf(&out, "    ... %d more changed line(s)\n", lines-limit)
	}
	return out.String()
}

// charWriteFile writes a fixture file and returns its path.
func charWriteFile(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// charField returns the value of a "Key: value" line of text output.
func charField(t *testing.T, output, key string) string {
	t.Helper()
	for _, line := range strings.Split(output, "\n") {
		if value, ok := strings.CutPrefix(line, key+": "); ok {
			return value
		}
	}
	t.Fatalf("no %q line in:\n%s", key, output)
	return ""
}
