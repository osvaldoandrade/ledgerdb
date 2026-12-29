package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// charMetricsPort hides the port the metrics endpoint was given. Read-only,
// shared by the two tests of the endpoint.
var charMetricsPort = charRule{regexp.MustCompile(`(metrics: serving /metrics on 127\.0\.0\.1:)[0-9]+`), "${1}<port>"}

// TestCharacterizationIndexWatch pins what "index watch --once" prints: the
// same summary as index sync, nothing with --quiet or with --only-changes
// when nothing changed, the summary as JSON, the audit records of --audit-log
// (to stdout with "-", after the summary; to a file otherwise) and the line
// on stderr that announces the metrics endpoint.
//
// The command asks its Index dependencies for the metrics endpoint
// (ServeMetrics) and the audit log (OpenAuditLog), which the telemetry
// adapter (internal/infra/telemetry) provides, and hands their observers to
// the sync: a watcher wired without them would sync as before and stay
// silent.
func TestCharacterizationIndexWatch(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "state.db")
	historyDB := filepath.Join(work, "history.db")
	auditDB := filepath.Join(work, "audited.db")
	auditLog := filepath.Join(work, "audit.jsonl")

	tr := newCharTranscript(t, "index_watch")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<db>", db)
	tr.scrub.path("<history-db>", historyDB)
	tr.scrub.path("<audited-db>", auditDB)
	tr.scrub.path("<audit-log>", auditLog)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	tr.setup("--repo", repo, "doc", "put", "tasks", "t2", "--payload", `{"title": "two"}`)
	tr.setup("--repo", repo, "doc", "patch", "tasks", "t1", "--ops", `[{"op":"add","path":"/done","value":true}]`)
	tr.setup("--repo", repo, "doc", "delete", "tasks", "t2")
	watch := func(title string, args ...string) charResult {
		t.Helper()
		return tr.step(title, 0, []charRule{charJSONClock, charMetricsPort},
			append([]string{"--repo", repo, "index", "watch", "--once", "--fetch=false"}, args...)...)
	}

	watch("index watch --once", "--db", db)
	watch("index watch --once --only-changes prints nothing when idle", "--db", db, "--only-changes")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t3", "--payload", `{"title": "three"}`)
	watch("index watch --once --only-changes prints what changed", "--db", db, "--only-changes")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t4", "--payload", `{"title": "four"}`)
	watch("index watch --once --quiet prints nothing", "--db", db, "--quiet")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t5", "--payload", `{"title": "five"}`)
	tr.step("index watch --once, --json", 0, charJSON, "--repo", repo, "--json", "index", "watch", "--once", "--fetch=false", "--db", db)

	// The audit log: one JSON line per transaction applied.
	watch("index watch --once --audit-log - in history mode", "--db", historyDB, "--mode", "history", "--audit-log", "-")
	watch("index watch --once --audit-log to a file", "--db", auditDB, "--audit-log", auditLog)
	records, err := os.ReadFile(auditLog)
	if err != nil {
		t.Fatalf("read the audit log: %v", err)
	}
	tr.note("the audit log file", "audit.jsonl", string(records), charJSONClock)

	// The metrics endpoint is announced on stderr, unless --quiet.
	tr.setup("--repo", repo, "doc", "put", "tasks", "t6", "--payload", `{"title": "six"}`)
	watch("index watch --once --metrics-addr", "--db", db, "--metrics-addr", "127.0.0.1:0")
	watch("index watch --once --metrics-addr --quiet", "--db", db, "--metrics-addr", "127.0.0.1:0", "--quiet")
	tr.finish()
}

// TestCharacterizationIndexSyncRebuild pins what index sync reports in two
// situations a plain repository does not show: documents that break a unique
// index (a line in the text, a key in the JSON, in both modes; the sync still
// succeeds), and a sidecar whose last indexed commit is not in the repository
// (here the sidecar of another repository): the sync fails with a conflict
// (exit 4), and --auto-rebuild resets the sidecar and says "Reset: true".
//
// The sync learns the indexes of a collection through the reader the
// composition root builds it with (indexapp.Options.IndexSpecs, in
// Index.IndexSync), and whether it may reset from a flag and from the
// history mode of the manifest: three inputs that travel through the
// wiring.
func TestCharacterizationIndexSyncRebuild(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	other := filepath.Join(work, "other")
	db := filepath.Join(work, "state.db")
	historyDB := filepath.Join(work, "history.db")
	jsonDB := filepath.Join(work, "json.db")
	schema := charWriteFile(t, filepath.Join(work, "people.schema.json"), `{"type": "object"}`)

	tr := newCharTranscript(t, "index_sync_rebuild")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<other>", other)
	tr.scrub.path("<db>", db)
	tr.scrub.path("<history-db>", historyDB)
	tr.scrub.path("<json-db>", jsonDB)
	tr.scrub.path("<schema>", schema)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.ok("collection apply with a unique index", "--repo", repo, "collection", "apply", "people", "--schema", schema,
		"--indexes", `[{"name": "by_email", "fields": ["email"], "unique": true}]`)
	tr.setup("--repo", repo, "doc", "put", "people", "p1", "--payload", `{"email": "ana@example.com"}`)
	tr.setup("--repo", repo, "doc", "put", "people", "p2", "--payload", `{"email": "ana@example.com"}`)
	tr.setup("--repo", repo, "doc", "put", "people", "p3", "--payload", `{"email": "bia@example.com"}`)
	tr.ok("index sync with a unique violation, state mode", "--repo", repo, "index", "sync", "--db", db, "--fetch=false")
	tr.ok("index sync with a unique violation, history mode", "--repo", repo, "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	tr.json("index sync with a unique violation, --json", "--repo", repo, "--json", "index", "sync", "--db", jsonDB, "--fetch=false")
	tr.ok("the sidecar uses the unique index", "--repo", repo, "query", "explain", "--db", db,
		`SELECT doc_id FROM collection_people WHERE json_extract(payload, '$.email') = 'ana@example.com'`)

	// The sidecars above, given to another repository.
	tr.setup("--repo", other, "init", "--name", "other")
	tr.setup("--repo", other, "doc", "put", "people", "q1", "--payload", `{"email": "caio@example.com"}`)
	tr.fails("index sync of a sidecar of another repository", ExitConflict, "--repo", other, "index", "sync", "--db", db, "--fetch=false")
	tr.fails("index sync of a sidecar of another repository, --json", ExitConflict, "--repo", other, "--json", "index", "sync", "--db", db, "--fetch=false")
	tr.ok("index sync --auto-rebuild, state mode", "--repo", other, "index", "sync", "--db", db, "--fetch=false", "--auto-rebuild")
	tr.fails("index sync of a sidecar of another repository, history mode", ExitConflict, "--repo", other, "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	tr.json("index sync --auto-rebuild, history mode, --json", "--repo", other, "--json", "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false", "--auto-rebuild")
	tr.finish()
}

// charWaitFor polls until probe returns a value, and fails the test when it
// takes more than a minute. what names the awaited event in the failure.
//
// Time: O(w) | Space: O(1), plus what probe costs, where w is the time until
// probe succeeds, polled every 10 ms.
func charWaitFor(t *testing.T, what string, probe func() (string, bool)) string {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		if value, ok := probe(); ok {
			return value
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCharacterizationIndexWatchMetrics pins the Prometheus endpoint of a
// running "index watch --metrics-addr": the metrics it exposes, with their
// names, types and help texts, and the counters that do not depend on timing
// (two transactions applied to the collection). The watcher ends with exit
// code 0 when its context is cancelled, as it does on SIGINT and SIGTERM.
//
// The dashboards and alerts of an installation name these metrics. They are
// produced by the collectors of the telemetry adapter
// (internal/infra/telemetry); the test reads them through the CLI, so it
// also proves that the command still attaches them to the sync.
func TestCharacterizationIndexWatchMetrics(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "index.db")
	for _, args := range [][]string{
		{"init", "--name", "demo"},
		{"doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`},
		{"doc", "put", "tasks", "t2", "--payload", `{"title": "two"}`},
	} {
		if code, _, stderr := charInvoke(t, append([]string{"--repo", repo}, args...)...); code != 0 {
			t.Fatalf("ledgerdb %s: exit %d: %s", strings.Join(args, " "), code, stderr)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stdout, stderr := &serveLogBuffer{}, &serveLogBuffer{}
	done := make(chan int, 1)
	go func() {
		done <- executeArgs(ctx, []string{"--repo", repo, "index", "watch", "--db", db, "--fetch=false",
			"--interval", "50ms", "--only-changes", "--metrics-addr", "127.0.0.1:0"}, strings.NewReader(""), stdout, stderr)
	}()
	announce := regexp.MustCompile(`metrics: serving /metrics on (\S+)`)
	addr := charWaitFor(t, "the metrics endpoint", func() (string, bool) {
		select {
		case code := <-done:
			t.Fatalf("index watch exited with %d: %s", code, stderr.String())
		default:
		}
		match := announce.FindStringSubmatch(stderr.String())
		if match == nil {
			return "", false
		}
		return match[1], true
	})
	// The first sync is over once its summary is printed.
	charWaitFor(t, "the first sync", func() (string, bool) {
		return "", strings.Contains(stdout.String(), "Last Commit: ")
	})

	client := &http.Client{Timeout: 10 * time.Second}
	defer client.CloseIdleConnections()
	response, err := client.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	if closeErr := response.Body.Close(); err == nil {
		err = closeErr
	}
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("scrape: status %d, %v", response.StatusCode, err)
	}
	// Any other path is not served.
	if missing, err := client.Get("http://" + addr + "/"); err != nil {
		t.Fatalf("request /: %v", err)
	} else {
		_ = missing.Body.Close()
		if missing.StatusCode != http.StatusNotFound {
			t.Errorf("GET / answered %d, want %d", missing.StatusCode, http.StatusNotFound)
		}
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("a cancelled watcher exits %d, want 0 (stderr %s)", code, stderr.String())
		}
	case <-time.After(time.Minute):
		t.Fatal("the watcher did not stop when its context was cancelled")
	}

	// The values that depend on the clock: the time of the last success, the
	// lag, and every sample of the duration histogram.
	volatile := regexp.MustCompile(`(?m)^(ledgerdb_index_last_success_timestamp_seconds|ledgerdb_replication_lag_seconds|ledgerdb_index_sync_duration_seconds_(?:bucket\{le="[^"]+"\}|sum|count)) \S+$`)
	scrubber := newCharScrubber()
	scrubber.path("<repo>", repo)
	var b strings.Builder
	b.WriteString(charMetricsHeader)
	charWriteStream(&b, "GET /metrics", volatile.ReplaceAllString(string(body), "${1} <n>"))
	charWriteStream(&b, "stdout", scrubber.scrub(stdout.String()))
	charWriteStream(&b, "stderr", scrubber.scrub(stderr.String(), charMetricsPort))
	charCompareGolden(t, "index_watch_metrics.golden", b.String())
}

// charMetricsHeader opens the golden file of the metrics endpoint. It is
// part of that file, so a change to it fails the test until the file is
// regenerated.
const charMetricsHeader = `# What "ledgerdb index watch --metrics-addr" serves on /metrics after its first
# sync of a repository with two documents, and what it printed, written by
# TestCharacterizationIndexWatchMetrics. Do not edit it by hand. <n> stands for
# a value that depends on the clock; "$" ends each line.
#
# After an intentional change, regenerate with:
#   go test ./internal/cli -run TestCharacterization -update

`

// charFailingWriter accepts a number of writes and fails every one after.
//
// Concurrency: not safe for concurrent use; one invocation writes to it.
type charFailingWriter struct {
	accept int          // the writes still to accept
	failed bool         // a write failed
	out    bytes.Buffer // what the accepted writes wrote
}

// errCharStdoutClosed is the error of every write charFailingWriter
// refuses; its text is what the tests expect on stderr. Read-only.
var errCharStdoutClosed = errors.New("stdout is closed")

// Write appends p while writes remain to accept, and fails with
// errCharStdoutClosed after.
//
// Time: O(n) | Space: O(n), where n is len(p).
func (w *charFailingWriter) Write(p []byte) (int, error) {
	if w.accept == 0 {
		w.failed = true
		return 0, errCharStdoutClosed
	}
	w.accept--
	return w.out.Write(p)
}

// charFailEveryWrite runs a command once for every write it makes to stdout,
// failing that write, and checks the outcome: exit 1 and the error of the
// write on stderr, as text or as JSON. With stable set, what reached stdout
// before the failure must be the beginning of the normal output; commands
// whose output changes from run to run are checked without it. It fails the
// test when the command makes more than 200 writes.
//
// Time: O(w·c) | Space: O(o), where w is the number of writes the command
// makes to stdout, c the cost of one run of it and o the size of its output.
func charFailEveryWrite(t *testing.T, stable bool, args ...string) {
	t.Helper()
	name := strings.Join(args, " ")
	wantCode, want, _ := charInvoke(t, args...)
	wantStderr := "Error (internal): stdout is closed\n"
	for _, arg := range args {
		if arg == "--json" {
			wantStderr = "{\n  \"code\": 1,\n  \"kind\": \"internal\",\n  \"message\": \"stdout is closed\",\n  \"retryable\": false\n}\n"
		}
	}
	for accept := 0; ; accept++ {
		if accept > 200 {
			t.Fatalf("%s: more than %d writes to stdout", name, accept)
		}
		out := &charFailingWriter{accept: accept}
		var stderr bytes.Buffer
		charNextTick()
		code := executeArgs(context.Background(), args, strings.NewReader(""), out, &stderr)
		if !out.failed {
			// Every write went through: the normal outcome.
			if code != wantCode || (stable && out.out.String() != want) {
				t.Errorf("%s with %d writes accepted: exit %d, stdout %q; want exit %d, stdout %q", name, accept, code, out.out.String(), wantCode, want)
			}
			if accept == 0 {
				t.Errorf("%s wrote nothing to stdout: it does not belong in this test", name)
			}
			return
		}
		if code != ExitInternal || stderr.String() != wantStderr {
			t.Errorf("%s when write %d fails: exit %d, stderr %q; want exit %d, stderr %q", name, accept+1, code, stderr.String(), ExitInternal, wantStderr)
		}
		if stable && !strings.HasPrefix(want, out.out.String()) {
			t.Errorf("%s when write %d fails: stdout %q is not the beginning of %q", name, accept+1, out.out.String(), want)
		}
	}
}

// TestCharacterizationStdoutFailure pins what a command does when it cannot
// write its result: whichever write to stdout fails (the first line, or any
// later one), the command stops, exits 1 and reports the error of the write
// on stderr as an internal error, in text or in JSON. What it wrote before is
// the beginning of its normal output, and nothing follows the failure.
//
// Pinned as is: a write command has committed by then. The document is
// stored, and the command still exits 1.
//
// Every text writer stops at its first failed write and returns its error
// (writeKV, writeRows, writeJSON): a refactor of the output helpers that
// dropped one would turn a closed pipe into a silent success.
func TestCharacterizationStdoutFailure(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "index.db")
	setup := func(args ...string) string {
		t.Helper()
		code, stdout, stderr := charInvoke(t, append([]string{"--repo", repo}, args...)...)
		if code != 0 {
			t.Fatalf("ledgerdb %s: exit %d: %s", strings.Join(args, " "), code, stderr)
		}
		return stdout
	}
	setup("init", "--name", "demo")
	first := charField(t, setup("doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`), "Commit")
	setup("doc", "patch", "tasks", "t1", "--ops", `[{"op":"add","path":"/done","value":true}]`)
	setup("doc", "put", "tasks", "t2", "--payload", `{"title": "two"}`)
	setup("doc", "delete", "tasks", "t2")
	setup("index", "sync", "--db", db, "--fetch=false")
	charWriteFile(t, filepath.Join(repo, "migrations", "0001_tasks.json"), `{"collection":"tasks","schema":{"type":"object"},"indexes":["done"]}`)
	blob := charTxBlobs(t, repo, "tasks", "t1")[1]

	for _, command := range [][]string{
		{"status"},
		{"doc", "get", "tasks", "t1"},
		{"doc", "log", "tasks", "t1", "--limit", "1"},
		{"inspect", "blob", blob},
		{"diff", first, "main"},
		{"integrity", "verify"},
		{"integrity", "verify", "--since", first},
		{"index", "sync", "--db", db, "--fetch=false"},
		{"index", "watch", "--db", db, "--once", "--fetch=false"},
		{"query", "explain", "--db", db, "SELECT 1 UNION ALL SELECT 2"},
		{"doctor", "--db", db},
		{"maintenance", "snapshot", "--dry-run"},
		{"migrate", "status"},
		{"migrate", "apply", "--dry-run"},
		{"truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run"},
		{"repair", "manifest"},
		{"sync"},
		{"schema", "scaffold", "tasks", "--output", "-"},
		{"version"},
		{"--json", "status"},
		{"--json", "doc", "log", "tasks", "t1"},
		{"--json", "diff", first, "main"},
		{"--json", "migrate", "status"},
	} {
		charFailEveryWrite(t, true, append([]string{"--repo", repo}, command...)...)
	}

	// A write is committed before its result is printed.
	charFailEveryWrite(t, false, "--repo", repo, "doc", "put", "tasks", "t3", "--payload", `{"title": "three"}`)
	if got := setup("doc", "get", "tasks", "t3"); got != "{\"title\":\"three\"}\n" {
		t.Errorf("tasks/t3 after puts whose result could not be printed: %q", got)
	}

	t.Run("commands that run git", func(t *testing.T) {
		charRequireGit(t, 2, 0)
		archive := filepath.Join(work, "backup.tar.gz")
		setup("backup", "--output", archive)
		charFailEveryWrite(t, true, "--repo", repo, "stats")
		// These are slow to repeat: only their first write is made to fail.
		for _, args := range [][]string{
			{"--repo", repo, "maintenance", "gc"},
			{"backup", "verify", archive},
			{"restore", "--input", archive, "--target", filepath.Join(work, "restored")},
			{"--repo", repo, "backup", "--output", filepath.Join(work, "second.tar.gz")},
		} {
			var stderr bytes.Buffer
			code := executeArgs(context.Background(), args, strings.NewReader(""), &charFailingWriter{}, &stderr)
			if code != ExitInternal || stderr.String() != "Error (internal): stdout is closed\n" {
				t.Errorf("ledgerdb %s when its first write fails: exit %d, stderr %q", strings.Join(args, " "), code, stderr.String())
			}
		}
	})
}
