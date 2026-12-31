package ledgerdbsdk

import (
	"context"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestAnInvalidIndexModeFailsEverySyncAndStartsNoWatch checks what a client
// does with an index mode New let through (it does not check the mode):
// every sync fails with "invalid index mode: <mode>" and a zero result, and
// StartIndexWatch fails with the same error and starts nothing. Before the
// sidecar is open both answer ErrIndexNotOpen first. No test of the SDK
// pinned the refusal.
func TestAnInvalidIndexModeFailsEverySyncAndStartsNoWatch(t *testing.T) {
	ctx := context.Background()
	cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
	cfg.Index.Mode = "bogus"
	client := newFormatTestClient(t, cfg)
	if _, err := client.SyncIndex(ctx); err != ErrIndexNotOpen {
		t.Fatalf("SyncIndex before OpenIndex = %v, want ErrIndexNotOpen", err)
	}
	if err := client.StartIndexWatch(ctx); err != ErrIndexNotOpen {
		t.Fatalf("StartIndexWatch before OpenIndex = %v, want ErrIndexNotOpen", err)
	}
	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	for range 2 {
		result, err := client.SyncIndex(ctx)
		if err == nil || err.Error() != "invalid index mode: bogus" || result != (IndexSyncResult{}) {
			t.Fatalf("SyncIndex = %+v, %v; want a zero result and \"invalid index mode: bogus\"", result, err)
		}
	}
	if err := client.StartIndexWatch(ctx); err == nil || err.Error() != "invalid index mode: bogus" {
		t.Fatalf("StartIndexWatch = %v; want \"invalid index mode: bogus\"", err)
	}
	if client.WatchResults() != nil || client.WatchErrors() != nil {
		t.Fatal("a watch was started with an invalid index mode")
	}
}

// TestStartIndexWatchRefusesTheseSchedules checks the two rules of the
// schedule of a watch, in the words of this package: an interval that is
// not positive, then a jitter that is negative. Both are told before the
// sidecar is looked at, so a client whose sidecar is closed reads the same
// errors, and no watch is started. (New turns an interval of zero into five
// seconds, so only a negative one reaches the rule.)
func TestStartIndexWatchRefusesTheseSchedules(t *testing.T) {
	ctx := context.Background()
	repo := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	cases := []struct {
		interval, jitter time.Duration
		want             string
	}{
		{-time.Nanosecond, 0, "index watch interval must be > 0"},
		{time.Second, -time.Nanosecond, "index watch jitter must be >= 0"},
		{-time.Second, -time.Second, "index watch interval must be > 0"},
	}
	for _, c := range cases {
		cfg := offlineTestConfig(repo)
		cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
		cfg.Index.Interval, cfg.Index.Jitter = c.interval, c.jitter
		client := newFormatTestClient(t, cfg)
		for _, open := range []bool{false, true} {
			if open {
				if err := client.OpenIndex(ctx); err != nil {
					t.Fatalf("OpenIndex: %v", err)
				}
			}
			if err := client.StartIndexWatch(ctx); err == nil || err.Error() != c.want {
				t.Errorf("interval %s, jitter %s, sidecar open %v: StartIndexWatch = %v, want %q", c.interval, c.jitter, open, err, c.want)
			}
			if client.WatchResults() != nil {
				t.Errorf("interval %s, jitter %s: a watch was started", c.interval, c.jitter)
			}
		}
	}
}

// TestTheNumbersOfAPageAreTheUseCases checks that the two numbers this
// package exports about pages are the ones the use case pages with
// (internal/app/query): the exported constants are written out, because the
// exported API is pinned as text, so nothing else ties them to the code
// that reads a cursor and sizes a page.
func TestTheNumbersOfAPageAreTheUseCases(t *testing.T) {
	if QueryCursorVersion != queryapp.CursorVersion || DefaultQueryPageLimit != queryapp.DefaultPageLimit {
		t.Fatalf("QueryCursorVersion = %d and DefaultQueryPageLimit = %d; the use case pages with %d and %d",
			QueryCursorVersion, DefaultQueryPageLimit, queryapp.CursorVersion, queryapp.DefaultPageLimit)
	}
}

// TestThePackageReadsNoFileItself checks that no production file of the
// package imports os: the SDK is a composition root, and what it reads of
// the disk it reads through an adapter. Doctor asked the operating system
// itself whether the sidecar file exists; the probe of the sidecar now says
// so.
func TestThePackageReadsNoFileItself(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("list the files of the package: %v, %v", files, err)
	}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, spec := range parsed.Imports {
			if path, _ := strconv.Unquote(spec.Path.Value); path == "os" || strings.HasPrefix(path, "os/") || path == "io/fs" {
				t.Errorf("%s imports %s: the SDK reads the disk through its adapters", file, path)
			}
		}
	}
}

// TestClientDoctorChecksTheSidecarOnlyWhenItIsAFile checks when the health
// report looks at the sidecar: only when the configured path holds a file.
// A path that holds nothing, a blank one and a directory are no sidecar:
// the report has no index and no sidecar check, and is not graded for it.
// A file is examined, whatever it holds: one that is no sidecar is a
// critical finding. A path the operating system cannot examine fails the
// report with "stat index database: <cause>".
func TestClientDoctorChecksTheSidecarOnlyWhenItIsAFile(t *testing.T) {
	ctx := context.Background()
	repo := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	doctor := func(dbPath string) (DoctorReport, error) {
		t.Helper()
		cfg := offlineTestConfig(repo)
		cfg.Index.DBPath = dbPath
		return newFormatTestClient(t, cfg).Doctor(ctx)
	}

	dir := t.TempDir()
	for name, dbPath := range map[string]string{"nothing there": filepath.Join(dir, "missing.db"), "a blank path": " \t", "a directory": dir} {
		report, err := doctor(dbPath)
		if _, checked := report.Check("sidecar"); err != nil || report.Index != nil || checked {
			t.Errorf("%s: index %+v, sidecar checked %v, error %v; want a report without the sidecar", name, report.Index, checked, err)
		}
	}

	file := filepath.Join(dir, "plain.db")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	report, err := doctor(file)
	if check, checked := report.Check("sidecar"); err != nil || report.Index == nil || report.Index.Path != file || !checked || check.Status != DoctorCritical {
		t.Fatalf("a file that is no sidecar: index %+v, sidecar check %+v (%v), error %v; want it examined and found unreadable", report.Index, check, checked, err)
	}

	if runtime.GOOS == "windows" {
		return // Windows reports a path below a file as a path that does not exist
	}
	below := filepath.Join(file, "index.db")
	if _, err := doctor(below); err == nil || err.Error() != "stat index database: stat "+below+": not a directory" {
		t.Fatalf("a path below a file: error = %v, want \"stat index database: stat %s: not a directory\"", err, below)
	}
}
