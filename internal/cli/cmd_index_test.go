package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/spf13/cobra"
)

// indexTestRun executes the CLI in-process and returns stdout, stderr and the
// command error.
func indexTestRun(ctx context.Context, args ...string) (string, string, error) {
	root := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	return stdout.String(), stderr.String(), err
}

// indexTestRepo initializes a repository whose origin cannot be fetched, so
// every watch iteration with --fetch fails like an unreachable remote.
func indexTestRepo(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	remote := filepath.Join(t.TempDir(), "missing-remote.git")
	if _, stderr, err := indexTestRun(context.Background(), "--repo", repo, "init", "--name", "t", "--layout", "sharded", "--history-mode", "append", "--remote", remote); err != nil {
		t.Fatalf("init: %v (%s)", err, stderr)
	}
	return repo
}

func TestIndexWatchRetriesFailuresAndGivesUpWhenAsked(t *testing.T) {
	repo := indexTestRepo(t)
	db := filepath.Join(t.TempDir(), "index.db")

	_, stderr, err := indexTestRun(context.Background(), "--repo", repo, "index", "watch", "--db", db, "--interval", "5ms", "--quiet", "--exit-after-errors", "3")
	if !errors.Is(err, indexapp.ErrWatchGaveUp) {
		t.Fatalf("expected the watcher to give up after 3 errors, got %v", err)
	}
	// The first two failures are retried and reported even with --quiet; the
	// third is the command error.
	if n := strings.Count(stderr, "index sync failed"); n != 2 {
		t.Fatalf("expected 2 retried failures on stderr, got %d:\n%s", n, stderr)
	}
	if !strings.Contains(stderr, "consecutive errors: 2") {
		t.Fatalf("expected the consecutive error count, got:\n%s", stderr)
	}
}

func TestIndexWatchReportsFailuresAsJSONLines(t *testing.T) {
	repo := indexTestRepo(t)
	db := filepath.Join(t.TempDir(), "index.db")

	_, stderr, err := indexTestRun(context.Background(), "--json", "--repo", repo, "index", "watch", "--db", db, "--interval", "5ms", "--exit-after-errors", "2")
	if !errors.Is(err, indexapp.ErrWatchGaveUp) {
		t.Fatalf("expected give-up error, got %v", err)
	}
	var event struct {
		Event             string `json:"event"`
		Kind              string `json:"kind"`
		Message           string `json:"message"`
		ConsecutiveErrors int    `json:"consecutive_errors"`
		RetryInMillis     int64  `json:"retry_in_ms"`
	}
	line := strings.SplitN(strings.TrimSpace(stderr), "\n", 2)[0]
	if err := json.Unmarshal([]byte(line), &event); err != nil {
		t.Fatalf("expected a JSON line on stderr, got %q: %v", line, err)
	}
	if event.Event != "index_sync_error" || event.Kind == "" || event.Message == "" || event.ConsecutiveErrors != 1 || event.RetryInMillis < 5 {
		t.Fatalf("unexpected event %+v", event)
	}
}

func TestIndexWatchStopsCleanlyOnCancel(t *testing.T) {
	repo := indexTestRepo(t)
	db := filepath.Join(t.TempDir(), "index.db")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, _, err := indexTestRun(ctx, "--repo", repo, "index", "watch", "--db", db, "--interval", "20ms", "--quiet")
	if err != nil {
		t.Fatalf("a canceled watcher must exit cleanly, got %v", err)
	}
}

func TestIndexWatchOnceSucceedsOnAnEmptyRepository(t *testing.T) {
	repo := indexTestRepo(t)
	db := filepath.Join(t.TempDir(), "index.db")

	stdout, stderr, err := indexTestRun(context.Background(), "--json", "--repo", repo, "index", "watch", "--db", db, "--once", "--fetch=false")
	if err != nil {
		t.Fatalf("watch --once: %v (%s)", err, stderr)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("expected the sync result as JSON, got %q", stdout)
	}
	if _, ok := out["unique_violations"]; ok {
		t.Fatalf("unique_violations must be omitted when zero: %s", stdout)
	}
}

func TestIndexCommandsValidateNewFlags(t *testing.T) {
	repo := indexTestRepo(t)
	db := filepath.Join(t.TempDir(), "index.db")
	cases := [][]string{
		{"--repo", repo, "index", "sync", "--db", db, "--batch-docs", "0"},
		{"--repo", repo, "index", "watch", "--db", db, "--batch-docs", "-1"},
		{"--repo", repo, "index", "watch", "--db", db, "--exit-after-errors", "-1"},
	}
	for _, args := range cases {
		_, _, err := indexTestRun(context.Background(), args...)
		if exit := NormalizeError(err); exit.Code != ExitInvalid || exit.Kind != KindValidation {
			t.Fatalf("%v: expected a validation error, got %+v", args, exit)
		}
	}
}

func TestIndexSyncResultReportsUniqueViolations(t *testing.T) {
	cmd := &cobra.Command{}
	var out bytes.Buffer
	cmd.SetOut(&out)
	if err := writeIndexSyncResult(cmd, indexapp.SyncResult{UniqueViolations: 2, LastCommit: "abc"}, true); err != nil {
		t.Fatalf("write: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload["unique_violations"] != float64(2) {
		t.Fatalf("expected unique_violations=2, got %v", payload)
	}

	out.Reset()
	if err := writeIndexSyncResult(cmd, indexapp.SyncResult{UniqueViolations: 2}, false); err != nil {
		t.Fatalf("write text: %v", err)
	}
	if !strings.Contains(out.String(), "Unique Violations: 2") {
		t.Fatalf("expected the text summary to mention violations, got %q", out.String())
	}
}
