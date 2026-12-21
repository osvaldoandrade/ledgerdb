package sqlitemaint

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newWALSidecar creates a sidecar with the contract table in WAL mode and
// leaves frames in the write-ahead log (the writer stays open so the WAL is
// not checkpointed on close).
func newWALSidecar(t *testing.T, lastCommit string) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	stmts := []string{
		"PRAGMA journal_mode = WAL",
		"CREATE TABLE ledger_index_state (id INTEGER PRIMARY KEY CHECK (id = 1), last_commit TEXT NOT NULL, last_state_tree TEXT NOT NULL DEFAULT '')",
		"INSERT INTO ledger_index_state (id, last_commit, last_state_tree) VALUES (1, '', '')",
		"CREATE TABLE filler (v TEXT)",
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := 0; i < 200; i++ {
		if _, err := tx.Exec("INSERT INTO filler (v) VALUES (?)", strings.Repeat("x", 512)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := db.Exec("UPDATE ledger_index_state SET last_commit = ? WHERE id = 1", lastCommit); err != nil {
		t.Fatalf("update state: %v", err)
	}
	return path, db
}

func TestMaintainCheckpointsAndTruncatesWAL(t *testing.T) {
	path, _ := newWALSidecar(t, "abc")
	before, err := os.Stat(path + "-wal")
	if err != nil || before.Size() == 0 {
		t.Fatalf("expected a non-empty WAL before maintenance: %v", err)
	}

	report, err := New().Maintain(context.Background(), path)
	if err != nil {
		t.Fatalf("Maintain: %v", err)
	}
	// A successful TRUNCATE checkpoint resets the log, so SQLite reports 0
	// frames; -1 would mean the database is not in WAL mode.
	if report.Skipped || !report.Optimized || report.Busy != 0 || report.LogFrames != 0 || report.CheckpointedFrames != 0 {
		t.Fatalf("unexpected report %+v", report)
	}
	after, err := os.Stat(path + "-wal")
	if err != nil || after.Size() != 0 {
		t.Fatalf("WAL must be truncated, size=%v err=%v", after, err)
	}
}

func TestMaintainAndProbeNeverCreateADatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "index.db")
	report, err := New().Maintain(context.Background(), path)
	if err != nil || !report.Skipped || report.Reason == "" {
		t.Fatalf("expected a skipped report, got %+v err=%v", report, err)
	}
	head, err := New().IndexHead(context.Background(), path)
	if err != nil || head.Exists {
		t.Fatalf("expected a missing sidecar, got %+v err=%v", head, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no database may be created, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Dir(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no directory may be created, stat err=%v", err)
	}
}

func TestIndexHeadReadsLastCommit(t *testing.T) {
	path, writer := newWALSidecar(t, "0123456789abcdef0123456789abcdef01234567")
	head, err := New().IndexHead(context.Background(), path)
	if err != nil || !head.Exists || head.LastCommit != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("unexpected head %+v err=%v", head, err)
	}
	if _, err := writer.Exec("DELETE FROM ledger_index_state"); err != nil {
		t.Fatal(err)
	}
	head, err = New().IndexHead(context.Background(), path)
	if err != nil || !head.Exists || head.LastCommit != "" {
		t.Fatalf("a missing state row means never synced, got %+v err=%v", head, err)
	}
}

func TestIndexHeadRejectsForeignDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "other.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE t (v TEXT)"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	head, err := New().IndexHead(context.Background(), path)
	if err == nil || !head.Exists {
		t.Fatalf("expected an error for a database without ledger_index_state, got %+v", head)
	}
}

func TestSidecarRejectsAmbiguousPaths(t *testing.T) {
	dir := t.TempDir()
	if _, err := New().IndexHead(context.Background(), dir); err == nil {
		t.Fatal("a directory is not a database")
	}
	if _, err := New().Maintain(context.Background(), " "); err == nil {
		t.Fatal("an empty path must be rejected")
	}
	weird := filepath.Join(dir, "a?b.db")
	if err := os.WriteFile(weird, nil, 0o644); err != nil {
		t.Skipf("cannot create a file with '?' here: %v", err)
	}
	if _, err := New().Maintain(context.Background(), weird); err == nil {
		t.Fatal("paths with '?' would be split by the driver and must be rejected")
	}
}
