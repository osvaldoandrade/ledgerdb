package sqliteindex

import (
	"context"
	"database/sql"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// openSnapshotTestDB opens (creating) a database through a URI so paths with
// special characters work, pinned to one connection so pragmas stick. Unlike
// openReader of store_test.go, which opens a plain path the way an external
// reader does, it needs the URI for the paths of
// TestSnapshotToCapturesLiveWALDatabase. The database closes when the test
// ends; a failure to open fails the test.
//
// Time: O(1) | Space: O(1): sql.Open connects lazily.
func openSnapshotTestDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", snapshotURI(path, url.Values{"mode": {"rwc"}}))
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// snapshotTestExec runs stmts in order on db, a database, a connection or a
// transaction, and fails the test at the first one SQLite refuses.
//
// Time: O(k) | Space: O(1), plus what each statement costs, where k is
// len(stmts).
func snapshotTestExec(t *testing.T, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
}

// snapshotTestCount opens the database at path read-only, on a connection
// of its own that it closes, and returns the number of rows of table; it
// fails the test when it cannot.
//
// Time: O(r) | Space: O(1), where r is the number of rows of table.
func snapshotTestCount(t *testing.T, path, table string) int {
	t.Helper()
	db, err := sql.Open("sqlite", snapshotURI(path, url.Values{"mode": {"ro"}}))
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = db.Close() }()
	var n int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("count %s in %s: %v", table, path, err)
	}
	return n
}

// snapshotTestCopy copies the file src to dst byte for byte, the way the old
// backup copied a sidecar, and fails the test on any error.
//
// Time: O(d) | Space: O(1), where d is the size of the file, which io.Copy
// streams.
func snapshotTestCopy(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestSnapshotToCapturesLiveWALDatabase checks the reason SnapshotTo exists.
// A live WAL database keeps its newest commits in the -wal file. The old
// backup copied only the main file and archived a database that was missing
// them; SnapshotTo must capture every committed row and nothing uncommitted.
func TestSnapshotToCapturesLiveWALDatabase(t *testing.T) {
	name := "side car ?#%" // characters a SQLite URI must escape
	if runtime.GOOS == "windows" {
		name = "side car #%" // '?' cannot appear in a Windows file name
	}
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "index.db")
	writer := openSnapshotTestDB(t, src)
	snapshotTestExec(t, writer,
		"PRAGMA journal_mode = WAL",
		"PRAGMA wal_autocheckpoint = 0",
		"CREATE TABLE docs (id TEXT PRIMARY KEY, payload TEXT)",
		"INSERT INTO docs VALUES ('a', '{}'), ('b', '{}'), ('c', '{}')",
	)

	// Uncommitted work from a second connection must not leak into the copy.
	other := openSnapshotTestDB(t, src)
	conn, err := other.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	snapshotTestExec(t, conn, "BEGIN IMMEDIATE", "INSERT INTO docs VALUES ('uncommitted', '{}')")

	// Demonstrate the bug the snapshot fixes: the main file alone is stale.
	raw := filepath.Join(t.TempDir(), "raw.db")
	snapshotTestCopy(t, src, raw)
	rawDB, err := sql.Open("sqlite", snapshotURI(raw, url.Values{"mode": {"ro"}}))
	if err != nil {
		t.Fatal(err)
	}
	var rawCount int
	rawErr := rawDB.QueryRow("SELECT count(*) FROM docs").Scan(&rawCount)
	_ = rawDB.Close()
	if rawErr == nil && rawCount == 3 {
		t.Fatalf("raw file copy unexpectedly contains the WAL commits; test no longer exercises the WAL case")
	}

	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(context.Background(), src, dst); err != nil {
		t.Fatalf("SnapshotTo: %v", err)
	}
	if got := snapshotTestCount(t, dst, "docs"); got != 3 {
		t.Fatalf("snapshot has %d committed rows, want 3", got)
	}
	if _, err := os.Stat(dst + "-wal"); err == nil {
		t.Fatalf("snapshot must be standalone, found %s-wal", dst)
	}

	snapshotTestExec(t, conn, "ROLLBACK")
	if got := snapshotTestCount(t, src, "docs"); got != 3 {
		t.Fatalf("source changed by snapshot: %d rows", got)
	}
}

// TestSnapshotToClosedWALDatabaseLeavesNoCompanionFiles checks that a
// snapshot of a WAL database nobody has open removes the -wal and -shm files
// its connection had to create, so that a backup run as another user leaves
// nothing behind that breaks the next index sync, and that the copy holds
// the rows.
func TestSnapshotToClosedWALDatabaseLeavesNoCompanionFiles(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "index.db")
	db, err := sql.Open("sqlite", snapshotURI(src, url.Values{"mode": {"rwc"}}))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	snapshotTestExec(t, db, "PRAGMA journal_mode = WAL", "CREATE TABLE t (x)", "INSERT INTO t VALUES (1)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(context.Background(), src, dst); err != nil {
		t.Fatalf("SnapshotTo: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(src + suffix); err == nil {
			t.Fatalf("snapshot left %s%s behind in the sidecar directory", src, suffix)
		}
	}
	if got := snapshotTestCount(t, dst, "t"); got != 1 {
		t.Fatalf("snapshot rows = %d, want 1", got)
	}
}

// TestSnapshotToMissingSourceFailsWithoutCreatingIt checks that a missing
// source fails the snapshot, which then creates neither the source, as an
// opening with mode=rwc would, nor a destination.
func TestSnapshotToMissingSourceFailsWithoutCreatingIt(t *testing.T) {
	src := filepath.Join(t.TempDir(), "missing.db")
	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(context.Background(), src, dst); err == nil {
		t.Fatal("expected error for missing source")
	}
	if _, err := os.Stat(src); err == nil {
		t.Fatal("SnapshotTo created the missing source database")
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("SnapshotTo left a destination file")
	}
}

// TestSnapshotToRejectsDirectorySource checks that a directory is refused as
// a source.
func TestSnapshotToRejectsDirectorySource(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(context.Background(), t.TempDir(), dst); err == nil {
		t.Fatal("expected error for directory source")
	}
}

// TestSnapshotToRefusesExistingDestination checks that an existing
// destination is refused and left as it was: a failed snapshot removes its
// destination, so that must never be a file the caller had.
func TestSnapshotToRefusesExistingDestination(t *testing.T) {
	src := filepath.Join(t.TempDir(), "index.db")
	snapshotTestExec(t, openSnapshotTestDB(t, src), "CREATE TABLE t (x)")
	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := os.WriteFile(dst, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := SnapshotTo(context.Background(), src, dst); err == nil {
		t.Fatal("expected error for existing destination")
	}
	data, err := os.ReadFile(dst)
	if err != nil || string(data) != "keep me" {
		t.Fatalf("existing destination was modified: %q %v", data, err)
	}
}

// TestSnapshotToRemovesPartialOutputOnFailure checks that a snapshot that
// fails while it copies (the source is not a database) leaves no
// destination file for the caller to archive.
func TestSnapshotToRemovesPartialOutputOnFailure(t *testing.T) {
	src := filepath.Join(t.TempDir(), "garbage.db")
	if err := os.WriteFile(src, []byte("this is definitely not a sqlite database file"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(context.Background(), src, dst); err == nil {
		t.Fatal("expected error for a non-database source")
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("failed snapshot left a destination file")
	}
}

// TestSnapshotToHonorsCanceledContext checks that a cancelled context fails
// the snapshot before it writes anything.
func TestSnapshotToHonorsCanceledContext(t *testing.T) {
	src := filepath.Join(t.TempDir(), "index.db")
	snapshotTestExec(t, openSnapshotTestDB(t, src), "CREATE TABLE t (x)")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(ctx, src, dst); err == nil {
		t.Fatal("expected context error")
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("canceled snapshot left a destination file")
	}
}
