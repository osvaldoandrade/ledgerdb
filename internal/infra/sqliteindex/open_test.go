package sqliteindex

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestOpenExistingNeverCreatesTheFile checks that OpenExisting, query-only
// or not, creates neither a missing file nor its directory, even once a
// statement runs: what maintenance relies on for a sidecar deleted after
// its existence check.
func TestOpenExistingNeverCreatesTheFile(t *testing.T) {
	for _, queryOnly := range []bool{false, true} {
		dir := t.TempDir()
		for _, path := range []string{filepath.Join(dir, "index.db"), filepath.Join(dir, "missing", "index.db")} {
			db, err := OpenExisting(path, queryOnly)
			if err != nil {
				t.Fatalf("OpenExisting(%s, %v): %v", path, queryOnly, err)
			}
			_, err = db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
			_ = db.Close()
			if err == nil || !strings.Contains(err.Error(), "unable to open database file") {
				t.Errorf("a statement on a missing file (query-only %v) = %v, want SQLite's \"unable to open database file\"", queryOnly, err)
			}
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("query-only %v: OpenExisting left %v behind (%v)", queryOnly, entries, err)
		}
	}
}

// TestOpenExistingQueryOnly checks that a query-only handle refuses the
// write that the other kind of handle makes on the same file, that a
// relative path names the file in the working directory, and that neither
// handle leaves a -wal or -shm file next to the sidecar once it closes.
func TestOpenExistingQueryOnly(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := openTestStore(t, filepath.Join(dir, "index.db"), OpenOptions{}).Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, tc := range []struct {
		queryOnly bool
		want      string
	}{{true, "attempt to write a readonly database"}, {false, ""}} {
		db, err := OpenExisting("index.db", tc.queryOnly)
		if err != nil {
			t.Fatalf("OpenExisting: %v", err)
		}
		_, err = db.Exec("UPDATE ledger_index_state SET last_commit = 'c1'")
		_ = db.Close()
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("a write with query-only %v = %v, want %q", tc.queryOnly, err, tc.want)
		}
	}
	db, err := OpenExisting(filepath.Join(dir, "index.db"), true)
	if err != nil {
		t.Fatalf("OpenExisting: %v", err)
	}
	commit := queryString(t, db, "SELECT last_commit FROM ledger_index_state")
	_ = db.Close()
	if commit != "c1" {
		t.Fatalf("the write went elsewhere: last_commit = %q", commit)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != "index.db" {
		t.Fatalf("the handles left %v in the sidecar's directory (%v)", entries, err)
	}
}
