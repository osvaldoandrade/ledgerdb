package sqliteindex

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/query"
)

// queryTestStore returns a Store on a new sidecar, closed when the test
// ends, with a table items of three rows, ids 1 to 3.
func queryTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatalf("open sidecar: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, statement := range []string{
		"CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)",
		"INSERT INTO items (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
	} {
		if _, err := store.DB().ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return store
}

// TestStoreQueryReturnsTheRowsOfTheDriver checks the half of the query port
// the pages of the SDK read through: Query binds the arguments it is given
// and returns rows that read as those of database/sql do, column by column,
// in order; closing them frees the one connection of the Store for the next
// call. A Store is the port (query.Index), with its ReadDoc.
func TestStoreQueryReturnsTheRowsOfTheDriver(t *testing.T) {
	ctx := context.Background()
	store := queryTestStore(t)
	var index query.Index = store

	rows, err := index.Query(ctx, "SELECT id, name FROM items WHERE id > ? ORDER BY id", []any{1})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if cols, err := rows.Columns(); err != nil || len(cols) != 2 || cols[0] != "id" || cols[1] != "name" {
		t.Fatalf("Columns = %v, %v; want id and name", cols, err)
	}
	var got [][2]any
	for rows.Next() {
		var id, name any
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, [2]any{id, name})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if want := [][2]any{{int64(2), "b"}, {int64(3), "c"}}; len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The connection is free again: a page of the use case reads through it.
	page, next, err := query.Page[map[string]any](ctx, index, "SELECT id FROM items ORDER BY id", nil, "", 2)
	if err != nil || len(page) != 2 || page[1]["id"] != int64(2) || next == "" {
		t.Fatalf("a page of two rows = %v, cursor %q, error %v", page, next, err)
	}
}

// TestStoreQueryReturnsTheErrorsOfTheDriverAsTheyAre checks what Query
// returns when the statement does not run: the error of the driver itself,
// with the text the SDK has always handed to its callers, and no rows at
// all, as an interface that is nil (a nil *sql.Rows inside it would not
// be).
func TestStoreQueryReturnsTheErrorsOfTheDriverAsTheyAre(t *testing.T) {
	ctx := context.Background()
	store := queryTestStore(t)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	cases := []struct {
		name      string
		ctx       context.Context
		statement string
		args      []any
		want      string
	}{
		{"a statement SQLite refuses", ctx, "SELECT id FROM items ORDER", nil, "SQL logic error: incomplete input (1)"},
		{"a table that does not exist", ctx, "SELECT id FROM missing", nil, "SQL logic error: no such table: missing (1)"},
		{"an argument too few", ctx, "SELECT id FROM items WHERE id > ? AND id < ?", []any{1}, "missing argument with index 2"},
		{"a context that has ended", canceled, "SELECT id FROM items", nil, "context canceled"},
	}
	for _, c := range cases {
		rows, err := store.Query(c.ctx, c.statement, c.args)
		if err == nil || err.Error() != c.want || rows != nil {
			t.Errorf("%s: rows %v, error %v; want no rows and %q", c.name, rows, err, c.want)
		}
	}
	if _, err := store.Query(canceled, "SELECT id FROM items", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("a context that has ended: %v does not match context.Canceled", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if rows, err := store.Query(ctx, "SELECT id FROM items", nil); err == nil || err.Error() != "sql: database is closed" || rows != nil {
		t.Errorf("after Close: rows %v, error %v; want no rows and \"sql: database is closed\"", rows, err)
	}
}

// TestSidecarExistsSaysWhetherAFileIsThere checks the answer a root asks
// for before it has a sidecar examined: true for a file, whatever it holds,
// and false, without an error, for a path that holds nothing, a blank one
// and a directory. Nothing is created. An error of the stat other than a
// missing file comes back as it is.
func TestSidecarExistsSaysWhetherAFileIsThere(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "index.db")
	if err := os.WriteFile(file, []byte("not a database"), 0o644); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing.db")
	for path, want := range map[string]bool{file: true, missing: false, "": false, " \t\n": false, dir: false} {
		if got, err := (Sidecar{}).Exists(path); err != nil || got != want {
			t.Errorf("Exists(%q) = %v, %v; want %v", path, got, err, want)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Exists created %s (stat error: %v)", missing, err)
	}
	if runtime.GOOS == "windows" {
		return // Windows reports a path below a file as a path that does not exist
	}
	below := filepath.Join(file, "index.db")
	got, err := (Sidecar{}).Exists(below)
	var pathErr *os.PathError
	if got || !errors.As(err, &pathErr) || err.Error() != "stat "+below+": not a directory" {
		t.Fatalf("Exists(%q) = %v, %v; want false and the error of the stat as it is", below, got, err)
	}
}
