package ledgerdbsdk

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// newQueryTestClient returns a client whose sidecar is open on an empty
// SQLite database in a temporary directory of the test (sqliteindex.Open),
// set on the client directly: QueryPaginated reads only the sidecar, so the
// client needs no repository. The database is closed when the test ends. It
// fails the test with t.Fatalf when the database does not open.
//
// Time: O(1) | Space: O(1): one database file.
func newQueryTestClient(t *testing.T) *Client {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")
	store, err := sqliteindex.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return &Client{cfg: Config{RepoPath: dir, Index: IndexConfig{DBPath: dbPath}}, indexStore: store, db: store.DB()}
}

// TestQueryCursorRoundTrip checks that a query cursor decodes to the offset
// it was made for, with the current cursor version: a page cursor that does
// not round-trip would resume a paginated query at the wrong row.
func TestQueryCursorRoundTrip(t *testing.T) {
	token := encodeQueryCursor(42)
	if token == "" {
		t.Fatal("expected non-empty token")
	}
	decoded, err := decodeQueryCursor(token)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Offset != 42 || decoded.Version != QueryCursorVersion {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
}

// TestDecodeQueryCursorRejectsGarbage checks that a cursor that is not
// base64 fails with an error matching ErrInvalidCursor, the one error a
// caller can match for a bad cursor.
func TestDecodeQueryCursorRejectsGarbage(t *testing.T) {
	if _, err := decodeQueryCursor("!!!not-base64!!!"); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

// TestHasOrderBy checks the textual ORDER BY check of QueryPaginated: found
// in either case, and absent from queries without one, which QueryPaginated
// must refuse because SQLite may then return the rows of two pages in
// different orders.
func TestHasOrderBy(t *testing.T) {
	cases := []struct {
		query string
		want  bool
	}{
		{"SELECT * FROM t ORDER BY id", true},
		{"select * from t order by id", true},
		{"SELECT * FROM t", false},
		{"SELECT * FROM t WHERE x = 1", false},
	}
	for _, c := range cases {
		if got := hasOrderBy(c.query); got != c.want {
			t.Errorf("hasOrderBy(%q) = %v, want %v", c.query, got, c.want)
		}
	}
}

// TestQueryPaginatedAgainstSQLite checks QueryPaginated on a real SQLite
// table of seven rows, three per page: each page starts where the cursor of
// the one before ended, rows come back as maps of column to value, and the
// short last page has no next cursor, which is how callers know to stop.
func TestQueryPaginatedAgainstSQLite(t *testing.T) {
	client := newQueryTestClient(t)
	db := client.db
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 7; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (?, ?)`, i, "item"); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	// Page 1: 3 rows, expect next cursor.
	rows, next, err := client.QueryPaginated(ctx, `SELECT id, name FROM items ORDER BY id`, nil, "", 3)
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("page1: expected 3 rows, got %d", len(rows))
	}
	if got := rows[0]["id"]; got != int64(1) {
		t.Fatalf("page1[0]: expected id=1, got %v", got)
	}
	if next == "" {
		t.Fatal("page1: expected next cursor")
	}

	// Page 2.
	rows2, next2, err := client.QueryPaginated(ctx, `SELECT id, name FROM items ORDER BY id`, nil, next, 3)
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if len(rows2) != 3 {
		t.Fatalf("page2: expected 3 rows, got %d", len(rows2))
	}
	if got := rows2[0]["id"]; got != int64(4) {
		t.Fatalf("page2[0]: expected id=4, got %v", got)
	}
	if next2 == "" {
		t.Fatal("page2: expected next cursor")
	}

	// Page 3: last page (1 row), no next cursor.
	rows3, next3, err := client.QueryPaginated(ctx, `SELECT id, name FROM items ORDER BY id`, nil, next2, 3)
	if err != nil {
		t.Fatalf("page3: %v", err)
	}
	if len(rows3) != 1 {
		t.Fatalf("page3: expected 1 row, got %d", len(rows3))
	}
	if got := rows3[0]["id"]; got != int64(7) {
		t.Fatalf("page3[0]: expected id=7, got %v", got)
	}
	if next3 != "" {
		t.Fatalf("page3: expected empty cursor, got %q", next3)
	}
}

// TestQueryPaginatedRejectsMissingOrderBy checks that QueryPaginated refuses
// a query without ORDER BY with ErrMissingOrderBy before running it.
func TestQueryPaginatedRejectsMissingOrderBy(t *testing.T) {
	client := newQueryTestClient(t)

	_, _, err := client.QueryPaginated(context.Background(), `SELECT 1`, nil, "", 10)
	if !errors.Is(err, ErrMissingOrderBy) {
		t.Fatalf("expected ErrMissingOrderBy, got %v", err)
	}
}

// TestQueryPaginatedRejectsInvalidCursor checks that QueryPaginated refuses
// a cursor that does not decode with an error matching ErrInvalidCursor,
// rather than starting over at the first page.
func TestQueryPaginatedRejectsInvalidCursor(t *testing.T) {
	client := newQueryTestClient(t)

	_, _, err := client.QueryPaginated(context.Background(), `SELECT 1 ORDER BY 1`, nil, "!!!garbage!!!", 10)
	if !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

// newQueryTestItems returns newQueryTestClient with a table items of rows
// rows, whose id runs from 1 to rows. It fails the test with t.Fatalf when
// a statement fails.
//
// Time: O(n) | Space: O(1), where n is rows.
func newQueryTestItems(t *testing.T, rows int) *Client {
	t.Helper()
	client := newQueryTestClient(t)
	ctx := context.Background()
	if _, err := client.db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= rows; i++ {
		if _, err := client.db.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (?, ?)`, i, "item"); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	return client
}

// queryTestPages reads query page by page, limit rows at a time, following
// each cursor, and returns the ids of every page in order. It fails the
// test with t.Fatalf when a page fails, or when the cursors go on past
// maxPages pages: a cursor that does not advance returns the same page for
// ever.
//
// Time: O(p) | Space: O(r), where p is the number of pages and r the number
// of rows.
func queryTestPages(t *testing.T, client *Client, query string, args []any, limit, maxPages int) [][]int64 {
	t.Helper()
	var pages [][]int64
	for cursor := ""; ; {
		if len(pages) == maxPages {
			t.Fatalf("%q: still a next cursor after %d pages: %v", query, maxPages, pages)
		}
		rows, next, err := client.QueryPaginated(context.Background(), query, args, cursor, limit)
		if err != nil {
			t.Fatalf("%q: page %d: %v", query, len(pages)+1, err)
		}
		ids := make([]int64, len(rows))
		for i, row := range rows {
			ids[i] = row["id"].(int64)
		}
		pages = append(pages, ids)
		if next == "" {
			return pages
		}
		cursor = next
	}
}

// TestQueryPaginatedPagesAQueryThatEndsInAComment checks that a query whose
// last line is a "--" comment is paged like any other: three pages of seven
// rows, each starting where the one before ended. The LIMIT and OFFSET used
// to be appended to that last line, where the comment swallowed them: the
// query then ran without them, and every cursor returned the first page.
//
// A comment after the ';' of the query is the one case that cannot page:
// the ';' ended the statement, so the clause comes too late and SQLite
// refuses it. That is an error the caller sees, where the comment used to
// swallow the clause like the others.
func TestQueryPaginatedPagesAQueryThatEndsInAComment(t *testing.T) {
	client := newQueryTestItems(t, 7)
	want := [][]int64{{1, 2, 3}, {4, 5, 6}, {7}}
	for _, query := range []string{
		"SELECT id FROM items ORDER BY id -- oldest first",
		"SELECT id FROM items ORDER BY id -- oldest first\n",
		"SELECT id FROM items -- every item\nORDER BY id -- oldest first; really",
		"SELECT id FROM items ORDER BY id /* oldest first */ ;",
	} {
		if got := queryTestPages(t, client, query, nil, 3, 4); !slices.EqualFunc(got, want, slices.Equal[[]int64]) {
			t.Errorf("%q: pages = %v, want %v", query, got, want)
		}
	}

	rows, next, err := client.QueryPaginated(context.Background(), "SELECT id FROM items ORDER BY id; -- oldest first", nil, "", 3)
	if err == nil || !strings.Contains(err.Error(), `near "LIMIT": syntax error`) {
		t.Errorf("a comment after the ';': %d rows, cursor %q, error %v; want SQLite's syntax error at the LIMIT after the ';'", len(rows), next, err)
	}
}

// TestHasOrderByMatchesTheKeywordsAsWords checks the ORDER BY check on what
// the plain search for "ORDER BY" got wrong: the two keywords are found
// with any white space between them, a line break included, and next to
// punctuation, and they are not found inside longer words. A query with its
// ORDER and its BY on two lines must then page, where it was refused with
// ErrMissingOrderBy.
func TestHasOrderByMatchesTheKeywordsAsWords(t *testing.T) {
	cases := []struct {
		query string
		want  bool
	}{
		{"SELECT id FROM items ORDER\nBY id", true},
		{"SELECT id FROM items\norder \t\r\n by id", true},
		{"SELECT id FROM items ORDER  BY id", true},
		{"SELECT id FROM (SELECT id FROM items)ORDER BY\"id\"", true},
		{"SELECT id FROM items WHERE name = 'reorder by hand'", false},
		{"SELECT id FROM items WHERE name = 'order bytes'", false},
		{"SELECT order_by FROM items", false},
		{"SELECT id FROM items ORDERBY id", false},
	}
	for _, c := range cases {
		if got := hasOrderBy(c.query); got != c.want {
			t.Errorf("hasOrderBy(%q) = %v, want %v", c.query, got, c.want)
		}
	}

	client := newQueryTestItems(t, 4)
	want := [][]int64{{1, 2, 3}, {4}}
	if got := queryTestPages(t, client, "SELECT id FROM items\nORDER\n  BY id", nil, 3, 3); !slices.EqualFunc(got, want, slices.Equal[[]int64]) {
		t.Errorf("pages of a query with ORDER and BY on two lines = %v, want %v", got, want)
	}
	if _, _, err := client.QueryPaginated(context.Background(), "SELECT id FROM items WHERE name <> 'reorder by hand'", nil, "", 3); err != ErrMissingOrderBy {
		t.Errorf("a query with \"order by\" only inside a longer word: error = %v, want ErrMissingOrderBy", err)
	}
}

// TestQueryPaginatedRejectsALimitAboveTheMaximum checks that a limit above
// maxQueryPageLimit is refused with an error matching ErrInvalidCursor that
// names the limit, before the query runs, and that the maximum itself is
// accepted. The largest int used to crash the caller: the room for that
// many rows cannot be allocated, and the one row more that is asked of
// SQLite overflowed.
func TestQueryPaginatedRejectsALimitAboveTheMaximum(t *testing.T) {
	client := newQueryTestItems(t, 3)
	ctx := context.Background()
	const query = `SELECT id FROM items ORDER BY id`

	rows, next, err := client.QueryPaginated(ctx, query, nil, "", maxQueryPageLimit)
	if err != nil || len(rows) != 3 || next != "" {
		t.Fatalf("limit %d: %d rows, cursor %q, error %v; want the 3 rows and no cursor", maxQueryPageLimit, len(rows), next, err)
	}
	if math.MaxInt == maxQueryPageLimit {
		return // an int of 32 bits holds no limit above the maximum
	}
	above := maxQueryPageLimit // a variable: as a constant the sum would not compile where int has 32 bits
	above++
	for _, limit := range []int{math.MaxInt, math.MaxInt - 1, above} {
		rows, next, err := client.QueryPaginated(ctx, query, nil, "", limit)
		if !errors.Is(err, ErrInvalidCursor) || rows != nil || next != "" {
			t.Fatalf("limit %d: %d rows, cursor %q, error %v; want an error matching ErrInvalidCursor", limit, len(rows), next, err)
		}
		if want := "ledgerdb-sdk: invalid cursor: limit " + strconv.Itoa(limit) + " exceeds 2147483647"; err.Error() != want {
			t.Fatalf("limit %d: error = %q, want %q", limit, err, want)
		}
	}
}

// TestQueryPaginatedTakesMemoryForItsRowsNotItsLimit checks that a large
// limit costs nothing by itself: a page of three rows read with a limit of
// sixteen million allocates less than a mebibyte. The slice of the page
// used to be made with room for limit rows before the first one was read,
// here 128 MiB.
func TestQueryPaginatedTakesMemoryForItsRowsNotItsLimit(t *testing.T) {
	client := newQueryTestItems(t, 3)
	const limit = 1 << 24

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rows, next, err := client.QueryPaginated(context.Background(), `SELECT id FROM items ORDER BY id`, nil, "", limit)
	runtime.ReadMemStats(&after)
	if err != nil || len(rows) != 3 || next != "" {
		t.Fatalf("%d rows, cursor %q, error %v; want the 3 rows and no cursor", len(rows), next, err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
		t.Fatalf("a page of 3 rows with limit %d allocated %d bytes", limit, allocated)
	}
}

// TestQueryPaginatedBindsTheArgumentsAsQueryDoes pins what a paginated query
// binds: the arguments of the caller and nothing else, to parameters that
// are positional, numbered or named, on the first page and on the next.
// The driver ignores an argument the statement has no parameter for, and
// names the first parameter it has no argument for; both must stay as they
// are, which is why the LIMIT and the OFFSET are written into the statement
// rather than bound as two more arguments: bound, they would take the place
// of a missing argument, or an argument too many would take theirs.
func TestQueryPaginatedBindsTheArgumentsAsQueryDoes(t *testing.T) {
	client := newQueryTestItems(t, 7)
	cases := []struct {
		name  string
		query string
		args  []any
		want  [][]int64
	}{
		{"positional", `SELECT id FROM items WHERE id > ? ORDER BY id`, []any{2}, [][]int64{{3, 4, 5}, {6, 7}}},
		{"numbered", `SELECT id FROM items WHERE id > ?1 AND id <> ?1 + 2 ORDER BY id`, []any{2}, [][]int64{{3, 5, 6}, {7}}},
		{"named, in another order", `SELECT id FROM items WHERE id > :min AND id < :max ORDER BY id`, []any{sql.Named("max", 7), sql.Named("min", 1)}, [][]int64{{2, 3, 4}, {5, 6}}},
		{"one argument too many", `SELECT id FROM items WHERE id > ? ORDER BY id`, []any{4, 1}, [][]int64{{5, 6, 7}}},
		{"arguments without a parameter", `SELECT id FROM items ORDER BY id`, []any{5, 6}, [][]int64{{1, 2, 3}, {4, 5, 6}, {7}}},
	}
	for _, c := range cases {
		if got := queryTestPages(t, client, c.query, c.args, 3, 4); !slices.EqualFunc(got, c.want, slices.Equal[[]int64]) {
			t.Errorf("%s: pages = %v, want %v", c.name, got, c.want)
		}
	}

	_, _, err := client.QueryPaginated(context.Background(), `SELECT id FROM items WHERE id > ? AND id < ? ORDER BY id`, []any{2}, "", 3)
	if err == nil || err.Error() != "missing argument with index 2" {
		t.Errorf("one argument too few: error = %v, want the driver's \"missing argument with index 2\"", err)
	}
}
