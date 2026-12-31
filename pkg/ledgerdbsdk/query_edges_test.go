package ledgerdbsdk

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"strconv"
	"testing"
)

// queryTestCursor returns the cursor whose content is raw: unpadded
// base64url, as QueryPaginated writes its own.
func queryTestCursor(raw string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// TestQueryPaginatedCursorsAreTheseBytes pins the cursor a caller holds, byte
// for byte: the JSON {"v":1,"off":<offset>} in unpadded base64url, the
// offset being that of the page it resumes at. A program keeps a cursor
// between two calls, and may keep it across a release: one that the next
// release wrote differently, or read differently, would resume at another
// row. A cursor written by hand in that form is read like one of the
// client's.
func TestQueryPaginatedCursorsAreTheseBytes(t *testing.T) {
	client := newQueryTestItems(t, 7)
	ctx := context.Background()
	const query = `SELECT id FROM items ORDER BY id`

	want := []struct {
		cursor string
		ids    []int64
	}{
		{queryTestCursor(`{"v":1,"off":3}`), []int64{1, 2, 3}},
		{queryTestCursor(`{"v":1,"off":6}`), []int64{4, 5, 6}},
		{"", []int64{7}},
	}
	cursor := ""
	for page, w := range want {
		rows, next, err := client.QueryPaginated(ctx, query, nil, cursor, 3)
		if err != nil {
			t.Fatalf("page %d: %v", page+1, err)
		}
		ids := make([]int64, len(rows))
		for i, row := range rows {
			ids[i] = row["id"].(int64)
		}
		if next != w.cursor || !reflect.DeepEqual(ids, w.ids) {
			t.Fatalf("page %d = %v, next cursor %q; want %v and %q", page+1, ids, next, w.ids, w.cursor)
		}
		cursor = next
	}
	if want[0].cursor != "eyJ2IjoxLCJvZmYiOjN9" {
		t.Fatalf("the cursor of the second page is %q, want eyJ2IjoxLCJvZmYiOjN9", want[0].cursor)
	}

	// A cursor made by hand, with a member the client does not write and
	// the two it reads in another order.
	rows, next, err := client.QueryPaginated(ctx, query, nil, queryTestCursor(`{"x":true,"off":5,"v":1}`), 1)
	if err != nil || len(rows) != 1 || rows[0]["id"] != int64(6) || next != queryTestCursor(`{"v":1,"off":6}`) {
		t.Fatalf("a hand-made cursor at offset 5: rows %v, next %q, error %v; want the row 6 and the cursor of offset 6", rows, next, err)
	}
}

// TestQueryPaginatedRefusesTheseCursors pins the error of every cursor
// QueryPaginated cannot resume from: each matches ErrInvalidCursor and has
// the text a caller has always read, the reason included, and the query
// does not run (the table of the query does not exist, so a query that ran
// would fail with SQLite's words). No test read a cursor of another
// version or with a negative offset, the two reasons the client writes
// itself.
func TestQueryPaginatedRefusesTheseCursors(t *testing.T) {
	client := newQueryTestClient(t)
	cases := []struct{ name, cursor, want string }{
		{"not base64", "!!!", "ledgerdb-sdk: invalid cursor: illegal base64 data at input byte 0"},
		{"padded base64", "eyJ2IjoxLCJvZmYiOjQyfQ==", "ledgerdb-sdk: invalid cursor: illegal base64 data at input byte 22"},
		{"not JSON", queryTestCursor("not json"), "ledgerdb-sdk: invalid cursor: invalid character 'o' in literal null (expecting 'u')"},
		{"an array", queryTestCursor("[]"), "ledgerdb-sdk: invalid cursor: json: cannot unmarshal array into Go value of type ledgerdbsdk.queryCursor"},
		{"a number", queryTestCursor("12"), "ledgerdb-sdk: invalid cursor: json: cannot unmarshal number into Go value of type ledgerdbsdk.queryCursor"},
		{"a version that is no number", queryTestCursor(`{"v":"x"}`), "ledgerdb-sdk: invalid cursor: json: cannot unmarshal string into Go struct field queryCursor.v of type int"},
		{"an offset that is no integer", queryTestCursor(`{"v":1,"off":1.5}`), "ledgerdb-sdk: invalid cursor: json: cannot unmarshal number 1.5 into Go struct field queryCursor.off of type int"},
		{"another version", queryTestCursor(`{"v":2,"off":0}`), "ledgerdb-sdk: invalid cursor: unsupported version 2"},
		{"no version", queryTestCursor(`{"off":4}`), "ledgerdb-sdk: invalid cursor: unsupported version 0"},
		{"a negative offset", queryTestCursor(`{"v":1,"off":-1}`), "ledgerdb-sdk: invalid cursor: negative offset"},
	}
	for _, c := range cases {
		rows, next, err := client.QueryPaginated(context.Background(), `SELECT id FROM missing ORDER BY id`, nil, c.cursor, 3)
		if !errors.Is(err, ErrInvalidCursor) || rows != nil || next != "" {
			t.Errorf("%s: rows %v, cursor %q, error %v; want no page and an error matching ErrInvalidCursor", c.name, rows, next, err)
			continue
		}
		if err.Error() != c.want {
			t.Errorf("%s: error = %q, want %q", c.name, err, c.want)
		}
		if errors.Unwrap(err) != ErrInvalidCursor {
			t.Errorf("%s: the error wraps %v, want ErrInvalidCursor itself", c.name, errors.Unwrap(err))
		}
	}
}

// TestQueryPaginatedReadsADefaultPageWithoutALimit checks the size of a
// page whose caller names none: a limit of zero, or a negative one, reads
// DefaultQueryPageLimit rows and returns the cursor of the row after them.
// No test called QueryPaginated without a positive limit.
func TestQueryPaginatedReadsADefaultPageWithoutALimit(t *testing.T) {
	client := newQueryTestItems(t, DefaultQueryPageLimit+5)
	const query = `SELECT id FROM items ORDER BY id`
	for _, limit := range []int{0, -1, -1000} {
		rows, next, err := client.QueryPaginated(context.Background(), query, nil, "", limit)
		if err != nil || len(rows) != DefaultQueryPageLimit || next != queryTestCursor(`{"v":1,"off":`+strconv.Itoa(DefaultQueryPageLimit)+`}`) {
			t.Fatalf("limit %d: %d rows, cursor %q, error %v; want %d rows and the cursor of offset %d", limit, len(rows), next, err, DefaultQueryPageLimit, DefaultQueryPageLimit)
		}
		rest, next, err := client.QueryPaginated(context.Background(), query, nil, next, limit)
		if err != nil || len(rest) != 5 || next != "" || rest[0]["id"] != int64(DefaultQueryPageLimit+1) {
			t.Fatalf("limit %d, second page: %d rows, cursor %q, error %v; want the last 5 rows and no cursor", limit, len(rest), next, err)
		}
	}
}
