package query

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeIndex is an Index over rows held in memory. Query answers the
// statement Page hands it as SQLite would the clause Page appended: it
// reads the LIMIT and the OFFSET of the last line and serves that window of
// rows; it records every statement and its arguments, and how many of the
// row sets it handed out were closed. Each error it holds fails the step it
// is named after.
type fakeIndex struct {
	cols []string
	rows [][]any

	queryErr, colsErr, scanErr, rowsErr error

	statements []string
	args       [][]any
	closed     int

	docs   map[[2]string]indexapp.DocRecord
	docErr error
	reads  [][2]string
}

// Query records statement and args and returns the window of rows the last
// line of statement asks for, or queryErr.
func (f *fakeIndex) Query(_ context.Context, statement string, args []any) (Rows, error) {
	f.statements, f.args = append(f.statements, statement), append(f.args, args)
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	var limit, offset int
	last := statement[strings.LastIndexByte(statement, '\n')+1:]
	if _, err := fmt.Sscanf(last, "LIMIT %d OFFSET %d", &limit, &offset); err != nil {
		return nil, fmt.Errorf("statement %q does not end in a line LIMIT n OFFSET m: %w", statement, err)
	}
	window := f.rows[min(offset, len(f.rows)):]
	return &fakeRows{index: f, rows: window[:min(limit, len(window))]}, nil
}

// ReadDoc records the collection and the id and returns the row held for
// them, found=false without one, or docErr.
func (f *fakeIndex) ReadDoc(_ context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	f.reads = append(f.reads, [2]string{collection, docID})
	if f.docErr != nil {
		return indexapp.DocRecord{}, false, f.docErr
	}
	record, found := f.docs[[2]string{collection, docID}]
	return record, found, nil
}

// fakeRows are the Rows of a fakeIndex: rows, served one after the other,
// with the errors of the index it came from.
type fakeRows struct {
	index *fakeIndex
	rows  [][]any
	at    int // the row Scan copies, counted from 1; 0 before the first Next
}

// Columns returns the columns of the index, and colsErr.
func (r *fakeRows) Columns() ([]string, error) { return r.index.cols, r.index.colsErr }

// Next moves to the next row, and reports false after the last one, or at
// once when the rows fail (rowsErr).
func (r *fakeRows) Next() bool {
	if r.index.rowsErr != nil || r.at == len(r.rows) {
		return false
	}
	r.at++
	return true
}

// Scan copies the columns of the current row into dest, pointers to any as
// Page passes them, or returns scanErr.
func (r *fakeRows) Scan(dest ...any) error {
	if r.index.scanErr != nil {
		return r.index.scanErr
	}
	for i, value := range r.rows[r.at-1] {
		*dest[i].(*any) = value
	}
	return nil
}

// Err returns rowsErr.
func (r *fakeRows) Err() error { return r.index.rowsErr }

// Close counts the row set closed.
func (r *fakeRows) Close() error { r.index.closed++; return nil }

// pageTestItems returns a fakeIndex with one column, id, and n rows whose
// ids run from 1 to n.
func pageTestItems(n int) *fakeIndex {
	index := &fakeIndex{cols: []string{"id"}}
	for id := 1; id <= n; id++ {
		index.rows = append(index.rows, []any{int64(id)})
	}
	return index
}

// pageTestCursor returns the cursor whose content is raw: unpadded
// base64url, as Page writes its own.
func pageTestCursor(raw string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// pageTestRow is a row type of a caller, as the SDK's QueryRow is one.
type pageTestRow map[string]any

// TestPageReadsAQueryPageByPage reads seven rows three at a time and checks
// everything a page is made of: the rows, in order, as maps from the column
// to its value, in the row type of the caller; the cursor of the next page,
// byte for byte, and none after the last; the statement the port is given,
// which is the query with one line more that asks for one row more than
// the page, at the offset of the cursor; the arguments, which are the
// caller's slice itself; and the rows of every statement closed.
func TestPageReadsAQueryPageByPage(t *testing.T) {
	index := pageTestItems(7)
	args := []any{"a", 2}
	const query = "SELECT id FROM items ORDER BY id"
	pages := []struct {
		ids       []int64
		next      string
		statement string
	}{
		{[]int64{1, 2, 3}, pageTestCursor(`{"v":1,"off":3}`), query + "\nLIMIT 4 OFFSET 0"},
		{[]int64{4, 5, 6}, pageTestCursor(`{"v":1,"off":6}`), query + "\nLIMIT 4 OFFSET 3"},
		{[]int64{7}, "", query + "\nLIMIT 4 OFFSET 6"},
	}
	cursor := ""
	for i, want := range pages {
		rows, next, err := Page[pageTestRow](context.Background(), index, query, args, cursor, 3)
		if err != nil {
			t.Fatalf("page %d: %v", i+1, err)
		}
		ids := make([]int64, len(rows))
		for j, row := range rows {
			if len(row) != 1 {
				t.Fatalf("page %d, row %d = %v, want the one column id", i+1, j, row)
			}
			ids[j] = row["id"].(int64)
		}
		if !slices.Equal(ids, want.ids) || next != want.next {
			t.Fatalf("page %d = %v, next cursor %q; want %v and %q", i+1, ids, next, want.ids, want.next)
		}
		if got := index.statements[i]; got != want.statement {
			t.Fatalf("page %d ran %q, want %q", i+1, got, want.statement)
		}
		if got := index.args[i]; len(got) != len(args) || &got[0] != &args[0] {
			t.Fatalf("page %d bound %v, want the arguments of the caller as they are", i+1, got)
		}
		cursor = next
	}
	if index.closed != len(pages) {
		t.Fatalf("%d row sets closed after %d pages", index.closed, len(pages))
	}
}

// TestPageWritesTheClauseOnALineOfItsOwn checks what Page does to the end of
// a query before it appends its clause: surrounding white space and every
// final ';' go, and nothing else, so a "--" comment at the end of the query
// stays, and ends at the line break before the clause.
func TestPageWritesTheClauseOnALineOfItsOwn(t *testing.T) {
	const clause = "\nLIMIT 3 OFFSET 0"
	for query, want := range map[string]string{
		"SELECT 1 ORDER BY 1":                "SELECT 1 ORDER BY 1" + clause,
		"  SELECT 1 ORDER BY 1 \n":           "SELECT 1 ORDER BY 1" + clause,
		"SELECT 1 ORDER BY 1;":               "SELECT 1 ORDER BY 1" + clause,
		"SELECT 1 ORDER BY 1;;\n":            "SELECT 1 ORDER BY 1" + clause,
		"SELECT 1 ORDER BY 1 -- first":       "SELECT 1 ORDER BY 1 -- first" + clause,
		"SELECT 1 ORDER BY 1; -- after it":   "SELECT 1 ORDER BY 1; -- after it" + clause,
		"SELECT 1 -- a;\nORDER BY 1 /* b */": "SELECT 1 -- a;\nORDER BY 1 /* b */" + clause,
	} {
		index := pageTestItems(0)
		if _, _, err := Page[pageTestRow](context.Background(), index, query, nil, "", 2); err != nil {
			t.Errorf("%q: %v", query, err)
			continue
		}
		if got := index.statements[0]; got != want {
			t.Errorf("%q ran %q, want %q", query, got, want)
		}
	}
}

// TestPageLimits checks the size of a page: DefaultPageLimit for a limit
// that is not positive, the limit itself up to MaxPageLimit, whose one row
// more is asked for without overflow, and a *CursorError that names the
// limit above it, before the port is called. It also pins the three numbers.
func TestPageLimits(t *testing.T) {
	if CursorVersion != 1 || DefaultPageLimit != 100 || MaxPageLimit != math.MaxInt32 {
		t.Fatalf("CursorVersion, DefaultPageLimit, MaxPageLimit = %d, %d, %d; want 1, 100, %d", CursorVersion, DefaultPageLimit, MaxPageLimit, math.MaxInt32)
	}
	const query = "SELECT id FROM items ORDER BY id"
	for limit, want := range map[int]string{
		0:            "LIMIT 101 OFFSET 0",
		-7:           "LIMIT 101 OFFSET 0",
		1:            "LIMIT 2 OFFSET 0",
		MaxPageLimit: "LIMIT 2147483648 OFFSET 0",
	} {
		index := pageTestItems(105)
		rows, next, err := Page[pageTestRow](context.Background(), index, query, nil, "", limit)
		if err != nil || !strings.HasSuffix(index.statements[0], "\n"+want) {
			t.Fatalf("limit %d ran %q, error %v; want the clause %q", limit, index.statements, err, want)
		}
		size := min(max(limit, 0), 105)
		if limit <= 0 {
			size = DefaultPageLimit
		}
		if len(rows) != size || (next == "") != (size == 105) {
			t.Fatalf("limit %d: %d rows, cursor %q; want %d rows", limit, len(rows), next, size)
		}
	}
	if MaxPageLimit == math.MaxInt {
		return // an int of 32 bits holds no limit above the maximum
	}
	above := MaxPageLimit // a variable: as a constant the sum would not compile where int has 32 bits
	above++
	for _, limit := range []int{above, math.MaxInt} {
		index := pageTestItems(3)
		rows, next, err := Page[pageTestRow](context.Background(), index, query, nil, "", limit)
		var refused *CursorError
		if !errors.As(err, &refused) || rows != nil || next != "" || len(index.statements) != 0 {
			t.Fatalf("limit %d: rows %v, cursor %q, error %v, %d statements; want a *CursorError before the port is called", limit, rows, next, err, len(index.statements))
		}
		if want := fmt.Sprintf("limit %d exceeds 2147483647", limit); refused.Reason != want || err.Error() != "invalid cursor: "+want {
			t.Fatalf("limit %d: reason %q, text %q; want %q", limit, refused.Reason, err, want)
		}
	}
}

// TestPageRefusesAQueryWithoutOrderByBeforeThePort checks that a query
// without ORDER BY fails with ErrMissingOrderBy itself, whose text the SDK
// prints behind its prefix, before the cursor is read and before the port
// is called.
func TestPageRefusesAQueryWithoutOrderByBeforeThePort(t *testing.T) {
	if got := ErrMissingOrderBy.Error(); got != "paginated query must include ORDER BY" {
		t.Fatalf("ErrMissingOrderBy = %q", got)
	}
	index := pageTestItems(3)
	rows, next, err := Page[pageTestRow](context.Background(), index, "SELECT id FROM items", nil, "!!!", MaxPageLimit)
	if err != ErrMissingOrderBy || rows != nil || next != "" || len(index.statements) != 0 {
		t.Fatalf("rows %v, cursor %q, error %v, %d statements; want ErrMissingOrderBy itself and no statement", rows, next, err, len(index.statements))
	}
}

// TestPageRefusesTheseCursors checks the reason of every cursor Page cannot
// resume from, which the SDK appends to its sentinel: the text of the
// decoder for a token that is not unpadded base64url or not the JSON of a
// cursor, and Page's own for another version and for a negative offset. The
// port is not called for any of them.
func TestPageRefusesTheseCursors(t *testing.T) {
	cases := []struct{ name, cursor, reason string }{
		{"not base64", "!!!", "illegal base64 data at input byte 0"},
		{"not JSON", pageTestCursor("not json"), "invalid character 'o' in literal null (expecting 'u')"},
		{"an array", pageTestCursor("[]"), "json: cannot unmarshal array into Go value of type query.queryCursor"},
		{"a version that is no number", pageTestCursor(`{"v":"x"}`), "json: cannot unmarshal string into Go struct field queryCursor.v of type int"},
		{"another version", pageTestCursor(`{"v":2,"off":0}`), "unsupported version 2"},
		{"no version", pageTestCursor(`{"off":4}`), "unsupported version 0"},
		{"a negative offset", pageTestCursor(`{"v":1,"off":-1}`), "negative offset"},
	}
	for _, c := range cases {
		index := pageTestItems(3)
		rows, next, err := Page[pageTestRow](context.Background(), index, "SELECT id FROM items ORDER BY id", nil, c.cursor, 2)
		var refused *CursorError
		if !errors.As(err, &refused) || rows != nil || next != "" || len(index.statements) != 0 {
			t.Errorf("%s: rows %v, cursor %q, error %v, %d statements; want a *CursorError before the port is called", c.name, rows, next, err, len(index.statements))
			continue
		}
		if refused.Reason != c.reason || err.Error() != "invalid cursor: "+c.reason {
			t.Errorf("%s: reason %q, text %q; want %q", c.name, refused.Reason, err, c.reason)
		}
	}
}

// TestPageReturnsTheErrorsOfThePortAsTheyAre fails each step of the read in
// turn: the statement, the columns, the scan of a row, and the rows after
// the last one read. Page must return the error of the port itself, with no
// row and no cursor, also when rows were read before it, and must close the
// rows it was given.
func TestPageReturnsTheErrorsOfThePortAsTheyAre(t *testing.T) {
	boom := errors.New("boom")
	for name, fail := range map[string]func(*fakeIndex){
		"the statement": func(f *fakeIndex) { f.queryErr = boom },
		"the columns":   func(f *fakeIndex) { f.colsErr = boom },
		"a scan":        func(f *fakeIndex) { f.scanErr = boom },
		"the rows":      func(f *fakeIndex) { f.rowsErr = boom },
	} {
		index := pageTestItems(5)
		fail(index)
		rows, next, err := Page[pageTestRow](context.Background(), index, "SELECT id FROM items ORDER BY id", nil, "", 3)
		if err != boom || rows != nil || next != "" {
			t.Errorf("%s fails: rows %v, cursor %q, error %v; want no page and the error itself", name, rows, next, err)
		}
		if want := map[bool]int{true: 0, false: 1}[index.queryErr != nil]; index.closed != want {
			t.Errorf("%s fails: %d row sets closed, want %d", name, index.closed, want)
		}
	}
}

// TestDocReturnsTheRowOrNotFound checks the read of one row: the row the
// port holds, a deleted one included; domain.ErrDocNotFound itself for a
// document the port has no row for; and the error of the port as it is.
// Each call asks the port once, for the collection and the id it was given.
func TestDocReturnsTheRowOrNotFound(t *testing.T) {
	ctx := context.Background()
	kept := indexapp.DocRecord{DocID: "u1", Payload: []byte(`{"a":1}`), TxHash: "h", TxID: "t", Op: "put", SchemaVersion: "v1", UpdatedAt: 7}
	gone := indexapp.DocRecord{DocID: "u2", Op: "delete", Deleted: true}
	index := &fakeIndex{docs: map[[2]string]indexapp.DocRecord{{"users", "u1"}: kept, {"users", "u2"}: gone}}

	for id, want := range map[string]indexapp.DocRecord{"u1": kept, "u2": gone} {
		if got, err := Doc(ctx, index, "users", id); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("Doc(users, %s) = %+v, %v; want %+v", id, got, err, want)
		}
	}
	if got, err := Doc(ctx, index, "Users", "u1"); err != domain.ErrDocNotFound || !reflect.DeepEqual(got, indexapp.DocRecord{}) {
		t.Errorf("Doc(Users, u1) = %+v, %v; want no row and domain.ErrDocNotFound itself", got, err)
	}
	boom := errors.New("boom")
	index.docErr = boom
	if got, err := Doc(ctx, index, "users", "u1"); err != boom || !reflect.DeepEqual(got, indexapp.DocRecord{}) {
		t.Errorf("Doc with a failing port = %+v, %v; want no row and the error itself", got, err)
	}
	if want := [][2]string{{"users", "u1"}, {"users", "u2"}, {"Users", "u1"}, {"users", "u1"}}; len(index.reads) != len(want) {
		t.Errorf("the port was asked %v, want one read per call", index.reads)
	}
}

// TestQueryCursorRoundTrip checks that a query cursor decodes to the offset
// it was made for, with the current cursor version: a page cursor that does
// not round-trip would resume a paginated query at the wrong row.
func TestQueryCursorRoundTrip(t *testing.T) {
	token := encodeCursor(42)
	if token == "" {
		t.Fatal("expected non-empty token")
	}
	decoded, err := decodeCursor(token)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Offset != 42 || decoded.Version != CursorVersion {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
}

// TestDecodeQueryCursorRejectsGarbage checks that a cursor that is not
// base64 fails with a *CursorError, which the SDK turns into the one error
// a caller can match for a bad cursor, ErrInvalidCursor.
func TestDecodeQueryCursorRejectsGarbage(t *testing.T) {
	var refused *CursorError
	if _, err := decodeCursor("!!!not-base64!!!"); !errors.As(err, &refused) {
		t.Fatalf("expected a *CursorError, got %v", err)
	}
}

// TestHasOrderBy checks the textual ORDER BY check of Page: found in either
// case, and absent from queries without one, which Page must refuse because
// SQLite may then return the rows of two pages in different orders.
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

// TestHasOrderByMatchesTheKeywordsAsWords checks the ORDER BY check on what
// a plain search for "ORDER BY" gets wrong: the two keywords are found with
// any white space between them, a line break included, and next to
// punctuation, and they are not found inside longer words. The SDK's test
// of the same name asks the same of Client.QueryPaginated, on a sidecar.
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
}

// orderByExpression is the regular expression the ORDER BY check was, when
// the SDK compiled it as its process started. hasOrderBy scans by hand, so
// that a process that never pages compiles nothing, and must answer every
// query as the expression does: the tests below hold it to that.
var orderByExpression = regexp.MustCompile(`(?i)\border\s+by\b`)

// TestHasOrderByAnswersAsTheExpressionDid compares the scan with the
// expression on 200,000 queries put together from the pieces that decide
// its answer: the two keywords in several cases, whole and cut short, the
// white space the expression knows and the vertical tab and the no-break
// space it does not, bytes that are and are not of a word, letters that
// fold to ASCII ones in other expressions (the Kelvin sign, the long s),
// characters of several bytes and bytes that are no UTF-8 at all. The
// sequence is the same on every run.
func TestHasOrderByAnswersAsTheExpressionDid(t *testing.T) {
	pieces := []string{
		"order", "ORDER", "OrDeR", "orde", "rder", "order by", "ORDER\nBY", "by", "BY", "bY", "b", "y",
		" ", "  ", "\t", "\n", "\r", "\f", "\v", "\u00a0", "\u2003",
		"_", "0", "9", "a", "Z", "x", ";", ",", "(", ")", "'", "\"", "-", ".", "/", "*",
		"\u212a", "\u017f", "\u00e9", "\u00d6rder", "\xff", "\xc3", "\x80", "\x00", "",
	}
	rng := rand.New(rand.NewSource(1))
	found := 0
	const queries = 200_000
	for n := 0; n < queries; n++ {
		var b strings.Builder
		for k := rng.Intn(8); k >= 0; k-- {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		query := b.String()
		want := orderByExpression.MatchString(query)
		if hasOrderBy(query) != want {
			t.Fatalf("hasOrderBy(%q) = %v, the expression says %v", query, !want, want)
		}
		if want {
			found++
		}
	}
	if found < queries/100 || found > queries-queries/100 {
		t.Fatalf("the expression found an ORDER BY in %d of %d queries: the comparison saw too few of one answer", found, queries)
	}
}

// FuzzHasOrderBy checks, on any query, that the scan answers as the
// expression does.
func FuzzHasOrderBy(f *testing.F) {
	for _, seed := range []string{"", "order by", "ORDER\tBY", "reorder by", "order by_", "order\vby", "x order\r\n by;", "\xfforder by\xff", "\u017forder by", "order b", "orderby"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, query string) {
		if got, want := hasOrderBy(query), orderByExpression.MatchString(query); got != want {
			t.Fatalf("hasOrderBy(%q) = %v, the expression says %v", query, got, want)
		}
	})
}

// FuzzDecodeCursor checks the reader of cursors on any token: it never
// panics; what it refuses is a *CursorError; and what it accepts has the
// current version and an offset that is not negative, whose own cursor
// reads back as the same offset.
func FuzzDecodeCursor(f *testing.F) {
	for _, seed := range []string{"", "!!!", encodeCursor(0), encodeCursor(42), pageTestCursor(`{"v":2,"off":0}`), pageTestCursor(`{"v":1,"off":-1}`), pageTestCursor("[]"), pageTestCursor(`{"off":1e3,"v":1}`)} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, token string) {
		decoded, err := decodeCursor(token)
		if err != nil {
			var refused *CursorError
			if !errors.As(err, &refused) || refused.Reason == "" || decoded != (queryCursor{}) {
				t.Fatalf("decodeCursor(%q) = %+v, %v; want no content and a *CursorError with its reason", token, decoded, err)
			}
			return
		}
		if decoded.Version != CursorVersion || decoded.Offset < 0 {
			t.Fatalf("decodeCursor(%q) accepted %+v", token, decoded)
		}
		if again, err := decodeCursor(encodeCursor(decoded.Offset)); err != nil || again != decoded {
			t.Fatalf("the cursor of offset %d reads back as %+v, %v", decoded.Offset, again, err)
		}
	})
}
