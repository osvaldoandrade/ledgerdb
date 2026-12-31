package query

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The reads of an open sidecar that the Go SDK offers (Client.QueryPaginated
// and Client.GetIndexed): a query read page by page, and the row of one
// document. Both go through the one port Index, so the SDK holds neither
// rule: it converts between its exported types and these.

// The numbers of a page. The SDK exports the first two under its own names
// (QueryCursorVersion, DefaultQueryPageLimit); they never change.
const (
	// CursorVersion is the version a cursor of Page carries, and the only
	// one Page reads.
	CursorVersion = 1
	// DefaultPageLimit is the size of a page whose caller names none.
	DefaultPageLimit = 100
	// MaxPageLimit is the largest page Page reads.
	//
	// Why a maximum: SQLite is asked for one row more than the limit, a sum
	// the largest int overflows.
	// Why this one: it is far above any page that fits in memory, so the
	// bound costs no caller a page it could read, and one more than it still
	// fits an int64 where an int has 32 bits.
	MaxPageLimit = math.MaxInt32
)

// ErrMissingOrderBy reports a query without ORDER BY, whose pages SQLite
// could return in any order. Page returns it, itself, before the sidecar is
// read.
var ErrMissingOrderBy = errors.New("paginated query must include ORDER BY")

// CursorError reports a cursor Page cannot resume from, or a limit above
// MaxPageLimit: Reason says which, in the words the SDK appends to its own
// sentinel. Page returns it, as a pointer, before the sidecar is read.
type CursorError struct{ Reason string }

// Error returns "invalid cursor: " and the reason.
func (e *CursorError) Error() string { return "invalid cursor: " + e.Reason }

// hasOrderBy reports whether query holds the two keywords of an ORDER BY
// clause: whole words, in any letter case, with white space between them, a
// line break included. It is a textual check, not a parse: the keywords
// count wherever they stand, in a string or a comment too, but not as part
// of a longer word ("reorder by").
//
// Guarantees: the answer of the regular expression (?i)\border\s+by\b for
// every query, valid UTF-8 or not, which the tests compare it with: a word
// is made of ASCII letters, digits and '_', white space is a blank, a tab,
// a line feed, a form feed or a carriage return, and only the ASCII letters
// of the two keywords match in either case.
// Why a scan by hand: the expression would be compiled when the process
// starts, and the CLI, which links this package to explain queries, never
// pages one.
//
// Time: O(q) | Space: O(1), where q is the length of query.
func hasOrderBy(query string) bool {
	const order, by = "order", "by"
	for i := 0; i+len(order)+1+len(by) <= len(query); i++ {
		if query[i]|0x20 != 'o' || !strings.EqualFold(query[i:i+len(order)], order) || i > 0 && wordByte(query[i-1]) {
			continue
		}
		j := i + len(order)
		for j < len(query) && strings.IndexByte(" \t\n\f\r", query[j]) >= 0 {
			j++
		}
		if j == i+len(order) || j+len(by) > len(query) || !strings.EqualFold(query[j:j+len(by)], by) {
			continue
		}
		if j+len(by) == len(query) || !wordByte(query[j+len(by)]) {
			return true
		}
	}
	return false
}

// wordByte reports whether c is a byte of a word as hasOrderBy reads one:
// an ASCII letter, a digit or '_'. Every byte of a character outside ASCII
// is none of them.
func wordByte(c byte) bool {
	return c == '_' || '0' <= c && c <= '9' || 'a' <= c|0x20 && c|0x20 <= 'z'
}

// Page runs query on index and returns one page of its rows, each a map
// from the name of a column to its value, and the cursor of the page after
// it, empty when this page is the last. cursor is "" for the first page, or
// the cursor an earlier call returned for the same query and arguments;
// limit is the size of the page, DefaultPageLimit when it is not positive.
//
// Requires: query has an ORDER BY, so that the pages are stable from one
// call to the next, and no LIMIT or OFFSET of its own: Page appends them on
// a line of their own, after dropping a final ';', so query may end in a
// "--" comment. A ';' with a comment after it stays, and SQLite then
// refuses the clause that follows it.
// Guarantees: args reach SQLite as they are, and only they are bound. The
// memory a call takes follows the rows it returns, not limit. The rows are
// closed before Page returns.
// Errors, in this order: ErrMissingOrderBy, itself; a *CursorError for a
// cursor that does not decode, then for a limit above MaxPageLimit; those
// of the port, as they are.
// Concurrency: as safe as index; it keeps no state.
// Why the limit and the offset are written into the statement, not bound:
// the driver ignores the arguments a statement has no parameter for and
// names the first parameter it has no argument for, and a query may give
// its parameters numbers or names; two more arguments would shift what a
// call with one argument too many or too few binds and reports. Both are
// integers made here, so there is nothing to escape.
// Why a type parameter: the page is built of the caller's row type, which
// the SDK exports (QueryRow), so no copy stands between the two.
//
// Time: O(q + o + r·k) | Space: O(q + r·k), plus the cost of the query,
// where q is the length of query, o the offset SQLite skips, r the number
// of rows returned, at most limit, and k the number of columns.
func Page[R ~map[string]any](ctx context.Context, index Index, query string, args []any, cursor string, limit int) ([]R, string, error) {
	if !hasOrderBy(query) {
		return nil, "", ErrMissingOrderBy
	}
	if limit <= 0 {
		limit = DefaultPageLimit
	}
	offset := 0
	if cursor != "" {
		decoded, err := decodeCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		offset = decoded.Offset
	}
	if limit > MaxPageLimit {
		return nil, "", &CursorError{Reason: fmt.Sprintf("limit %d exceeds %d", limit, MaxPageLimit)}
	}

	// One row more than the page tells whether another page follows,
	// without a separate count. The line break ends a "--" comment the
	// query may end in, which would otherwise swallow the clause and return
	// the first page for every cursor.
	paged := fmt.Sprintf("%s\nLIMIT %d OFFSET %d", strings.TrimRight(strings.TrimSpace(query), ";"), int64(limit)+1, offset)
	rows, err := index.Query(ctx, paged, args)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	page, more, err := readPage[R](rows, limit)
	if err != nil || !more {
		return page, "", err
	}
	return page, encodeCursor(offset + limit), nil
}

// readPage returns the first limit rows of rows, and whether a row follows
// them.
//
// Guarantees: the rows are in the order rows gives them; a failure returns
// no row at all.
// Errors: those of rows, as they are.
//
// Time: O(r·k) | Space: O(r·k), where r is the number of rows read, at most
// limit, and k the number of columns.
func readPage[R ~map[string]any](rows Rows, limit int) (page []R, more bool, err error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, false, err
	}
	// Scan copies every column of a row into raw, bytes included, so one
	// raw and its pointers serve every row.
	raw, ptrs := make([]any, len(cols)), make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	// Room for a small page only: limit is the caller's number, and the
	// query may have far fewer rows than a large one promises.
	page = make([]R, 0, min(limit, 256))
	for rows.Next() {
		if len(page) >= limit {
			more = true
			break
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, false, err
		}
		row := make(R, len(cols))
		for i, name := range cols {
			row[name] = raw[i]
		}
		page = append(page, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return page, more, nil
}

// queryCursor is the content of a cursor: its version (CursorVersion) and
// the offset of the page it resumes at.
//
// Invariants: the name of the type is part of what a caller reads:
// encoding/json quotes it in the error of a member that does not decode,
// and that error is the reason of a CursorError.
type queryCursor struct {
	Version int `json:"v"`
	Offset  int `json:"off"`
}

// encodeCursor returns the cursor of the page that starts at offset: the
// JSON of queryCursor in unpadded base64url.
func encodeCursor(offset int) string {
	raw, _ := json.Marshal(queryCursor{Version: CursorVersion, Offset: offset}) // two ints always encode
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeCursor returns the content of token, a cursor encodeCursor made.
//
// Errors: a *CursorError with the reason: a token that is not unpadded
// base64url or not the JSON of a cursor (the text of the decoder), another
// version, or a negative offset.
//
// Time: O(n) | Space: O(n), where n is the length of token.
func decodeCursor(token string) (queryCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return queryCursor{}, &CursorError{Reason: err.Error()}
	}
	var c queryCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return queryCursor{}, &CursorError{Reason: err.Error()}
	}
	if c.Version != CursorVersion {
		return queryCursor{}, &CursorError{Reason: fmt.Sprintf("unsupported version %d", c.Version)}
	}
	if c.Offset < 0 {
		return queryCursor{}, &CursorError{Reason: "negative offset"}
	}
	return c, nil
}

// Doc returns the row of docID in collection, as the last sync of the
// sidecar left it. A deleted document has a row, with Deleted set.
//
// Errors: domain.ErrDocNotFound, itself, when the sidecar has no row for
// the document; those of the port, as they are, among them SQLite's for a
// collection the sidecar has no table for.
// Concurrency: as safe as index; it keeps no state.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the collection and p the size of the
// payload (see Index.ReadDoc).
func Doc(ctx context.Context, index Index, collection, docID string) (indexapp.DocRecord, error) {
	record, found, err := index.ReadDoc(ctx, collection, docID)
	if err == nil && !found {
		err = domain.ErrDocNotFound
	}
	return record, err
}
