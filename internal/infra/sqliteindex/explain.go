package sqliteindex

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"modernc.org/sqlite"
)

// sqliteError is SQLITE_ERROR, the primary result code of SQL that SQLite
// cannot run on this database: a syntax error, a table, column or function
// that does not exist.
const sqliteError = 1

// ExplainQueryPlan runs query under EXPLAIN QUERY PLAN on a query-only
// connection to the SQLite database at path, a sidecar, and returns the plan
// in the order SQLite gives its steps, in the vocabulary of the query use
// case, whose Explainer port it implements.
//
// Requires: query is not blank; the use case refuses a blank one before it
// gets here.
// Guarantees: nothing is run but the explanation of one statement, which
// SQLite compiles and does not execute, so nothing is written and no file
// is created or attached: a query with anything after its first statement
// is refused before the database is opened (hasSecondStatement). The
// database is opened by OpenExisting with query_only(1), so a missing file
// is not created; a path with '?', '#' or '%' opens the file it names; a WAL
// sidecar nobody else has open is left without -wal and -shm files. A plan
// without steps is nil.
// Errors: ErrPathRequired, itself, for a blank path; domain.ErrInvalidSQL,
// wrapped in front of a text of its own, for a query that holds more than
// one statement, and in front of SQLite's message when SQLite rejects the
// query itself. Other errors name the failed step and wrap the cause, a
// database that is missing or is not one among them.
// Concurrency: opens a connection of its own, so calls may run from any
// goroutine; SQLite shares the file with its writers.
// Why the query is scanned and not left to query_only: SQLite explains only
// the first statement of a text and runs the others, and query_only is a
// PRAGMA the second can switch off for the third ("SELECT 1; PRAGMA
// query_only = 0; DELETE ..." emptied a table, and an ATTACH created a
// file). Why not a read-only open (mode=ro) on top: on a WAL sidecar nobody
// else has open it creates the -wal and -shm files and cannot remove them
// (see OpenExisting).
// Why the columns are still compared: should SQLite ever end a statement
// where the scan does not, the rows of a later statement, which have other
// columns, must not pass for a plan.
//
// Time: O(n + s) | Space: O(s), where n is the length of the query and s the
// number of steps of the plan.
func (Sidecar) ExplainQueryPlan(ctx context.Context, path, query string) ([]queryapp.PlanRow, error) {
	if strings.TrimSpace(path) == "" {
		return nil, ErrPathRequired
	}
	if hasSecondStatement(query) {
		return nil, errSecondStatement()
	}
	db, err := OpenExisting(path, true)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	defer func() {
		_ = db.Close()
	}()

	rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query)
	if err != nil {
		return nil, invalidSQL("explain query plan", err)
	}
	defer func() {
		_ = rows.Close()
	}()
	cols, err := rows.Columns()
	if err != nil {
		return nil, invalidSQL("explain query plan", err)
	}
	// The columns of an EXPLAIN QUERY PLAN result, in order.
	if !slices.Equal(cols, []string{"id", "parent", "notused", "detail"}) {
		return nil, errSecondStatement()
	}

	var plan []queryapp.PlanRow
	for rows.Next() {
		var row queryapp.PlanRow
		var notused int
		if err := rows.Scan(&row.ID, &row.Parent, &notused, &row.Detail); err != nil {
			return nil, fmt.Errorf("scan plan row: %w", err)
		}
		plan = append(plan, row)
	}
	if err := rows.Err(); err != nil {
		return nil, invalidSQL("iterate plan rows", err)
	}
	return plan, nil
}

// errSecondStatement is the refusal of a query that holds more than one
// statement: domain.ErrInvalidSQL, wrapped, with the text the CLI prints.
func errSecondStatement() error {
	return fmt.Errorf("%w: explain takes one statement, and the query has more", domain.ErrInvalidSQL)
}

// The classes of token the statement scan tells apart (sqlToken).
const (
	tokSemi    = iota // ';'
	tokSpace          // white space or a comment
	tokOther          // anything else: a literal, a quoted name, an operator, a word that is none below
	tokCreate         // CREATE
	tokTemp           // TEMP or TEMPORARY
	tokTrigger        // TRIGGER
	tokEnd            // END
	tokClasses
)

// The states of the statement scan: where the first statement of the query
// stands.
const (
	stmtStart   = iota // before its first token
	stmtPlain          // in a statement that ends at its first semicolon
	stmtCreate         // after CREATE [TEMP]: TRIGGER makes it a trigger
	stmtTrigger        // in a CREATE TRIGGER, whose body holds semicolons and which ends with ";END;"
	stmtSemi           // after a ';' of a trigger
	stmtTail           // after ";END" of a trigger
	stmtEnded          // after the semicolon that ended it
)

// stmtNext is the state the scan moves to from each state but stmtEnded on
// each class of token: the machine of SQLite's sqlite3_complete, which is
// how SQLite itself tells where a statement typed at its shell ends.
// Read-only.
var stmtNext = [stmtEnded][tokClasses]uint8{
	stmtStart:   {tokSemi: stmtEnded, tokSpace: stmtStart, tokOther: stmtPlain, tokCreate: stmtCreate, tokTemp: stmtPlain, tokTrigger: stmtPlain, tokEnd: stmtPlain},
	stmtPlain:   {tokSemi: stmtEnded, tokSpace: stmtPlain, tokOther: stmtPlain, tokCreate: stmtPlain, tokTemp: stmtPlain, tokTrigger: stmtPlain, tokEnd: stmtPlain},
	stmtCreate:  {tokSemi: stmtEnded, tokSpace: stmtCreate, tokOther: stmtPlain, tokCreate: stmtPlain, tokTemp: stmtCreate, tokTrigger: stmtTrigger, tokEnd: stmtPlain},
	stmtTrigger: {tokSemi: stmtSemi, tokSpace: stmtTrigger, tokOther: stmtTrigger, tokCreate: stmtTrigger, tokTemp: stmtTrigger, tokTrigger: stmtTrigger, tokEnd: stmtTrigger},
	stmtSemi:    {tokSemi: stmtSemi, tokSpace: stmtSemi, tokOther: stmtTrigger, tokCreate: stmtTrigger, tokTemp: stmtTrigger, tokTrigger: stmtTrigger, tokEnd: stmtTail},
	stmtTail:    {tokSemi: stmtEnded, tokSpace: stmtTail, tokOther: stmtTrigger, tokCreate: stmtTrigger, tokTemp: stmtTrigger, tokTrigger: stmtTrigger, tokEnd: stmtTrigger},
}

// hasSecondStatement reports whether query holds anything after the
// semicolon that ends its first statement but white space, comments and
// more semicolons: a second statement, which SQLite would run.
//
// Guarantees: it reads query as SQLite's tokenizer does, so a semicolon in
// a string, a quoted name or a comment ends nothing, and neither does one
// in the body of a CREATE TRIGGER, the one statement that holds some. When
// it reports false, SQLite finds one statement in query, or a first
// statement that does not compile, which stops it before any other. A query
// that ends in semicolons, white space or comments holds one statement, as
// SQLite reads it.
// Concurrency: pure; safe from any goroutine.
// Why not ask SQLite for the tail of the first statement: database/sql does
// not hand it out, and compiling the others to find out would already apply
// the PRAGMAs that take effect while they compile.
//
// Time: O(n) | Space: O(1), where n is the length of query.
func hasSecondStatement(query string) bool {
	if i := strings.IndexByte(query, 0); i >= 0 {
		query = query[:i] // SQLite reads a C string: nothing after a NUL reaches it
	}
	state := uint8(stmtStart)
	for len(query) > 0 {
		class, n := sqlToken(query)
		query = query[n:]
		switch {
		case state != stmtEnded:
			state = stmtNext[state][class]
		case class != tokSpace && class != tokSemi:
			return true
		}
	}
	return false
}

// sqlToken returns the class and the length of the token query starts with,
// cut as SQLite's tokenizer cuts it.
//
// Requires: query is not empty and holds no NUL.
// Guarantees: the length is at least one. A quote without its end, and a
// "/*" without its "*/", take the rest of query, as in SQLite, which then
// refuses the statement; "/*" with nothing after it is a slash and a star.
// White space begins with a blank, a tab, a line or form feed or a carriage
// return and goes on over those and vertical tabs; a byte order mark is
// white space too.
//
// Time: O(n) | Space: O(1), where n is the length of the token.
func sqlToken(query string) (class, n int) {
	switch c := query[0]; {
	case c == ';':
		return tokSemi, 1
	case c == ' ' || c == '\t' || c == '\n' || c == '\f' || c == '\r':
		return tokSpace, 1 + len(query[1:]) - len(strings.TrimLeft(query[1:], " \t\n\v\f\r"))
	case strings.HasPrefix(query, "\xEF\xBB\xBF"):
		return tokSpace, 3
	case strings.HasPrefix(query, "--"):
		if end := strings.IndexByte(query, '\n'); end >= 0 {
			return tokSpace, end
		}
		return tokSpace, len(query)
	case strings.HasPrefix(query, "/*") && len(query) > 2:
		if end := strings.Index(query[2:], "*/"); end >= 0 {
			return tokSpace, end + 4
		}
		return tokSpace, len(query)
	case c == '\'' || c == '"' || c == '`' || c == '[':
		return tokOther, quotedLen(query)
	case !isWordByte(c):
		return tokOther, 1
	}
	n = 1
	for n < len(query) && isWordByte(query[n]) {
		n++
	}
	for _, keyword := range [...]struct {
		word  string
		class int
	}{{"CREATE", tokCreate}, {"TEMP", tokTemp}, {"TEMPORARY", tokTemp}, {"TRIGGER", tokTrigger}, {"END", tokEnd}} {
		if strings.EqualFold(query[:n], keyword.word) {
			return keyword.class, n
		}
	}
	return tokOther, n
}

// quotedLen returns the length of the quoted token query starts with: a
// string in single quotes, or a name in double quotes, backticks or square
// brackets. A quote written twice inside its own kind stands for itself; a
// bracket has no such escape. Without its closing quote the token is the
// whole of query.
//
// Requires: query starts with one of the four opening quotes.
//
// Time: O(n) | Space: O(1), where n is the length of the token.
func quotedLen(query string) int {
	closing := query[0]
	if closing == '[' {
		closing = ']'
	}
	for i := 1; i < len(query); i++ {
		switch {
		case query[i] != closing:
		case closing != ']' && i+1 < len(query) && query[i+1] == closing:
			i++
		default:
			return i + 1
		}
	}
	return len(query)
}

// isWordByte reports whether c can be part of an unquoted name or keyword,
// or of a number, as SQLite's tokenizer reads them: a letter, a digit, '_',
// '$' or any byte of a multi-byte character.
func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || '0' <= c && c <= '9' || 'a' <= c|0x20 && c|0x20 <= 'z'
}

// invalidSQL wraps err, an error of step, as domain.ErrInvalidSQL when SQLite
// rejected the query itself (SQLITE_ERROR, of any extended code), and as an
// error of step otherwise: a database that is missing, unreadable or not a
// database has another result code and is not the caller's mistake.
//
// Concurrency: pure; safe from any goroutine.
func invalidSQL(step string, err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqliteError {
		return fmt.Errorf("%w: %w", domain.ErrInvalidSQL, err)
	}
	return fmt.Errorf("%s: %w", step, err)
}
