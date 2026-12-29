package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"modernc.org/sqlite"
)

// PlanRow is one step of the plan SQLite chose for a query: the step's id,
// the id of the step it belongs to (0 at the top level) and what it does
// ("SEARCH tasks USING INDEX ...").
type PlanRow struct {
	ID     int
	Parent int
	Detail string
}

// planColumns are the columns of an EXPLAIN QUERY PLAN result, in order. It
// is never written.
var planColumns = []string{"id", "parent", "notused", "detail"}

// sqliteError is SQLITE_ERROR, the primary result code of SQL that SQLite
// cannot run on this database: a syntax error, a table, column or function
// that does not exist.
const sqliteError = 1

// ExplainQueryPlan runs query under EXPLAIN QUERY PLAN on a read-only
// connection to the SQLite database at path, a sidecar, and returns the plan
// in the order SQLite gives its steps.
//
// Requires: query is not blank; the CLI reports a blank one as a usage error
// before it gets here.
// Guarantees: the database is opened with mode=ro, so nothing is created or
// written, a missing file included. A plan without steps is nil.
// Errors: "sqlite path required" for a blank path; domain.ErrInvalidSQL,
// wrapped in front of SQLite's message ("invalid SQL: SQL logic error: no
// such table: x"), when SQLite rejects the query itself, and with "explain
// takes one statement, and the query has more" when the query holds a second
// statement, whose rows would otherwise pass for a plan; "open sqlite: ",
// "explain query plan: ", "scan plan row: " and "iterate plan rows: " with
// the cause otherwise, a database that is missing or is not one among them.
// Concurrency: opens a connection of its own, so calls may run from any
// goroutine; SQLite shares the file with its writers.
// Why the statement check compares columns: SQLite explains only the first
// statement of a query and runs the others, so a query with more statements
// hands back the rows of a later statement, which have other columns.
//
// Time: O(n + s) | Space: O(s), where n is the length of the query and s the
// number of steps of the plan.
func ExplainQueryPlan(ctx context.Context, path, query string) ([]PlanRow, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("sqlite path required")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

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
	if !slices.Equal(cols, planColumns) {
		return nil, fmt.Errorf("%w: explain takes one statement, and the query has more", domain.ErrInvalidSQL)
	}

	var plan []PlanRow
	for rows.Next() {
		var row PlanRow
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
