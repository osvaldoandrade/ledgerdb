package query

import (
	"context"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Index is an open sidecar as Page and Doc read it; the sidecar adapter
// implements it (sqliteindex.Store).
//
// Concurrency: safe from any goroutine; the calls of one sidecar take turns
// on its connection.
type Index interface {
	// Query runs statement with args, which reach SQLite as they are, and
	// returns its rows, for the caller to read and to close. Errors: those of
	// the driver, as they are.
	Query(ctx context.Context, statement string, args []any) (Rows, error)
	// ReadDoc returns the row of docID in collection, and found=false when
	// the collection has no such row. A deleted document has a row. Errors:
	// those of the driver, as they are, among them SQLite's for a collection
	// the sidecar has no table for.
	ReadDoc(ctx context.Context, collection, docID string) (record indexapp.DocRecord, found bool, err error)
}

// Rows are the rows of a statement, read one after the other: Next moves to
// the next row and reports whether there is one, Scan copies its columns,
// in the order of Columns, and Err says why Next reported none before the
// last row.
//
// Invariants: whoever holds it calls Close, which frees the connection of
// the sidecar for its other calls.
// Why the methods of *sql.Rows: the adapter then returns the rows of the
// driver as they are, where a type of this package would be one more
// allocation for every page.
type Rows interface {
	Columns() ([]string, error)
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
}
