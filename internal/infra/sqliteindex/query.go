package sqliteindex

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/query"
)

// Query implements query.Index, with ReadDoc: it runs statement on the
// sidecar with args, which reach SQLite as they are, and returns the rows
// of the driver, for the caller to read and to close. The pages of the SDK
// (query.Page) read the sidecar through it.
//
// Requires: the caller closes the rows: they hold the one connection of the
// Store, and every other call waits for it meanwhile.
// Errors: those of database/sql and SQLite, unwrapped, as the SDK hands
// them to its callers: context errors, "sql: database is closed", the
// driver's for an argument the statement has no parameter for.
// Concurrency: waits for an open transaction of the Store (see Store); safe
// from any goroutine.
//
// Time: O(1) | Space: O(1) here, plus the cost of the statement; the rows
// stream as the caller reads them.
func (s *Store) Query(ctx context.Context, statement string, args []any) (query.Rows, error) {
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err // not rows: a nil *sql.Rows in the interface would not be nil
	}
	return rows, nil
}
