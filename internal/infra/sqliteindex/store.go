package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Store is an open sidecar: the indexapp.Store port, and the database the
// SDK's queries read through DB.
//
// Invariants: db has a single connection, whose settings come from the data
// source name (see dataSourceName), and the schema is at SchemaVersion.
// Concurrency: safe for concurrent use. Calls take turns on the connection,
// and a call made while a transaction of the same Store is open waits until
// that transaction ends or the call's context is done.
// Why one connection: nothing can interleave with an index batch, and an
// in-memory sidecar (":memory:", one database per connection in SQLite)
// stays one database.
type Store struct {
	db *sql.DB
}

// Close closes the database. It is safe to call twice and on a nil Store,
// which the CLI's deferred cleanups rely on.
//
// Errors: the database's Close error.
// Concurrency: queries already running finish first; later calls fail with
// "sql: database is closed".
//
// Time: O(w) | Space: O(1), where w is the size of the write-ahead log,
// which SQLite checkpoints when the last connection to the file closes.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// DB returns the database, nil for a nil Store. The SDK runs its queries on
// it; they take turns with the Store's own calls on the single connection.
func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// GetState returns the last indexed commit and state tree. A sidecar whose
// state row was removed reads as nothing indexed, the zero State.
//
// Errors: "read index state: " and the cause (context errors, sql: database
// is closed, a missing table).
// Concurrency: waits for an open transaction of the Store (see Store).
//
// Time: O(1) | Space: O(1): one query.
func (s *Store) GetState(ctx context.Context) (indexapp.State, error) {
	var state indexapp.State
	err := s.db.QueryRowContext(ctx, "SELECT last_commit, last_state_tree FROM ledger_index_state WHERE id = 1").Scan(&state.LastCommit, &state.LastStateTree)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return indexapp.State{}, nil
	case err != nil:
		return indexapp.State{}, fmt.Errorf("read index state: %w", err)
	}
	return state, nil
}

// Begin starts a transaction, holding the database's write lock from the
// start (_txlock=immediate), and returns it as an indexapp.StoreTx.
//
// Errors: "begin index transaction: " and the cause: a context error, sql:
// database is closed, or SQLITE_BUSY once another process has held the write
// lock for the whole busy timeout.
// Concurrency: the transaction holds the Store's only connection until it
// commits or rolls back; meanwhile every other call of the Store waits.
//
// Time: O(1) | Space: O(1).
func (s *Store) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin index transaction: %w", err)
	}
	return &storeTx{tx: tx, tables: make(map[string]collectionTable)}, nil
}

// Reset empties the sidecar for a rebuild from the first commit: it drops
// every collection table (and with it its indexes), empties the registry and
// the violations and clears the state, all in one transaction. The version
// marker stays, so sqlite_master is again that of a new sidecar, but for the
// sqlite_stat1 and sqlite_stat4 tables of ANALYZE: once a maintenance run's
// PRAGMA optimize has created them, they stay, without the rows of the
// dropped tables.
//
// Guarantees: a reset that fails changes nothing; a cancelled context does
// nothing at all.
// Errors: the context's error, bare, when ctx is done before the reset
// begins. Other errors name the failed step ("begin reset transaction: ",
// "list collections: ", "drop table <table>: ", "clear unique violations: ")
// and wrap the cause; TestCharDamagedSidecarErrors and
// TestCharStoreAfterCloseAndCancel pin their texts.
// Concurrency: waits for an open transaction of the Store.
// Why the tables are listed before any is dropped: SQLite refuses to drop a
// table while a query is open on the same connection ("database table is
// locked").
//
// Time: O(c + d) | Space: O(c), where c is the number of collections and d
// the number of rows the drops and deletes remove.
func (s *Store) Reset(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin reset transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	rows, err := tx.QueryContext(ctx, "SELECT table_name FROM collection_registry")
	if err != nil {
		return fmt.Errorf("list collections: %w", err)
	}
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan collection table: %w", err)
		}
		tables = append(tables, table)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close collection rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate collection rows: %w", err)
	}

	for _, table := range tables {
		if _, err := tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+QuoteIdent(table)); err != nil {
			return fmt.Errorf("drop table %s: %w", table, err)
		}
	}
	for _, step := range [...]struct{ what, stmt string }{
		{"clear collection registry", "DELETE FROM collection_registry"},
		{"clear unique violations", "DELETE FROM ledger_index_violations"},
		{"reset index state", "UPDATE ledger_index_state SET last_commit = '', last_state_tree = '' WHERE id = 1"},
	} {
		if _, err := tx.ExecContext(ctx, step.stmt); err != nil {
			return fmt.Errorf("%s: %w", step.what, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit reset: %w", err)
	}
	return nil
}

// ReadDoc returns the row of docID in collection the way the SDK's
// GetIndexed reads it (pkg/ledgerdbsdk), outside any transaction, and
// found=false when the table has no such row, so that GetIndexed can call it
// instead of writing the SQL itself.
//
// The table is the one the registry records for the collection, which since
// collision-proof names (EnsureCollection) may carry a suffix; a collection
// the registry does not know reads TableNameForCollection's table, as
// GetIndexed does. The row is read as GetIndexed reads it: a NULL
// schema_version, which GetDoc refuses, reads as "", a NULL payload as nil
// and a TEXT payload as its bytes, and only deleted = 1 marks a deleted
// document.
//
// Errors: those of database/sql and SQLite, unwrapped, as GetIndexed returns
// them to its callers: among them "SQL logic error: no such table:
// collection_<name> (1)" for a collection that has no table, context errors
// and "sql: database is closed".
// Concurrency: waits for an open transaction of the Store (see Store);
// safe from any goroutine.
// Why no transaction around the two queries: a transaction of this Store
// takes the write lock (_txlock=immediate); a Reset that commits between
// them yields "no such table", as GetIndexed would.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the table and p the size of the
// payload: two queries.
func (s *Store) ReadDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	var table string
	err := s.db.QueryRowContext(ctx, "SELECT table_name FROM collection_registry WHERE collection = ?", collection).Scan(&table)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		table = TableNameForCollection(collection)
	case err != nil:
		return indexapp.DocRecord{}, false, err
	}
	var (
		record        indexapp.DocRecord
		schemaVersion sql.NullString
		deleted       int
	)
	err = s.db.QueryRowContext(ctx, "SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted FROM "+QuoteIdent(table)+" WHERE doc_id = ?", docID).
		Scan(&record.DocID, &record.Payload, &record.TxHash, &record.TxID, &record.Op, &schemaVersion, &record.UpdatedAt, &deleted)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return indexapp.DocRecord{}, false, nil
	case err != nil:
		return indexapp.DocRecord{}, false, err
	}
	record.SchemaVersion, record.Deleted = schemaVersion.String, deleted == 1
	return record, true, nil
}
