package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Store is an open sidecar: the indexapp.Store port, and the database the
// SDK's queries read through DB.
//
// Invariants: db has a single connection, whose settings come from the data
// source name (see dataSourceName), and the schema is at SchemaVersion.
// readers holds at most maxReaders statements, each prepared on db for the
// collection that keys it and the table it names (readDocSQL); Close and
// Reset empty it.
// Concurrency: safe for concurrent use. Calls take turns on the connection,
// and a call made while a transaction of the same Store is open waits until
// that transaction ends or the call's context is done. readMu guards
// readers, and is never held while the connection is waited for.
// Why one connection: nothing can interleave with an index batch, and an
// in-memory sidecar (":memory:", one database per connection in SQLite)
// stays one database.
type Store struct {
	db *sql.DB

	readMu  sync.Mutex
	readers map[string]docReader // ReadDoc's statement of a collection, prepared at its first read
}

// docReader is the statement ReadDoc keeps for a collection: stmt is
// readDocSQL of the collection and table, the table the registry gave the
// collection when the statement was prepared.
type docReader struct {
	table string
	stmt  *sql.Stmt
}

// maxReaders bounds the statements ReadDoc keeps prepared. A sidecar has one
// per collection it reads documents of; the bound only stops a caller that
// spells one collection in every letter case, which SQLite takes for the
// same table, from growing the map without end.
const maxReaders = 256

// readDocAttempts bounds the statements ReadDoc runs for one read. The
// first may be prepared for the table the collection had before a rebuild
// gave it another, and says so; the second reads the table the registry
// names. More are needed only when the sidecar is rebuilt again between two
// of them.
const readDocAttempts = 4

// errReadDocUnstable ends a ReadDoc whose every attempt found that the
// collection had changed tables since the registry was asked.
var errReadDocUnstable = errors.New("sqlite index is being rebuilt: the table of the collection kept changing")

// Close closes the database and the statements ReadDoc prepared. It is safe
// to call twice and on a nil Store, which the CLI's deferred cleanups rely
// on.
//
// Errors: the database's Close error.
// Concurrency: queries already running finish first; later calls fail with
// "sql: database is closed".
//
// Time: O(w + c) | Space: O(1), where w is the size of the write-ahead log,
// which SQLite checkpoints when the last connection to the file closes, and
// c the number of collections ReadDoc read.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	s.forgetReaders()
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
	s.forgetReaders() // their tables are gone
	return nil
}

// ReadDoc returns the row of docID in collection, outside any transaction,
// and found=false when the table has no such row. The SDK's GetIndexed
// (pkg/ledgerdbsdk) reads a document through it, so that no composition
// root writes SQL against the schema of the sidecar.
//
// The table is the one the registry records for the collection, which since
// collision-proof names (EnsureCollection) may carry a suffix; a collection
// the registry does not know reads TableNameForCollection's table, the one
// a sidecar written before the registry holds. The row is read leniently,
// as the SDK always read it: a NULL schema_version, which GetDoc refuses,
// reads as "", a NULL payload as nil and a TEXT payload as its bytes, and
// only deleted = 1 marks a deleted document.
//
// Guarantees: the row comes from the table the registry gives the
// collection in the snapshot the row is read in: one statement (readDocSQL)
// reads the row and asks the registry whether the table is the
// collection's, and a row of a table that is not is never returned, also
// when a rebuild of the sidecar gives the table to a collection whose name
// differs only in letter case. The statement is prepared at the first read
// of a collection and kept, so a later read runs it alone.
// Errors: those of database/sql and SQLite, unwrapped, as GetIndexed hands
// them to its callers: among them "SQL logic error: no such table:
// collection_<name> (1)" for a collection that has no table, context errors
// and "sql: database is closed"; errReadDocUnstable's text when the sidecar
// was rebuilt between each of readDocAttempts statements.
// Concurrency: waits for an open transaction of the Store (see Store);
// safe from any goroutine.
// Why a prepared statement: GetIndexed is a key-value read, and SQLite
// spends more time compiling its statement than running it. The statement
// that also asks the registry costs half as much again as the plain read
// when it runs as text; prepared, it halves the time of that read, without
// one allocation more.
// Why a failed statement is retried: the statement of a collection does not
// compile when the table it names is no collection table (the registry
// table itself, for a collection called "registry" before its own table is
// known), and a kept one fails once its table is dropped, or once another
// read replaced it; the registry then says which table to read. The error
// of a statement prepared for this read, on the table the registry names,
// is the read's.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the table and p the size of the
// payload; the first read of a collection also compiles its statement, and
// one after a rebuild asks the registry and compiles another.
func (s *Store) ReadDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	// Every column of the document is NULL when its table has no such row:
	// the statement has one row whatever it finds.
	var row struct {
		own                                    bool // the registry gives the collection the table read
		docID, txHash, txID, op, schemaVersion sql.NullString
		updatedAt, deleted                     sql.NullInt64
		payload                                []byte
	}
	table := "" // the table to read: the one kept for the collection, at first
	for range readDocAttempts {
		reader, kept, err := s.reader(ctx, collection, table)
		if err == nil {
			err = reader.stmt.QueryRowContext(ctx, docID).
				Scan(&row.own, &row.docID, &row.payload, &row.txHash, &row.txID, &row.op, &row.schemaVersion, &row.updatedAt, &row.deleted)
			switch {
			case err == nil && row.own && !row.docID.Valid:
				return indexapp.DocRecord{}, false, nil
			case err == nil && row.own:
				return indexapp.DocRecord{
					DocID:         row.docID.String,
					Payload:       row.payload,
					TxHash:        row.txHash.String,
					TxID:          row.txID.String,
					Op:            row.op.String,
					SchemaVersion: row.schemaVersion.String,
					UpdatedAt:     row.updatedAt.Int64,
					Deleted:       row.deleted.Int64 == 1,
				}, true, nil
			case err != nil && !kept:
				return indexapp.DocRecord{}, false, err // prepared for this read: the error is the read's
			}
			if ctx.Err() == nil {
				s.forgetReader(collection, reader) // stale: a kept statement that failed, or one of a table that changed hands
			}
		}
		// The table read is not the collection's, or its statement failed:
		// the registry says which table the collection has now.
		lookupErr := s.db.QueryRowContext(ctx, "SELECT table_name FROM collection_registry WHERE collection = ?", collection).Scan(&table)
		switch {
		case errors.Is(lookupErr, sql.ErrNoRows):
			table = TableNameForCollection(collection)
		case lookupErr != nil:
			return indexapp.DocRecord{}, false, lookupErr
		}
		if err != nil && !kept && table == reader.table {
			return indexapp.DocRecord{}, false, err // the collection's own table has no statement that compiles
		}
	}
	return indexapp.DocRecord{}, false, errReadDocUnstable
}

// readDocSQL is the statement ReadDoc prepares to read a document of
// collection in table: one row, whose first column tells whether table is
// the collection's (the registry names it; or, for the table the name of
// the collection derives, the registry names none), and whose other columns
// are the row of the document (?) in table, all NULL when it has none.
//
// Guarantees: the first column is never NULL. The names go in as SQL
// literals and as a quoted identifier, so a name cannot change the
// statement; one that SQLite cannot read (a NUL byte ends its text) fails
// to compile.
// Why literals: the statement is prepared for one collection and one table,
// and a literal costs the read no argument.
//
// Time: O(n) | Space: O(n), where n is the length of the names.
func readDocSQL(collection, table string) string {
	own := "r.table_name IS NOT NULL AND r.table_name = " + quoteLiteral(table)
	if table == TableNameForCollection(collection) {
		own = "r.table_name IS NULL OR r.table_name = " + quoteLiteral(table)
	}
	return "SELECT " + own + ", d.doc_id, d.payload, d.tx_hash, d.tx_id, d.op, d.schema_version, d.updated_at, d.deleted" +
		" FROM (SELECT 1) LEFT JOIN collection_registry r ON r.collection = " + quoteLiteral(collection) +
		" LEFT JOIN " + QuoteIdent(table) + " d ON d.doc_id = ?"
}

// reader returns the statement ReadDoc runs to read collection in table
// (readDocSQL): the one kept for the collection when it reads table, else a
// new one, prepared and kept in its place. An empty table asks for the kept
// statement whatever it reads, or for one on the table the name of the
// collection derives when none is kept.
//
// Guarantees: the result names the table asked for, also with an error;
// kept reports a statement that was prepared before this call, by this or
// another read. At most maxReaders statements are kept: when the map is
// full, one of them, whichever, is closed to make room. Two goroutines that
// prepare the statement of one collection and table at once keep one.
// Errors: those of preparing the statement, as they are: SQLite's when
// table is missing or is no collection table, ctx's, "sql: database is
// closed". Nothing is kept then.
// Concurrency: takes readMu, but neither while it prepares nor while it
// closes a statement, which both wait for the connection: nothing waits
// behind a read for the lock. A statement it replaces or evicts is closed
// once the reads that run it have ended; a read that still holds it then
// fails and retries (see ReadDoc).
//
// Time: O(1) for a statement it holds; else O(n) | Space: O(n), where n is
// the length of the names, plus SQLite's compilation.
func (s *Store) reader(ctx context.Context, collection, table string) (reader docReader, kept bool, err error) {
	s.readMu.Lock()
	held, ok := s.readers[collection]
	s.readMu.Unlock()
	if ok && (table == "" || table == held.table) {
		return held, true, nil
	}
	if table == "" {
		table = TableNameForCollection(collection)
	}
	fresh := docReader{table: table}
	if fresh.stmt, err = s.db.PrepareContext(ctx, readDocSQL(collection, table)); err != nil {
		return fresh, false, err
	}

	// stale is what the new statement puts out of the map: the statement of
	// the collection on another table, one of another collection when the
	// map is full, or the new one itself when another read was first.
	var stale *sql.Stmt
	s.readMu.Lock()
	held, ok = s.readers[collection]
	switch {
	case ok && held.table == table:
		reader, kept, stale = held, true, fresh.stmt
	case ok:
		reader, stale = fresh, held.stmt
	default:
		reader = fresh
		for other, old := range s.readers {
			if len(s.readers) < maxReaders {
				break
			}
			stale = old.stmt
			delete(s.readers, other)
		}
	}
	if !kept {
		if s.readers == nil {
			s.readers = make(map[string]docReader)
		}
		s.readers[collection] = fresh
	}
	s.readMu.Unlock()
	if stale != nil {
		_ = stale.Close()
	}
	return reader, kept, nil
}

// forgetReader closes reader, the statement of collection that just failed
// or read a table that is not the collection's, and drops it from readers
// when it is still the one kept: the next read prepares one for the table
// the registry names.
//
// Concurrency: takes readMu, but not while it closes; see reader for a
// statement in use.
func (s *Store) forgetReader(collection string, reader docReader) {
	s.readMu.Lock()
	if s.readers[collection] == reader {
		delete(s.readers, collection)
	}
	s.readMu.Unlock()
	_ = reader.stmt.Close()
}

// forgetReaders drops and closes every statement ReadDoc prepared: Close
// calls it before the database closes, and Reset after it dropped the
// tables they read.
//
// Concurrency: takes readMu, but not while it closes; see reader for a
// statement in use.
//
// Time: O(c) | Space: O(1), where c is the number of statements kept.
func (s *Store) forgetReaders() {
	s.readMu.Lock()
	readers := s.readers
	s.readers = nil
	s.readMu.Unlock()
	for _, reader := range readers {
		_ = reader.stmt.Close()
	}
}
