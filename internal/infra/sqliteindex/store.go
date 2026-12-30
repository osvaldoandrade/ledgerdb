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
// Reset empty it. stateRead, when set, is getStateSQL prepared on db, until
// Close. While vouched is set, state is the state the last
// transaction of this Store that checked it left recorded, and exact names,
// for each collection in it, the unique specs (their fingerprint) whose
// duplicates that transaction or one before it left exact in
// ledger_index_violations; a commit that did not check the state, a failed
// one and Reset clear all three.
// Concurrency: safe for concurrent use. Calls take turns on the connection,
// and a call made while a transaction of the same Store is open waits until
// that transaction ends or the call's context is done. readMu guards
// readers, stateRead and closed, and syncMu vouched, state, stateArgs,
// exact and rows; neither is held while
// the connection is waited for, and syncMu is held across the commit of a
// transaction, which already has the connection (see storeTx.Commit).
// Why one connection: nothing can interleave with an index batch, and an
// in-memory sidecar (":memory:", one database per connection in SQLite)
// stays one database.
// Why the Store remembers which duplicates are exact: the file does not
// record which unique specs its violations were computed for, so a sync
// could only trust them by scanning every key again; a Store that made them
// exact itself, and sees the state it left still recorded, knows that
// nothing was written since (see storeTx.vouchedFor). A Store opened later,
// in this process or another, knows nothing and scans.
type Store struct {
	db *sql.DB

	readMu    sync.Mutex
	readers   map[string]docReader // ReadDoc's statement of a collection, prepared at its first read
	stateRead *sql.Stmt            // getStateSQL, prepared at the first GetState; nil before it and once closed
	closed    bool                 // Close ran: nothing is prepared any more

	syncMu    sync.Mutex
	vouched   bool
	state     indexapp.State
	stateArgs [2]any // the commit and the state tree of state, as statement arguments (see storeTx.SetState)
	exact     map[string]string
	rows      map[string][2]string // the row statements of a table (rowSQL), formatted at its first use
}

// docReader is the statement ReadDoc keeps for a collection: stmt is
// readDocSQL of the collection, table and legacy: table is the one the
// registry gave the collection when the statement was prepared, or, with
// legacy, the one its name derives, which the registry gave to no one.
type docReader struct {
	table  string
	legacy bool
	stmt   *sql.Stmt
}

// maxReaders bounds the statements ReadDoc keeps prepared. A sidecar has one
// per collection it reads documents of; the bound only stops a sidecar with
// more collections than that from keeping a statement for each: reads of
// the collections beyond it prepare theirs again.
const maxReaders = 256

// readDocAttempts bounds the statements ReadDoc runs for one read. The
// first may be prepared for the table the collection had before a rebuild
// gave it another, and says so; the second reads the table the registry
// names, or the one a sidecar written before the registry holds. More are
// needed only when the sidecar is rebuilt again between two of them.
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
	s.readMu.Lock()
	stateRead := s.stateRead
	s.stateRead, s.closed = nil, true
	s.readMu.Unlock()
	if stateRead != nil {
		_ = stateRead.Close()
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

// getStateSQL reads the one row of ledger_index_state.
const getStateSQL = "SELECT last_commit, last_state_tree FROM ledger_index_state WHERE id = 1"

// GetState returns the last indexed commit and state tree. A sidecar whose
// state row was removed reads as nothing indexed, the zero State.
//
// Errors: each names the failed step and wraps the cause (context errors,
// sql: database is closed, a missing table).
// Concurrency: waits for an open transaction of the Store (see Store).
// Why a statement the Store keeps prepared: every sync starts here, and the
// kept statement answers in half the time of its text (measured at the
// store: 2.7 µs against 5.4 µs) for two allocations more. Why the text all
// the same when the kept statement fails or is not there: the text reports
// what is wrong in the words of this read (a statement that Close
// closed under the read would say so, not that the database is closed), and
// a failing read is no path to keep short.
//
// Time: O(1) | Space: O(1): one query, a second when the first fails.
func (s *Store) GetState(ctx context.Context) (indexapp.State, error) {
	var state indexapp.State
	var err error
	stmt := s.stateStatement(ctx)
	if stmt != nil {
		err = stmt.QueryRowContext(ctx).Scan(&state.LastCommit, &state.LastStateTree)
	}
	if stmt == nil || err != nil && !errors.Is(err, sql.ErrNoRows) {
		err = s.db.QueryRowContext(ctx, getStateSQL).Scan(&state.LastCommit, &state.LastStateTree)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return indexapp.State{}, nil
	case err != nil:
		return indexapp.State{}, fmt.Errorf("read index state: %w", err)
	}
	return state, nil
}

// stateStatement returns getStateSQL prepared on the Store's database,
// preparing it the first time, or nil when it cannot be prepared (the
// caller's text then says why) or the Store is closed.
//
// Guarantees: one statement is kept; of two goroutines that prepare it at
// once, the second closes its own.
// Concurrency: takes readMu, but not while it prepares or closes, which
// wait for the connection.
//
// Time: O(1) | Space: O(1); the first call compiles the statement.
func (s *Store) stateStatement(ctx context.Context) *sql.Stmt {
	s.readMu.Lock()
	kept, closed := s.stateRead, s.closed
	s.readMu.Unlock()
	if kept != nil || closed {
		return kept
	}
	fresh, err := s.db.PrepareContext(ctx, getStateSQL)
	if err != nil {
		return nil
	}
	s.readMu.Lock()
	if kept = s.stateRead; kept == nil && !s.closed {
		s.stateRead, kept, fresh = fresh, fresh, nil
	}
	s.readMu.Unlock()
	if fresh != nil {
		_ = fresh.Close() // another read was first, or the Store closed meanwhile
	}
	return kept
}

// Begin starts a transaction, holding the database's write lock from the
// start (_txlock=immediate), and returns it as an indexapp.StoreTx.
//
// Errors: each names the failed step and wraps the cause: a context error,
// sql: database is closed, or SQLITE_BUSY once another process has held the
// write lock for the whole busy timeout.
// Concurrency: the transaction holds the Store's only connection until it
// commits or rolls back; meanwhile every other call of the Store waits.
//
// Time: O(1) | Space: O(1): one BEGIN IMMEDIATE.
func (s *Store) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin index transaction: %w", err)
	}
	return &storeTx{tx: tx, store: s, tables: make(map[string]collectionTable)}, nil
}

// rowSQL returns the two statements a transaction runs on the rows of
// table, upsertDocSQL and getDocSQL with its quoted name, formatting them
// the first time the Store is asked for the table and keeping them: the
// texts depend on the name alone, and a transaction per synced document, the
// steady state of a sidecar that follows its repository, would format the
// same two again each time.
//
// Guarantees: the texts of a table never change; a table that was dropped
// keeps its entry, which costs its two texts and is right again when a
// rebuild gives the name back.
// Concurrency: takes syncMu, not while it formats; two transactions never
// format at once (one connection), and a second entry would be equal.
//
// Time: O(1) for a table the Store has met; else O(n) | Space: O(n), where
// n is the length of the statements.
func (s *Store) rowSQL(table string) (upsert, get string) {
	s.syncMu.Lock()
	texts, ok := s.rows[table]
	s.syncMu.Unlock()
	if ok {
		return texts[0], texts[1]
	}
	quoted := QuoteIdent(table)
	texts = [2]string{fmt.Sprintf(upsertDocSQL, quoted), fmt.Sprintf(getDocSQL, quoted)}
	s.syncMu.Lock()
	if s.rows == nil {
		s.rows = make(map[string][2]string)
	}
	s.rows[table] = texts
	s.syncMu.Unlock()
	return texts[0], texts[1]
}

// remember takes over what tx, which just ended with a commit or a failed
// one, knows of the recorded duplicates, so that a later transaction can
// skip a scan the Store vouches for.
//
// Guarantees: after a commit that checked the state (SetState), the Store
// vouches for the collections tx left exact (a full refresh, and no row
// written after the last refresh unless the collection has no unique spec,
// whose rows cannot collide) and, when the state tx expected is the one the
// Store left, for those it vouched for before and tx did not write without
// refreshing them. Any other end forgets everything: the sidecar may hold
// what the Store did not see.
// Concurrency: the caller holds syncMu, since before tx committed (see
// storeTx.Commit).
//
// Time: O(c + v) | Space: O(c) the first time a collection is met, O(1)
// after, where c is the number of collections tx used and v the number the
// Store vouches for, cleared unless tx followed the state the Store left.
func (s *Store) remember(tx *storeTx, committed bool) {
	if !committed || !tx.checked {
		s.vouched, s.stateArgs = false, [2]any{}
		clear(s.exact)
		return
	}
	if !s.vouched || s.state != tx.expected {
		clear(s.exact)
	}
	for collection, t := range tx.tables {
		switch {
		case t.exact && (t.unique == "" || !t.dirty):
			if s.exact == nil {
				s.exact = make(map[string]string)
			}
			s.exact[collection] = t.unique
		case t.dirty && s.exact[collection] != "":
			delete(s.exact, collection)
		}
	}
	s.vouched, s.state, s.stateArgs = true, tx.next, tx.nextArgs
}

// expectedArgs returns the commit and the state tree of expected as
// statement arguments: those the Store kept when expected is the state its
// last transaction left, which is what the next transaction of a sidecar
// nothing else writes expects, and new ones otherwise.
//
// Concurrency: takes syncMu.
// Why kept: a string costs an allocation each time it becomes an argument,
// and the state a transaction expects is the one the transaction before it
// recorded, whose arguments were made then.
func (s *Store) expectedArgs(expected indexapp.State) [2]any {
	s.syncMu.Lock()
	args, kept := s.stateArgs, s.vouched && s.state == expected
	s.syncMu.Unlock()
	if kept {
		return args
	}
	return [2]any{expected.LastCommit, expected.LastStateTree}
}

// vouches reports whether the duplicates recorded for collection are exact
// for the unique specs of fingerprint unique, provided the sidecar still
// records recorded: the Store left them so, in a transaction that left that
// state or an earlier one it has followed since.
//
// Concurrency: takes syncMu.
func (s *Store) vouches(collection, unique string, recorded indexapp.State) bool {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	got, ok := s.exact[collection]
	return ok && got == unique && s.vouched && s.state == recorded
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
// begins. Other errors name the failed step and wrap the cause;
// TestCharDamagedSidecarErrors and TestCharStoreAfterCloseAndCancel pin
// their texts.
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
	s.syncMu.Lock()
	s.vouched, s.stateArgs = false, [2]any{} // and so are the duplicates the Store vouched for
	clear(s.exact)
	s.syncMu.Unlock()
	return nil
}

// ReadDoc returns the row of docID in collection, outside any transaction,
// and found=false when the table has no such row. The SDK's GetIndexed
// (pkg/ledgerdbsdk) reads a document through it, so that no composition
// root writes SQL against the schema of the sidecar.
//
// The table is the one the registry records for the collection, which may
// carry the suffix of a collision-proof name (EnsureCollection); a collection
// the registry does not know reads TableNameForCollection's table, the one
// a sidecar written before the registry holds, when a table has exactly
// that name and the registry gives it to no collection. The row is read
// leniently, for the SDK, whose reads it serves: a NULL schema_version,
// which GetDoc refuses, reads as "", a NULL payload as nil and a TEXT
// payload as its bytes, and only deleted = 1 marks a deleted document.
//
// Guarantees: the row comes from the table the registry gives the
// collection in the snapshot the row is read in: one statement (readDocSQL)
// reads the row and asks the registry whether the table is the
// collection's, and a row of a table that is not is never returned: not
// when a rebuild of the sidecar gives the table to a collection whose name
// differs only in letter case, and not for a collection the sidecar does
// not hold whose name SQLite takes for the table of one it holds (it
// compares names ignoring case). The statement is prepared at the first
// read of a collection and kept, so a later read runs it alone.
// Errors: those of database/sql and SQLite, unwrapped, as GetIndexed hands
// them to its callers: among them "SQL logic error: no such table:
// collection_<name> (1)" for a collection that has no table, in SQLite's
// words also when the name only resolves to another collection's table
// (errNoTable), context errors and "sql: database is closed";
// errReadDocUnstable's text when the sidecar was rebuilt between each of
// readDocAttempts statements.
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
// Why the first statement of a collection takes it for registered: every
// collection a sync of this release wrote is, and that statement is the
// shorter of the two (readDocSQL), which each read pays for, since the
// driver compiles a prepared statement again at each run. A collection the
// registry does not know costs its first read one statement more.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the table and p the size of the
// payload; the first read of a collection also compiles its statement, and
// one after a rebuild asks the registry and compiles another. Each read of
// a collection the registry does not know also scans sqlite_master for its
// table, in O(m) for the m objects of the schema.
func (s *Store) ReadDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	// Every column of the document is NULL when its table has no such row:
	// the statement has one row whatever it finds.
	var row struct {
		own                                    bool // the registry gives the collection the table read
		docID, txHash, txID, op, schemaVersion sql.NullString
		updatedAt, deleted                     sql.NullInt64
		payload                                []byte
	}
	table, legacy := "", false // what to read: the statement kept for the collection, at first
	for range readDocAttempts {
		reader, kept, err := s.reader(ctx, collection, table, legacy)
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
		// the registry says which table the collection has now, or that it
		// knows none, which leaves the one a sidecar from before the
		// registry holds under the derived name.
		lookupErr := s.db.QueryRowContext(ctx, "SELECT table_name FROM collection_registry WHERE collection = ?", collection).Scan(&table)
		legacy = errors.Is(lookupErr, sql.ErrNoRows)
		switch {
		case legacy:
			table = TableNameForCollection(collection)
		case lookupErr != nil:
			return indexapp.DocRecord{}, false, lookupErr
		}
		switch {
		case kept || table != reader.table:
			// Another table to read, or the same with a new statement.
		case err != nil:
			return indexapp.DocRecord{}, false, err // the collection's own table has no statement that compiles
		case legacy && reader.legacy:
			return indexapp.DocRecord{}, false, errNoTable(table) // the table of that name is another collection's
		}
	}
	return indexapp.DocRecord{}, false, errReadDocUnstable
}

// errNoTable is the error of a read of a collection the sidecar does not
// hold, when SQLite itself found a table for its name: another collection's,
// which it takes for it because it compares names ignoring case, or because
// that collection's table carries the suffix this name ends with. It has
// the text SQLite gives a read of a collection without a table, which is
// what this one is, so that both reads fail alike.
func errNoTable(table string) error {
	return fmt.Errorf("SQL logic error: no such table: %s (1)", table)
}

// readDocSQL is the statement ReadDoc prepares to read a document of
// collection in table: one row, whose first column tells whether table is
// the collection's, and whose other columns are the row of the document (?)
// in table, all NULL when it has none. The table is the collection's when
// the registry names it for the collection. With legacy, the statement is
// that of a collection the registry does not know: table, the one its name
// derives, is then its own when a table has exactly that name (SQLite would
// take one that differs in letter case for it) and the registry gives it to
// no collection: the table of a sidecar written before the registry.
//
// Guarantees: the first column is never NULL (IS compares a NULL too). The
// names go in as SQL literals and as a quoted identifier, so a name cannot
// change the statement; one that SQLite cannot read (a NUL byte ends its
// text) fails to compile.
// Why literals: the statement is prepared for one collection and one table,
// and a literal costs the read no argument.
// Why two statements and not one that tells the cases apart: the driver
// compiles the statement at every run, so a registered collection, which is
// every collection a sync wrote, would pay at each read for the checks of
// one that is not.
//
// Time: O(n) | Space: O(n), where n is the length of the names.
func readDocSQL(collection, table string, legacy bool) string {
	name := quoteLiteral(table)
	own := "r.table_name IS " + name
	if legacy {
		own = "r.table_name IS NULL AND EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = " + name + ")" +
			" AND NOT EXISTS (SELECT 1 FROM collection_registry WHERE table_name = " + name + ")"
	}
	return "SELECT " + own + ", d.doc_id, d.payload, d.tx_hash, d.tx_id, d.op, d.schema_version, d.updated_at, d.deleted" +
		" FROM (SELECT 1) LEFT JOIN collection_registry r ON r.collection = " + quoteLiteral(collection) +
		" LEFT JOIN " + QuoteIdent(table) + " d ON d.doc_id = ?"
}

// reader returns the statement ReadDoc runs to read collection in table,
// as a registered collection or, with legacy, as one the registry does not
// know (readDocSQL): the one kept for the collection when it is that
// statement, else a new one, prepared and kept in its place. An empty table
// asks for the kept statement whatever it reads, or, when none is kept, for
// the one of a registered collection on the table its name derives.
//
// Guarantees: the result names the table and the kind asked for, also with
// an error; kept reports a statement that was prepared before this call, by
// this or another read. At most maxReaders statements are kept: when the
// map is full, one of them, whichever, is closed to make room. Two
// goroutines that prepare the same statement of one collection at once keep
// one.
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
func (s *Store) reader(ctx context.Context, collection, table string, legacy bool) (reader docReader, kept bool, err error) {
	s.readMu.Lock()
	held, ok := s.readers[collection]
	s.readMu.Unlock()
	if ok && (table == "" || table == held.table && legacy == held.legacy) {
		return held, true, nil
	}
	if table == "" {
		table = TableNameForCollection(collection)
	}
	fresh := docReader{table: table, legacy: legacy}
	if fresh.stmt, err = s.db.PrepareContext(ctx, readDocSQL(collection, table, legacy)); err != nil {
		return fresh, false, err
	}

	// stale is what the new statement puts out of the map: another statement
	// of the collection, one of another collection when the map is full, or
	// the new one itself when another read was first.
	var stale *sql.Stmt
	s.readMu.Lock()
	held, ok = s.readers[collection]
	switch {
	case ok && held.table == table && held.legacy == legacy:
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
