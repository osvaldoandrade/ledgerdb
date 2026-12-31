package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Store is an open sidecar: the indexapp.Store port, and the database the
// SDK's queries read through DB.
//
// Invariants: db has a single connection, whose settings come from the data
// source name (see dataSourceName), and the schema is at SchemaVersion.
// clock is never nil. readers holds the statements ReadDoc prepared and
// vouch what the Store knows of the recorded duplicates, each with its own
// invariant and lock (readerCache, vouching); Close and Reset empty the
// first, and Reset the second. stateRead, when set, is getStateSQL prepared
// on db, until Close. rows holds the row statements of the tables the Store
// wrote, which never change.
// Concurrency: safe for concurrent use. Calls take turns on the connection,
// and a call made while a transaction of the same Store is open waits until
// that transaction ends or the call's context is done. stateMu guards
// stateRead and closed, and rowsMu rows; no lock of the Store is held while
// the connection is waited for, but vouch's, which is held across the commit
// of a transaction that already has the connection (see storeTx.Commit).
// Why one connection: nothing can interleave with an index batch, and an
// in-memory sidecar (":memory:", one database per connection in SQLite)
// stays one database.
type Store struct {
	db    *sql.DB
	clock chain.Clock // the time a duplicate key is stamped with when it is first seen

	readers readerCache // ReadDoc's statements, one per collection it read
	vouch   vouching    // which recorded duplicates the Store left exact, and at which state

	stateMu   sync.Mutex
	stateRead *sql.Stmt // getStateSQL, prepared at the first GetState; nil before it and once closed
	closed    bool      // Close ran: nothing is prepared any more

	rowsMu sync.Mutex
	rows   map[string][2]string // the row statements of a table (rowSQL), formatted at its first use
}

// docReader is the statement ReadDoc keeps for a collection: stmt is
// readDocSQL of the collection and table, the table the collection had when
// the statement was prepared.
type docReader struct {
	table string
	stmt  *sql.Stmt
}

// maxReaders bounds the statements ReadDoc keeps prepared. A sidecar has one
// per collection it reads documents of; the bound only stops a sidecar with
// more collections than that from keeping a statement for each: reads of
// the collections beyond it prepare theirs again.
const maxReaders = 256

// readerCache is the statements ReadDoc keeps prepared, one per collection.
//
// Invariants: it holds at most maxReaders statements; the one of a
// collection is readDocSQL of that collection and of the table its entry
// names, prepared on the database of the Store. A statement leaves the cache
// before it is closed, so a read finds an open statement or none.
// Concurrency: mu guards the map, and is never held while a statement is
// prepared or closed, which both wait for the connection: nothing waits
// behind a read for the lock. A statement that is replaced, evicted or
// forgotten is closed once the reads that run it have ended; a read that
// still holds it then fails and retries (see Store.ReadDoc).
type readerCache struct {
	mu      sync.Mutex
	readers map[string]docReader
}

// kept returns the statement kept for collection, and whether there is one.
func (c *readerCache) kept(collection string) (docReader, bool) {
	c.mu.Lock()
	reader, ok := c.readers[collection]
	c.mu.Unlock()
	return reader, ok
}

// keep makes fresh the statement of collection, unless one of the same
// table is kept already, which another read prepared first.
//
// Guarantees: reader is the statement the cache holds for the collection
// when it returns, and kept reports that it was there before the call.
// stale, when not nil, is a statement the cache no longer holds, for the
// caller to close: fresh's own when another read was first, the one fresh
// replaced, or one of another collection, whichever, evicted to keep the
// bound.
//
// Time: O(1) | Space: O(1) amortized.
func (c *readerCache) keep(collection string, fresh docReader) (reader docReader, kept bool, stale *sql.Stmt) {
	c.mu.Lock()
	defer c.mu.Unlock()
	held, ok := c.readers[collection]
	switch {
	case ok && held.table == fresh.table:
		return held, true, fresh.stmt
	case ok:
		stale = held.stmt
	default:
		for other, old := range c.readers {
			if len(c.readers) < maxReaders {
				break
			}
			stale = old.stmt
			delete(c.readers, other)
		}
	}
	if c.readers == nil {
		c.readers = make(map[string]docReader)
	}
	c.readers[collection] = fresh
	return fresh, false, stale
}

// forget closes reader, a statement of collection that failed or read a
// table that is not the collection's, and drops it from the cache when it
// is still the one kept: the next read prepares one for the table the
// registry names.
func (c *readerCache) forget(collection string, reader docReader) {
	c.mu.Lock()
	if c.readers[collection] == reader {
		delete(c.readers, collection)
	}
	c.mu.Unlock()
	_ = reader.stmt.Close()
}

// drop empties the cache and closes every statement it held: Close calls it
// before the database closes, and Reset after it dropped the tables they
// read.
//
// Time: O(c) | Space: O(1), where c is the number of statements kept.
func (c *readerCache) drop() {
	c.mu.Lock()
	readers := c.readers
	c.readers = nil
	c.mu.Unlock()
	for _, reader := range readers {
		_ = reader.stmt.Close()
	}
}

// vouching is what a Store remembers, from one of its transactions to the
// next, of the duplicates recorded in ledger_index_violations, so that a
// sync of a collection whose specs did not change does not scan every key
// again.
//
// Invariants: while held is set, state is the state the last transaction of
// the Store that checked it left recorded, stateArgs that state as statement
// arguments (see storeTx.SetState), and exact names, for each collection in
// it, the unique specs (their fingerprint) whose duplicates that
// transaction or one before it left exact: found by a scan of every key, and
// every row the Store wrote since re-checked for those very specs. A commit
// that did not check the state, a failed one and Reset clear all of it.
// Concurrency: mu guards every field. It is held across the commit of a
// transaction (storeTx.Commit), which keeps no one waiting who is not
// waiting for the connection already.
// Why the Store remembers this: the file does not record which unique specs
// its violations were computed for, so a sync could only trust them by
// scanning every key again; a Store that made them exact itself, and sees
// the state it left still recorded, knows that nothing was written since
// (see storeTx.vouchedFor). A Store opened later, in this process or
// another, knows nothing and scans.
type vouching struct {
	mu        sync.Mutex
	held      bool
	state     indexapp.State
	stateArgs [2]any
	exact     map[string]string
}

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
	s.readers.drop()
	s.stateMu.Lock()
	stateRead := s.stateRead
	s.stateRead, s.closed = nil, true
	s.stateMu.Unlock()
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
// Concurrency: takes stateMu, but not while it prepares or closes, which
// wait for the connection.
//
// Time: O(1) | Space: O(1); the first call compiles the statement.
func (s *Store) stateStatement(ctx context.Context) *sql.Stmt {
	s.stateMu.Lock()
	kept, closed := s.stateRead, s.closed
	s.stateMu.Unlock()
	if kept != nil || closed {
		return kept
	}
	fresh, err := s.db.PrepareContext(ctx, getStateSQL)
	if err != nil {
		return nil
	}
	s.stateMu.Lock()
	if kept = s.stateRead; kept == nil && !s.closed {
		s.stateRead, kept, fresh = fresh, fresh, nil
	}
	s.stateMu.Unlock()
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
// Concurrency: takes rowsMu, not while it formats; two transactions never
// format at once (one connection), and a second entry would be equal.
//
// Time: O(1) for a table the Store has met; else O(n) | Space: O(n), where
// n is the length of the statements.
func (s *Store) rowSQL(table string) (upsert, get string) {
	s.rowsMu.Lock()
	texts, ok := s.rows[table]
	s.rowsMu.Unlock()
	if ok {
		return texts[0], texts[1]
	}
	quoted := QuoteIdent(table)
	texts = [2]string{fmt.Sprintf(upsertDocSQL, quoted), fmt.Sprintf(getDocSQL, quoted)}
	s.rowsMu.Lock()
	if s.rows == nil {
		s.rows = make(map[string][2]string)
	}
	s.rows[table] = texts
	s.rowsMu.Unlock()
	return texts[0], texts[1]
}

// remember takes over what tx, which just ended with a commit or a failed
// one, knows of the recorded duplicates, so that a later transaction can
// skip a scan the Store vouches for.
//
// Guarantees: after a commit that checked the state (SetState), the Store
// vouches for the collections tx left exact (a full refresh, and no row
// written after the last refresh of the same specs unless the collection
// has no unique spec, whose rows cannot collide) and, when the state tx
// expected is the one the Store left, for those it vouched for before and
// tx did not write without refreshing them for the specs vouched for. Any
// other end forgets everything: the sidecar may hold what the Store did not
// see.
// Concurrency: the caller holds mu, since before tx committed (see
// storeTx.Commit).
//
// Time: O(c + v) | Space: O(c) the first time a collection is met, O(1)
// after, where c is the number of collections tx used and v the number the
// Store vouches for, cleared unless tx followed the state the Store left.
func (v *vouching) remember(tx *storeTx, committed bool) {
	if !committed || !tx.checked {
		v.held, v.stateArgs = false, [2]any{}
		clear(v.exact)
		return
	}
	if !v.held || v.state != tx.expected {
		clear(v.exact)
	}
	for collection, t := range tx.tables {
		switch {
		case t.exact && (t.unique == "" || !t.dirty):
			if v.exact == nil {
				v.exact = make(map[string]string)
			}
			v.exact[collection] = t.unique
		case t.dirty && v.exact[collection] != "":
			delete(v.exact, collection)
		}
	}
	v.held, v.state, v.stateArgs = true, tx.next, tx.nextArgs
}

// forget drops everything the Store vouched for: Reset calls it once the
// rows and the duplicates are gone.
func (v *vouching) forget() {
	v.mu.Lock()
	v.held, v.stateArgs = false, [2]any{}
	clear(v.exact)
	v.mu.Unlock()
}

// expectedArgs returns the commit and the state tree of expected as
// statement arguments: those the Store kept when expected is the state its
// last transaction left, which is what the next transaction of a sidecar
// nothing else writes expects, and new ones otherwise.
//
// Concurrency: takes mu.
// Why kept: a string costs an allocation each time it becomes an argument,
// and the state a transaction expects is the one the transaction before it
// recorded, whose arguments were made then.
func (v *vouching) expectedArgs(expected indexapp.State) [2]any {
	v.mu.Lock()
	args, kept := v.stateArgs, v.held && v.state == expected
	v.mu.Unlock()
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
// Concurrency: takes mu.
func (v *vouching) vouches(collection, unique string, recorded indexapp.State) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	got, ok := v.exact[collection]
	return ok && got == unique && v.held && v.state == recorded
}

// specs returns the fingerprint of the unique specs the Store vouches for
// in collection, and whether it vouches for any (the fingerprint of no spec
// is ""): what an incremental refresh of a transaction without a full one
// must have covered for the Store to go on vouching (storeTx.settled).
//
// Concurrency: takes mu.
func (v *vouching) specs(collection string) (string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	unique, ok := v.exact[collection]
	return unique, ok && v.held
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
	s.readers.drop() // their tables are gone
	s.vouch.forget() // and so are the duplicates the Store vouched for
	return nil
}

// ReadDoc returns the row of docID in collection, outside any transaction,
// and found=false when the table has no such row. The SDK's GetIndexed
// (pkg/ledgerdbsdk) reads a document through it, so that no composition
// root writes SQL against the schema of the sidecar.
//
// It tries the statement kept for the collection; when that one is stale,
// or reads a table that is not the collection's, it asks the registry for
// the table and tries again with a statement for it, up to readDocAttempts
// statements. The table is the one the registry records for the
// collection, which may carry the suffix of a collision-proof name
// (EnsureCollection). The row is read leniently, for the SDK, whose reads
// it serves: a NULL schema_version, which GetDoc refuses, reads as "", a
// NULL payload as nil and a TEXT payload as its bytes, and only deleted = 1
// marks a deleted document.
//
// Guarantees: the row comes from the table the registry gives the
// collection in the snapshot the row is read in: one statement (readDocSQL)
// reads the row and asks the registry whether the table is the
// collection's, and a row of a table that is not is never returned: not
// when a rebuild of the sidecar gives the table to a collection whose name
// differs only in letter case, and not for a collection the sidecar does
// not hold whose name SQLite takes for the table of one it holds (it
// compares names ignoring case). A collection the registry does not know
// has no table, whatever tables the file holds: every sidecar a release
// wrote registers a collection in the transaction that creates its table.
// The statement is prepared at the first read of a collection and kept, so
// a later read runs it alone.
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
// Why the first statement of a collection reads the table its name derives
// without asking the registry: almost every collection has that table, and
// the statement itself says when it is not the collection's, so only the
// others pay for the lookup.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the table and p the size of the
// payload; the first read of a collection also compiles its statement, and
// one after a rebuild asks the registry and compiles another.
func (s *Store) ReadDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	table := "" // the table to read: the one of the kept statement, at first
	for range readDocAttempts {
		reader, kept, err := s.reader(ctx, collection, table)
		if err == nil {
			record, found, own, readErr := readRow(ctx, reader.stmt, docID)
			switch {
			case readErr == nil && own:
				return record, found, nil
			case readErr != nil && !kept:
				return indexapp.DocRecord{}, false, readErr // prepared for this read: the error is the read's
			case ctx.Err() == nil:
				s.readers.forget(collection, reader) // stale: a kept statement that failed, or one of a table that changed hands
			}
		}
		// The table read is not the collection's, or its statement failed:
		// the registry says which table the collection has now, or that it
		// has none, which leaves the name its own would have.
		registered, lookupErr := s.registeredTable(ctx, collection)
		if lookupErr != nil {
			return indexapp.DocRecord{}, false, lookupErr
		}
		if table = registered; table == "" {
			table = TableNameForCollection(collection)
		}
		switch {
		case kept || table != reader.table:
			// Another table to read, or the same with a new statement.
		case err != nil:
			return indexapp.DocRecord{}, false, err // the collection's own table has no statement that compiles
		case registered == "":
			return indexapp.DocRecord{}, false, errNoTable(table) // the table of that name is another collection's
		}
	}
	return indexapp.DocRecord{}, false, errReadDocUnstable
}

// readRow runs stmt, a statement of readDocSQL, for docID and returns the
// row it read: own=false when the registry does not give the collection the
// table the statement reads, whose row is then not returned, and
// found=false when the table has no row of the document.
//
// Errors: those of running the statement and scanning its row, as they are.
// Concurrency: as stmt; waits for the connection.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the table and p the size of the
// payload.
func readRow(ctx context.Context, stmt *sql.Stmt, docID string) (record indexapp.DocRecord, found, own bool, err error) {
	// Every column of the document is NULL when its table has no such row:
	// the statement has one row whatever it finds.
	var row struct {
		own                                    bool // the registry gives the collection the table read
		docID, txHash, txID, op, schemaVersion sql.NullString
		updatedAt, deleted                     sql.NullInt64
		payload                                []byte
	}
	err = stmt.QueryRowContext(ctx, docID).
		Scan(&row.own, &row.docID, &row.payload, &row.txHash, &row.txID, &row.op, &row.schemaVersion, &row.updatedAt, &row.deleted)
	if err != nil || !row.own || !row.docID.Valid {
		return indexapp.DocRecord{}, false, row.own, err
	}
	return indexapp.DocRecord{
		DocID:         row.docID.String,
		Payload:       row.payload,
		TxHash:        row.txHash.String,
		TxID:          row.txID.String,
		Op:            row.op.String,
		SchemaVersion: row.schemaVersion.String,
		UpdatedAt:     row.updatedAt.Int64,
		Deleted:       row.deleted.Int64 == 1,
	}, true, true, nil
}

// registeredTable returns the table the registry records for collection,
// "" when it records none: a registered table always has a name
// (EnsureCollection).
//
// Errors: those of the query, as they are.
// Concurrency: waits for the connection.
//
// Time: O(log c) | Space: O(n), where c is the number of collections and n
// the length of the table name.
func (s *Store) registeredTable(ctx context.Context, collection string) (string, error) {
	var table string
	err := s.db.QueryRowContext(ctx, "SELECT table_name FROM collection_registry WHERE collection = ?", collection).Scan(&table)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return table, err
}

// errNoTable is the error of a read of a collection the sidecar does not
// hold, when SQLite itself found a table for its name: another collection's,
// which it takes for it because it compares names ignoring case, or because
// that collection's table carries the suffix this name ends with, or a
// table that no sync made. It has the text SQLite gives a read of a
// collection without a table, which is what this one is, so that both reads
// fail alike.
func errNoTable(table string) error {
	return fmt.Errorf("SQL logic error: no such table: %s (1)", table)
}

// readDocSQL is the statement ReadDoc prepares to read a document of
// collection in table: one row, whose first column tells whether table is
// the collection's, which it is when the registry names it for the
// collection, and whose other columns are the row of the document (?) in
// table, all NULL when it has none.
//
// Guarantees: the first column is never NULL (IS compares a NULL too). The
// names go in as SQL literals and as a quoted identifier, so a name cannot
// change the statement; one that SQLite cannot read (a NUL byte ends its
// text) fails to compile.
// Why literals: the statement is prepared for one collection and one table,
// and a literal costs the read no argument.
//
// Time: O(n) | Space: O(n), where n is the length of the names.
func readDocSQL(collection, table string) string {
	return "SELECT r.table_name IS " + quoteLiteral(table) + ", d.doc_id, d.payload, d.tx_hash, d.tx_id, d.op, d.schema_version, d.updated_at, d.deleted" +
		" FROM (SELECT 1) LEFT JOIN collection_registry r ON r.collection = " + quoteLiteral(collection) +
		" LEFT JOIN " + QuoteIdent(table) + " d ON d.doc_id = ?"
}

// reader returns the statement ReadDoc runs to read collection in table:
// the one kept for the collection when it reads that table, else a new one,
// prepared and kept in its place. An empty table asks for the kept
// statement whatever it reads, or, when none is kept, for one on the table
// the collection's name derives.
//
// Guarantees: the result names the table asked for, also with an error;
// kept reports a statement that was prepared before this call, by this or
// another read. Two goroutines that prepare the same statement of one
// collection at once keep one (readerCache.keep).
// Errors: those of preparing the statement, as they are: SQLite's when
// table is missing or is no collection table, ctx's, "sql: database is
// closed". Nothing is kept then.
// Concurrency: see readerCache; the statement is prepared, and one the
// cache gave up is closed, without its lock.
//
// Time: O(1) for a statement the cache holds; else O(n) | Space: O(n), where
// n is the length of the names, plus SQLite's compilation.
func (s *Store) reader(ctx context.Context, collection, table string) (reader docReader, kept bool, err error) {
	if held, ok := s.readers.kept(collection); ok && (table == "" || table == held.table) {
		return held, true, nil
	}
	if table == "" {
		table = TableNameForCollection(collection)
	}
	fresh := docReader{table: table}
	if fresh.stmt, err = s.db.PrepareContext(ctx, readDocSQL(collection, table)); err != nil {
		return fresh, false, err
	}
	reader, kept, stale := s.readers.keep(collection, fresh)
	if stale != nil {
		_ = stale.Close()
	}
	return reader, kept, nil
}
