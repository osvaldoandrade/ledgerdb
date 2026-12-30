package sqliteindex

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// storeTx is a transaction of a Store, the indexapp.StoreTx port.
//
// Invariants: tables holds, for every collection this transaction found in
// the registry or registered itself, its table, the row statements the
// transaction made on it and what the transaction did to its recorded
// duplicates. The registry cannot change under it: the transaction holds
// the write lock, only EnsureCollection adds rows, and Reset, which removes
// them, needs the Store's connection, which the transaction holds. A
// rollback discards the map with the transaction, and a prepared upsert
// ends with it: Commit and Rollback forget it. Once SetState succeeded,
// checked is set, expected is the state the sidecar recorded when the
// transaction began and next the one it records. found is where table scans
// the name the registry gives a collection: a variable of its own would
// cost each lookup an allocation.
// Concurrency: one goroutine at a time (tables is a plain map); the index
// sync drives a transaction from its loop.
type storeTx struct {
	tx             *sql.Tx
	store          *Store
	tables         map[string]collectionTable
	found          string
	checked        bool
	expected, next indexapp.State
	nextArgs       [2]any // next as the arguments SetState passed, which the Store keeps for the next transaction
}

// The statements a transaction runs on the rows of a collection table once
// per document, formatted with the quoted table name.
const (
	upsertDocSQL = `
		INSERT INTO %s (doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(doc_id) DO UPDATE SET
			payload = excluded.payload,
			tx_hash = excluded.tx_hash,
			tx_id = excluded.tx_id,
			op = excluded.op,
			schema_version = excluded.schema_version,
			updated_at = excluded.updated_at,
			deleted = excluded.deleted
	`
	getDocSQL = `
		SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted
		FROM %s WHERE doc_id = ?
	`
)

// prepareUpsertAt is the UpsertDoc call, counted per table and transaction,
// that prepares the upsert, which the later calls reuse; the calls before
// it run the statement's text.
//
// Why not at once: database/sql keeps a statement it prepares, and its Stmt,
// the driver's statement and their bookkeeping cost allocations that the
// text does not. Measured at the store with modernc.org/sqlite, a row costs
// 15 allocations as text, 19 for the call that prepares, then 10 prepared:
// prepared at the fifth call, a transaction of up to four rows, a sync of
// one document among them (the steady state), runs the text; one
// of five rows pays four allocations more than the text alone, and every
// row after the fifth saves five. Why only the upsert: running a prepared
// query costs database/sql more allocations than its text (it tracks each
// Rows of a statement), so GetDoc runs its text.
const prepareUpsertAt = 5

// collectionTable is the table of a collection as one transaction uses it:
// its name, the text of its row statements on it, taken from the Store at
// the first use of either (Store.rowSQL), the upsert's calls, counted until
// it is prepared, and what the transaction knows of the duplicates recorded
// for the collection, which the Store remembers when the transaction
// commits (vouching.remember).
type collectionTable struct {
	name      string
	upsertSQL string    // upsertDocSQL on the table, "" until the first UpsertDoc or GetDoc
	getSQL    string    // getDocSQL on the table, "" until the first UpsertDoc or GetDoc
	upserts   int       // UpsertDoc calls on the table, counted up to prepareUpsertAt
	upsert    *sql.Stmt // upsertSQL, prepared at call prepareUpsertAt
	rebuilt   bool      // EnsureIndexes created or rebuilt an index of the table
	dirty     bool      // rows were written since the last refresh that covers them (see settled)
	partial   bool      // rows were re-checked for other specs than those vouched for: only a full refresh covers them again
	exact     bool      // a full refresh made the duplicates exact for the specs of unique, or found them so
	unique    string    // the fingerprint of the unique specs of that refresh
}

// EnsureCollection returns the table of collection, creating the table and
// registering it on first use.
//
// Guarantees: a registered collection keeps the table the registry names, so
// existing sidecars keep their names. A new one gets collection_<name>
// (TableNameForCollection) unless that name is taken (freeTableName), and
// then that name with a short hash suffix; either way the table has the
// eight document columns and belongs to this collection alone.
// Errors: table's and freeTableName's. Other errors name the failed step
// and wrap the cause.
//
// Time: O(n) | Space: O(1), where n is the length of the collection name; a
// first use adds a registry query, freeTableName's checks, a CREATE TABLE
// and an insert.
func (s *storeTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	t, found, err := s.table(ctx, collection)
	if err != nil || found {
		return t.name, err
	}
	name, err := s.freeTableName(ctx, collection)
	if err != nil {
		return "", err
	}
	if _, err := s.tx.ExecContext(ctx, fmt.Sprintf(collectionTableDDL, QuoteIdent(name))); err != nil {
		return "", fmt.Errorf("create collection table: %w", err)
	}
	if _, err := s.tx.ExecContext(ctx, "INSERT INTO collection_registry (collection, table_name) VALUES (?, ?)", collection, name); err != nil {
		return "", fmt.Errorf("register collection: %w", err)
	}
	s.tables[collection] = collectionTable{name: name}
	return name, nil
}

// freeTableName returns the table name of a new collection:
// TableNameForCollection's when it is free, else the first free name that
// suffixed derives from it. A name is taken when an object of the schema
// (table, index or view) or a table of the registry has it, ignoring ASCII
// case as SQLite compares names: "users" and "Users" would otherwise share
// one table, and a collection named "registry" would get the registry
// itself. A table the registry names is taken even when it is missing from
// the schema, so two collections never share a registered name.
//
// Errors: each names the failed step and the name checked, and wraps the
// cause.
//
// Time: O(m) | Space: O(1), where m is the number of objects of the schema
// and collections of the registry, which each check reads; a name with a
// suffix adds a check, almost never a second.
func (s *storeTx) freeTableName(ctx context.Context, collection string) (string, error) {
	base := TableNameForCollection(collection)
	name := base
	for attempt := 1; ; attempt++ {
		var taken bool
		err := s.tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type IN ('table', 'index', 'view') AND name = ?1 COLLATE NOCASE)
				OR EXISTS (SELECT 1 FROM collection_registry WHERE table_name = ?1 COLLATE NOCASE)
		`, name).Scan(&taken)
		if err != nil {
			return "", fmt.Errorf("check table name %s: %w", name, err)
		}
		if !taken {
			return name, nil
		}
		name = suffixed(base, collection, attempt)
	}
}

// suffixed returns name followed by "_" and eight hex digits, the start of
// the SHA-256 of key and attempt: the name a new table or index takes when
// name is taken. Each attempt gives another suffix, for the rare suffixed
// name that is taken too.
//
// Why a hash of the key and not a counter: the suffix depends only on what
// is named (a collection, a table and spec), so a sidecar rebuilt in the
// same order gets the same names again.
//
// Time: O(n) | Space: O(n), where n is the length of name and key.
func suffixed(name, key string, attempt int) string {
	sum := sha256.Sum256([]byte(key + "\x00" + strconv.Itoa(attempt)))
	return name + "_" + hex.EncodeToString(sum[:4])
}

// GetDoc returns the row of docID in the collection, as the transaction sees
// it (its own writes included), and found=false when the collection or the
// document has none.
//
// Errors: table's. Other errors name the failed step and wrap the cause,
// which includes a row whose schema_version is NULL (this store never writes
// one; another tool may): it cannot be scanned into a string.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload; the first read of the table by the
// Store formats the statements, in O(n) for their length n.
func (s *storeTx) GetDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	t, found, err := s.table(ctx, collection)
	if err != nil || !found {
		return indexapp.DocRecord{}, false, err
	}
	if t.getSQL == "" {
		t.upsertSQL, t.getSQL = s.store.rowSQL(t.name)
		s.tables[collection] = t
	}
	var record indexapp.DocRecord
	var deleted int
	if err := s.tx.QueryRowContext(ctx, t.getSQL, docID).Scan(&record.DocID, &record.Payload, &record.TxHash, &record.TxID, &record.Op, &record.SchemaVersion, &record.UpdatedAt, &deleted); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return indexapp.DocRecord{}, false, nil
		}
		return indexapp.DocRecord{}, false, fmt.Errorf("read doc: %w", err)
	}
	record.Deleted = deleted != 0
	return record, true, nil
}

// UpsertDoc writes record as the row of its document, replacing every column
// of an existing row. The payload is stored as given, as a BLOB, unchecked;
// a deleted document keeps its row, with deleted = 1 and the payload given
// (nil for a delete, which stores NULL).
//
// Guarantees: the statement runs as text up to call prepareUpsertAt on the
// table in the transaction, which prepares it for the calls that follow.
// The table is marked as written since the last refresh of its duplicates,
// which only a refresh that follows clears (RefreshUniqueViolations), for
// the specs it was given.
// Errors: one that names the collection, and wraps nothing, when
// EnsureCollection did not register it; table's. Other errors name the
// failed step and wrap the cause.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload; each index of the table adds a
// json_extract of the payload and an O(log r) update, and the call that
// prepares the statement adds O(n) for its length n.
func (s *storeTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	t, found, err := s.table(ctx, collection)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collection not initialized: %s", collection)
	}
	if t.upsert == nil || !t.dirty {
		if t.upsertSQL == "" {
			t.upsertSQL, t.getSQL = s.store.rowSQL(t.name)
		}
		if t.upsert == nil {
			if t.upserts++; t.upserts == prepareUpsertAt {
				if t.upsert, err = s.tx.PrepareContext(ctx, t.upsertSQL); err != nil {
					return fmt.Errorf("upsert doc: %w", err)
				}
			}
		}
		t.dirty = true
		s.tables[collection] = t
	}
	deleted := 0
	if record.Deleted {
		deleted = 1
	}
	op := opArg(record.Op)
	if t.upsert != nil {
		_, err = t.upsert.ExecContext(ctx, record.DocID, record.Payload, record.TxHash, record.TxID, op, record.SchemaVersion, record.UpdatedAt, deleted)
	} else {
		_, err = s.tx.ExecContext(ctx, t.upsertSQL, record.DocID, record.Payload, record.TxHash, record.TxID, op, record.SchemaVersion, record.UpdatedAt, deleted)
	}
	if err != nil {
		return fmt.Errorf("upsert doc: %w", err)
	}
	return nil
}

// opArgs are the names of the four operations as statement arguments, made
// once: a string costs an allocation each time it becomes an argument, and
// the upsert of every row would pay it for one of four constant names.
// Read-only.
var opArgs = [...]any{
	domain.TxOpPut.String(), domain.TxOpPatch.String(), domain.TxOpMerge.String(), domain.TxOpDelete.String(),
}

// opArg returns op as a statement argument: the one of opArgs that holds
// its text, or op itself for a name that is none of the four, which the
// store writes as it is given.
//
// Why a scan of four: measured on a sync of 1,000 documents, it saves the
// 1,000 allocations of the names, and four comparisons of short strings
// cost less than one allocation.
//
// Time: O(1) | Space: O(1); a name outside opArgs allocates.
func opArg(op string) any {
	for _, arg := range opArgs {
		if arg == op {
			return arg
		}
	}
	return op
}

// The statements of SetState: the first records a state where the sidecar
// records the expected one; the second puts the state row back where
// someone removed it, which only a transaction that expects nothing indexed
// may do, since that is how GetState reads a missing row.
const (
	moveStateSQL = `
		UPDATE ledger_index_state SET last_commit = ?, last_state_tree = ?
		WHERE id = 1 AND last_commit = ? AND last_state_tree = ?
	`
	restoreStateSQL = `
		INSERT OR IGNORE INTO ledger_index_state (id, last_commit, last_state_tree) VALUES (1, ?, ?)
	`
)

// SetState records next as the last indexed commit and state tree, writing
// both columns at once, provided the sidecar records expected: the
// transaction is then conditional on the state its caller read, whatever
// else it writes. Other connections see next when the transaction commits.
//
// Guarantees: with the write lock the transaction holds from its start, the
// state cannot change between this check and the commit, so the check holds
// for the whole transaction wherever it stands in it. A state row someone
// removed counts as nothing indexed, and is put back.
// Errors: indexapp.ErrStateChanged, wrapped, when the sidecar records
// another state than expected, which another transaction committed since
// the caller read it: nothing is written then, and the caller rolls back.
// Other errors name the failed step and wrap the cause.
// Why one UPDATE and its count of rows, not a SELECT first: the sync that
// finds the state it expects, which is every sync but one that overlaps
// another, pays no statement for the check. Nor an allocation: the expected
// state goes in as the arguments the Store kept from the transaction that
// recorded it (vouching.expectedArgs).
//
// Time: O(1) | Space: O(1): one statement, a second when the first moved
// nothing and expected is the zero State.
func (s *storeTx) SetState(ctx context.Context, expected, next indexapp.State) error {
	was, now := s.store.vouch.expectedArgs(expected), [2]any{next.LastCommit, next.LastStateTree}
	moved, err := wrote(s.tx.ExecContext(ctx, moveStateSQL, now[0], now[1], was[0], was[1]))
	if err == nil && !moved && expected == (indexapp.State{}) {
		moved, err = wrote(s.tx.ExecContext(ctx, restoreStateSQL, now[0], now[1]))
	}
	if err == nil && !moved {
		err = indexapp.ErrStateChanged
	}
	if err != nil {
		return fmt.Errorf("update index state: %w", err)
	}
	if !s.checked {
		s.checked, s.expected = true, expected
	}
	s.next, s.nextArgs = next, now
	return nil
}

// wrote reports whether the statement that returned res and err changed a
// row; SQLite counts a row an UPDATE matched, also when it wrote the values
// the row had.
//
// Errors: err, or the driver's for the count, as they are.
func wrote(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	rows, err := res.RowsAffected()
	return rows > 0, err
}

// Commit makes the transaction's writes visible to every connection and
// releases the write lock and the Store's connection.
//
// Guarantees: the prepared upserts are forgotten; database/sql closes them
// with the transaction, so a later call runs the text and fails with
// sql.ErrTxDone instead of "sql: statement is closed". The Store remembers
// what the transaction left of the recorded duplicates (vouching.remember).
// Errors: the driver's, unwrapped: sql.ErrTxDone once the transaction ended,
// or a failed commit, after which nothing was written; the index sync wraps
// it.
// Concurrency: holds the lock of the Store's vouching from before the commit
// until the Store has remembered it, so that what the Store remembers
// changes in the order the transactions commit: the next transaction, which
// gets the connection the moment this one commits, asks the Store only
// after. It keeps no one waiting who is not waiting for the connection
// already.
//
// Time: O(w + c + v) | Space: O(c), where w is the number of pages the
// transaction changed, which the commit writes to the write-ahead log, with
// an fsync in the default, durable mode, c the number of collections the
// transaction used and v the number the Store vouches for (vouching.remember
// keeps an entry for each collection, or clears them all).
func (s *storeTx) Commit() error {
	vouch := &s.store.vouch
	vouch.mu.Lock()
	err := s.tx.Commit()
	vouch.remember(s, err == nil)
	vouch.mu.Unlock()
	s.forgetStatements()
	return err
}

// Rollback discards the transaction's writes, its new collections included,
// and releases the write lock and the Store's connection.
//
// Guarantees: the prepared upserts are forgotten, as by Commit; what the
// Store remembers of the recorded duplicates stays, since nothing changed.
// Errors: the driver's, unwrapped: sql.ErrTxDone once the transaction ended.
//
// Time: O(w + c) | Space: O(1), where w is the number of pages the
// transaction changed, which are dropped, and c the number of collections
// the transaction used.
func (s *storeTx) Rollback() error {
	err := s.tx.Rollback()
	s.forgetStatements()
	return err
}

// forgetStatements drops the prepared upsert of every table, keeping the
// tables, the statement texts and the counts: a count that reached
// prepareUpsertAt goes past it at the next call, which runs the text.
//
// Time: O(c) | Space: O(1), where c is the number of collections the
// transaction used.
func (s *storeTx) forgetStatements() {
	for collection, t := range s.tables {
		if t.upsert != nil {
			t.upsert = nil
			s.tables[collection] = t
		}
	}
}

// table returns the table of collection, from the transaction's map or the
// registry, and whether the collection is registered.
//
// Guarantees: a registered collection is kept in the map, so the
// transaction looks it up once (see storeTx for why the map cannot go
// stale).
// Errors: each names the failed step and wraps the cause (sql.ErrTxDone once
// the transaction ended). An unregistered collection is not an error.
//
// Time: O(n) | Space: O(1), where n is the length of the collection name;
// a miss adds one registry query.
func (s *storeTx) table(ctx context.Context, collection string) (collectionTable, bool, error) {
	if t, ok := s.tables[collection]; ok {
		return t, true, nil
	}
	err := s.tx.QueryRowContext(ctx, `
		SELECT table_name FROM collection_registry WHERE collection = ?
	`, collection).Scan(&s.found)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return collectionTable{}, false, nil
	case err != nil:
		return collectionTable{}, false, fmt.Errorf("lookup collection: %w", err)
	}
	t := collectionTable{name: s.found}
	s.tables[collection] = t
	return t, true, nil
}

// TableNameForCollection is the sidecar table name of a collection that no
// other table took first (part of the storage contract read by external
// consumers); collection_registry records the table of every collection,
// suffixed ones included (see EnsureCollection). The name goes in as it is;
// only the SQL text that names the table quotes it (QuoteIdent).
func TableNameForCollection(collection string) string {
	return "collection_" + collection
}

// QuoteIdent quotes an SQLite identifier, doubling its double quotes, so any
// name, odd characters and keywords included, can name a table or an index.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func QuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
