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
)

// storeTx is a transaction of a Store, the indexapp.StoreTx port.
//
// Invariants: tables holds, for every collection this transaction found in
// the registry or registered itself, its table and the row statements the
// transaction made on it. The registry cannot change under it: the
// transaction holds the write lock, only EnsureCollection adds rows, and
// Reset, which removes them, needs the Store's connection, which the
// transaction holds. A rollback discards the map with the transaction, and
// a prepared upsert ends with it: Commit and Rollback forget it.
// Concurrency: one goroutine at a time (tables is a plain map); the index
// sync drives a transaction from its loop.
type storeTx struct {
	tx     *sql.Tx
	tables map[string]collectionTable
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
// about 20 allocations as text formatted for it, 17 as text formatted
// once, 21 for the call that prepares, then 12 prepared: preparing at the
// fifth call keeps a transaction at or below the allocations of the text
// alone whatever its number of rows, and a sync of one document, the
// steady state, runs the text as before. Why only the upsert: running a
// prepared query costs database/sql more allocations than its text (it
// tracks each Rows of a statement), so GetDoc runs its text.
const prepareUpsertAt = 5

// collectionTable is the table of a collection as one transaction uses it:
// its name, the text of its row statements on it, each formatted at its
// first use, and the upsert's calls, counted until it is prepared.
type collectionTable struct {
	name      string
	upsertSQL string    // upsertDocSQL on the table, "" until the first UpsertDoc
	getSQL    string    // getDocSQL on the table, "" until the first GetDoc
	upserts   int       // UpsertDoc calls on the table, counted up to prepareUpsertAt
	upsert    *sql.Stmt // upsertSQL, prepared at call prepareUpsertAt
}

// EnsureCollection returns the table of collection, creating the table and
// registering it on first use.
//
// Guarantees: a registered collection keeps the table the registry names, so
// existing sidecars keep their names. A new one gets collection_<name>
// (TableNameForCollection) unless that name is taken (freeTableName), and
// then that name with a short hash suffix; either way the table has the
// eight document columns and belongs to this collection alone.
// Errors: table's and freeTableName's; "create collection table: " and
// "register collection: " with the cause.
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
// Errors: "check table name <name>: " and the cause.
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
// Errors: table's; "read doc: " and the cause, which includes a row whose
// schema_version is NULL (this store never writes one; another tool may):
// it cannot be scanned into a string.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload; the first read of the table in the
// transaction formats the statement, in O(n) for its length n.
func (s *storeTx) GetDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	t, found, err := s.table(ctx, collection)
	if err != nil || !found {
		return indexapp.DocRecord{}, false, err
	}
	if t.getSQL == "" {
		t.getSQL = fmt.Sprintf(getDocSQL, QuoteIdent(t.name))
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
// Errors: "collection not initialized: <collection>" when EnsureCollection
// did not register it; table's; "upsert doc: " and the cause.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload; each index of the table adds a
// json_extract of the payload and an O(log r) update, and the calls that
// format or prepare the statement add O(n) for its length n.
func (s *storeTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	t, found, err := s.table(ctx, collection)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collection not initialized: %s", collection)
	}
	if t.upsert == nil {
		if t.upsertSQL == "" {
			t.upsertSQL = fmt.Sprintf(upsertDocSQL, QuoteIdent(t.name))
		}
		if t.upserts++; t.upserts == prepareUpsertAt {
			if t.upsert, err = s.tx.PrepareContext(ctx, t.upsertSQL); err != nil {
				return fmt.Errorf("upsert doc: %w", err)
			}
		}
		s.tables[collection] = t
	}
	deleted := 0
	if record.Deleted {
		deleted = 1
	}
	if t.upsert != nil {
		_, err = t.upsert.ExecContext(ctx, record.DocID, record.Payload, record.TxHash, record.TxID, record.Op, record.SchemaVersion, record.UpdatedAt, deleted)
	} else {
		_, err = s.tx.ExecContext(ctx, t.upsertSQL, record.DocID, record.Payload, record.TxHash, record.TxID, record.Op, record.SchemaVersion, record.UpdatedAt, deleted)
	}
	if err != nil {
		return fmt.Errorf("upsert doc: %w", err)
	}
	return nil
}

// SetState records state as the last indexed commit and state tree, writing
// both columns at once; it puts back the state row if someone removed it.
// Other connections see it when the transaction commits.
//
// Errors: "update index state: " and the cause.
//
// Time: O(1) | Space: O(1).
func (s *storeTx) SetState(ctx context.Context, state indexapp.State) error {
	if _, err := s.tx.ExecContext(ctx, `
		INSERT INTO ledger_index_state (id, last_commit, last_state_tree) VALUES (1, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_commit = excluded.last_commit,
			last_state_tree = excluded.last_state_tree
	`, state.LastCommit, state.LastStateTree); err != nil {
		return fmt.Errorf("update index state: %w", err)
	}
	return nil
}

// Commit makes the transaction's writes visible to every connection and
// releases the write lock and the Store's connection.
//
// Guarantees: the prepared upserts are forgotten; database/sql closes them
// with the transaction, so a later call runs the text and fails with
// sql.ErrTxDone instead of "sql: statement is closed".
// Errors: the driver's, unwrapped: sql.ErrTxDone once the transaction ended,
// or a failed commit, after which nothing was written; the index sync wraps
// it.
//
// Time: O(w + c) | Space: O(1), where w is the number of pages the
// transaction changed, which the commit writes to the write-ahead log, with
// an fsync in the default, durable mode, and c the number of collections the
// transaction used.
func (s *storeTx) Commit() error {
	err := s.tx.Commit()
	s.forgetStatements()
	return err
}

// Rollback discards the transaction's writes, its new collections included,
// and releases the write lock and the Store's connection.
//
// Guarantees: the prepared upserts are forgotten, as by Commit.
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
// Errors: "lookup collection: " and the cause (sql.ErrTxDone once the
// transaction ended). An unregistered collection is not an error.
//
// Time: O(n) | Space: O(1), where n is the length of the collection name;
// a miss adds one registry query.
func (s *storeTx) table(ctx context.Context, collection string) (collectionTable, bool, error) {
	if t, ok := s.tables[collection]; ok {
		return t, true, nil
	}
	var name string
	err := s.tx.QueryRowContext(ctx, `
		SELECT table_name FROM collection_registry WHERE collection = ?
	`, collection).Scan(&name)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return collectionTable{}, false, nil
	case err != nil:
		return collectionTable{}, false, fmt.Errorf("lookup collection: %w", err)
	}
	t := collectionTable{name: name}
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
