package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// SchemaVersion is the sidecar layout written by this binary and recorded in
// ledger_index_meta. Version 1 is the implicit layout of older releases (no
// meta table). Version 2 adds ledger_index_meta and ledger_index_violations
// and materializes unique index specs as plain indexes. The tables and
// columns read by external tools (ledger_index_state, collection_registry and
// the collection tables) are unchanged.
const SchemaVersion = 2

// schemaVersionKey is the ledger_index_meta key whose value is the
// SchemaVersion that wrote the sidecar, in decimal.
const schemaVersionKey = "schema_version"

// ErrSchemaTooNew is returned when the sidecar was written by a newer
// ledgerdb whose layout this binary does not know.
var ErrSchemaTooNew = errors.New("index database was created by a newer ledgerdb")

// The CREATE statements of the sidecar. SQLite stores each one verbatim in
// sqlite_master (without IF NOT EXISTS), so their text, line breaks and
// indentation included, is part of every sidecar file: they keep, byte for
// byte, the indentation of the sidecars already written, and
// TestCharFreshSidecarSchema compares what SQLite stored with a golden text.
const (
	// stateTableDDL holds the one row, id 1, of the last indexed commit and
	// state tree.
	stateTableDDL = `
		CREATE TABLE IF NOT EXISTS ledger_index_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			last_commit TEXT NOT NULL DEFAULT '',
			last_state_tree TEXT NOT NULL DEFAULT ''
		)
	`
	// registryDDL maps each collection to its table.
	registryDDL = `
		CREATE TABLE IF NOT EXISTS collection_registry (
			collection TEXT PRIMARY KEY,
			table_name TEXT NOT NULL UNIQUE
		)
	`
	// metaTableDDL holds key and value pairs, schemaVersionKey among them.
	metaTableDDL = `
		CREATE TABLE IF NOT EXISTS ledger_index_meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		) WITHOUT ROWID
	`
	// violationsTableDDL holds one row per duplicate key of a unique index
	// spec: key_json is the JSON array of the key components, doc_ids_json
	// the sorted JSON array of the colliding (non-deleted) documents,
	// detected_at the Unix time in nanoseconds when the key was first seen
	// colliding.
	violationsTableDDL = `
		CREATE TABLE IF NOT EXISTS ledger_index_violations (
			collection TEXT NOT NULL,
			index_name TEXT NOT NULL,
			key_json TEXT NOT NULL,
			doc_ids_json TEXT NOT NULL,
			detected_at INTEGER NOT NULL,
			PRIMARY KEY (collection, index_name, key_json)
		) WITHOUT ROWID
	`
	// collectionTableDDL is the table of one collection, formatted with
	// its quoted name: one row per document, whose eight columns readers
	// depend on.
	collectionTableDDL = `
		CREATE TABLE IF NOT EXISTS %s (
			doc_id TEXT PRIMARY KEY,
			payload BLOB,
			tx_hash TEXT NOT NULL,
			tx_id TEXT NOT NULL,
			op TEXT NOT NULL,
			schema_version TEXT,
			updated_at INTEGER NOT NULL,
			deleted INTEGER NOT NULL CHECK (deleted IN (0, 1))
		)
	`
)

// queryer is what the schema checks need of a database: *sql.DB, outside a
// transaction, and *sql.Tx, inside the migration's.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// schemaCurrent reports whether the sidecar is at SchemaVersion and has no
// legacy UNIQUE index, reading only, so that opening an up-to-date sidecar
// never takes the write lock.
//
// Errors: readSchemaVersion's; newerSchemaError for a newer version;
// legacyUniqueIndexes'.
// Why it looks for legacy indexes at the current version: an older binary
// sharing the sidecar may have created UNIQUE indexes again since the last
// migration.
//
// Time: O(c + i) | Space: O(u), where c is the number of collections, i the
// number of indexes of their tables and u the number of legacy indexes (see
// legacyUniqueIndexes).
func (s *Store) schemaCurrent(ctx context.Context) (bool, error) {
	version, found, err := readSchemaVersion(ctx, s.db)
	if err != nil {
		return false, err
	}
	if !found || version < SchemaVersion {
		return false, nil
	}
	if version > SchemaVersion {
		return false, newerSchemaError(version)
	}
	legacy, err := legacyUniqueIndexes(ctx, s.db)
	if err != nil {
		return false, err
	}
	return len(legacy) == 0, nil
}

// migrateSchema brings the sidecar to SchemaVersion in one transaction: it
// runs the steps of its table in order, which create what is missing (the
// state table and its last_state_tree column, the registry, the meta and
// violations tables, the state row), recreate legacy UNIQUE indexes as
// plain ones and record the version. Every step is idempotent, so a sidecar
// at any earlier version, or none, ends in the same layout.
//
// Requires: no transaction of the Store is open (the migration needs the
// connection).
// Errors: newerSchemaError when another process recorded a newer version
// first (the version is read again under the write lock); readSchemaVersion's.
// Other errors name the failed step and wrap the cause.
// Why the order is fixed: SQLite lists the tables in sqlite_master in the
// order they were created, which is part of the file (see the package
// comment).
//
// Time: O(c + i + u·r log r) | Space: O(u), where c is the number of
// collections, i the number of indexes of their tables, u the number of
// legacy indexes and r the rows of the largest table (see
// relaxLegacyUniqueIndexes).
func (s *Store) migrateSchema(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin index schema migration: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// Re-read under the write lock: another process may have migrated first.
	version, found, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return err
	}
	if found && version > SchemaVersion {
		return newerSchemaError(version)
	}

	// A step runs fn, whose errors name themselves, or else stmt with args,
	// whose error what names.
	for _, step := range [...]struct {
		what string
		stmt string
		args []any
		fn   func(context.Context, *sql.Tx) error
	}{
		{what: "create state table", stmt: stateTableDDL},
		{fn: ensureStateColumns},
		{what: "create collection registry", stmt: registryDDL},
		{what: "create meta table", stmt: metaTableDDL},
		{what: "create violations table", stmt: violationsTableDDL},
		{what: "seed state table", stmt: "INSERT OR IGNORE INTO ledger_index_state (id, last_commit, last_state_tree) VALUES (1, '', '')"},
		{fn: relaxLegacyUniqueIndexes},
		{what: "record index schema version", stmt: "INSERT INTO ledger_index_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
			args: []any{schemaVersionKey, strconv.Itoa(SchemaVersion)}},
	} {
		if step.fn != nil {
			err = step.fn(ctx, tx)
		} else if _, err = tx.ExecContext(ctx, step.stmt, step.args...); err != nil {
			err = fmt.Errorf("%s: %w", step.what, err)
		}
		if err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit index schema migration: %w", err)
	}
	return nil
}

// newerSchemaError is the error for a sidecar at version, newer than
// SchemaVersion: ErrSchemaTooNew, wrapped with a text that tells the user
// what to do.
func newerSchemaError(version int) error {
	return fmt.Errorf("%w: schema version %d, this binary supports %d; upgrade ledgerdb or delete the index file to rebuild it", ErrSchemaTooNew, version, SchemaVersion)
}

// readSchemaVersion returns the version the sidecar records, and found=false
// when it records none (no meta table, or no marker row): a sidecar of a
// release before version 2, or a new file.
//
// Errors: one that wraps nothing for a marker that is not an integer (spaces
// around it are allowed). Other errors name the failed step and wrap the
// cause; its first query is where a file that is not a database, or whose
// directory is missing, fails to open.
//
// Time: O(c + i) | Space: O(1), where c is the number of collections and i
// the number of their indexes: the first of its two queries scans
// sqlite_master, which holds a row for each.
func readSchemaVersion(ctx context.Context, q queryer) (int, bool, error) {
	var tables int
	if err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'ledger_index_meta'").Scan(&tables); err != nil {
		return 0, false, fmt.Errorf("open sqlite index: %w", err)
	}
	if tables == 0 {
		return 0, false, nil
	}
	var value string
	err := q.QueryRowContext(ctx, "SELECT value FROM ledger_index_meta WHERE key = ?", schemaVersionKey).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read index schema version: %w", err)
	}
	version, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0, false, fmt.Errorf("invalid index schema version %q", value)
	}
	return version, true, nil
}

// ensureStateColumns adds the last_state_tree column to a state table
// created before state mode existed, with an empty default, so the rows of
// older releases read as having no state tree.
//
// Errors: each names the failed step and wraps the cause.
//
// Time: O(1) | Space: O(1): the table has two or three columns.
func ensureStateColumns(ctx context.Context, tx *sql.Tx) error {
	var found bool
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) > 0 FROM pragma_table_info('ledger_index_state') WHERE name = 'last_state_tree'").Scan(&found); err != nil {
		return fmt.Errorf("read state table info: %w", err)
	}
	if found {
		return nil
	}
	if _, err := tx.ExecContext(ctx, "ALTER TABLE ledger_index_state ADD COLUMN last_state_tree TEXT NOT NULL DEFAULT ''"); err != nil {
		return fmt.Errorf("add state tree column: %w", err)
	}
	return nil
}

// legacyIndex is a UNIQUE index of an older release: its name and the
// statement SQLite stored for it.
type legacyIndex struct {
	name string
	sql  string
}

// legacyUniqueIndexes lists the UNIQUE indexes that older releases created
// for unique index specs (named idx_<table>_<spec>). Indexes created by users
// and the automatic primary key indexes are left alone.
//
// Errors: each names the failed step of the listing and wraps the cause.
//
// Time: O(c + i) | Space: O(u), where c is the number of collections, i the
// number of indexes of their tables and u the number of legacy indexes.
func legacyUniqueIndexes(ctx context.Context, q queryer) ([]legacyIndex, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT r.table_name, il.name, COALESCE(m.sql, '')
		FROM collection_registry AS r
		JOIN pragma_index_list(r.table_name) AS il
		JOIN sqlite_master AS m ON m.type = 'index' AND m.name = il.name
		WHERE il."unique" = 1 AND il.origin = 'c'
	`)
	if err != nil {
		return nil, fmt.Errorf("list unique indexes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var indexes []legacyIndex
	for rows.Next() {
		var table, name, stmt string
		if err := rows.Scan(&table, &name, &stmt); err != nil {
			return nil, fmt.Errorf("scan unique index: %w", err)
		}
		if strings.HasPrefix(name, indexNameForCollection(table, "")) {
			indexes = append(indexes, legacyIndex{name: name, sql: stmt})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate unique indexes: %w", err)
	}
	return indexes, nil
}

// createUniqueIndexPrefix matches the start of a stored CREATE UNIQUE INDEX
// statement, in any case and spacing, up to the index name.
const createUniqueIndexPrefix = `(?i)^\s*CREATE\s+UNIQUE\s+INDEX\s+`

// relaxLegacyUniqueIndexes recreates legacy UNIQUE indexes as plain indexes.
// A UNIQUE index made SQLite reject a duplicate key, which failed every sync
// until the conflicting documents were fixed in the ledger; duplicates are
// recorded in ledger_index_violations instead. The old index guaranteed
// there were no duplicates, so no violation exists at migration time.
//
// Requires: tx holds the write lock (the migration's transaction).
// Guarantees: a recreated index keeps the stored statement but for the
// UNIQUE keyword. A statement the prefix does not match leaves its index
// dropped; the next sync that reads the collection's specs recreates it.
// Errors: legacyUniqueIndexes'. Other errors name the failed step and the
// index, and wrap the cause.
// Why the expression is compiled here and not when the process starts: only
// the migration of a sidecar an older release wrote ever meets such an
// index, and every other process, of any command, would pay for it.
//
// Time: O(c + i + u·r log r) | Space: O(u), where c is the number of
// collections, i the number of indexes of their tables, u the number of
// legacy indexes and r the rows of the largest table, which a rebuild sorts.
func relaxLegacyUniqueIndexes(ctx context.Context, tx *sql.Tx) error {
	indexes, err := legacyUniqueIndexes(ctx, tx)
	if err != nil {
		return err
	}
	if len(indexes) == 0 {
		return nil
	}
	prefix := regexp.MustCompile(createUniqueIndexPrefix)
	for _, index := range indexes {
		if _, err := tx.ExecContext(ctx, "DROP INDEX "+QuoteIdent(index.name)); err != nil {
			return fmt.Errorf("drop unique index %s: %w", index.name, err)
		}
		loc := prefix.FindStringIndex(index.sql)
		if loc == nil {
			continue
		}
		if _, err := tx.ExecContext(ctx, "CREATE INDEX "+index.sql[loc[1]:]); err != nil {
			return fmt.Errorf("recreate index %s: %w", index.name, err)
		}
	}
	return nil
}
