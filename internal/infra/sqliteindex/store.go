package sqliteindex

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	_ "modernc.org/sqlite"
)

// SchemaVersion is the sidecar layout written by this binary and recorded in
// ledger_index_meta. Version 1 is the implicit layout of older releases (no
// meta table). Version 2 adds ledger_index_meta and ledger_index_violations
// and materializes unique index specs as plain indexes. The tables and
// columns read by external tools (ledger_index_state, collection_registry and
// the collection_<name> tables) are unchanged.
const SchemaVersion = 2

// schemaVersionKey is the ledger_index_meta key whose value is the
// SchemaVersion that wrote the sidecar, in decimal.
const schemaVersionKey = "schema_version"

// busyTimeoutMillis makes a connection wait for a concurrent writer (another
// sync, a checkpoint) instead of failing at once with SQLITE_BUSY.
const busyTimeoutMillis = 5000

// walSizeLimit truncates the WAL after checkpoints so one large batch does not
// leave a large -wal file behind.
const walSizeLimit = 64 << 20

// ErrSchemaTooNew is returned when the sidecar was written by a newer
// ledgerdb whose layout this binary does not know.
var ErrSchemaTooNew = errors.New("index database was created by a newer ledgerdb")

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

// OpenOptions are the connection settings a caller may choose.
type OpenOptions struct {
	// Fast trades durability of the last transactions on power loss for
	// speed (synchronous=NORMAL, larger cache). The default is
	// synchronous=FULL. Both modes use WAL, so the database never corrupts.
	Fast bool
}

// Open opens the sidecar at path with the default, durable settings; see
// OpenWithOptions.
func Open(path string) (*Store, error) {
	return OpenWithOptions(path, OpenOptions{})
}

// OpenWithOptions opens the sidecar at path, creating it and its directories
// when they are missing, and brings its schema to SchemaVersion. path is a
// file path, a "file:" URI (passed on as it is: its directory must exist) or
// ":memory:".
//
// Guarantees: an up-to-date sidecar opens with reads only, so it opens while
// another process writes to it; any other sidecar is created or migrated in
// one transaction. A refused path creates nothing.
// Errors: "sqlite path required" for an empty path; dataSourceName's for a
// path with '?'; "create sqlite dir: ", "open sqlite: " and the cause;
// ErrSchemaTooNew, wrapped, for a sidecar of a newer release; "invalid index
// schema version" for a marker that is not a number; "open sqlite index: "
// and the cause when the file cannot be read; the migration's errors.
// Why no context: the CLI and the SDK call this signature, which is frozen;
// SQLite's busy timeout bounds what the schema check waits for.
//
// Time: O(c + i) | Space: O(u), as schemaCurrent, for an up-to-date sidecar;
// a migration adds migrateSchema's cost.
func OpenWithOptions(path string, opts OpenOptions) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("sqlite path required")
	}
	dsn, err := dataSourceName(path, opts)
	if err != nil {
		return nil, err
	}
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		if dir := filepath.Dir(path); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create sqlite dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	store := &Store{db: db}
	ctx := context.Background()
	current, err := store.schemaCurrent(ctx)
	if err == nil && !current {
		err = store.migrateSchema(ctx)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// dataSourceName applies the connection settings through modernc's _pragma
// parameters, which run on every new connection: PRAGMAs executed once after
// sql.Open would be lost if database/sql ever replaced the pooled connection.
//
//   - WAL lets readers (desktop consumers, sqlite3, SDK queries) read while a sync
//     writes, and lets the sync commit while readers hold a snapshot.
//   - busy_timeout makes writers queue behind each other instead of failing.
//   - _txlock=immediate takes the write lock at BEGIN, where busy_timeout
//     applies. A deferred transaction that reads and then writes fails at
//     once with SQLITE_BUSY in WAL mode when another writer committed in
//     between; busy_timeout cannot help there.
//
// A "file:" URI keeps its own parameters, and the settings follow them.
// Errors: "sqlite path must not contain '?': <path>" for a plain path with a
// '?', which the driver would cut there, silently opening another file.
//
// Time: O(n) | Space: O(n), where n is the length of path.
func dataSourceName(path string, opts OpenOptions) (string, error) {
	isURI := strings.HasPrefix(path, "file:")
	if !isURI && strings.Contains(path, "?") {
		// modernc splits the DSN at the first '?', which would silently open
		// a different file.
		return "", fmt.Errorf("sqlite path must not contain '?': %s", path)
	}
	pragmas := []string{
		fmt.Sprintf("busy_timeout(%d)", busyTimeoutMillis),
		"journal_mode(WAL)",
		fmt.Sprintf("journal_size_limit(%d)", walSizeLimit),
		"foreign_keys(1)",
	}
	if opts.Fast {
		pragmas = append(pragmas, "synchronous(NORMAL)", "temp_store(MEMORY)", "cache_size(-20000)")
	} else {
		pragmas = append(pragmas, "synchronous(FULL)")
	}
	params := url.Values{}
	for _, pragma := range pragmas {
		params.Add("_pragma", pragma)
	}
	params.Set("_txlock", "immediate")
	separator := "?"
	if isURI && strings.Contains(path, "?") {
		separator = "&"
	}
	return path + separator + params.Encode(), nil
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
	return &storeTx{tx: tx, tableCache: make(map[string]string)}, nil
}

// UniqueViolationCount returns how many duplicate keys are recorded for
// unique index specs.
//
// Errors: "count unique violations: " and the cause.
// Concurrency: waits for an open transaction of the Store.
//
// Time: O(v) | Space: O(1), where v is the number of recorded violations.
func (s *Store) UniqueViolationCount(ctx context.Context) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ledger_index_violations").Scan(&count); err != nil {
		return 0, fmt.Errorf("count unique violations: %w", err)
	}
	return count, nil
}

// Reset empties the sidecar for a rebuild from the first commit: it drops
// every collection table (and with it its indexes), empties the registry and
// the violations and clears the state, all in one transaction. The version
// marker stays, so sqlite_master is again that of a new sidecar.
//
// Guarantees: a reset that fails changes nothing; a cancelled context does
// nothing at all.
// Errors: the context's error, bare; "begin reset transaction: ", "list
// collections: ", "drop table <table>: ", "clear collection registry: ",
// "clear unique violations: ", "reset index state: ", "commit reset: " and
// the cause.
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

// queryer is what the schema checks need of a database: *sql.DB, outside a
// transaction, and *sql.Tx, inside the migration's.
type queryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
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
// Time: O(c + i) | Space: O(u), as legacyUniqueIndexes.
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

// migrateSchema brings the sidecar to SchemaVersion in one transaction:
// it creates what is missing (the state table and its last_state_tree
// column, the registry, the meta and violations tables, the state row),
// recreates legacy UNIQUE indexes as plain ones, and records the version.
// Every step is idempotent, so a sidecar at any earlier version, or none,
// ends in the same layout.
//
// Errors: "begin index schema migration: " and the cause; readSchemaVersion's,
// read again under the write lock, and newerSchemaError when another process
// recorded a newer version first; "create state table: ", "create collection
// registry: ", "create meta table: ", "create violations table: ", "seed
// state table: ", "record index schema version: ", "commit index schema
// migration: " and the cause; ensureStateColumns' and
// relaxLegacyUniqueIndexes' errors.
// Requires: no transaction of the Store is open (the migration needs the
// connection).
// Why the statements stay as they are: SQLite stores each CREATE statement
// verbatim, so their text, indentation included, is part of every sidecar
// file (see the package comment); so is the order in which they run.
//
// Time: O(c + i + u·r log r) | Space: O(u), as relaxLegacyUniqueIndexes.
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

	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS ledger_index_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			last_commit TEXT NOT NULL DEFAULT '',
			last_state_tree TEXT NOT NULL DEFAULT ''
		)
	`); err != nil {
		return fmt.Errorf("create state table: %w", err)
	}
	if err := ensureStateColumns(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS collection_registry (
			collection TEXT PRIMARY KEY,
			table_name TEXT NOT NULL UNIQUE
		)
	`); err != nil {
		return fmt.Errorf("create collection registry: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS ledger_index_meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		) WITHOUT ROWID
	`); err != nil {
		return fmt.Errorf("create meta table: %w", err)
	}
	// One row per duplicate key of a unique index spec: key_json is the JSON
	// array of the key components, doc_ids_json the sorted JSON array of the
	// colliding (non-deleted) documents, detected_at the Unix time in
	// nanoseconds when the key was first seen colliding.
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS ledger_index_violations (
			collection TEXT NOT NULL,
			index_name TEXT NOT NULL,
			key_json TEXT NOT NULL,
			doc_ids_json TEXT NOT NULL,
			detected_at INTEGER NOT NULL,
			PRIMARY KEY (collection, index_name, key_json)
		) WITHOUT ROWID
	`); err != nil {
		return fmt.Errorf("create violations table: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO ledger_index_state (id, last_commit, last_state_tree) VALUES (1, '', '')
	`); err != nil {
		return fmt.Errorf("seed state table: %w", err)
	}
	if err := relaxLegacyUniqueIndexes(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO ledger_index_meta (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, schemaVersionKey, strconv.Itoa(SchemaVersion)); err != nil {
		return fmt.Errorf("record index schema version: %w", err)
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
// Errors: "open sqlite index: " and the cause when sqlite_master cannot be
// read (the file is not a database, or its directory is missing); "read
// index schema version: " and the cause; "invalid index schema version "
// and the quoted value for a marker that is not an integer (spaces around
// it are allowed).
//
// Time: O(1) | Space: O(1): two queries.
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
// Errors: "read state table info: ", "scan state table info: ", "iterate
// state table info: ", "close state table info: ", "add state tree column:
// " and the cause.
//
// Time: O(1) | Space: O(1): the table has two or three columns.
func ensureStateColumns(ctx context.Context, q queryer) error {
	rows, err := q.QueryContext(ctx, "PRAGMA table_info(ledger_index_state)")
	if err != nil {
		return fmt.Errorf("read state table info: %w", err)
	}
	defer func() { _ = rows.Close() }()

	hasStateTree := false
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return fmt.Errorf("scan state table info: %w", err)
		}
		if name == "last_state_tree" {
			hasStateTree = true
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate state table info: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close state table info: %w", err)
	}
	if hasStateTree {
		return nil
	}
	if _, err := q.ExecContext(ctx, "ALTER TABLE ledger_index_state ADD COLUMN last_state_tree TEXT NOT NULL DEFAULT ''"); err != nil {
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
// Errors: "list unique indexes: ", "scan unique index: ", "iterate unique
// indexes: " and the cause.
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
// statement, in any case and spacing, up to the index name. A compiled
// regexp is safe for concurrent use and never changes.
var createUniqueIndexPrefix = regexp.MustCompile(`(?i)^\s*CREATE\s+UNIQUE\s+INDEX\s+`)

// relaxLegacyUniqueIndexes recreates legacy UNIQUE indexes as plain indexes.
// A UNIQUE index made SQLite reject a duplicate key, which failed every sync
// until the conflicting documents were fixed in the ledger; duplicates are
// now recorded in ledger_index_violations instead. The old index guaranteed
// there were no duplicates, so no violation exists at migration time.
//
// Guarantees: a recreated index keeps the stored statement but for the
// UNIQUE keyword. A statement the prefix does not match leaves its index
// dropped; the next sync that reads the collection's specs recreates it.
// Errors: legacyUniqueIndexes'; "drop unique index <name>: ", "recreate
// index <name>: " and the cause.
// Requires: tx holds the write lock (the migration's transaction).
//
// Time: O(c + i + u·r log r) | Space: O(u), where c is the number of
// collections, i the number of indexes of their tables, u the number of
// legacy indexes and r the rows of the largest table, which a rebuild sorts.
func relaxLegacyUniqueIndexes(ctx context.Context, tx *sql.Tx) error {
	indexes, err := legacyUniqueIndexes(ctx, tx)
	if err != nil {
		return err
	}
	for _, index := range indexes {
		if _, err := tx.ExecContext(ctx, "DROP INDEX "+QuoteIdent(index.name)); err != nil {
			return fmt.Errorf("drop unique index %s: %w", index.name, err)
		}
		loc := createUniqueIndexPrefix.FindStringIndex(index.sql)
		if loc == nil {
			continue
		}
		if _, err := tx.ExecContext(ctx, "CREATE INDEX "+index.sql[loc[1]:]); err != nil {
			return fmt.Errorf("recreate index %s: %w", index.name, err)
		}
	}
	return nil
}

// storeTx is a transaction of a Store, the indexapp.StoreTx port.
//
// Invariants: tableCache maps a collection to its table for every collection
// this transaction found in the registry or registered itself. The registry
// cannot change under it: the transaction holds the write lock, only
// EnsureCollection adds rows, and Reset, which removes them, needs the
// Store's connection, which the transaction holds. A rollback discards the
// cache with the transaction.
// Concurrency: one goroutine at a time (tableCache is a plain map); the
// index sync drives a transaction from its loop.
type storeTx struct {
	tx         *sql.Tx
	tableCache map[string]string
}

// EnsureIndexes materializes specs as plain indexes, unique specs included:
// uniqueness is reported through RefreshUniqueViolations so a duplicate
// never blocks the sync. An index whose stored statement differs from the
// spec's is rebuilt; one that matches is left alone.
//
// Errors: "collection not initialized: <collection>" when EnsureCollection
// did not register it; table's errors; buildIndexStatement's for a spec
// without name or fields; "create index <spec>: " and the cause. No spec is
// no work, and no error.
//
// Time: O(s·r log r) | Space: O(s), where s is the number of specs and r the
// rows of the table, which building an index sorts; s queries when every
// index is up to date.
func (s *storeTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	if len(specs) == 0 {
		return nil
	}
	table, found, err := s.table(ctx, collection)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collection not initialized: %s", collection)
	}
	for _, spec := range specs {
		stmt, err := buildIndexStatement(table, spec)
		if err != nil {
			return err
		}
		if err := s.ensureIndex(ctx, indexNameForCollection(table, spec.Name), stmt); err != nil {
			return fmt.Errorf("create index %s: %w", spec.Name, err)
		}
	}
	return nil
}

// ensureIndex creates the index, or rebuilds it when its definition changed
// (fields edited in indexes.json, or a legacy UNIQUE index). SQLite stores
// the CREATE statement verbatim, so comparing it with the statement this
// binary would run detects changes without rebuilding on every sync.
//
// Errors: the driver's, unwrapped; EnsureIndexes names the index.
//
// Time: O(1) when unchanged; O(r log r) to build, where r is the number of
// rows of the table | Space: O(1).
func (s *storeTx) ensureIndex(ctx context.Context, name, stmt string) error {
	var existing string
	err := s.tx.QueryRowContext(ctx, "SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'index' AND name = ?", name).Scan(&existing)
	switch {
	case err == nil && existing == stmt:
		return nil
	case err == nil:
		if _, err := s.tx.ExecContext(ctx, "DROP INDEX "+QuoteIdent(name)); err != nil {
			return err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	_, err = s.tx.ExecContext(ctx, stmt)
	return err
}

// buildIndexStatement returns the CREATE INDEX statement of spec on
// tableName: a plain index named idx_<table>_<spec> over the json_extract
// expression of every field. SQLite stores this text in sqlite_master, so it
// is part of the sidecar's format, and ensureIndex compares it to tell a
// changed spec.
//
// Errors: "index name is required" for a blank name; indexExpressions'.
//
// Time: O(n) | Space: O(n), where n is the length of the statement.
func buildIndexStatement(tableName string, spec domain.IndexSpec) (string, error) {
	if strings.TrimSpace(spec.Name) == "" {
		return "", fmt.Errorf("index name is required")
	}
	exprs, err := indexExpressions("", spec)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("CREATE INDEX %s ON %s (%s)",
		QuoteIdent(indexNameForCollection(tableName, spec.Name)),
		QuoteIdent(tableName),
		strings.Join(exprs, ", "),
	), nil
}

// indexExpressions returns the json_extract expression of every field, over
// the payload column of alias (none for the bare column). The duplicate
// detection queries use the same text as the index so SQLite answers them
// from the index instead of parsing every payload. A field is a JSON path
// below the document's root, so a dot reaches into a nested object.
//
// Errors: "index <spec> has no fields"; "index <spec> has empty field" for a
// blank field.
//
// Time: O(n) | Space: O(n), where n is the total length of the fields.
func indexExpressions(alias string, spec domain.IndexSpec) ([]string, error) {
	if len(spec.Fields) == 0 {
		return nil, fmt.Errorf("index %s has no fields", spec.Name)
	}
	column := "payload"
	if alias != "" {
		column = alias + ".payload"
	}
	exprs := make([]string, 0, len(spec.Fields))
	for _, field := range spec.Fields {
		if strings.TrimSpace(field) == "" {
			return nil, fmt.Errorf("index %s has empty field", spec.Name)
		}
		exprs = append(exprs, fmt.Sprintf("json_extract(%s, %s)", column, quoteLiteral("$."+field)))
	}
	return exprs, nil
}

// indexNameForCollection is the sidecar index name of a spec of the
// collection whose table is tableName (part of the storage contract read by
// external consumers); with an empty spec name, the prefix shared by every
// spec's index of the table.
func indexNameForCollection(tableName, indexName string) string {
	return "idx_" + tableName + "_" + indexName
}

// quoteLiteral quotes value as an SQL string literal.
//
// Time: O(n) | Space: O(n), where n is the length of value.
func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// RefreshUniqueViolations recomputes the duplicate keys of the given unique
// specs and records them in ledger_index_violations, keeping detected_at for
// keys that still collide and deleting the resolved ones. Keys follow SQL
// UNIQUE semantics: deleted rows and keys with a NULL (missing) component
// never collide.
//
// A full scope first drops the violations of index names no longer among
// specs, then re-scans every key; an incremental one re-evaluates the keys of
// scope.DocIDs and the keys already recorded (see duplicateKeysQuery), and
// with no document it does nothing. An unregistered collection has no keys
// to refresh.
// Errors: pruneViolations'; table's; "detect duplicates for index <spec>: "
// and the cause, indexExpressions' errors among them; replaceViolations'.
// Why detected_at is read here: one refresh stamps every key it finds with
// one time, and keys that keep colliding keep the time they were first seen.
//
// Time: O(s·(k + v)·log r) | Space: O(s·v), where s is the number of specs,
// k the keys examined (every row for a full scope, the documents of the
// scope otherwise), v the violations found and r the rows of the table.
func (s *storeTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope indexapp.ViolationScope) error {
	if scope.Full {
		if err := s.pruneViolations(ctx, collection, specs); err != nil {
			return err
		}
	} else if len(scope.DocIDs) == 0 {
		return nil
	}
	if len(specs) == 0 {
		return nil
	}
	table, ok, err := s.table(ctx, collection)
	if err != nil || !ok {
		return err
	}
	detectedAt := time.Now().UnixNano()
	for _, spec := range specs {
		found, err := s.duplicateKeys(ctx, collection, table, spec, scope)
		if err != nil {
			return fmt.Errorf("detect duplicates for index %s: %w", spec.Name, err)
		}
		if err := s.replaceViolations(ctx, collection, spec.Name, found, detectedAt); err != nil {
			return err
		}
	}
	return nil
}

// pruneViolations drops the violations of index names that are no longer
// unique specs of the collection.
//
// Errors: "prune unique violations: " and the cause.
//
// Time: O(v + s) | Space: O(s), where v is the number of violations of the
// collection and s the number of specs.
func (s *storeTx) pruneViolations(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Name)
	}
	encoded, err := json.Marshal(names)
	if err != nil {
		return err
	}
	if _, err := s.tx.ExecContext(ctx, `
		DELETE FROM ledger_index_violations
		WHERE collection = ? AND index_name NOT IN (SELECT value FROM json_each(?))
	`, collection, string(encoded)); err != nil {
		return fmt.Errorf("prune unique violations: %w", err)
	}
	return nil
}

// violation is one duplicate key as ledger_index_violations stores it: the
// JSON array of the key's components and the sorted JSON array of the
// colliding documents.
type violation struct {
	keyJSON    string
	docIDsJSON string
}

// duplicateKeys runs the duplicate detection of spec (duplicateKeysQuery)
// and returns the keys that collide.
//
// Errors: duplicateKeysQuery's and the driver's, unwrapped;
// RefreshUniqueViolations names the spec.
//
// Time: O((k + v)·log r) | Space: O(v), where k is the number of keys
// examined, v the violations found and r the rows of the table.
func (s *storeTx) duplicateKeys(ctx context.Context, collection, tableName string, spec domain.IndexSpec, scope indexapp.ViolationScope) ([]violation, error) {
	query, args, err := duplicateKeysQuery(collection, tableName, spec, scope)
	if err != nil {
		return nil, err
	}
	rows, err := s.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var found []violation
	for rows.Next() {
		var item violation
		if err := rows.Scan(&item.keyJSON, &item.docIDsJSON); err != nil {
			return nil, err
		}
		found = append(found, item)
	}
	return found, rows.Err()
}

// duplicateKeysQuery builds the duplicate detection for one unique spec.
//
// A full scan groups the expression index (SQLite reads index entries, not
// payloads) and then lists the non-deleted documents of each colliding key.
// An incremental check only looks at the current keys of the given documents
// plus the keys already recorded as violations: a key can only start or stop
// colliding when one of its documents changes, so this keeps the recorded set
// exact at O(changed documents) cost.
//
// Keys are grouped by their SQL values (UNIQUE semantics: 1 and 1.0 collide)
// but key_json is rendered from the literal JSON text of the payload (->),
// because rendering the SQL value loses precision (0.30000000000000004 would
// become 0.3) and the incremental check re-evaluates recorded keys from
// key_json. min() picks a deterministic rendering per group.
//
// Errors: indexExpressions' for a spec without fields or with a blank one.
//
// Time: O(n) | Space: O(n), where n is the length of the query.
func duplicateKeysQuery(collection, tableName string, spec domain.IndexSpec, scope indexapp.ViolationScope) (string, []any, error) {
	plain, err := indexExpressions("", spec)
	if err != nil {
		return "", nil, err
	}
	// The fields passed the check above, so the aliased forms cannot fail.
	candidate, _ := indexExpressions("c", spec)
	target, _ := indexExpressions("t", spec)
	table := QuoteIdent(tableName)
	n := len(spec.Fields)
	names, keyCols, positions := make([]string, n), make([]string, n), make([]string, n)
	notNull, keyNotNull, joins := make([]string, n), make([]string, n), make([]string, n)
	recorded, literals := make([]string, n), make([]string, n)
	for i, field := range spec.Fields {
		names[i] = "k" + strconv.Itoa(i+1)
		keyCols[i] = "keys." + names[i]
		positions[i] = strconv.Itoa(i + 1)
		notNull[i] = plain[i] + " IS NOT NULL"
		keyNotNull[i] = keyCols[i] + " IS NOT NULL"
		joins[i] = target[i] + " = " + keyCols[i]
		recorded[i] = fmt.Sprintf("json_extract(v.key_json, '$[%d]')", i)
		literals[i] = fmt.Sprintf("json(t.payload -> %s)", quoteLiteral("$."+field))
	}

	var keys string
	var args []any
	if scope.Full {
		keys = fmt.Sprintf("SELECT %s FROM %s WHERE %s GROUP BY %s HAVING COUNT(*) > 1",
			strings.Join(plain, ", "), table, strings.Join(notNull, " AND "), strings.Join(positions, ", "))
	} else {
		docIDs, err := json.Marshal(scope.DocIDs)
		if err != nil {
			return "", nil, err
		}
		keys = fmt.Sprintf(`SELECT %s FROM %s AS c WHERE c.doc_id IN (SELECT value FROM json_each(?)) AND c.deleted = 0
			UNION
			SELECT %s FROM ledger_index_violations AS v WHERE v.collection = ? AND v.index_name = ?`,
			strings.Join(candidate, ", "), table, strings.Join(recorded, ", "))
		args = []any{string(docIDs), collection, spec.Name}
	}
	query := fmt.Sprintf(`WITH keys(%s) AS (%s)
		SELECT min(json_array(%s)), json_group_array(t.doc_id ORDER BY t.doc_id)
		FROM keys JOIN %s AS t ON %s
		WHERE t.deleted = 0 AND %s
		GROUP BY %s
		HAVING COUNT(*) > 1`,
		strings.Join(names, ", "), keys,
		strings.Join(literals, ", "),
		table, strings.Join(joins, " AND "),
		strings.Join(keyNotNull, " AND "),
		strings.Join(keyCols, ", "))
	return query, args, nil
}

// replaceViolations makes found the violations of one index of the
// collection: it upserts each key, stamping a new key with detectedAt and
// keeping the stamp of a key already recorded, then deletes the keys not
// found.
//
// Errors: "record unique violation: ", "clear resolved unique violations: "
// and the cause.
//
// Time: O((v + w)·log t) | Space: O(v), where v is the number of keys found,
// w the number recorded before and t the rows of the violations table.
func (s *storeTx) replaceViolations(ctx context.Context, collection, indexName string, found []violation, detectedAt int64) error {
	keys := make([]string, 0, len(found))
	for _, item := range found {
		if _, err := s.tx.ExecContext(ctx, `
			INSERT INTO ledger_index_violations (collection, index_name, key_json, doc_ids_json, detected_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(collection, index_name, key_json) DO UPDATE SET doc_ids_json = excluded.doc_ids_json
		`, collection, indexName, item.keyJSON, item.docIDsJSON, detectedAt); err != nil {
			return fmt.Errorf("record unique violation: %w", err)
		}
		keys = append(keys, item.keyJSON)
	}
	encoded, err := json.Marshal(keys)
	if err != nil {
		return err
	}
	if _, err := s.tx.ExecContext(ctx, `
		DELETE FROM ledger_index_violations
		WHERE collection = ? AND index_name = ? AND key_json NOT IN (SELECT value FROM json_each(?))
	`, collection, indexName, string(encoded)); err != nil {
		return fmt.Errorf("clear resolved unique violations: %w", err)
	}
	return nil
}

// EnsureCollection returns the table of collection, creating the table and
// registering it on first use.
//
// Guarantees: the table is collection_<name> (TableNameForCollection), with
// the eight document columns, unless the registry already named another.
// Errors: table's; createCollectionTable's; "register collection: " and the
// cause.
// Known gaps, pinned by tests: SQLite compares table names without regard to
// ASCII case, so collections that differ only in case share one table; and a
// collection named "registry" is given the registry table itself.
//
// Time: O(n) | Space: O(1), where n is the length of the collection name; a
// first use adds a registry query, a CREATE TABLE and an insert.
func (s *storeTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	table, found, err := s.table(ctx, collection)
	if err != nil || found {
		return table, err
	}
	table = TableNameForCollection(collection)
	if err := s.createCollectionTable(ctx, table); err != nil {
		return "", err
	}
	if _, err := s.tx.ExecContext(ctx, `
		INSERT INTO collection_registry (collection, table_name) VALUES (?, ?)
	`, collection, table); err != nil {
		return "", fmt.Errorf("register collection: %w", err)
	}
	s.tableCache[collection] = table
	return table, nil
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
// table and p the size of the payload.
func (s *storeTx) GetDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	table, found, err := s.table(ctx, collection)
	if err != nil || !found {
		return indexapp.DocRecord{}, false, err
	}

	query := fmt.Sprintf(`
		SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted
		FROM %s WHERE doc_id = ?
	`, QuoteIdent(table))
	var record indexapp.DocRecord
	var deleted int
	if err := s.tx.QueryRowContext(ctx, query, docID).Scan(
		&record.DocID,
		&record.Payload,
		&record.TxHash,
		&record.TxID,
		&record.Op,
		&record.SchemaVersion,
		&record.UpdatedAt,
		&deleted,
	); err != nil {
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
// Errors: "collection not initialized: <collection>" when EnsureCollection
// did not register it; table's; "upsert doc: " and the cause.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload; each index of the table adds a
// json_extract of the payload and an O(log r) update.
func (s *storeTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	table, found, err := s.table(ctx, collection)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collection not initialized: %s", collection)
	}

	query := fmt.Sprintf(`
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
	`, QuoteIdent(table))

	deleted := 0
	if record.Deleted {
		deleted = 1
	}

	if _, err := s.tx.ExecContext(ctx, query,
		record.DocID,
		record.Payload,
		record.TxHash,
		record.TxID,
		record.Op,
		record.SchemaVersion,
		record.UpdatedAt,
		deleted,
	); err != nil {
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
// Errors: the driver's, unwrapped: sql.ErrTxDone once the transaction ended,
// or a failed commit, after which nothing was written; the index sync wraps
// it.
//
// Time: O(w) | Space: O(1), where w is the number of pages the transaction
// changed, which the commit writes to the write-ahead log, with an fsync in
// the default, durable mode.
func (s *storeTx) Commit() error {
	return s.tx.Commit()
}

// Rollback discards the transaction's writes, its new collections included,
// and releases the write lock and the Store's connection.
//
// Errors: the driver's, unwrapped: sql.ErrTxDone once the transaction ended.
//
// Time: O(w) | Space: O(1), where w is the number of pages the transaction
// changed, which are dropped.
func (s *storeTx) Rollback() error {
	return s.tx.Rollback()
}

// table returns the table of collection, from the cache or the registry, and
// whether the collection is registered.
//
// Guarantees: a registered collection is cached, so the transaction looks it
// up once (see storeTx for why the cache cannot go stale).
// Errors: "lookup collection: " and the cause (sql.ErrTxDone once the
// transaction ended). An unregistered collection is not an error.
//
// Time: O(n) | Space: O(1), where n is the length of the collection name;
// a miss adds one registry query.
func (s *storeTx) table(ctx context.Context, collection string) (string, bool, error) {
	if table, ok := s.tableCache[collection]; ok {
		return table, true, nil
	}
	var table string
	err := s.tx.QueryRowContext(ctx, `
		SELECT table_name FROM collection_registry WHERE collection = ?
	`, collection).Scan(&table)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("lookup collection: %w", err)
	}
	s.tableCache[collection] = table
	return table, true, nil
}

// createCollectionTable creates the document table tableName if it does not
// exist. Its statement is part of the sidecar's format: SQLite stores it,
// indentation included, and readers depend on the eight columns.
//
// Errors: "create collection table: " and the cause.
//
// Time: O(1) | Space: O(1).
func (s *storeTx) createCollectionTable(ctx context.Context, tableName string) error {
	stmt := fmt.Sprintf(`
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
	`, QuoteIdent(tableName))
	if _, err := s.tx.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("create collection table: %w", err)
	}
	return nil
}

// TableNameForCollection is the sidecar table name of a collection (part of
// the storage contract read by external consumers). The name goes in as it
// is; only the SQL text that names the table quotes it (QuoteIdent).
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
