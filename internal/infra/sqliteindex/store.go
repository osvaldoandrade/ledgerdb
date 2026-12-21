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

type Store struct {
	db *sql.DB
}

type OpenOptions struct {
	// Fast trades durability of the last transactions on power loss for
	// speed (synchronous=NORMAL, larger cache). The default is
	// synchronous=FULL. Both modes use WAL, so the database never corrupts.
	Fast bool
}

func Open(path string) (*Store, error) {
	return OpenWithOptions(path, OpenOptions{})
}

func OpenWithOptions(path string, opts OpenOptions) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("sqlite path required")
	}
	dsn, err := dataSourceName(path, opts)
	if err != nil {
		return nil, err
	}

	if shouldCreateDir(path) {
		dir := filepath.Dir(path)
		if dir != "" && dir != "." {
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
	if err := store.initSchema(context.Background()); err != nil {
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

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
}

func (s *Store) GetState(ctx context.Context) (indexapp.State, error) {
	var lastCommit string
	var lastStateTree string
	err := s.db.QueryRowContext(ctx, "SELECT last_commit, last_state_tree FROM ledger_index_state WHERE id = 1").Scan(&lastCommit, &lastStateTree)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return indexapp.State{}, nil
		}
		return indexapp.State{}, fmt.Errorf("read index state: %w", err)
	}
	return indexapp.State{LastCommit: lastCommit, LastStateTree: lastStateTree}, nil
}

func (s *Store) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin index transaction: %w", err)
	}
	return &storeTx{tx: tx, tableCache: make(map[string]string)}, nil
}

// UniqueViolationCount returns how many duplicate keys are recorded for
// unique index specs.
func (s *Store) UniqueViolationCount(ctx context.Context) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ledger_index_violations").Scan(&count); err != nil {
		return 0, fmt.Errorf("count unique violations: %w", err)
	}
	return count, nil
}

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
		var tableName string
		if err := rows.Scan(&tableName); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan collection table: %w", err)
		}
		tables = append(tables, tableName)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close collection rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate collection rows: %w", err)
	}

	for _, tableName := range tables {
		stmt := fmt.Sprintf("DROP TABLE IF EXISTS %s", QuoteIdent(tableName))
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("drop table %s: %w", tableName, err)
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM collection_registry"); err != nil {
		return fmt.Errorf("clear collection registry: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_index_violations"); err != nil {
		return fmt.Errorf("clear unique violations: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE ledger_index_state SET last_commit = '', last_state_tree = '' WHERE id = 1"); err != nil {
		return fmt.Errorf("reset index state: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit reset: %w", err)
	}
	return nil
}

// queryer is satisfied by *sql.DB and *sql.Tx.
type queryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// initSchema brings the sidecar to SchemaVersion. The check only reads, so
// opening an up-to-date index never takes the write lock.
func (s *Store) initSchema(ctx context.Context) error {
	current, err := s.schemaCurrent(ctx)
	if err != nil {
		return err
	}
	if current {
		return nil
	}
	return s.migrateSchema(ctx)
}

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
	// An older binary sharing this sidecar may have created UNIQUE indexes
	// again since the last migration.
	legacy, err := legacyUniqueIndexes(ctx, s.db)
	if err != nil {
		return false, err
	}
	return len(legacy) == 0, nil
}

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

func newerSchemaError(version int) error {
	return fmt.Errorf("%w: schema version %d, this binary supports %d; upgrade ledgerdb or delete the index file to rebuild it", ErrSchemaTooNew, version, SchemaVersion)
}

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

func ensureStateColumns(ctx context.Context, q queryer) error {
	rows, err := q.QueryContext(ctx, "PRAGMA table_info(ledger_index_state)")
	if err != nil {
		return fmt.Errorf("read state table info: %w", err)
	}
	defer func() { _ = rows.Close() }()

	hasStateTree := false
	for rows.Next() {
		var cid int
		var name string
		var colType string
		var notNull int
		var dflt sql.NullString
		var pk int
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

type legacyIndex struct {
	name string
	sql  string
}

// legacyUniqueIndexes lists the UNIQUE indexes that older releases created
// for unique index specs (named idx_<table>_<spec>). Indexes created by users
// and the automatic primary key indexes are left alone.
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

var createUniqueIndexPrefix = regexp.MustCompile(`(?i)^\s*CREATE\s+UNIQUE\s+INDEX\s+`)

// relaxLegacyUniqueIndexes recreates legacy UNIQUE indexes as plain indexes.
// A UNIQUE index made SQLite reject a duplicate key, which failed every sync
// until the conflicting documents were fixed in the ledger; duplicates are
// now recorded in ledger_index_violations instead. The old index guaranteed
// there were no duplicates, so no violation exists at migration time.
func relaxLegacyUniqueIndexes(ctx context.Context, tx *sql.Tx) error {
	indexes, err := legacyUniqueIndexes(ctx, tx)
	if err != nil {
		return err
	}
	for _, index := range indexes {
		if _, err := tx.ExecContext(ctx, "DROP INDEX "+QuoteIdent(index.name)); err != nil {
			return fmt.Errorf("drop unique index %s: %w", index.name, err)
		}
		relaxed, ok := relaxIndexSQL(index.sql)
		if !ok {
			// Unrecognized definition: leave it dropped; the next sync that
			// reads the collection's specs recreates it.
			continue
		}
		if _, err := tx.ExecContext(ctx, relaxed); err != nil {
			return fmt.Errorf("recreate index %s: %w", index.name, err)
		}
	}
	return nil
}

func relaxIndexSQL(stmt string) (string, bool) {
	loc := createUniqueIndexPrefix.FindStringIndex(stmt)
	if loc == nil {
		return "", false
	}
	return "CREATE INDEX " + stmt[loc[1]:], true
}

type storeTx struct {
	tx         *sql.Tx
	tableCache map[string]string
}

// EnsureIndexes materializes specs as plain indexes, unique specs included:
// uniqueness is reported through RefreshUniqueViolations so a duplicate
// never blocks the sync.
func (s *storeTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	if len(specs) == 0 {
		return nil
	}
	tableName, err := s.lookupCollection(ctx, collection)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("collection not initialized: %s", collection)
		}
		return fmt.Errorf("lookup collection: %w", err)
	}
	for _, spec := range specs {
		stmt, err := buildIndexStatement(tableName, spec)
		if err != nil {
			return err
		}
		if err := s.ensureIndex(ctx, indexNameForCollection(tableName, spec.Name), stmt); err != nil {
			return fmt.Errorf("create index %s: %w", spec.Name, err)
		}
	}
	return nil
}

// ensureIndex creates the index, or rebuilds it when its definition changed
// (fields edited in indexes.json, or a legacy UNIQUE index). SQLite stores
// the CREATE statement verbatim, so comparing it with the statement this
// binary would run detects changes without rebuilding on every sync.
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

// indexExpressions returns the json_extract expression of every field. The
// duplicate detection queries use the same text as the index so SQLite
// answers them from the index instead of parsing every payload.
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

func indexNameForCollection(tableName, indexName string) string {
	return "idx_" + tableName + "_" + indexName
}

func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// RefreshUniqueViolations recomputes the duplicate keys of the given unique
// specs and records them in ledger_index_violations, keeping detected_at for
// keys that still collide and deleting the resolved ones. Keys follow SQL
// UNIQUE semantics: deleted rows and keys with a NULL (missing) component
// never collide.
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
	tableName, err := s.lookupCollection(ctx, collection)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("lookup collection: %w", err)
	}
	detectedAt := time.Now().UnixNano()
	for _, spec := range specs {
		found, err := s.duplicateKeys(ctx, collection, tableName, spec, scope)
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

type violation struct {
	keyJSON    string
	docIDsJSON string
}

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
func duplicateKeysQuery(collection, tableName string, spec domain.IndexSpec, scope indexapp.ViolationScope) (string, []any, error) {
	plain, err := indexExpressions("", spec)
	if err != nil {
		return "", nil, err
	}
	candidate, _ := indexExpressions("c", spec)
	target, _ := indexExpressions("t", spec)
	table := QuoteIdent(tableName)
	literals := make([]string, len(spec.Fields))
	for i, field := range spec.Fields {
		literals[i] = fmt.Sprintf("json(t.payload -> %s)", quoteLiteral("$."+field))
	}

	n := len(spec.Fields)
	keyCols := make([]string, n)
	positions := make([]string, n)
	notNull := make([]string, n)
	keyNotNull := make([]string, n)
	joins := make([]string, n)
	recorded := make([]string, n)
	for i := range n {
		keyCols[i] = fmt.Sprintf("keys.k%d", i+1)
		positions[i] = strconv.Itoa(i + 1)
		notNull[i] = plain[i] + " IS NOT NULL"
		keyNotNull[i] = keyCols[i] + " IS NOT NULL"
		joins[i] = fmt.Sprintf("%s = %s", target[i], keyCols[i])
		recorded[i] = fmt.Sprintf("json_extract(v.key_json, '$[%d]')", i)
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

	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("k%d", i+1)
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

func (s *storeTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	tableName, err := s.lookupCollection(ctx, collection)
	if err == nil {
		s.tableCache[collection] = tableName
		return tableName, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("lookup collection: %w", err)
	}

	tableName = TableNameForCollection(collection)
	if err := s.createCollectionTable(ctx, tableName); err != nil {
		return "", err
	}
	if _, err := s.tx.ExecContext(ctx, `
		INSERT INTO collection_registry (collection, table_name) VALUES (?, ?)
	`, collection, tableName); err != nil {
		return "", fmt.Errorf("register collection: %w", err)
	}
	s.tableCache[collection] = tableName
	return tableName, nil
}

func (s *storeTx) GetDoc(ctx context.Context, collection, docID string) (indexapp.DocRecord, bool, error) {
	tableName, err := s.lookupCollection(ctx, collection)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return indexapp.DocRecord{}, false, nil
		}
		return indexapp.DocRecord{}, false, fmt.Errorf("lookup collection: %w", err)
	}

	query := fmt.Sprintf(`
		SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted
		FROM %s WHERE doc_id = ?
	`, QuoteIdent(tableName))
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

func (s *storeTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	tableName, err := s.lookupCollection(ctx, collection)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("collection not initialized: %s", collection)
		}
		return fmt.Errorf("lookup collection: %w", err)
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
	`, QuoteIdent(tableName))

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

func (s *storeTx) Commit() error {
	return s.tx.Commit()
}

func (s *storeTx) Rollback() error {
	return s.tx.Rollback()
}

func (s *storeTx) lookupCollection(ctx context.Context, collection string) (string, error) {
	if tableName, ok := s.tableCache[collection]; ok {
		return tableName, nil
	}
	var tableName string
	err := s.tx.QueryRowContext(ctx, `
		SELECT table_name FROM collection_registry WHERE collection = ?
	`, collection).Scan(&tableName)
	if err != nil {
		return "", err
	}
	return tableName, nil
}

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
// the storage contract read by external consumers).
func TableNameForCollection(collection string) string {
	return "collection_" + collection
}

// QuoteIdent quotes an SQLite identifier.
func QuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func shouldCreateDir(path string) bool {
	if path == ":memory:" {
		return false
	}
	if strings.HasPrefix(path, "file:") {
		return false
	}
	return true
}
