package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

var emailUnique = domain.IndexSpec{Name: "by_email", Fields: []string{"email"}, Unique: true}

func openTestStore(t *testing.T, path string, opts OpenOptions) *Store {
	t.Helper()
	store, err := OpenWithOptions(path, opts)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func queryString(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	var value string
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

func queryInt(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var value int
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

// writeDocs upserts docs (id -> payload, "" deletes) in one transaction.
func writeDocs(t *testing.T, store *Store, collection string, specs []domain.IndexSpec, docs map[string]string, refresh *indexapp.ViolationScope) {
	t.Helper()
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.EnsureCollection(ctx, collection); err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	if err := tx.EnsureIndexes(ctx, collection, specs); err != nil {
		t.Fatalf("ensure indexes: %v", err)
	}
	for id, payload := range docs {
		record := indexapp.DocRecord{DocID: id, TxHash: "h-" + id, TxID: "t-" + id, Op: "put", UpdatedAt: 1}
		if payload == "" {
			record.Op = "delete"
			record.Deleted = true
		} else {
			record.Payload = []byte(payload)
		}
		if err := tx.UpsertDoc(ctx, collection, record); err != nil {
			_ = tx.Rollback()
			t.Fatalf("upsert %s: %v", id, err)
		}
	}
	if refresh != nil {
		if err := tx.RefreshUniqueViolations(ctx, collection, uniqueOnly(specs), *refresh); err != nil {
			_ = tx.Rollback()
			t.Fatalf("refresh violations: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func uniqueOnly(specs []domain.IndexSpec) []domain.IndexSpec {
	var unique []domain.IndexSpec
	for _, spec := range specs {
		if spec.Unique {
			unique = append(unique, spec)
		}
	}
	return unique
}

type violationRow struct {
	index      string
	key        string
	docs       string
	detectedAt int64
}

func violations(t *testing.T, store *Store, collection string) []violationRow {
	t.Helper()
	rows, err := store.DB().Query(`SELECT index_name, key_json, doc_ids_json, detected_at FROM ledger_index_violations WHERE collection = ? ORDER BY index_name, key_json`, collection)
	if err != nil {
		t.Fatalf("query violations: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []violationRow
	for rows.Next() {
		var row violationRow
		if err := rows.Scan(&row.index, &row.key, &row.docs, &row.detectedAt); err != nil {
			t.Fatalf("scan violation: %v", err)
		}
		out = append(out, row)
	}
	return out
}

func TestOpenAlwaysUsesWALAndBusyTimeout(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name        string
		opts        OpenOptions
		synchronous string
	}{
		{name: "durable", opts: OpenOptions{}, synchronous: "2"},
		{name: "fast", opts: OpenOptions{Fast: true}, synchronous: "1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := openTestStore(t, filepath.Join(dir, tc.name, "index.db"), tc.opts)
			db := store.DB()
			if mode := queryString(t, db, "PRAGMA journal_mode"); mode != "wal" {
				t.Fatalf("expected WAL, got %s", mode)
			}
			if timeout := queryString(t, db, "PRAGMA busy_timeout"); timeout != "5000" {
				t.Fatalf("expected busy_timeout 5000, got %s", timeout)
			}
			if sync := queryString(t, db, "PRAGMA synchronous"); sync != tc.synchronous {
				t.Fatalf("expected synchronous=%s, got %s", tc.synchronous, sync)
			}
			if fk := queryString(t, db, "PRAGMA foreign_keys"); fk != "1" {
				t.Fatalf("expected foreign keys on, got %s", fk)
			}
		})
	}
}

func TestOpenCreatesContractTablesAndSchemaVersion(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	db := store.DB()

	// External consumers read these tables directly; they must stay as they are.
	for table, columns := range map[string][]string{
		"ledger_index_state":      {"id", "last_commit", "last_state_tree"},
		"collection_registry":     {"collection", "table_name"},
		"ledger_index_meta":       {"key", "value"},
		"ledger_index_violations": {"collection", "index_name", "key_json", "doc_ids_json", "detected_at"},
	} {
		for _, column := range columns {
			if n := queryInt(t, db, "SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?", table, column); n != 1 {
				t.Fatalf("expected column %s.%s", table, column)
			}
		}
	}
	if version := queryString(t, db, "SELECT value FROM ledger_index_meta WHERE key = 'schema_version'"); version != "2" {
		t.Fatalf("expected schema_version 2, got %s", version)
	}
	if row := queryInt(t, db, "SELECT COUNT(*) FROM ledger_index_state WHERE id = 1 AND last_commit = '' AND last_state_tree = ''"); row != 1 {
		t.Fatal("expected the seeded state row")
	}
}

func TestOpenUpgradesLegacySidecarWithoutMeta(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	legacy, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy: %v", err)
	}
	// The layout written by ledgerdb <= 0.2.x (rollback journal, no meta).
	for _, stmt := range []string{
		`CREATE TABLE ledger_index_state (id INTEGER PRIMARY KEY CHECK (id = 1), last_commit TEXT NOT NULL DEFAULT '')`,
		`CREATE TABLE collection_registry (collection TEXT PRIMARY KEY, table_name TEXT NOT NULL UNIQUE)`,
		`INSERT INTO ledger_index_state (id, last_commit) VALUES (1, 'abc')`,
	} {
		if _, err := legacy.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	_ = legacy.Close()

	store := openTestStore(t, path, OpenOptions{})
	state, err := store.GetState(context.Background())
	if err != nil || state.LastCommit != "abc" || state.LastStateTree != "" {
		t.Fatalf("expected the legacy state to survive, got %+v (%v)", state, err)
	}
	if mode := queryString(t, store.DB(), "PRAGMA journal_mode"); mode != "wal" {
		t.Fatalf("expected the legacy sidecar to switch to WAL, got %s", mode)
	}
	if version := queryString(t, store.DB(), "SELECT value FROM ledger_index_meta WHERE key = 'schema_version'"); version != "2" {
		t.Fatalf("expected schema_version 2, got %s", version)
	}
}

func TestOpenRefusesNewerSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := store.DB().Exec("UPDATE ledger_index_meta SET value = '99' WHERE key = 'schema_version'"); err != nil {
		t.Fatalf("bump version: %v", err)
	}
	_ = store.Close()

	if _, err := Open(path); !errors.Is(err, ErrSchemaTooNew) {
		t.Fatalf("expected ErrSchemaTooNew, got %v", err)
	}
}

func TestDataSourceName(t *testing.T) {
	if _, err := dataSourceName("/tmp/a?b/index.db", OpenOptions{}); err == nil {
		t.Fatal("a '?' in a plain path would open another file; expected an error")
	}
	dsn, err := dataSourceName("file:/tmp/index.db?mode=rwc", OpenOptions{})
	if err != nil || !strings.HasPrefix(dsn, "file:/tmp/index.db?mode=rwc&_pragma=") {
		t.Fatalf("expected URI parameters to be extended, got %q (%v)", dsn, err)
	}
	dsn, err = dataSourceName("/tmp/index.db", OpenOptions{})
	if err != nil || !strings.Contains(dsn, "_txlock=immediate") || !strings.Contains(dsn, "synchronous%28FULL%29") {
		t.Fatalf("unexpected dsn %q (%v)", dsn, err)
	}
}

// createLegacyUniqueIndex reproduces what ledgerdb <= 0.2.x materialized for
// a unique spec.
func createLegacyUniqueIndex(t *testing.T, store *Store) {
	t.Helper()
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{"email":"a@x"}`}, nil)
	if _, err := store.DB().Exec(`CREATE UNIQUE INDEX "idx_collection_users_by_email" ON "collection_users" (json_extract(payload, '$.email'))`); err != nil {
		t.Fatalf("create legacy unique index: %v", err)
	}
}

func TestLegacyUniqueIndexBlocksUpsertsUntilMigrated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	createLegacyUniqueIndex(t, store)

	// The bug: with the legacy UNIQUE index a duplicate in the ledger fails
	// the upsert, and therefore every sync, forever.
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	err = tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: "u2", Payload: []byte(`{"email":"a@x"}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1})
	_ = tx.Rollback()
	if err == nil || !strings.Contains(err.Error(), "UNIQUE") {
		t.Fatalf("expected the legacy index to reject the duplicate, got %v", err)
	}
	_ = store.Close()

	// Reopening migrates the index to a plain one with the same definition.
	store = openTestStore(t, path, OpenOptions{})
	if unique := queryInt(t, store.DB(), `SELECT "unique" FROM pragma_index_list('collection_users') WHERE name = 'idx_collection_users_by_email'`); unique != 0 {
		t.Fatal("expected the unique index to be recreated as non-unique")
	}
	if def := queryString(t, store.DB(), `SELECT sql FROM sqlite_master WHERE name = 'idx_collection_users_by_email'`); def != `CREATE INDEX "idx_collection_users_by_email" ON "collection_users" (json_extract(payload, '$.email'))` {
		t.Fatalf("unexpected migrated definition %q", def)
	}
	full := indexapp.ViolationScope{DocIDs: []string{"u2"}}
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique}, map[string]string{"u2": `{"email":"a@x"}`}, &full)
	got := violations(t, store, "users")
	if len(got) != 1 || got[0].key != `["a@x"]` || got[0].docs != `["u1","u2"]` {
		t.Fatalf("expected the duplicate to be recorded, got %+v", got)
	}
}

func TestOpenRemigratesUniqueIndexesCreatedByOlderBinaries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// The sidecar is already at the current version, but an older binary
	// sharing it created a UNIQUE index again.
	createLegacyUniqueIndex(t, store)
	// A user-created unique index is not ours to change.
	if _, err := store.DB().Exec(`CREATE UNIQUE INDEX "mine" ON "collection_users" (tx_id)`); err != nil {
		t.Fatalf("create user index: %v", err)
	}
	_ = store.Close()

	store = openTestStore(t, path, OpenOptions{})
	if n := queryInt(t, store.DB(), `SELECT COUNT(*) FROM pragma_index_list('collection_users') WHERE "unique" = 1 AND origin = 'c'`); n != 1 {
		t.Fatalf("expected only the user index to stay unique, got %d unique indexes", n)
	}
}

func TestEnsureIndexesRebuildsOnlyChangedDefinitions(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	spec := domain.IndexSpec{Name: "by_org", Fields: []string{"org"}}
	writeDocs(t, store, "users", []domain.IndexSpec{spec}, map[string]string{"u1": `{"org":"o"}`}, nil)
	rootpage := queryInt(t, store.DB(), `SELECT rootpage FROM sqlite_master WHERE name = 'idx_collection_users_by_org'`)

	// Unique or not, the same fields produce the same plain index: no rebuild.
	unique := spec
	unique.Unique = true
	writeDocs(t, store, "users", []domain.IndexSpec{spec}, nil, nil)
	writeDocs(t, store, "users", []domain.IndexSpec{unique}, nil, nil)
	if again := queryInt(t, store.DB(), `SELECT rootpage FROM sqlite_master WHERE name = 'idx_collection_users_by_org'`); again != rootpage {
		t.Fatalf("an unchanged index must not be rebuilt (rootpage %d -> %d)", rootpage, again)
	}

	changed := domain.IndexSpec{Name: "by_org", Fields: []string{"org", "status"}}
	writeDocs(t, store, "users", []domain.IndexSpec{changed}, nil, nil)
	def := queryString(t, store.DB(), `SELECT sql FROM sqlite_master WHERE name = 'idx_collection_users_by_org'`)
	if !strings.Contains(def, "'$.status'") {
		t.Fatalf("expected the edited fields to be materialized, got %q", def)
	}
}

func TestUniqueViolationsAreTrackedIncrementally(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	specs := []domain.IndexSpec{emailUnique}
	full := indexapp.ViolationScope{Full: true}
	ctx := context.Background()

	writeDocs(t, store, "users", specs, map[string]string{
		"u1": `{"email":"a@x"}`,
		"u2": `{"email":"a@x"}`,
		"u3": `{"email":"b@x"}`,
		"u4": `{"name":"no email"}`,
		"u5": `{"email":null}`,
		"u6": `{"name":"no email either"}`,
	}, &full)
	got := violations(t, store, "users")
	if len(got) != 1 || got[0].index != "by_email" || got[0].key != `["a@x"]` || got[0].docs != `["u1","u2"]` {
		t.Fatalf("expected one violation for a@x (missing and null keys never collide), got %+v", got)
	}
	if count, err := store.UniqueViolationCount(ctx); err != nil || count != 1 {
		t.Fatalf("expected count 1, got %d (%v)", count, err)
	}
	detectedAt := got[0].detectedAt

	// A third document joins the collision: detected_at is kept.
	time.Sleep(time.Millisecond)
	writeDocs(t, store, "users", specs, map[string]string{"u3": `{"email":"a@x"}`}, &indexapp.ViolationScope{DocIDs: []string{"u3"}})
	got = violations(t, store, "users")
	if len(got) != 1 || got[0].docs != `["u1","u2","u3"]` || got[0].detectedAt != detectedAt {
		t.Fatalf("expected the collision to grow and keep detected_at, got %+v", got)
	}

	// Moving two documents away resolves it, even though the refresh only
	// names the documents that changed.
	writeDocs(t, store, "users", specs, map[string]string{"u1": `{"email":"c@x"}`, "u2": `{"email":"d@x"}`}, &indexapp.ViolationScope{DocIDs: []string{"u1", "u2"}})
	if got := violations(t, store, "users"); len(got) != 0 {
		t.Fatalf("expected the violation to be resolved, got %+v", got)
	}

	// A new collision, then a delete resolves it.
	writeDocs(t, store, "users", specs, map[string]string{"u4": `{"email":"c@x"}`}, &indexapp.ViolationScope{DocIDs: []string{"u4"}})
	if got := violations(t, store, "users"); len(got) != 1 || got[0].docs != `["u1","u4"]` {
		t.Fatalf("expected u1/u4 to collide, got %+v", got)
	}
	writeDocs(t, store, "users", specs, map[string]string{"u1": ""}, &indexapp.ViolationScope{DocIDs: []string{"u1"}})
	if got := violations(t, store, "users"); len(got) != 0 {
		t.Fatalf("a deleted document must not collide, got %+v", got)
	}
}

func TestUniqueViolationsCompositeKeysAndSpecChanges(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	composite := domain.IndexSpec{Name: "by_org_slug", Fields: []string{"org", "slug"}, Unique: true}
	full := indexapp.ViolationScope{Full: true}

	writeDocs(t, store, "pages", []domain.IndexSpec{composite}, map[string]string{
		"p1": `{"org":1,"slug":"home"}`,
		"p2": `{"org":1,"slug":"home"}`,
		"p3": `{"org":2,"slug":"home"}`,
		"p4": `{"org":1}`,
		"p5": `{"org":1}`,
	}, &full)
	got := violations(t, store, "pages")
	if len(got) != 1 || got[0].key != `[1,"home"]` || got[0].docs != `["p1","p2"]` {
		t.Fatalf("expected one composite violation, got %+v", got)
	}

	// The spec stops being unique: a full refresh prunes its violations.
	plain := composite
	plain.Unique = false
	writeDocs(t, store, "pages", []domain.IndexSpec{plain}, nil, &full)
	if got := violations(t, store, "pages"); len(got) != 0 {
		t.Fatalf("expected violations of a non-unique spec to be pruned, got %+v", got)
	}
}

func TestResetClearsUniqueViolations(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	full := indexapp.ViolationScope{Full: true}
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique}, map[string]string{"u1": `{"email":"a"}`, "u2": `{"email":"a"}`}, &full)
	if err := store.Reset(context.Background()); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if count, err := store.UniqueViolationCount(context.Background()); err != nil || count != 0 {
		t.Fatalf("expected no violations after reset, got %d (%v)", count, err)
	}
}

func TestDuplicateDetectionUsesTheExpressionIndex(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique}, map[string]string{"u1": `{"email":"a"}`}, nil)
	for _, scope := range []indexapp.ViolationScope{{Full: true}, {DocIDs: []string{"u1"}}} {
		query, args, err := duplicateKeysQuery("users", "collection_users", emailUnique, scope)
		if err != nil {
			t.Fatalf("build query: %v", err)
		}
		rows, err := store.DB().Query("EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatalf("explain: %v", err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatalf("scan plan: %v", err)
			}
			plan = append(plan, detail)
		}
		_ = rows.Close()
		joined := strings.Join(plan, "\n")
		t.Logf("full=%v plan:\n%s", scope.Full, joined)
		if !strings.Contains(joined, "USING INDEX idx_collection_users_by_email") {
			t.Fatalf("expected the duplicate check (full=%v) to use the expression index, plan:\n%s", scope.Full, joined)
		}
		if strings.Contains(joined, "SCAN t\n") || strings.HasSuffix(joined, "SCAN t") {
			t.Fatalf("expected no full table scan, plan:\n%s", joined)
		}
	}
}

// TestSyncCommitsWhileAReaderHoldsASnapshot reproduces the old failure: in
// rollback-journal mode a reader's open transaction makes the writer's commit
// fail with SQLITE_BUSY. In WAL mode the writer commits and the reader keeps
// its consistent snapshot.
func TestSyncCommitsWhileAReaderHoldsASnapshot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	t.Run("rollback journal (old behaviour)", func(t *testing.T) {
		path := filepath.Join(dir, "legacy.db")
		writer, err := sql.Open("sqlite", path+"?_pragma=journal_mode(DELETE)")
		if err != nil {
			t.Fatalf("open writer: %v", err)
		}
		defer func() { _ = writer.Close() }()
		writer.SetMaxOpenConns(1)
		if _, err := writer.Exec(`CREATE TABLE t (v INTEGER)`); err != nil {
			t.Fatalf("create: %v", err)
		}
		reader := openReader(t, path)
		holdReadSnapshot(t, reader, "SELECT COUNT(*) FROM t")
		if _, err := writer.Exec(`INSERT INTO t VALUES (1)`); err == nil || !strings.Contains(err.Error(), "locked") {
			t.Fatalf("expected SQLITE_BUSY under a reader in rollback mode, got %v", err)
		}
	})

	t.Run("wal (current)", func(t *testing.T) {
		path := filepath.Join(dir, "index.db")
		store := openTestStore(t, path, OpenOptions{})
		writeDocs(t, store, "users", nil, map[string]string{"u1": `{"n":1}`}, nil)

		reader := openReader(t, path)
		conn := holdReadSnapshot(t, reader, "SELECT COUNT(*) FROM collection_users")

		tx, err := store.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if err := tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: "u2", Payload: []byte(`{"n":2}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}); err != nil {
			t.Fatalf("upsert: %v", err)
		}
		if err := tx.SetState(ctx, indexapp.State{LastCommit: "c2"}); err != nil {
			t.Fatalf("set state: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit must not fail while a reader holds a snapshot: %v", err)
		}

		var seen int
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM collection_users").Scan(&seen); err != nil || seen != 1 {
			t.Fatalf("the reader must keep its snapshot, saw %d (%v)", seen, err)
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			t.Fatalf("end read: %v", err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM collection_users").Scan(&seen); err != nil || seen != 2 {
			t.Fatalf("a new read must see the commit, saw %d (%v)", seen, err)
		}
	})
}

// openReader opens the database like an external reader (a desktop app, sqlite3):
// a separate connection without busy_timeout.
func openReader(t *testing.T, path string) *sql.DB {
	t.Helper()
	reader, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	reader.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = reader.Close() })
	return reader
}

func holdReadSnapshot(t *testing.T, reader *sql.DB, query string) *sql.Conn {
	t.Helper()
	ctx := context.Background()
	conn, err := reader.Conn(ctx)
	if err != nil {
		t.Fatalf("reader conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin read: %v", err)
	}
	var n int
	if err := conn.QueryRowContext(ctx, query).Scan(&n); err != nil {
		t.Fatalf("read: %v", err)
	}
	return conn
}

func TestWriterWaitsForAConcurrentWriter(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	store := openTestStore(t, path, OpenOptions{})

	other := openReader(t, path)
	conn, err := other.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("lock: %v", err)
	}
	released := make(chan struct{})
	go func() {
		time.Sleep(300 * time.Millisecond)
		_, _ = conn.ExecContext(ctx, "COMMIT")
		close(released)
	}()

	start := time.Now()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("a busy database must be waited for, got %v", err)
	}
	if waited := time.Since(start); waited < 200*time.Millisecond {
		t.Fatalf("expected Begin to wait for the other writer, waited %v", waited)
	}
	if err := tx.SetState(ctx, indexapp.State{LastCommit: "c1"}); err != nil {
		t.Fatalf("set state: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	<-released
}

// TestUniqueViolationKeysRoundTripExactly guards the incremental refresh,
// which re-evaluates recorded violations from key_json: a key rendered with
// lost precision (0.30000000000000004 as 0.3) would match no document and the
// still-open violation would be dropped.
func TestUniqueViolationKeysRoundTripExactly(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	spec := domain.IndexSpec{Name: "by_ratio", Fields: []string{"ratio"}, Unique: true}
	specs := []domain.IndexSpec{spec}
	full := indexapp.ViolationScope{Full: true}

	writeDocs(t, store, "m", specs, map[string]string{
		"a": `{"ratio":0.30000000000000004}`,
		"b": `{"ratio":0.30000000000000004}`,
		"c": `{"ratio":{"n":[1,2.50]}}`,
		"d": `{"ratio":{"n":[1,2.50]}}`,
		"e": `{"ratio":true}`,
		"f": `{"ratio":true}`,
	}, &full)
	want := []string{`[0.30000000000000004]`, `[true]`, `[{"n":[1,2.50]}]`}
	assertKeys := func(stage string) {
		t.Helper()
		got := violations(t, store, "m")
		keys := make([]string, 0, len(got))
		for _, row := range got {
			keys = append(keys, row.key)
		}
		sort.Strings(keys)
		if strings.Join(keys, " ") != strings.Join(want, " ") {
			t.Fatalf("%s: expected keys %v, got %v", stage, want, keys)
		}
	}
	assertKeys("full scan")

	// An unrelated change refreshes incrementally; every recorded key must
	// still match its documents.
	writeDocs(t, store, "m", specs, map[string]string{"z": `{"ratio":7}`}, &indexapp.ViolationScope{DocIDs: []string{"z"}})
	assertKeys("incremental refresh")
}
