package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// emailUnique returns the unique spec by_email over the field email, which
// most tests of the package index. A new value per call: no test can change
// the spec, or its fields, under another.
func emailUnique() domain.IndexSpec {
	return domain.IndexSpec{Name: "by_email", Fields: []string{"email"}, Unique: true}
}

// openTestStore opens the sidecar at path with opts, closes it when the test
// ends, and fails the test when it does not open.
//
// Time: O(1) | Space: O(1) for a new or current sidecar, which takes a fixed
// number of statements; an older one adds its migration.
func openTestStore(t *testing.T, path string, opts OpenOptions) *Store {
	t.Helper()
	store, err := OpenWithOptions(context.Background(), path, opts)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// queryString returns the single value query yields, scanned into a string,
// and fails the test when the query fails or yields no row. queryInt is the
// same for a number. Two helpers rather than one generic: Go cannot infer a
// type parameter from a result, and the call sites read better without one.
//
// Time: O(q) | Space: O(1), where q is the cost of the query.
func queryString(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	var value string
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

// queryInt is queryString for a value scanned into an int, such as a
// COUNT(*).
//
// Time: O(q) | Space: O(1), where q is the cost of the query.
func queryInt(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var value int
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

// writeDocs upserts docs (id -> payload, "" deletes) in one transaction,
// after ensuring the collection and its specs, and then, when refresh is
// not nil, refreshes the violations of the unique specs in that scope, as a
// sync does. It fails the test at the first error, rolling back.
//
// Time: O(n·log r) | Space: O(1), plus what EnsureIndexes and the refresh
// cost, where n is len(docs) and r the number of rows of the collection.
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

// uniqueOnly returns the unique specs among specs, in order, nil when there
// is none: what the sync hands to RefreshUniqueViolations.
//
// Time: O(s) | Space: O(s), where s is len(specs).
func uniqueOnly(specs []domain.IndexSpec) []domain.IndexSpec {
	var unique []domain.IndexSpec
	for _, spec := range specs {
		if spec.Unique {
			unique = append(unique, spec)
		}
	}
	return unique
}

// violationRow is one row of ledger_index_violations as violations reads
// it: the index name, key_json, doc_ids_json and detected_at.
type violationRow struct {
	index      string
	key        string
	docs       string
	detectedAt int64
}

// violations returns the recorded violations of collection, by index name
// and then key, and fails the test when the query fails.
//
// Time: O(log t + v) | Space: O(v), where v is the number of violations of
// the collection and t of the table, whose primary key gives the order.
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

// TestOpenAlwaysUsesWALAndBusyTimeout checks that both modes open in WAL
// mode with a five-second busy timeout and foreign keys, the durable mode
// with synchronous=FULL (2) and the fast one with NORMAL (1).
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

// TestOpenCreatesContractTablesAndSchemaVersion checks that a new sidecar has
// the columns external readers depend on, records schema version 2 and
// starts with the empty state row.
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

// TestOpenUpgradesLegacySidecarWithoutMeta checks that a sidecar of
// ledgerdb 0.2.x or older (rollback journal, no meta table, no state tree
// column) opens: its state survives, it switches to WAL and it is stamped
// with the current version.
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

// TestOpenRefusesNewerSchema checks that a sidecar written by a newer
// release is refused with ErrSchemaTooNew, so this binary never writes into
// a layout it does not know.
func TestOpenRefusesNewerSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := store.DB().Exec("UPDATE ledger_index_meta SET value = '99' WHERE key = 'schema_version'"); err != nil {
		t.Fatalf("bump version: %v", err)
	}
	_ = store.Close()

	if _, err := Open(context.Background(), path); !errors.Is(err, ErrSchemaTooNew) {
		t.Fatalf("expected ErrSchemaTooNew, got %v", err)
	}
}

// TestDataSourceName checks the data source name: a plain path with a "?" is
// refused, a "file:" URI keeps its own parameters and gets the settings
// after them, and a plain path asks for immediate write locks and
// synchronous=FULL.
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
// a unique spec: it writes u1 to users and creates the UNIQUE index by_email
// on its table, failing the test when SQLite refuses.
//
// Time: O(1) | Space: O(1): one document and one index.
func createLegacyUniqueIndex(t *testing.T, store *Store) {
	t.Helper()
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{"email":"a@x"}`}, nil)
	if _, err := store.DB().Exec(`CREATE UNIQUE INDEX "idx_collection_users_by_email" ON "collection_users" (json_extract(payload, '$.email'))`); err != nil {
		t.Fatalf("create legacy unique index: %v", err)
	}
}

// TestLegacyUniqueIndexBlocksUpsertsUntilMigrated checks the bug the
// migration fixes: a legacy UNIQUE index makes a duplicate fail the upsert,
// and so every sync; reopening recreates it as a plain index with the same
// expression, after which the duplicate is recorded as a violation instead.
func TestLegacyUniqueIndexBlocksUpsertsUntilMigrated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(context.Background(), path)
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
	incremental := indexapp.ViolationScope{DocIDs: []string{"u2"}}
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique()}, map[string]string{"u2": `{"email":"a@x"}`}, &incremental)
	got := violations(t, store, "users")
	if len(got) != 1 || got[0].key != `["a@x"]` || got[0].docs != `["u1","u2"]` {
		t.Fatalf("expected the duplicate to be recorded, got %+v", got)
	}
}

// TestOpenRemigratesUniqueIndexesCreatedByOlderBinaries checks that a
// sidecar already at the current version is migrated again when an older
// binary sharing it created a UNIQUE index for a spec, and that a UNIQUE
// index the user created stays unique.
func TestOpenRemigratesUniqueIndexesCreatedByOlderBinaries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	store, err := Open(context.Background(), path)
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

// TestEnsureIndexesRebuildsOnlyChangedDefinitions checks that an index is
// rebuilt only when its statement changes: the same fields, unique or not,
// keep the index (same root page), and edited fields rebuild it. A rebuild
// on every sync would sort the whole table each time.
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

// TestUniqueViolationsAreTrackedIncrementally checks that incremental
// refreshes, which name only the documents that changed, keep the recorded
// violations exact: a key that gains a document keeps its detected_at, a
// key whose documents move away or are deleted is resolved, and missing or
// null keys never collide.
func TestUniqueViolationsAreTrackedIncrementally(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	specs := []domain.IndexSpec{emailUnique()}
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

	// A third document joins the collision: detected_at is kept. A new
	// detection would read the wall clock, so the clock must first move past
	// the time recorded, however coarse its steps are.
	for time.Now().UnixNano() <= detectedAt {
		time.Sleep(50 * time.Microsecond)
	}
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

// TestUniqueViolationsCompositeKeysAndSpecChanges checks that a composite
// key collides only when every field matches and none is missing, and that
// a full refresh prunes the violations of a spec that is no longer unique.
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

// TestResetClearsUniqueViolations checks that a reset empties
// ledger_index_violations along with the rest, so a rebuild starts from no
// recorded duplicate.
func TestResetClearsUniqueViolations(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	full := indexapp.ViolationScope{Full: true}
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique()}, map[string]string{"u1": `{"email":"a"}`, "u2": `{"email":"a"}`}, &full)
	if err := store.Reset(context.Background()); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if count, err := store.UniqueViolationCount(context.Background()); err != nil || count != 0 {
		t.Fatalf("expected no violations after reset, got %d (%v)", count, err)
	}
}

// TestDuplicateDetectionUsesTheExpressionIndex checks, through EXPLAIN QUERY
// PLAN, that the duplicate detection of both scopes reads the expression
// index of the spec and never scans the table, which keeps a refresh cheap
// on a large collection.
func TestDuplicateDetectionUsesTheExpressionIndex(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{})
	writeDocs(t, store, "users", []domain.IndexSpec{emailUnique()}, map[string]string{"u1": `{"email":"a"}`}, nil)
	for _, scope := range []indexapp.ViolationScope{{Full: true}, {DocIDs: []string{"u1"}}} {
		query, args, err := duplicateKeysQuery("users", "collection_users", emailUnique(), scope)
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
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c2"}); err != nil {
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

// openReader opens the database like an external reader (a desktop app,
// sqlite3): a separate connection without busy_timeout. Unlike
// openSnapshotTestDB of snapshot_test.go it opens the plain path, as such a
// reader does. The database closes when the test ends; a failure to open
// fails the test.
//
// Time: O(1) | Space: O(1): sql.Open connects lazily.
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

// holdReadSnapshot begins a read transaction on a connection of reader and
// runs query in it, so that the connection holds a read snapshot (WAL) or a
// shared lock (rollback journal) until the test commits or closes it. The
// connection closes when the test ends; any error fails the test.
//
// Time: O(q) | Space: O(1), where q is the cost of query.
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

// TestWriterWaitsForAConcurrentWriter checks that Begin waits for another
// connection that holds the write lock, thanks to the busy timeout and the
// immediate lock, instead of failing at once with SQLITE_BUSY: two syncs, or
// a sync and a checkpoint, queue instead of failing.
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
	if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c1"}); err != nil {
		t.Fatalf("set state: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	testutil.Receive(t, "the commit of the other writer", released)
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

// sdkGetIndexed reads a document the way the SDK's GetIndexed does
// (pkg/ledgerdbsdk/index.go: its SQL on TableNameForCollection's table and
// its scan, copied here), the oracle ReadDoc is compared with. It returns
// found=false where GetIndexed returns ErrNotFound, and every other error as
// GetIndexed returns it.
//
// Time: O(log r + p) | Space: O(p), where r is the number of rows of the
// table and p the size of the payload.
func sdkGetIndexed(ctx context.Context, db *sql.DB, collection, docID string) (indexapp.DocRecord, bool, error) {
	stmt := fmt.Sprintf(
		`SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted FROM %s WHERE doc_id = ?`,
		QuoteIdent(TableNameForCollection(collection)),
	)
	var (
		record        indexapp.DocRecord
		payload       []byte
		schemaVersion sql.NullString
		deleted       int
	)
	err := db.QueryRowContext(ctx, stmt, docID).Scan(&record.DocID, &payload, &record.TxHash, &record.TxID,
		&record.Op, &schemaVersion, &record.UpdatedAt, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return indexapp.DocRecord{}, false, nil
	}
	if err != nil {
		return indexapp.DocRecord{}, false, err
	}
	record.Payload, record.SchemaVersion, record.Deleted = payload, schemaVersion.String, deleted == 1
	return record, true, nil
}

// TestReadDocReadsWhatGetIndexedReads checks ReadDoc against the SDK's read
// (sdkGetIndexed) on every kind of row: a live document with a schema
// version, a deleted one (NULL payload), rows another tool wrote with a
// NULL schema version (GetDoc refuses it, the SDK reads "") or a TEXT
// payload, a missing document, a collection without a table (SQLite's error,
// as it is), a closed store and a cancelled context. Where the SDK's SQL
// would read another collection's table, for a collection whose table has a
// suffix, ReadDoc reads the table the registry records.
func TestReadDocReadsWhatGetIndexedReads(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	ctx := context.Background()
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for _, c := range []string{"users", "Users"} {
			if _, err := tx.EnsureCollection(ctx, c); err != nil {
				t.Errorf("EnsureCollection(%s): %v", c, err)
			}
		}
		for _, w := range []struct {
			collection string
			record     indexapp.DocRecord
		}{
			{"users", indexapp.DocRecord{DocID: "live", Payload: []byte(`{"a":1}`), TxHash: "h1", TxID: "t1", Op: "put", SchemaVersion: "sha256:0123456789abcdef", UpdatedAt: 1700000000000000001}},
			{"users", indexapp.DocRecord{DocID: "gone", TxHash: "h2", TxID: "t2", Op: "delete", UpdatedAt: 2, Deleted: true}},
			{"users", indexapp.DocRecord{DocID: "null-version", Payload: []byte(`{"b":2}`), TxHash: "h3", TxID: "t3", Op: "patch", SchemaVersion: "v1", UpdatedAt: 3}},
			{"users", indexapp.DocRecord{DocID: "text-payload", Payload: []byte(`{"c":3}`), TxHash: "h4", TxID: "t4", Op: "merge", UpdatedAt: 4}},
			{"Users", indexapp.DocRecord{DocID: "live", Payload: []byte(`{"from":"Users"}`), TxHash: "h5", TxID: "t5", Op: "put", UpdatedAt: 5}},
		} {
			if err := tx.UpsertDoc(ctx, w.collection, w.record); err != nil {
				t.Errorf("UpsertDoc(%s/%s): %v", w.collection, w.record.DocID, err)
			}
		}
	})
	for _, stmt := range []string{
		`UPDATE collection_users SET schema_version = NULL WHERE doc_id = 'null-version'`,
		`UPDATE collection_users SET payload = CAST(payload AS TEXT) WHERE doc_id = 'text-payload'`,
	} {
		if _, err := store.DB().Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	for _, id := range [][2]string{{"users", "live"}, {"users", "gone"}, {"users", "null-version"}, {"users", "text-payload"}, {"users", "missing"}, {"ghost", "x"}} {
		want, wantFound, wantErr := sdkGetIndexed(ctx, store.DB(), id[0], id[1])
		got, found, err := store.ReadDoc(ctx, id[0], id[1])
		if !reflect.DeepEqual(got, want) || found != wantFound || fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Errorf("ReadDoc(%s/%s) = %+v, %v, %v; GetIndexed reads %+v, %v, %v", id[0], id[1], got, found, err, want, wantFound, wantErr)
		}
	}
	// What those semantics are, for the cases where they differ from GetDoc's.
	for _, tc := range []struct {
		id   string
		want indexapp.DocRecord
	}{
		{"gone", indexapp.DocRecord{DocID: "gone", TxHash: "h2", TxID: "t2", Op: "delete", UpdatedAt: 2, Deleted: true}},
		{"null-version", indexapp.DocRecord{DocID: "null-version", Payload: []byte(`{"b":2}`), TxHash: "h3", TxID: "t3", Op: "patch", UpdatedAt: 3}},
		{"text-payload", indexapp.DocRecord{DocID: "text-payload", Payload: []byte(`{"c":3}`), TxHash: "h4", TxID: "t4", Op: "merge", UpdatedAt: 4}},
	} {
		if got, found, err := store.ReadDoc(ctx, "users", tc.id); err != nil || !found || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ReadDoc(users/%s) = %+v, %v, %v; want %+v", tc.id, got, found, err, tc.want)
		}
	}
	if _, _, err := store.ReadDoc(ctx, "ghost", "x"); err == nil || err.Error() != "SQL logic error: no such table: collection_ghost (1)" {
		t.Errorf("ReadDoc of a collection without a table = %v", err)
	}
	if got, found, err := store.ReadDoc(ctx, "Users", "live"); err != nil || !found || string(got.Payload) != `{"from":"Users"}` {
		t.Errorf("ReadDoc(Users/live) = %s, %v, %v; want the row of the suffixed table", got.Payload, found, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, wantErr := sdkGetIndexed(cancelled, store.DB(), "users", "live")
	if _, _, err := store.ReadDoc(cancelled, "users", "live"); !errors.Is(err, context.Canceled) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
		t.Errorf("ReadDoc with a cancelled context = %v; GetIndexed returns %v", err, wantErr)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, _, wantErr = sdkGetIndexed(ctx, store.DB(), "users", "live")
	if _, _, err := store.ReadDoc(ctx, "users", "live"); err == nil || err.Error() != "sql: database is closed" || fmt.Sprint(err) != fmt.Sprint(wantErr) {
		t.Errorf("ReadDoc on a closed store = %v; GetIndexed returns %v", err, wantErr)
	}
}

// readDocFill registers collections, in order, and writes each one a document
// "d" whose payload names the collection, in one transaction of store. The
// order decides which of two names that differ only in case gets the plain
// table and which the suffixed one.
//
// Time: O(c) | Space: O(1), where c is len(collections): one transaction.
func readDocFill(t *testing.T, store *Store, collections ...string) {
	t.Helper()
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for _, c := range collections {
			if _, err := tx.EnsureCollection(ctx, c); err != nil {
				t.Errorf("EnsureCollection(%s): %v", c, err)
			}
			record := indexapp.DocRecord{DocID: "d", Payload: []byte(`{"of":"` + c + `"}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}
			if err := tx.UpsertDoc(ctx, c, record); err != nil {
				t.Errorf("UpsertDoc(%s/d): %v", c, err)
			}
		}
	})
}

// keptReaders returns how many statements ReadDoc keeps prepared in store.
func keptReaders(store *Store) int {
	store.readers.mu.Lock()
	defer store.readers.mu.Unlock()
	return len(store.readers.readers)
}

// readDocOwn checks that ReadDoc gives each of collections its own document
// "d", the one readDocFill wrote it.
func readDocOwn(t *testing.T, store *Store, when string, collections ...string) {
	t.Helper()
	for _, c := range collections {
		got, found, err := store.ReadDoc(context.Background(), c, "d")
		if want := `{"of":"` + c + `"}`; err != nil || !found || string(got.Payload) != want {
			t.Errorf("%s: ReadDoc(%s/d) = %s, %v, %v; want %s", when, c, got.Payload, found, err, want)
		}
	}
}

// TestReadDocFollowsTheRegistryWhenTablesChangeHands checks the statements
// ReadDoc keeps prepared against the case they must never get wrong: two
// collections whose names differ only in case swap tables. SQLite takes
// "collection_users" and "collection_Users" for one table, so a statement
// prepared while "users" owned it would, after a rebuild that registered
// "Users" first, read the rows of the other collection. Each read must ask
// the registry in the same statement, whether the rebuild went through this
// Store (Reset drops the statements) or through another handle of the file,
// as another process does (the statements stay, and must still answer
// right).
func TestReadDocFollowsTheRegistryWhenTablesChangeHands(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	store := openTestStore(t, path, OpenOptions{Fast: true})

	readDocFill(t, store, "users", "Users")
	readDocOwn(t, store, "users registered first", "users", "Users")
	readDocOwn(t, store, "read again, statements kept", "users", "Users")
	kept := keptReaders(store)
	if kept != 2 {
		t.Fatalf("ReadDoc keeps %d statements after reading 2 collections, want 2", kept)
	}

	// A rebuild through this Store, in the other order.
	if err := store.Reset(ctx); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	kept = keptReaders(store)
	if kept != 0 {
		t.Fatalf("Reset left %d statements of dropped tables", kept)
	}
	if _, _, err := store.ReadDoc(ctx, "users", "d"); err == nil || err.Error() != "SQL logic error: no such table: collection_users (1)" {
		t.Fatalf("ReadDoc after Reset = %v; want SQLite's error for a collection without a table", err)
	}
	readDocFill(t, store, "Users", "users")
	readDocOwn(t, store, "Users registered first", "users", "Users")

	// A rebuild through another handle, back in the first order: the
	// statements of this Store were prepared for the tables as they were.
	other := openTestStore(t, path, OpenOptions{Fast: true})
	if err := other.Reset(ctx); err != nil {
		t.Fatalf("Reset through another handle: %v", err)
	}
	if got, found, err := store.ReadDoc(ctx, "users", "d"); err == nil || found {
		t.Fatalf("ReadDoc after another handle reset the sidecar = %s, %v, %v; want an error", got.Payload, found, err)
	}
	readDocFill(t, other, "users", "Users")
	readDocOwn(t, store, "rebuilt by another handle", "users", "Users")
	readDocOwn(t, other, "the other handle", "users", "Users")
	if _, found, err := store.ReadDoc(ctx, "users", "absent"); err != nil || found {
		t.Fatalf("ReadDoc of a missing document = %v, %v; want not found", found, err)
	}
}

// TestReadDocOfOddNames checks the collections whose names could break the
// statement ReadDoc prepares, which holds them as SQL literals: a collection
// called "registry", whose derived name is the registry table itself, so
// that the first statement does not compile and the registry names the
// table to read; names with quotes and with SQL in them, which must not
// change the statement; a name with a NUL byte, which no table can have and
// which must fail as a collection without a table, not cut the statement;
// and a collection the registry does not know, in another case than the one
// it knows, which SQLite takes for the table of the one it knows and which
// must fail as a collection without a table, not read that table.
func TestReadDocOfOddNames(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	odd := []string{"registry", `it's "odd"`, "a'); DROP TABLE collection_registry; --"}
	readDocFill(t, store, append([]string{"plain"}, odd...)...)
	for range 2 { // the second pass runs the statements the first kept
		readDocOwn(t, store, "odd names", append([]string{"plain"}, odd...)...)
	}
	if n := queryInt(t, store.DB(), "SELECT COUNT(*) FROM collection_registry"); n != len(odd)+1 {
		t.Fatalf("the registry holds %d collections after the reads, want %d", n, len(odd)+1)
	}
	if got, found, err := store.ReadDoc(ctx, "plain\x00'; DROP TABLE collection_plain; --", "d"); err == nil || found {
		t.Fatalf("ReadDoc of a name with a NUL byte = %s, %v, %v; want an error", got.Payload, found, err)
	}
	readDocOwn(t, store, "after the name with a NUL byte", "plain")
	got, found, err := store.ReadDoc(ctx, "PLAIN", "d")
	if err == nil || found || got.Payload != nil || err.Error() != "SQL logic error: no such table: collection_PLAIN (1)" {
		t.Fatalf("ReadDoc(PLAIN/d) = %s, %v, %v; want the error of a collection without a table, not the row of collection_plain", got.Payload, found, err)
	}
	readDocOwn(t, store, "after the name in another case", "plain")
}

// TestReadDocNeverReadsAnotherCollectionsTable checks the reads of a
// collection the registry does not know, whose derived table name SQLite
// resolves to a table all the same. Another collection's table is never
// read: not the one of a collection whose name differs only in letter case
// (SQLite compares names ignoring case), and not the suffixed table of a
// collection, whose name is the derived name of another. Such a read fails
// as the read of any collection without a table does, and keeps no
// statement. A table the registry gives to no one, which no release ever
// wrote (each registers a collection in the transaction that creates its
// table), is no collection's either, under any spelling of its name: reads
// used to adopt one under its exact name while a sync took that name for
// taken and gave the collection another table.
func TestReadDocNeverReadsAnotherCollectionsTable(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	noTable := func(collection string) {
		t.Helper()
		_, _, ghostErr := store.ReadDoc(ctx, "ghost", "d")
		want := strings.Replace(fmt.Sprint(ghostErr), "collection_ghost", TableNameForCollection(collection), 1)
		got, found, err := store.ReadDoc(ctx, collection, "d")
		if err == nil || found || !reflect.DeepEqual(got, indexapp.DocRecord{}) || err.Error() != want {
			t.Errorf("ReadDoc(%s/d) = %s, %v, %v; want the error of a collection without a table: %s", collection, got.Payload, found, err, want)
		}
	}

	// A name in another letter case than a registered one.
	readDocFill(t, store, "plain")
	for _, spelling := range []string{"PLAIN", "Plain", "plaiN"} {
		noTable(spelling)
	}
	readDocOwn(t, store, "after its other spellings", "plain")
	kept := keptReaders(store)
	if kept != 1 {
		t.Errorf("ReadDoc keeps %d statements, want the one of the collection it read", kept)
	}

	// The suffixed table of "x", registered after "X" took the plain name:
	// its name is what a collection called "x_<suffix>" derives.
	readDocFill(t, store, "X", "x")
	suffixed := queryString(t, store.DB(), "SELECT table_name FROM collection_registry WHERE collection = 'x'")
	if suffixed == TableNameForCollection("x") {
		t.Fatalf("the table of x has no suffix: %s", suffixed)
	}
	noTable(strings.TrimPrefix(suffixed, "collection_"))
	readDocOwn(t, store, "after the read of its table's name", "x", "X")

	// A table the registry does not know: reads and writes agree that it
	// is no collection's. A sync of that collection then gets a table of its
	// own, which the reads follow.
	if _, err := store.DB().Exec(fmt.Sprintf(collectionTableDDL, QuoteIdent("collection_legacy"))); err != nil {
		t.Fatalf("create the legacy table: %v", err)
	}
	if _, err := store.DB().Exec(`INSERT INTO collection_legacy VALUES ('d', CAST('{"of":"another tool"}' AS BLOB), 'h', 't', 'put', NULL, 1, 0)`); err != nil {
		t.Fatalf("fill the legacy table: %v", err)
	}
	for range 2 { // a second read finds no statement kept by the first
		noTable("legacy")
	}
	noTable("LEGACY")
	noTable("Legacy")
	if kept := keptReaders(store); kept != 3 {
		t.Errorf("ReadDoc keeps %d statements, want those of plain, X and x", kept)
	}
	readDocFill(t, store, "legacy")
	if table := queryString(t, store.DB(), "SELECT table_name FROM collection_registry WHERE collection = 'legacy'"); table == "collection_legacy" {
		t.Fatalf("the sync registered the table it did not make: %s", table)
	}
	readDocOwn(t, store, "once a sync registered it", "legacy")
	noTable("LEGACY")
}

// TestReadDocKeepsABoundedNumberOfStatements checks the bound of the
// statements ReadDoc keeps: a caller that reads more collections than
// maxReaders does not grow the map past the bound, and every read still
// answers, with the document of its own collection. (The collections were
// one name in as many letter cases, which SQLite takes for one table, while
// ReadDoc read that table for a collection the sidecar did not hold.)
func TestReadDocKeepsABoundedNumberOfStatements(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	names := make([]string, maxReaders+40)
	for i := range names {
		names[i] = "c" + strconv.Itoa(i)
	}
	readDocFill(t, store, names...)
	for _, name := range names {
		got, found, err := store.ReadDoc(ctx, name, "d")
		if err != nil || !found || string(got.Payload) != `{"of":"`+name+`"}` {
			t.Fatalf("ReadDoc(%s/d) = %s, %v, %v", name, got.Payload, found, err)
		}
	}
	kept := keptReaders(store)
	if kept != maxReaders {
		t.Fatalf("ReadDoc keeps %d statements after %d collections, want the bound, %d", kept, len(names), maxReaders)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if kept := keptReaders(store); kept != 0 {
		t.Fatalf("Close left %d statements", kept)
	}
}

// TestReadDocConcurrentWithResetAndClose runs readers of two collections
// while the sidecar is reset and refilled, then closed, under the race
// detector: a read finds its own document, or none, or fails, but never the
// document of the other collection, and nothing races on the statements the
// reads share.
func TestReadDocConcurrentWithResetAndClose(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	readDocFill(t, store, "users", "Users")

	stop := make(chan struct{})
	done := make(chan error, 4)
	for reader := range 4 {
		go func() {
			collection := []string{"users", "Users"}[reader%2]
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				got, found, err := store.ReadDoc(ctx, collection, "d")
				if err == nil && found && string(got.Payload) != `{"of":"`+collection+`"}` {
					done <- fmt.Errorf("ReadDoc(%s/d) read %s", collection, got.Payload)
					return
				}
			}
		}()
	}
	for round := range 6 {
		if err := store.Reset(ctx); err != nil {
			t.Errorf("Reset: %v", err)
		}
		order := [][]string{{"users", "Users"}, {"Users", "users"}}[round%2]
		readDocFill(t, store, order...)
	}
	_ = store.Close()
	close(stop)
	for range 4 {
		if err := testutil.Receive(t, "the end of every reader", done); err != nil {
			t.Error(err)
		}
	}
}
