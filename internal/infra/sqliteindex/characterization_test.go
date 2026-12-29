package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of the SQLite sidecar at the adapter's own API.
// External tools read the sidecar file directly, so its tables, columns,
// names and row contents are a contract; these tests pin them, together with
// the connection settings and the errors of the store, as they are today.

// charSchemaDump renders sqlite_master, one object per line, as
// type|name|table|"statement". The statement is quoted so that its
// whitespace shows: SQLite keeps the text of a CREATE statement exactly as it
// was sent, line breaks and indentation included. Tables come before
// indexes, each by name; an automatic index shows as "(automatic)". A
// failed read fails the test.
//
// Time: O(m) | Space: O(m), where m is the size of sqlite_master.
func charSchemaDump(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query(`SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type DESC, name`)
	if err != nil {
		t.Fatalf("read sqlite_master: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out strings.Builder
	for rows.Next() {
		var kind, name, table string
		var stmt sql.NullString
		if err := rows.Scan(&kind, &name, &table, &stmt); err != nil {
			t.Fatalf("scan sqlite_master: %v", err)
		}
		text := "(automatic)"
		if stmt.Valid {
			text = fmt.Sprintf("%q", stmt.String)
		}
		fmt.Fprintf(&out, "%s|%s|%s|%s\n", kind, name, table, text)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read sqlite_master: %v", err)
	}
	return out.String()
}

// charColumns renders the columns of a table as
// cid|name|type|notnull|default|pk, one per line, "-" for no default. A
// failed read fails the test.
//
// Time: O(c) | Space: O(c), where c is the number of columns of table.
func charColumns(t *testing.T, db *sql.DB, table string) string {
	t.Helper()
	rows, err := db.Query(`SELECT cid, name, type, "notnull", dflt_value, pk FROM pragma_table_info(?) ORDER BY cid`, table)
	if err != nil {
		t.Fatalf("table_info(%s): %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	var out strings.Builder
	for rows.Next() {
		var cid, notNull, pk int
		var name, kind string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &kind, &notNull, &dflt, &pk); err != nil {
			t.Fatalf("scan table_info(%s): %v", table, err)
		}
		def := "-"
		if dflt.Valid {
			def = dflt.String
		}
		fmt.Fprintf(&out, "%d|%s|%s|%d|%s|%d\n", cid, name, kind, notNull, def, pk)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("table_info(%s): %v", table, err)
	}
	return out.String()
}

// charRows renders the rows of a query, one per line, columns joined by "|".
// NULL shows as NULL and a blob as its text. A failed query fails the test.
//
// Time: O(v) | Space: O(v), plus the cost of the query, where v is the size
// of the values it returns.
func charRows(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	var out strings.Builder
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		for i, value := range values {
			if i > 0 {
				out.WriteByte('|')
			}
			switch v := value.(type) {
			case nil:
				out.WriteString("NULL")
			case []byte:
				out.Write(v)
			default:
				fmt.Fprint(&out, v)
			}
		}
		out.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return out.String()
}

// charEqualText compares two texts, got and want, of what and fails the
// test with the first line that differs, and then the whole text got, which
// reads better than two long texts side by side.
//
// Time: O(n) | Space: O(n), where n is the length of the texts.
func charEqualText(t *testing.T, what, got, want string) {
	t.Helper()
	if got == want {
		return
	}
	gotLines, wantLines := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(gotLines) || i < len(wantLines); i++ {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			t.Fatalf("%s differs at line %d:\n got: %s\nwant: %s\n\nfull text:\n%s", what, i+1, g, w, got)
		}
	}
	t.Fatalf("%s differs:\n%s", what, got)
}

// charMergeDumps puts the lines of several schema dumps in the order
// charSchemaDump lists them: tables before indexes, each by name.
//
// Time: O(n·log l) | Space: O(n), where l is the number of lines and n the
// total length of the dumps.
func charMergeDumps(dumps ...string) string {
	var lines []string
	for _, dump := range dumps {
		for _, line := range strings.SplitAfter(dump, "\n") {
			if line != "" {
				lines = append(lines, line)
			}
		}
	}
	sort.SliceStable(lines, func(i, j int) bool {
		a, b := strings.SplitN(lines[i], "|", 3), strings.SplitN(lines[j], "|", 3)
		if a[0] != b[0] {
			return a[0] > b[0]
		}
		return a[1] < b[1]
	})
	return strings.Join(lines, "")
}

// charOpen opens a new sidecar with the default, durable settings in a
// temporary directory of the test, and returns it, closed when the test
// ends, with its path.
//
// Time: O(1) | Space: O(1): a new sidecar takes a fixed number of
// statements.
func charOpen(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	return openTestStore(t, path, OpenOptions{}), path
}

// charTx runs fn in one committed transaction. When fn reported a failure
// through t, the transaction is rolled back and the test stops; a failure to
// begin or to commit fails the test too.
//
// Time: O(1) | Space: O(1), plus what fn costs: one SQLite transaction.
func charTx(t *testing.T, store *Store, fn func(ctx context.Context, tx indexapp.StoreTx)) {
	t.Helper()
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	fn(ctx, tx)
	if t.Failed() {
		_ = tx.Rollback()
		t.FailNow()
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// charFreshSchema is sqlite_master of a sidecar that has just been created.
const charFreshSchema = `table|collection_registry|collection_registry|"CREATE TABLE collection_registry (\n\t\t\tcollection TEXT PRIMARY KEY,\n\t\t\ttable_name TEXT NOT NULL UNIQUE\n\t\t)"
table|ledger_index_meta|ledger_index_meta|"CREATE TABLE ledger_index_meta (\n\t\t\tkey TEXT PRIMARY KEY,\n\t\t\tvalue TEXT NOT NULL\n\t\t) WITHOUT ROWID\n\t"
table|ledger_index_state|ledger_index_state|"CREATE TABLE ledger_index_state (\n\t\t\tid INTEGER PRIMARY KEY CHECK (id = 1),\n\t\t\tlast_commit TEXT NOT NULL DEFAULT '',\n\t\t\tlast_state_tree TEXT NOT NULL DEFAULT ''\n\t\t)"
table|ledger_index_violations|ledger_index_violations|"CREATE TABLE ledger_index_violations (\n\t\t\tcollection TEXT NOT NULL,\n\t\t\tindex_name TEXT NOT NULL,\n\t\t\tkey_json TEXT NOT NULL,\n\t\t\tdoc_ids_json TEXT NOT NULL,\n\t\t\tdetected_at INTEGER NOT NULL,\n\t\t\tPRIMARY KEY (collection, index_name, key_json)\n\t\t) WITHOUT ROWID\n\t"
index|sqlite_autoindex_collection_registry_1|collection_registry|(automatic)
index|sqlite_autoindex_collection_registry_2|collection_registry|(automatic)
`

// TestCharFreshSidecarSchema pins the schema of a new sidecar in two ways.
// The first is sqlite_master as a golden text: the four tables, the two
// automatic indexes of the registry, and the CREATE statements exactly as
// SQLite stored them, which is what `.schema` prints. That text includes the
// indentation of the statements in the Go source, so re-indenting or moving
// them changes it; the second check says whether such a change is only
// cosmetic. It lists every column with its type, NOT NULL flag, default and
// primary key position, which is what readers of the tables depend on. The
// test also pins the rows a new sidecar starts with and the version marker.
func TestCharFreshSidecarSchema(t *testing.T) {
	store, _ := charOpen(t)
	db := store.DB()
	charEqualText(t, "sqlite_master of a fresh sidecar", charSchemaDump(t, db), charFreshSchema)

	for table, want := range map[string]string{
		"ledger_index_state":      "0|id|INTEGER|0|-|1\n1|last_commit|TEXT|1|''|0\n2|last_state_tree|TEXT|1|''|0\n",
		"collection_registry":     "0|collection|TEXT|0|-|1\n1|table_name|TEXT|1|-|0\n",
		"ledger_index_meta":       "0|key|TEXT|1|-|1\n1|value|TEXT|1|-|0\n",
		"ledger_index_violations": "0|collection|TEXT|1|-|1\n1|index_name|TEXT|1|-|2\n2|key_json|TEXT|1|-|3\n3|doc_ids_json|TEXT|1|-|0\n4|detected_at|INTEGER|1|-|0\n",
	} {
		charEqualText(t, "columns of "+table, charColumns(t, db, table), want)
	}

	if SchemaVersion != 2 {
		t.Fatalf("SchemaVersion = %d", SchemaVersion)
	}
	charEqualText(t, "ledger_index_meta", charRows(t, db, "SELECT key, value, typeof(value) FROM ledger_index_meta"), "schema_version|2|text\n")
	charEqualText(t, "ledger_index_state", charRows(t, db, "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1||\n")
	for _, table := range []string{"collection_registry", "ledger_index_violations"} {
		if n := queryInt(t, db, "SELECT COUNT(*) FROM "+table); n != 0 {
			t.Fatalf("%s starts with %d row(s)", table, n)
		}
	}
	// The version lives in ledger_index_meta; SQLite's own header fields are
	// left at zero.
	for _, pragma := range []string{"user_version", "application_id"} {
		if got := queryString(t, db, "PRAGMA "+pragma); got != "0" {
			t.Fatalf("PRAGMA %s = %s", pragma, got)
		}
	}
}

// TestCharConnectionSettings pins how the sidecar is opened: the exact data
// source name, whose _pragma parameters run on every new connection, and
// the settings a connection then reports. Both modes use WAL, a busy
// timeout of five seconds, foreign keys, a 64 MiB limit on the WAL file and
// immediate write locks; they differ in synchronous (FULL or NORMAL) and,
// for the fast mode, in the temp store and the cache size. The pool holds a
// single connection. Readers of a live sidecar and concurrent syncs rely on
// these settings; a refactor that sets them with PRAGMA statements after
// opening would lose them when the pool replaces its connection.
func TestCharConnectionSettings(t *testing.T) {
	for _, tc := range []struct {
		path string
		opts OpenOptions
		want string
	}{
		{"/data/index.db", OpenOptions{},
			"/data/index.db?_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28FULL%29&_txlock=immediate"},
		{"/data/index.db", OpenOptions{Fast: true},
			"/data/index.db?_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28NORMAL%29&_pragma=temp_store%28MEMORY%29&_pragma=cache_size%28-20000%29&_txlock=immediate"},
		{`C:\data\my index.db`, OpenOptions{},
			`C:\data\my index.db?_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28FULL%29&_txlock=immediate`},
		{":memory:", OpenOptions{},
			":memory:?_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28FULL%29&_txlock=immediate"},
		{"file:/data/index.db", OpenOptions{},
			"file:/data/index.db?_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28FULL%29&_txlock=immediate"},
		{"file:/data/index.db?mode=rwc&cache=private", OpenOptions{},
			"file:/data/index.db?mode=rwc&cache=private&_pragma=busy_timeout%285000%29&_pragma=journal_mode%28WAL%29&_pragma=journal_size_limit%2867108864%29&_pragma=foreign_keys%281%29&_pragma=synchronous%28FULL%29&_txlock=immediate"},
	} {
		got, err := dataSourceName(tc.path, tc.opts)
		if err != nil || got != tc.want {
			t.Errorf("dataSourceName(%q, %+v):\n got %s (%v)\nwant %s", tc.path, tc.opts, got, err, tc.want)
		}
	}

	for _, tc := range []struct {
		opts OpenOptions
		want map[string]string
	}{
		{OpenOptions{}, map[string]string{"journal_mode": "wal", "busy_timeout": "5000", "foreign_keys": "1", "journal_size_limit": "67108864",
			"synchronous": "2", "temp_store": "0", "cache_size": "-2000"}},
		{OpenOptions{Fast: true}, map[string]string{"journal_mode": "wal", "busy_timeout": "5000", "foreign_keys": "1", "journal_size_limit": "67108864",
			"synchronous": "1", "temp_store": "2", "cache_size": "-20000"}},
	} {
		store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), tc.opts)
		for pragma, want := range tc.want {
			if got := queryString(t, store.DB(), "PRAGMA "+pragma); got != want {
				t.Errorf("%+v: PRAGMA %s = %s, want %s", tc.opts, pragma, got, want)
			}
		}
		if got := store.DB().Stats().MaxOpenConnections; got != 1 {
			t.Errorf("%+v: the pool allows %d connections, want 1", tc.opts, got)
		}
	}
}

// TestCharOpenPathRules pins what Open does with its path before SQLite
// sees it. An empty path is refused. A plain path with a "?" is refused,
// because the driver would cut it there and open another file, and nothing
// is created on the way. The missing directories of a plain path are
// created; a "file:" URI is passed on as it is, so its directory must exist;
// and ":memory:" opens a private in-memory sidecar without touching the
// disk.
func TestCharOpenPathRules(t *testing.T) {
	// Whatever Open creates beyond the paths it is given would land in the
	// working directory: make that an empty directory of the test.
	work := t.TempDir()
	t.Chdir(work)
	for _, path := range []string{"", " ", "\t\n"} {
		if store, err := Open(context.Background(), path); err == nil || err.Error() != "sqlite path required" || store != nil {
			t.Errorf("Open(%q) = %v, %v", path, store, err)
		}
	}

	dir := t.TempDir()
	questionable := filepath.Join(dir, "a?b", "index.db")
	store, err := Open(context.Background(), questionable)
	if err == nil || err.Error() != "sqlite path must not contain '?': "+questionable || store != nil {
		t.Fatalf("Open of a path with '?' = %v, %v", store, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("a refused path left %v behind (%v)", entries, err)
	}

	nested := filepath.Join(dir, "one", "two", "index.db")
	created := openTestStore(t, nested, OpenOptions{})
	if _, err := os.Stat(nested); err != nil {
		t.Fatalf("Open did not create the sidecar and its directories: %v", err)
	}
	if err := created.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A URI: no directory is created for it.
	missingDir := filepath.Join(dir, "uri dir")
	if store, err := Open(context.Background(), fileURI(filepath.Join(missingDir, "index.db"), url.Values{"mode": {"rwc"}})); err == nil || !strings.HasPrefix(err.Error(), "open sqlite index: ") || store != nil {
		t.Fatalf("Open of a URI in a missing directory = %v, %v", store, err)
	}
	if _, err := os.Stat(missingDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open created the directory of a URI: %v", err)
	}
	viaURI, err := Open(context.Background(), fileURI(filepath.Join(dir, "by uri.db"), url.Values{"mode": {"rwc"}}))
	if err != nil {
		t.Fatalf("Open of a URI: %v", err)
	}
	if mode := queryString(t, viaURI.DB(), "PRAGMA journal_mode"); mode != "wal" {
		t.Fatalf("a sidecar opened by URI uses journal mode %s", mode)
	}
	if err := viaURI.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "by uri.db")); err != nil {
		t.Fatalf("the URI did not open the file it names: %v", err)
	}

	// In memory: nothing appears on disk.
	memory, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}
	charTx(t, memory, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c1"}); err != nil {
			t.Errorf("set state: %v", err)
		}
	})
	if state, err := memory.GetState(context.Background()); err != nil || state.LastCommit != "c1" {
		t.Fatalf("in-memory state = %+v, %v", state, err)
	}
	if mode := queryString(t, memory.DB(), "PRAGMA journal_mode"); mode != "memory" {
		t.Fatalf("an in-memory sidecar uses journal mode %s", mode)
	}
	if err := memory.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if entries, err := os.ReadDir(work); err != nil || len(entries) != 0 {
		t.Fatalf("Open left %v in the working directory (%v)", entries, err)
	}
}

// TestCharCollectionTableSchema pins what the first document of a
// collection creates: a table named collection_<name> with the eight
// columns below, its automatic primary key index, one row in the registry,
// and for every index spec a plain (never UNIQUE) index named
// idx_collection_<name>_<spec> over json_extract expressions of the payload.
// As for the base tables, the golden text is what SQLite stored and the
// column list is what readers depend on. Ensuring the collection again
// changes nothing.
func TestCharCollectionTableSchema(t *testing.T) {
	store, _ := charOpen(t)
	specs := []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org_status", Fields: []string{"org_id", "status"}},
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for range 2 {
			if table, err := tx.EnsureCollection(ctx, "users"); err != nil || table != "collection_users" {
				t.Errorf("EnsureCollection = %q, %v", table, err)
			}
			if err := tx.EnsureIndexes(ctx, "users", specs); err != nil {
				t.Errorf("EnsureIndexes: %v", err)
			}
		}
	})
	// A later transaction finds the collection in the registry.
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if table, err := tx.EnsureCollection(ctx, "users"); err != nil || table != "collection_users" {
			t.Errorf("EnsureCollection in a later transaction = %q, %v", table, err)
		}
	})

	const added = `table|collection_users|collection_users|"CREATE TABLE \"collection_users\" (\n\t\t\tdoc_id TEXT PRIMARY KEY,\n\t\t\tpayload BLOB,\n\t\t\ttx_hash TEXT NOT NULL,\n\t\t\ttx_id TEXT NOT NULL,\n\t\t\top TEXT NOT NULL,\n\t\t\tschema_version TEXT,\n\t\t\tupdated_at INTEGER NOT NULL,\n\t\t\tdeleted INTEGER NOT NULL CHECK (deleted IN (0, 1))\n\t\t)"
index|idx_collection_users_by_email|collection_users|"CREATE INDEX \"idx_collection_users_by_email\" ON \"collection_users\" (json_extract(payload, '$.email'))"
index|idx_collection_users_by_org_status|collection_users|"CREATE INDEX \"idx_collection_users_by_org_status\" ON \"collection_users\" (json_extract(payload, '$.org_id'), json_extract(payload, '$.status'))"
index|sqlite_autoindex_collection_users_1|collection_users|(automatic)
`
	charEqualText(t, "sqlite_master with one collection", charSchemaDump(t, store.DB()), charMergeDumps(charFreshSchema, added))

	charEqualText(t, "columns of collection_users", charColumns(t, store.DB(), "collection_users"),
		"0|doc_id|TEXT|0|-|1\n1|payload|BLOB|0|-|0\n2|tx_hash|TEXT|1|-|0\n3|tx_id|TEXT|1|-|0\n4|op|TEXT|1|-|0\n5|schema_version|TEXT|0|-|0\n6|updated_at|INTEGER|1|-|0\n7|deleted|INTEGER|1|-|0\n")
	charEqualText(t, "collection_registry", charRows(t, store.DB(), "SELECT collection, table_name FROM collection_registry"), "users|collection_users\n")
	charEqualText(t, "indexes of collection_users",
		charRows(t, store.DB(), `SELECT name, "unique", origin FROM pragma_index_list('collection_users') ORDER BY name`),
		"idx_collection_users_by_email|0|c\nidx_collection_users_by_org_status|0|c\nsqlite_autoindex_collection_users_1|1|pk\n")
}

// TestCharNamesWithOddCharacters pins the naming rule for collections and
// indexes whose names are not plain identifiers: the name goes into the
// table and index names as it is, and only the SQL text is quoted, so what
// external tools find in sqlite_master and in the registry is
// "collection_" + name and "idx_collection_" + name + "_" + index. Field
// names go into a JSON path the same way, with only the SQL quote escaped,
// so a dot in a field reaches into a nested object. Every such collection
// must work through the whole API.
func TestCharNamesWithOddCharacters(t *testing.T) {
	for name, want := range map[string]string{"users": "collection_users", "my users": "collection_my users", `a"b`: `collection_a"b`, "": "collection_"} {
		if got := TableNameForCollection(name); got != want {
			t.Errorf("TableNameForCollection(%q) = %q, want %q", name, got, want)
		}
	}
	for name, want := range map[string]string{"users": `"users"`, "my users": `"my users"`, `a"b`: `"a""b"`, `""`: `""""""`, "it's": `"it's"`, "": `""`} {
		if got := QuoteIdent(name); got != want {
			t.Errorf("QuoteIdent(%q) = %s, want %s", name, got, want)
		}
	}

	store, _ := charOpen(t)
	spec := domain.IndexSpec{Name: `by "x" y`, Fields: []string{"it's", "address.city", `quo"te`}, Unique: true}
	names := []string{"my users", `a"b`, "it's", "100%", "a;b--", "Üsers-2024.v1", "emoji😀", "collection_registry", "sqlite_x", "select", "tab[le]", "a`b"}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for _, name := range names {
			table, err := tx.EnsureCollection(ctx, name)
			if err != nil || table != "collection_"+name {
				t.Errorf("EnsureCollection(%q) = %q, %v", name, table, err)
				continue
			}
			if err := tx.EnsureIndexes(ctx, name, []domain.IndexSpec{spec}); err != nil {
				t.Errorf("EnsureIndexes(%q): %v", name, err)
			}
			for _, id := range []string{"d1", "d2"} {
				record := indexapp.DocRecord{DocID: id, Payload: []byte(`{"it's":1,"address":{"city":"x"},"quo\"te":true}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}
				if err := tx.UpsertDoc(ctx, name, record); err != nil {
					t.Errorf("UpsertDoc(%q): %v", name, err)
				}
			}
			if err := tx.RefreshUniqueViolations(ctx, name, []domain.IndexSpec{spec}, indexapp.ViolationScope{Full: true}); err != nil {
				t.Errorf("RefreshUniqueViolations(%q): %v", name, err)
			}
			if got, found, err := tx.GetDoc(ctx, name, "d2"); err != nil || !found || got.DocID != "d2" {
				t.Errorf("GetDoc(%q) = %+v, %v, %v", name, got, found, err)
			}
		}
	})

	db := store.DB()
	for _, name := range names {
		table, index := "collection_"+name, "idx_collection_"+name+"_"+spec.Name
		if n := queryInt(t, db, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ? AND tbl_name = ?", table, table); n != 1 {
			t.Errorf("no table named exactly %q", table)
		}
		if n := queryInt(t, db, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ? AND tbl_name = ?", index, table); n != 1 {
			t.Errorf("no index named exactly %q", index)
		}
		if got := queryString(t, db, "SELECT table_name FROM collection_registry WHERE collection = ?", name); got != table {
			t.Errorf("registry maps %q to %q", name, got)
		}
		if n := queryInt(t, db, "SELECT COUNT(*) FROM "+QuoteIdent(table)); n != 2 {
			t.Errorf("%q holds %d rows, want 2", table, n)
		}
		// Both documents carry the same key: one violation, keyed by the
		// three extracted values.
		want := `by "x" y|[1,"x",true]|["d1","d2"]` + "\n"
		if got := charRows(t, db, "SELECT index_name, key_json, doc_ids_json FROM ledger_index_violations WHERE collection = ?", name); got != want {
			t.Errorf("violations of %q = %q, want %q", name, got, want)
		}
	}
	wantIndex := `CREATE INDEX "idx_collection_a""b_by ""x"" y" ON "collection_a""b" (json_extract(payload, '$.it''s'), json_extract(payload, '$.address.city'), json_extract(payload, '$.quo"te'))`
	if got := queryString(t, db, `SELECT sql FROM sqlite_master WHERE name = 'idx_collection_a"b_by "x" y'`); got != wantIndex {
		t.Fatalf("index statement:\n got %s\nwant %s", got, wantIndex)
	}
	if n := queryInt(t, db, "SELECT COUNT(*) FROM collection_registry"); n != len(names) {
		t.Fatalf("registry holds %d collections, want %d", n, len(names))
	}
}

// TestCharCollectionsThatDifferOnlyInCaseGetTheirOwnTables pins how a
// collision is avoided. Collection names are case-sensitive everywhere else,
// but SQLite table names are not (for ASCII letters), so "Users", registered
// after "users", cannot have collection_Users: it gets that name with the
// first eight hex digits of a SHA-256 of the collection appended, and the
// registry records it. Each collection then keeps its own rows and its own
// index for the same spec. (Before this rule both registry rows pointed at
// one physical table, the same document id in one overwrote the other, and
// the spec's index failed the second collection.)
func TestCharCollectionsThatDifferOnlyInCaseGetTheirOwnTables(t *testing.T) {
	store, _ := charOpen(t)
	spec := []domain.IndexSpec{{Name: "by_email", Fields: []string{"email"}}}
	const upper = "collection_Users_b51f51ad"
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		// In this order: the first registered keeps the plain name. Each is
		// asked twice; the second answer comes from the transaction's map.
		for _, c := range []struct{ name, want string }{{"users", "collection_users"}, {"Users", upper}} {
			for range 2 {
				if table, err := tx.EnsureCollection(ctx, c.name); err != nil || table != c.want {
					t.Errorf("EnsureCollection(%q) = %q, %v; want %q", c.name, table, err, c.want)
				}
			}
		}
		for _, collection := range []string{"users", "Users"} {
			if err := tx.EnsureIndexes(ctx, collection, spec); err != nil {
				t.Errorf("EnsureIndexes(%s): %v", collection, err)
			}
		}

		for _, write := range []struct{ collection, id, payload string }{
			{"users", "same-id", `{"from":"users"}`},
			{"users", "only-lower", `{}`},
			{"Users", "same-id", `{"from":"Users"}`},
		} {
			record := indexapp.DocRecord{DocID: write.id, Payload: []byte(write.payload), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}
			if err := tx.UpsertDoc(ctx, write.collection, record); err != nil {
				t.Errorf("UpsertDoc(%s/%s): %v", write.collection, write.id, err)
			}
		}
		// Each collection reads its own rows.
		for _, read := range []struct{ collection, id, payload string }{
			{"users", "same-id", `{"from":"users"}`},
			{"Users", "same-id", `{"from":"Users"}`},
			{"Users", "only-lower", ""},
		} {
			got, found, err := tx.GetDoc(ctx, read.collection, read.id)
			if err != nil || found != (read.payload != "") || string(got.Payload) != read.payload {
				t.Errorf("GetDoc(%s/%s) = %s, %v, %v; want %q", read.collection, read.id, got.Payload, found, err, read.payload)
			}
		}
	})
	// A later transaction finds the suffixed table in the registry.
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if table, err := tx.EnsureCollection(ctx, "Users"); err != nil || table != upper {
			t.Errorf("EnsureCollection(Users) in a later transaction = %q, %v", table, err)
		}
	})

	db := store.DB()
	charEqualText(t, "registry", charRows(t, db, "SELECT collection, table_name FROM collection_registry ORDER BY collection"),
		"Users|"+upper+"\nusers|collection_users\n")
	charEqualText(t, "tables", charRows(t, db, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'collection!_%' ESCAPE '!' AND name <> 'collection_registry' ORDER BY name"),
		upper+"\ncollection_users\n")
	charEqualText(t, "indexes", charRows(t, db, "SELECT name, tbl_name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx!_%' ESCAPE '!' ORDER BY name"),
		"idx_"+upper+"_by_email|"+upper+"\nidx_collection_users_by_email|collection_users\n")
	charEqualText(t, "rows of collection_users", charRows(t, db, `SELECT doc_id, payload FROM "collection_users" ORDER BY doc_id`),
		"only-lower|{}\nsame-id|{\"from\":\"users\"}\n")
	charEqualText(t, "rows of "+upper, charRows(t, db, `SELECT doc_id, payload FROM `+QuoteIdent(upper)+` ORDER BY doc_id`),
		"same-id|{\"from\":\"Users\"}\n")
}

// TestCharDocumentRows pins what a row of a collection table holds after
// each kind of write, read back with plain SQL the way an external tool
// does, and what GetDoc returns for it. The payload is stored as a BLOB with
// the bytes given (not re-encoded, not checked), a deleted document keeps
// its row with a NULL payload and deleted = 1, an empty schema version is an
// empty string and not NULL, and a write replaces every column of the row.
// Inside its transaction a reader sees its own writes; a rollback leaves the
// rows as they were.
func TestCharDocumentRows(t *testing.T) {
	store, _ := charOpen(t)
	ctx := context.Background()
	const columns = "SELECT doc_id, typeof(payload), payload, tx_hash, tx_id, op, typeof(schema_version), schema_version, updated_at, deleted FROM collection_docs ORDER BY doc_id"
	writes := []indexapp.DocRecord{
		{DocID: "kept", Payload: []byte(`{"b":2, "a":1.50}`), TxHash: "hash-1", TxID: "tx-1", Op: "put", SchemaVersion: "sha256:0123456789abcdef", UpdatedAt: 1700000000000000001},
		{DocID: "changed", Payload: []byte(`{"v":1}`), TxHash: "hash-2", TxID: "tx-2", Op: "put", SchemaVersion: "v1", UpdatedAt: 2},
		{DocID: "gone", Payload: []byte(`{"v":1}`), TxHash: "hash-3", TxID: "tx-3", Op: "put", UpdatedAt: 3},
		{DocID: "empty", Payload: []byte{}, TxHash: "hash-4", TxID: "tx-4", Op: "merge", UpdatedAt: -4},
		{DocID: "never-existed", TxHash: "hash-5", TxID: "tx-5", Op: "delete", UpdatedAt: 5, Deleted: true},
		// The same documents again, in the same transaction.
		{DocID: "changed", Payload: []byte(`not even JSON`), TxHash: "hash-6", TxID: "tx-6", Op: "patch", UpdatedAt: 6},
		{DocID: "gone", TxHash: "hash-7", TxID: "tx-7", Op: "delete", UpdatedAt: 7, Deleted: true},
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if _, err := tx.EnsureCollection(ctx, "docs"); err != nil {
			t.Errorf("EnsureCollection: %v", err)
		}
		for _, record := range writes {
			if err := tx.UpsertDoc(ctx, "docs", record); err != nil {
				t.Errorf("UpsertDoc(%s): %v", record.DocID, err)
			}
		}
		// The transaction reads what it wrote.
		for id, want := range map[string]indexapp.DocRecord{
			"kept":          writes[0],
			"changed":       writes[5],
			"gone":          writes[6],
			"empty":         writes[3],
			"never-existed": writes[4],
		} {
			got, found, err := tx.GetDoc(ctx, "docs", id)
			if err != nil || !found || !reflect.DeepEqual(got, want) {
				t.Errorf("GetDoc(%s) = %+v (payload %q), %v, %v; want %+v", id, got, got.Payload, found, err, want)
			}
		}
		for _, missing := range [][2]string{{"docs", "no-such-doc"}, {"no-such-collection", "kept"}} {
			if got, found, err := tx.GetDoc(ctx, missing[0], missing[1]); err != nil || found || !reflect.DeepEqual(got, indexapp.DocRecord{}) {
				t.Errorf("GetDoc(%s/%s) = %+v, %v, %v; want nothing and no error", missing[0], missing[1], got, found, err)
			}
		}
	})
	const committed = "changed|blob|not even JSON|hash-6|tx-6|patch|text||6|0\n" +
		"empty|blob||hash-4|tx-4|merge|text||-4|0\n" +
		"gone|null|NULL|hash-7|tx-7|delete|text||7|1\n" +
		"kept|blob|{\"b\":2, \"a\":1.50}|hash-1|tx-1|put|text|sha256:0123456789abcdef|1700000000000000001|0\n" +
		"never-existed|null|NULL|hash-5|tx-5|delete|text||5|1\n"
	charEqualText(t, "rows of collection_docs", charRows(t, store.DB(), columns), committed)

	// A rolled back transaction leaves no trace, not even its new collection.
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.EnsureCollection(ctx, "discarded"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	if err := tx.UpsertDoc(ctx, "docs", indexapp.DocRecord{DocID: "kept", TxHash: "x", TxID: "x", Op: "delete", Deleted: true}); err != nil {
		t.Fatalf("UpsertDoc: %v", err)
	}
	if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "never"}); err != nil {
		t.Fatalf("SetState: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	charEqualText(t, "rows after a rollback", charRows(t, store.DB(), columns), committed)
	charEqualText(t, "registry after a rollback", charRows(t, store.DB(), "SELECT collection FROM collection_registry"), "docs\n")
	if state, err := store.GetState(ctx); err != nil || state != (indexapp.State{}) {
		t.Fatalf("state after a rollback = %+v, %v", state, err)
	}
}

// TestCharStoreTxErrors pins the errors of a transaction that is used
// wrongly: writing to, or indexing, a collection that was not ensured
// first; an index spec without name or fields; and a transaction used after
// it ended. Reading a document of an unknown collection, ensuring no
// indexes, and refreshing the violations of an unknown collection are not
// errors.
func TestCharStoreTxErrors(t *testing.T) {
	store, _ := charOpen(t)
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	record := indexapp.DocRecord{DocID: "d1", TxHash: "h", TxID: "t", Op: "put"}
	spec := domain.IndexSpec{Name: "by_email", Fields: []string{"email"}, Unique: true}

	if err := tx.UpsertDoc(ctx, "ghost", record); err == nil || err.Error() != "collection not initialized: ghost" {
		t.Errorf("UpsertDoc on an unknown collection = %v", err)
	}
	if err := tx.EnsureIndexes(ctx, "ghost", []domain.IndexSpec{spec}); err == nil || err.Error() != "collection not initialized: ghost" {
		t.Errorf("EnsureIndexes on an unknown collection = %v", err)
	}
	if err := tx.EnsureIndexes(ctx, "ghost", nil); err != nil {
		t.Errorf("EnsureIndexes without specs = %v", err)
	}
	for _, scope := range []indexapp.ViolationScope{{Full: true}, {DocIDs: []string{"d1"}}, {}} {
		if err := tx.RefreshUniqueViolations(ctx, "ghost", []domain.IndexSpec{spec}, scope); err != nil {
			t.Errorf("RefreshUniqueViolations(%+v) on an unknown collection = %v", scope, err)
		}
	}

	if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	for _, tc := range []struct {
		spec domain.IndexSpec
		want string
	}{
		{domain.IndexSpec{Fields: []string{"a"}}, "index name is required"},
		{domain.IndexSpec{Name: "  ", Fields: []string{"a"}}, "index name is required"},
		{domain.IndexSpec{Name: "by_x"}, "index by_x has no fields"},
		{domain.IndexSpec{Name: "by_x", Fields: []string{"a", " "}}, "index by_x has empty field"},
	} {
		if err := tx.EnsureIndexes(ctx, "users", []domain.IndexSpec{tc.spec}); err == nil || err.Error() != tc.want {
			t.Errorf("EnsureIndexes(%+v) = %v, want %q", tc.spec, err, tc.want)
		}
	}
	// The duplicate detection refuses the same specs.
	if err := tx.RefreshUniqueViolations(ctx, "users", []domain.IndexSpec{{Name: "by_x"}}, indexapp.ViolationScope{Full: true}); err == nil ||
		err.Error() != "detect duplicates for index by_x: index by_x has no fields" {
		t.Errorf("RefreshUniqueViolations with a spec without fields = %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := tx.Commit(); !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("second Commit = %v", err)
	}
	if err := tx.Rollback(); !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("Rollback after Commit = %v", err)
	}
	if err := tx.UpsertDoc(ctx, "users", record); err == nil || !strings.HasPrefix(err.Error(), "upsert doc: ") || !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("UpsertDoc after Commit = %v", err)
	}
	if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{}); err == nil || !strings.HasPrefix(err.Error(), "update index state: ") || !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("SetState after Commit = %v", err)
	}

	// Each call says what it was doing when the database refused. "users"
	// is known to this transaction; "other" has to be looked up first.
	const done = "sql: transaction has already been committed or rolled back"
	for _, tc := range []struct {
		want string
		call func() error
	}{
		{"lookup collection: " + done, func() error {
			_, err := tx.EnsureCollection(ctx, "other")
			return err
		}},
		{"lookup collection: " + done, func() error {
			_, _, err := tx.GetDoc(ctx, "other", "d1")
			return err
		}},
		{"read doc: " + done, func() error {
			_, _, err := tx.GetDoc(ctx, "users", "d1")
			return err
		}},
		{"lookup collection: " + done, func() error { return tx.UpsertDoc(ctx, "other", record) }},
		{"lookup collection: " + done, func() error { return tx.EnsureIndexes(ctx, "other", []domain.IndexSpec{spec}) }},
		{"create index by_email: " + done, func() error { return tx.EnsureIndexes(ctx, "users", []domain.IndexSpec{spec}) }},
		{"lookup collection: " + done, func() error {
			return tx.RefreshUniqueViolations(ctx, "other", []domain.IndexSpec{spec}, indexapp.ViolationScope{DocIDs: []string{"d1"}})
		}},
		{"prune unique violations: " + done, func() error {
			return tx.RefreshUniqueViolations(ctx, "users", []domain.IndexSpec{spec}, indexapp.ViolationScope{Full: true})
		}},
		{"detect duplicates for index by_email: " + done, func() error {
			return tx.RefreshUniqueViolations(ctx, "users", []domain.IndexSpec{spec}, indexapp.ViolationScope{DocIDs: []string{"d1"}})
		}},
	} {
		if err := tc.call(); err == nil || err.Error() != tc.want || !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("a call on a finished transaction = %v, want %q", err, tc.want)
		}
	}
	// Two calls have nothing to do and so never reach the database, which
	// shows here as no error: indexes without specs, and an incremental
	// refresh that names no document.
	if err := tx.EnsureIndexes(ctx, "other", nil); err != nil {
		t.Errorf("EnsureIndexes without specs on a finished transaction = %v", err)
	}
	if err := tx.RefreshUniqueViolations(ctx, "users", []domain.IndexSpec{spec}, indexapp.ViolationScope{}); err != nil {
		t.Errorf("an incremental refresh without documents on a finished transaction = %v", err)
	}
}

// TestCharDamagedSidecarErrors pins the context the store adds when one of
// its own tables is gone (dropped by hand, or by a tool): the operation is
// named and the database's error follows. Only the part this package writes
// is compared.
func TestCharDamagedSidecarErrors(t *testing.T) {
	ctx := context.Background()
	damaged := func(table string) *Store {
		t.Helper()
		store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
		writeDocs(t, store, "users", nil, map[string]string{"u1": `{}`}, nil)
		if _, err := store.DB().Exec("DROP TABLE " + table); err != nil {
			t.Fatalf("drop %s: %v", table, err)
		}
		return store
	}
	expect := func(what string, err error, prefix string) {
		t.Helper()
		if prefix == "" {
			if err != nil {
				t.Errorf("%s = %v, want no error", what, err)
			}
			return
		}
		if err == nil || !strings.HasPrefix(err.Error(), prefix) || !strings.Contains(err.Error(), "no such table") {
			t.Errorf("%s = %v, want %q and the missing table", what, err, prefix)
		}
	}
	inTx := func(store *Store, fn func(tx indexapp.StoreTx)) {
		t.Helper()
		tx, err := store.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		fn(tx)
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback: %v", err)
		}
	}

	noRegistry := damaged("collection_registry")
	expect("Reset without registry", noRegistry.Reset(ctx), "list collections: ")
	inTx(noRegistry, func(tx indexapp.StoreTx) {
		_, err := tx.EnsureCollection(ctx, "users")
		expect("EnsureCollection without registry", err, "lookup collection: ")
		expect("UpsertDoc without registry", tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: "d"}), "lookup collection: ")
	})

	noViolations := damaged("ledger_index_violations")
	expect("Reset without violations table", noViolations.Reset(ctx), "clear unique violations: ")
	_, err := noViolations.UniqueViolationCount(ctx)
	expect("UniqueViolationCount without violations table", err, "count unique violations: ")
	inTx(noViolations, func(tx indexapp.StoreTx) {
		_, err := tx.EnsureCollection(ctx, "users")
		expect("EnsureCollection without violations table", err, "")
		expect("full refresh without violations table", tx.RefreshUniqueViolations(ctx, "users", []domain.IndexSpec{emailUnique()}, indexapp.ViolationScope{Full: true}), "prune unique violations: ")
	})

	noState := damaged("ledger_index_state")
	expect("Reset without state table", noState.Reset(ctx), "reset index state: ")
	_, err = noState.GetState(ctx)
	expect("GetState without state table", err, "read index state: ")
	inTx(noState, func(tx indexapp.StoreTx) {
		expect("SetState without state table", tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c1"}), "update index state: ")
	})
	// A failed reset changes nothing: its transaction is rolled back.
	charEqualText(t, "registry after a failed reset", charRows(t, noState.DB(), "SELECT collection, table_name FROM collection_registry"), "users|collection_users\n")
}

// TestCharCollectionNamedRegistryGetsATableOfItsOwn pins how the second
// naming collision is avoided. The table of a collection is "collection_" +
// name, and the sidecar's own registry is the table collection_registry, so
// a collection called "registry" gets that name with the first eight hex
// digits of a SHA-256 of the collection appended. Its documents are written
// and read like any other's, and a reset drops its table, not the registry.
// (Before this rule it was given the registry table itself: writing a
// document failed, which failed every sync, and a reset dropped the registry
// and failed too.)
func TestCharCollectionNamedRegistryGetsATableOfItsOwn(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	ctx := context.Background()
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{}`}, nil)
	const table = "collection_registry_2562a6ce"

	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if got, err := tx.EnsureCollection(ctx, "registry"); err != nil || got != table {
			t.Errorf("EnsureCollection(registry) = %q, %v; want %q", got, err, table)
		}
		if err := tx.UpsertDoc(ctx, "registry", indexapp.DocRecord{DocID: "d1", Payload: []byte(`{}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}); err != nil {
			t.Errorf("UpsertDoc(registry) = %v", err)
		}
		if got, found, err := tx.GetDoc(ctx, "registry", "d1"); err != nil || !found || string(got.Payload) != `{}` {
			t.Errorf("GetDoc(registry) = %+v, %v, %v", got, found, err)
		}
	})
	charEqualText(t, "registry", charRows(t, store.DB(), "SELECT collection, table_name FROM collection_registry ORDER BY collection"),
		"registry|"+table+"\nusers|collection_users\n")
	charEqualText(t, "rows of "+table, charRows(t, store.DB(), "SELECT doc_id, payload FROM "+QuoteIdent(table)), "d1|{}\n")

	if err := store.Reset(ctx); err != nil {
		t.Fatalf("Reset = %v", err)
	}
	charEqualText(t, "sqlite_master after the reset", charSchemaDump(t, store.DB()), charFreshSchema)
}

// TestCharIndexState pins the single row of ledger_index_state: a
// transaction writes both values at once, readers see them only after the
// commit, and they survive a reopen. A sidecar whose row was removed by
// hand reads as "nothing indexed" and gets the row back on the next write.
func TestCharIndexState(t *testing.T) {
	store, path := charOpen(t)
	ctx := context.Background()
	if state, err := store.GetState(ctx); err != nil || state != (indexapp.State{}) {
		t.Fatalf("state of a fresh sidecar = %+v, %v", state, err)
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "0123abcd", LastStateTree: "feed5678"}); err != nil {
			t.Errorf("SetState: %v", err)
		}
	})
	charEqualText(t, "ledger_index_state", charRows(t, store.DB(), "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1|0123abcd|feed5678\n")

	// History mode writes an empty state tree over the previous one.
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{LastCommit: "0123abcd", LastStateTree: "feed5678"}, indexapp.State{LastCommit: "9999"}); err != nil {
			t.Errorf("SetState: %v", err)
		}
	})
	charEqualText(t, "ledger_index_state", charRows(t, store.DB(), "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1|9999|\n")

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened := openTestStore(t, path, OpenOptions{Fast: true})
	if state, err := reopened.GetState(ctx); err != nil || state != (indexapp.State{LastCommit: "9999"}) {
		t.Fatalf("state after a reopen = %+v, %v", state, err)
	}

	if _, err := reopened.DB().Exec("DELETE FROM ledger_index_state"); err != nil {
		t.Fatalf("delete the state row: %v", err)
	}
	if state, err := reopened.GetState(ctx); err != nil || state != (indexapp.State{}) {
		t.Fatalf("state without its row = %+v, %v", state, err)
	}
	charTx(t, reopened, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "back"}); err != nil {
			t.Errorf("SetState: %v", err)
		}
	})
	charEqualText(t, "ledger_index_state", charRows(t, reopened.DB(), "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1|back|\n")
}

// TestCharSchemaVersionHandling pins what Open does for every value it can
// find in ledger_index_meta. The current version opens without a write (so
// a sidecar that another process is writing can still be opened); an older
// or negative one is migrated and stamped with the current version; a newer
// one is refused with ErrSchemaTooNew and a text that tells the user what
// to do; a value that is not a number is refused too. A missing marker
// counts as an old sidecar.
func TestCharSchemaVersionHandling(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		stored    string
		wantErr   string
		wantAfter string
	}{
		{"2", "", "2"},
		{" 2\n", "", " 2\n"},
		{"1", "", "2"},
		{"0", "", "2"},
		{"-1", "", "2"},
		{"3", "index database was created by a newer ledgerdb: schema version 3, this binary supports 2; upgrade ledgerdb or delete the index file to rebuild it", "3"},
		{"99", "index database was created by a newer ledgerdb: schema version 99, this binary supports 2; upgrade ledgerdb or delete the index file to rebuild it", "99"},
		{"two", `invalid index schema version "two"`, "two"},
		{"", `invalid index schema version ""`, ""},
		{"2.0", `invalid index schema version "2.0"`, "2.0"},
	} {
		// The fast mode only spares the test some fsyncs: the version check
		// is the same in both modes.
		path := filepath.Join(t.TempDir(), "index.db")
		first := openTestStore(t, path, OpenOptions{Fast: true})
		if _, err := first.DB().Exec("UPDATE ledger_index_meta SET value = ? WHERE key = 'schema_version'", tc.stored); err != nil {
			t.Fatalf("store version %q: %v", tc.stored, err)
		}
		if err := first.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		store, err := OpenWithOptions(context.Background(), path, OpenOptions{Fast: true})
		if tc.wantErr != "" {
			if err == nil || err.Error() != tc.wantErr || store != nil {
				t.Errorf("version %q: Open = %v, %v; want %q", tc.stored, store, err, tc.wantErr)
			}
			if strings.HasPrefix(tc.wantErr, "index database") != errors.Is(err, ErrSchemaTooNew) {
				t.Errorf("version %q: errors.Is(err, ErrSchemaTooNew) = %v", tc.stored, errors.Is(err, ErrSchemaTooNew))
			}
		} else if err != nil {
			t.Errorf("version %q: Open = %v", tc.stored, err)
		}
		if store != nil {
			_ = store.Close()
		}

		raw, err := sql.Open("sqlite", fileURI(path, url.Values{"mode": {"ro"}}))
		if err != nil {
			t.Fatalf("open raw: %v", err)
		}
		if got := queryString(t, raw, "SELECT value FROM ledger_index_meta WHERE key = 'schema_version'"); got != tc.wantAfter {
			t.Errorf("version %q: the sidecar now says %q, want %q", tc.stored, got, tc.wantAfter)
		}
		_ = raw.Close()
	}
	if ErrSchemaTooNew.Error() != "index database was created by a newer ledgerdb" {
		t.Fatalf("ErrSchemaTooNew = %q", ErrSchemaTooNew)
	}

	// No marker row: treated like an old sidecar and stamped.
	path := filepath.Join(t.TempDir(), "index.db")
	first := openTestStore(t, path, OpenOptions{})
	if _, err := first.DB().Exec("DELETE FROM ledger_index_meta"); err != nil {
		t.Fatalf("delete marker: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stamped := openTestStore(t, path, OpenOptions{})
	charEqualText(t, "ledger_index_meta", charRows(t, stamped.DB(), "SELECT key, value FROM ledger_index_meta"), "schema_version|2\n")

	// An up-to-date sidecar opens while another connection holds the write
	// lock: Open only reads. If it wrote, it would wait five seconds and fail.
	writer, err := sql.Open("sqlite", fileURI(path, url.Values{"mode": {"rw"}}))
	if err != nil {
		t.Fatalf("open writer: %v", err)
	}
	defer func() { _ = writer.Close() }()
	conn, err := writer.Conn(ctx)
	if err != nil {
		t.Fatalf("writer conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("take the write lock: %v", err)
	}
	reader, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open while another connection writes: %v", err)
	}
	if _, err := reader.GetState(ctx); err != nil {
		t.Fatalf("GetState while another connection writes: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatalf("release the write lock: %v", err)
	}
}

// TestCharLegacySidecarUpgradesInPlace pins what opening a sidecar of an
// older release (no version marker, no state tree column, a UNIQUE index
// for a unique spec, rollback journal) leaves behind: the four base tables
// have exactly the columns of a new sidecar, the collection tables and
// their rows are untouched, the state keeps its commit, and the unique
// index is a plain one with the same expression. Users upgrade the binary,
// not the sidecar, so this path decides whether their index survives.
func TestCharLegacySidecarUpgradesInPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	legacy, err := sql.Open("sqlite", fileURI(path, url.Values{"mode": {"rwc"}}))
	if err != nil {
		t.Fatalf("open legacy: %v", err)
	}
	for _, stmt := range []string{
		`CREATE TABLE ledger_index_state (id INTEGER PRIMARY KEY CHECK (id = 1), last_commit TEXT NOT NULL DEFAULT '')`,
		`CREATE TABLE collection_registry (collection TEXT PRIMARY KEY, table_name TEXT NOT NULL UNIQUE)`,
		`INSERT INTO ledger_index_state (id, last_commit) VALUES (1, 'abc123')`,
		`CREATE TABLE "collection_users" (doc_id TEXT PRIMARY KEY, payload BLOB, tx_hash TEXT NOT NULL, tx_id TEXT NOT NULL, op TEXT NOT NULL, schema_version TEXT, updated_at INTEGER NOT NULL, deleted INTEGER NOT NULL CHECK (deleted IN (0, 1)))`,
		`INSERT INTO collection_registry (collection, table_name) VALUES ('users', 'collection_users')`,
		`INSERT INTO "collection_users" VALUES ('u1', CAST('{"email":"a@x"}' AS BLOB), 'h1', 't1', 'put', '', 7, 0), ('u2', NULL, 'h2', 't2', 'delete', '', 8, 1)`,
		`CREATE UNIQUE INDEX "idx_collection_users_by_email" ON "collection_users" (json_extract(payload, '$.email'))`,
	} {
		if _, err := legacy.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	const rows = "SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted FROM collection_users ORDER BY doc_id"
	before := charRows(t, legacy, rows)
	if err := legacy.Close(); err != nil {
		t.Fatalf("close legacy: %v", err)
	}

	upgraded := openTestStore(t, path, OpenOptions{})
	fresh, _ := charOpen(t)
	for _, table := range []string{"ledger_index_state", "collection_registry", "ledger_index_meta", "ledger_index_violations"} {
		charEqualText(t, "columns of "+table+" after the upgrade", charColumns(t, upgraded.DB(), table), charColumns(t, fresh.DB(), table))
	}
	charEqualText(t, "rows of the legacy collection", charRows(t, upgraded.DB(), rows), before)
	charEqualText(t, "registry", charRows(t, upgraded.DB(), "SELECT collection, table_name FROM collection_registry"), "users|collection_users\n")
	charEqualText(t, "ledger_index_state", charRows(t, upgraded.DB(), "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1|abc123|\n")
	charEqualText(t, "ledger_index_meta", charRows(t, upgraded.DB(), "SELECT key, value FROM ledger_index_meta"), "schema_version|2\n")
	charEqualText(t, "indexes of collection_users",
		charRows(t, upgraded.DB(), `SELECT name, "unique", origin FROM pragma_index_list('collection_users') ORDER BY name`),
		"idx_collection_users_by_email|0|c\nsqlite_autoindex_collection_users_1|1|pk\n")
	if mode := queryString(t, upgraded.DB(), "PRAGMA journal_mode"); mode != "wal" {
		t.Fatalf("journal mode after the upgrade = %s", mode)
	}

	// The store reads the rows the older release wrote.
	charTx(t, upgraded, func(ctx context.Context, tx indexapp.StoreTx) {
		got, found, err := tx.GetDoc(ctx, "users", "u1")
		want := indexapp.DocRecord{DocID: "u1", Payload: []byte(`{"email":"a@x"}`), TxHash: "h1", TxID: "t1", Op: "put", UpdatedAt: 7}
		if err != nil || !found || !reflect.DeepEqual(got, want) {
			t.Errorf("GetDoc of a legacy row = %+v, %v, %v; want %+v", got, found, err, want)
		}
	})
}

// TestCharNullSchemaVersionCannotBeRead pins a latent limit of GetDoc. The
// schema_version column allows NULL, and this store never writes one (an
// empty version is stored as an empty string), but a row that holds NULL,
// written by another tool, cannot be read: GetDoc fails, and with it a
// patch of that document during a history sync. It is recorded as it is.
func TestCharNullSchemaVersionCannotBeRead(t *testing.T) {
	store, _ := charOpen(t)
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{"a":1}`}, nil)
	if _, err := store.DB().Exec(`UPDATE collection_users SET schema_version = NULL WHERE doc_id = 'u1'`); err != nil {
		t.Fatalf("set NULL: %v", err)
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		got, found, err := tx.GetDoc(ctx, "users", "u1")
		if err == nil || found || !strings.HasPrefix(err.Error(), "read doc: ") || !strings.Contains(err.Error(), "schema_version") ||
			!reflect.DeepEqual(got, indexapp.DocRecord{}) {
			t.Errorf("GetDoc of a row with a NULL schema version = %+v, %v, %v", got, found, err)
		}
		// Writing the document again repairs the row.
		if err := tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: "u1", Payload: []byte(`{"a":2}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 2}); err != nil {
			t.Errorf("UpsertDoc: %v", err)
		}
		if _, found, err := tx.GetDoc(ctx, "users", "u1"); err != nil || !found {
			t.Errorf("GetDoc after rewriting the row = %v, %v", found, err)
		}
	})
}

// TestCharResetReturnsToAFreshSchema pins what a reset leaves: every
// collection table and its indexes are dropped, the registry and the
// violations are emptied and the state is cleared, so sqlite_master is
// again that of a new sidecar; the version marker stays. A reset asked with
// a cancelled context does nothing.
func TestCharResetReturnsToAFreshSchema(t *testing.T) {
	store, _ := charOpen(t)
	ctx := context.Background()
	unique := []domain.IndexSpec{emailUnique(), {Name: "by_org", Fields: []string{"org"}}}
	for _, collection := range []string{"users", `odd "name"`, "Empty"} {
		writeDocs(t, store, collection, unique, map[string]string{"d1": `{"email":"a"}`, "d2": `{"email":"a"}`}, &indexapp.ViolationScope{Full: true})
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c1", LastStateTree: "s1"}); err != nil {
			t.Errorf("SetState: %v", err)
		}
	})
	if n := queryInt(t, store.DB(), "SELECT COUNT(*) FROM sqlite_master"); n != 6+3*4 {
		t.Fatalf("the test expects 3 collections with 4 objects each, sqlite_master holds %d", n)
	}
	if count, err := store.UniqueViolationCount(ctx); err != nil || count != 3 {
		t.Fatalf("UniqueViolationCount = %d, %v", count, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Reset(cancelled); err != context.Canceled {
		t.Fatalf("Reset with a cancelled context = %v", err)
	}
	if state, err := store.GetState(ctx); err != nil || state.LastCommit != "c1" {
		t.Fatalf("a cancelled reset changed the state: %+v, %v", state, err)
	}

	if err := store.Reset(ctx); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	charEqualText(t, "sqlite_master after a reset", charSchemaDump(t, store.DB()), charFreshSchema)
	charEqualText(t, "ledger_index_state", charRows(t, store.DB(), "SELECT id, last_commit, last_state_tree FROM ledger_index_state"), "1||\n")
	charEqualText(t, "ledger_index_meta", charRows(t, store.DB(), "SELECT key, value FROM ledger_index_meta"), "schema_version|2\n")
	for _, table := range []string{"collection_registry", "ledger_index_violations"} {
		if n := queryInt(t, store.DB(), "SELECT COUNT(*) FROM "+table); n != 0 {
			t.Fatalf("%s holds %d row(s) after a reset", table, n)
		}
	}
	// The sidecar is usable at once, and a second reset is harmless.
	writeDocs(t, store, "users", nil, map[string]string{"d1": `{}`}, nil)
	if err := store.Reset(ctx); err != nil {
		t.Fatalf("second Reset: %v", err)
	}
	charEqualText(t, "sqlite_master after the second reset", charSchemaDump(t, store.DB()), charFreshSchema)
}

// TestCharUniqueViolationRows pins the rows of ledger_index_violations,
// which external tools read (`index sync` and `collection apply` point
// users to the table) and the incremental refresh reads back. A key
// collides by its SQL value, like a UNIQUE index would see it: 1, 1.0 and
// 1e0 are one key, text is compared exactly, arrays by their compact JSON.
// The recorded key_json is the smallest JSON spelling among the colliding
// documents, the document ids are a sorted JSON array, and detected_at is
// the time of the refresh in Unix nanoseconds. One consequence looks like a
// bug and is pinned as it is: SQLite reads JSON true as 1 and false as 0, so
// a boolean collides with that number.
func TestCharUniqueViolationRows(t *testing.T) {
	store, _ := charOpen(t)
	spec := domain.IndexSpec{Name: "by_n", Fields: []string{"n"}, Unique: true}
	before := time.Now().UnixNano()
	writeDocs(t, store, "m", []domain.IndexSpec{spec}, map[string]string{
		"int":         `{"n":1}`,
		"float":       `{"n":1.0}`,
		"exponent":    `{"n":1e0}`,
		"true":        `{"n":true}`,
		"text-one":    `{"n":"1"}`,
		"zero":        `{"n":0}`,
		"false":       `{"n":false}`,
		"lower":       `{"n":"x"}`,
		"upper":       `{"n":"X"}`,
		"array":       `{"n":[1,2]}`,
		"array-again": `{"n":[ 1, 2 ]}`,
		"null":        `{"n":null}`,
		"null-again":  `{"n":null}`,
		"missing":     `{}`,
		"deleted":     "",
	}, &indexapp.ViolationScope{Full: true})
	after := time.Now().UnixNano()

	charEqualText(t, "ledger_index_violations",
		charRows(t, store.DB(), "SELECT collection, index_name, key_json, doc_ids_json FROM ledger_index_violations ORDER BY key_json"),
		"m|by_n|[0]|[\"false\",\"zero\"]\n"+
			"m|by_n|[1.0]|[\"exponent\",\"float\",\"int\",\"true\"]\n"+
			"m|by_n|[[1,2]]|[\"array\",\"array-again\"]\n")
	for _, row := range violations(t, store, "m") {
		if row.detectedAt < before || row.detectedAt > after {
			t.Fatalf("detected_at %d is not between %d and %d", row.detectedAt, before, after)
		}
	}
	if count, err := store.UniqueViolationCount(context.Background()); err != nil || count != 3 {
		t.Fatalf("UniqueViolationCount = %d, %v", count, err)
	}

	// An incremental refresh that names no document does nothing at all.
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.RefreshUniqueViolations(ctx, "m", nil, indexapp.ViolationScope{}); err != nil {
			t.Errorf("empty incremental refresh: %v", err)
		}
	})
	if count, err := store.UniqueViolationCount(context.Background()); err != nil || count != 3 {
		t.Fatalf("an empty incremental refresh changed the count to %d (%v)", count, err)
	}
	// A full refresh without specs drops everything the collection had.
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.RefreshUniqueViolations(ctx, "m", nil, indexapp.ViolationScope{Full: true}); err != nil {
			t.Errorf("full refresh without specs: %v", err)
		}
	})
	if count, err := store.UniqueViolationCount(context.Background()); err != nil || count != 0 {
		t.Fatalf("a full refresh without specs left %d violation(s) (%v)", count, err)
	}
}

// TestCharOneConnectionAtATime pins a property the sync service is built
// around: the store has a single connection, so while a transaction is open
// every other call of the same store waits for it, and gives up with its
// context's error when that ends first. Nothing can interleave with a batch;
// equally, a caller that asks the store for anything before ending its
// transaction waits forever unless its context has a deadline.
func TestCharOneConnectionAtATime(t *testing.T) {
	store, _ := charOpen(t)
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for name, call := range map[string]func(ctx context.Context) error{
		"read index state: context deadline exceeded": func(ctx context.Context) error {
			_, err := store.GetState(ctx)
			return err
		},
		"begin index transaction: context deadline exceeded": func(ctx context.Context) error {
			_, err := store.Begin(ctx)
			return err
		},
		"count unique violations: context deadline exceeded": func(ctx context.Context) error {
			_, err := store.UniqueViolationCount(ctx)
			return err
		},
		"begin reset transaction: context deadline exceeded": store.Reset,
	} {
		waiting, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		err := call(waiting)
		cancel()
		if err == nil || err.Error() != name || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("a call during an open transaction = %v, want %q", err, name)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if _, err := store.GetState(ctx); err != nil {
		t.Fatalf("GetState after the transaction ended: %v", err)
	}
}

// TestCharStoreAfterCloseAndCancel pins the errors of a store that cannot
// be used: every call names what it was doing and keeps the cause, a
// closed database or a cancelled context, in the chain. Close itself is
// safe to repeat and safe on a nil store, which the CLI relies on in its
// deferred cleanup.
func TestCharStoreAfterCloseAndCancel(t *testing.T) {
	store, _ := charOpen(t)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.GetState(cancelled); err == nil || err.Error() != "read index state: context canceled" || !errors.Is(err, context.Canceled) {
		t.Errorf("GetState with a cancelled context = %v", err)
	}
	if _, err := store.Begin(cancelled); err == nil || err.Error() != "begin index transaction: context canceled" || !errors.Is(err, context.Canceled) {
		t.Errorf("Begin with a cancelled context = %v", err)
	}
	if _, err := store.UniqueViolationCount(cancelled); err == nil || err.Error() != "count unique violations: context canceled" || !errors.Is(err, context.Canceled) {
		t.Errorf("UniqueViolationCount with a cancelled context = %v", err)
	}

	if store.DB() == nil {
		t.Fatal("DB of an open store is nil")
	}
	for call := 1; call <= 2; call++ {
		if err := store.Close(); err != nil {
			t.Fatalf("Close %d: %v", call, err)
		}
	}
	ctx := context.Background()
	if _, err := store.GetState(ctx); err == nil || err.Error() != "read index state: sql: database is closed" {
		t.Errorf("GetState on a closed store = %v", err)
	}
	if _, err := store.Begin(ctx); err == nil || err.Error() != "begin index transaction: sql: database is closed" {
		t.Errorf("Begin on a closed store = %v", err)
	}
	if _, err := store.UniqueViolationCount(ctx); err == nil || err.Error() != "count unique violations: sql: database is closed" {
		t.Errorf("UniqueViolationCount on a closed store = %v", err)
	}
	if err := store.Reset(ctx); err == nil || err.Error() != "begin reset transaction: sql: database is closed" {
		t.Errorf("Reset on a closed store = %v", err)
	}

	var none *Store
	if err := none.Close(); err != nil || none.DB() != nil {
		t.Fatalf("a nil store: Close = %v, DB = %v", err, none.DB())
	}
	if err := (&Store{}).Close(); err != nil {
		t.Fatalf("Close of a store without database = %v", err)
	}
}

// TestCharSnapshotOfALiveSidecar pins what SnapshotTo copies from a sidecar
// that a Store has open and has just written to: the same schema text, the
// same rows, state, version marker and violations, in one standalone file
// (no -wal next to it) that a Store opens again. Backup archives this file,
// and restore opens it, so the copy must be complete at the level of the
// adapter that owns the format.
func TestCharSnapshotOfALiveSidecar(t *testing.T) {
	store, path := charOpen(t)
	ctx := context.Background()
	specs := []domain.IndexSpec{emailUnique()}
	writeDocs(t, store, "users", specs, map[string]string{"u1": `{"email":"a@x"}`, "u2": `{"email":"a@x"}`, "u3": ""}, &indexapp.ViolationScope{Full: true})
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if err := tx.SetState(ctx, indexapp.State{}, indexapp.State{LastCommit: "c1", LastStateTree: "s1"}); err != nil {
			t.Errorf("SetState: %v", err)
		}
	})

	dst := filepath.Join(t.TempDir(), "snapshot.db")
	if err := SnapshotTo(ctx, path, dst); err != nil {
		t.Fatalf("SnapshotTo: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Stat(dst + suffix); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the snapshot has a companion file %s", suffix)
		}
	}

	copyDB, err := sql.Open("sqlite", fileURI(dst, url.Values{"mode": {"ro"}}))
	if err != nil {
		t.Fatalf("open the snapshot: %v", err)
	}
	charEqualText(t, "sqlite_master of the snapshot", charSchemaDump(t, copyDB), charSchemaDump(t, store.DB()))
	for _, query := range []string{
		"SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted FROM collection_users ORDER BY doc_id",
		"SELECT id, last_commit, last_state_tree FROM ledger_index_state",
		"SELECT key, value FROM ledger_index_meta",
		"SELECT collection, table_name FROM collection_registry",
		"SELECT collection, index_name, key_json, doc_ids_json, detected_at FROM ledger_index_violations",
	} {
		charEqualText(t, query, charRows(t, copyDB, query), charRows(t, store.DB(), query))
	}
	if err := copyDB.Close(); err != nil {
		t.Fatalf("close the snapshot: %v", err)
	}

	restored := openTestStore(t, dst, OpenOptions{})
	if state, err := restored.GetState(ctx); err != nil || state != (indexapp.State{LastCommit: "c1", LastStateTree: "s1"}) {
		t.Fatalf("state of the snapshot = %+v, %v", state, err)
	}
	if count, err := restored.UniqueViolationCount(ctx); err != nil || count != 1 {
		t.Fatalf("violations of the snapshot = %d, %v", count, err)
	}
}

// TestCharSnapshotErrors pins the error of every snapshot that is refused,
// with the absolute path in the text, and that a refusal never leaves a
// destination file. Backup prints these errors as they are.
func TestCharSnapshotErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	src := filepath.Join(dir, "index.db")
	if err := openTestStore(t, src, OpenOptions{}).Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	dst := filepath.Join(dir, "out", "snapshot.db")
	if err := os.Mkdir(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	existing := filepath.Join(dir, "existing.db")
	if err := os.WriteFile(existing, []byte("keep me"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	garbage := filepath.Join(dir, "garbage.db")
	if err := os.WriteFile(garbage, []byte("this is definitely not a sqlite database file"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	missing := filepath.Join(dir, "missing.db")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	for _, tc := range []struct {
		name     string
		ctx      context.Context
		src, dst string
		want     string
		exact    bool
		is       error
	}{
		{"no source", ctx, " ", dst, "sqlite snapshot source path required", true, nil},
		{"no destination", ctx, src, "", "sqlite snapshot destination path required", true, nil},
		{"missing source", ctx, missing, dst, "sqlite snapshot source " + missing + " does not exist: ", false, fs.ErrNotExist},
		{"source is a directory", ctx, dir, dst, "sqlite snapshot source " + dir + " is not a regular file", true, nil},
		{"destination exists", ctx, src, existing, "sqlite snapshot destination " + existing + " already exists", true, nil},
		{"source is not a database", ctx, garbage, dst, "snapshot sqlite " + garbage + ": ", false, nil},
		{"cancelled", cancelled, src, dst, "context canceled", true, context.Canceled},
		// The source is checked before the destination.
		{"missing source and existing destination", ctx, missing, existing, "sqlite snapshot source " + missing + " does not exist: ", false, fs.ErrNotExist},
	} {
		err := SnapshotTo(tc.ctx, tc.src, tc.dst)
		if err == nil || !strings.HasPrefix(err.Error(), tc.want) || (tc.exact && err.Error() != tc.want) || (tc.is != nil && !errors.Is(err, tc.is)) {
			t.Errorf("%s: SnapshotTo = %v, want %q", tc.name, err, tc.want)
		}
	}
	if _, err := os.Stat(dst); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a refused snapshot left its destination: %v", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a snapshot created its missing source: %v", err)
	}
	if data, err := os.ReadFile(existing); err != nil || string(data) != "keep me" {
		t.Fatalf("an existing destination was changed: %q, %v", data, err)
	}

	// Relative paths are resolved against the working directory.
	t.Chdir(dir)
	if err := SnapshotTo(ctx, "index.db", filepath.Join("out", "relative.db")); err != nil {
		t.Fatalf("SnapshotTo with relative paths: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "relative.db")); err != nil {
		t.Fatalf("the relative destination was not written: %v", err)
	}
	if err := SnapshotTo(ctx, "missing.db", "x.db"); err == nil || !strings.HasPrefix(err.Error(), "sqlite snapshot source ") || !strings.Contains(err.Error(), "missing.db does not exist: ") {
		t.Fatalf("SnapshotTo of a missing relative source = %v", err)
	}
}

// TestCharSnapshotURI pins the URI a snapshot opens its source with, which
// fileURI builds for every open of an existing file (OpenExisting): the
// path percent-encoded, so that "?", "#", "%" and spaces stay part of the
// file name, followed by the query. The driver would cut a plain path at
// the first "?".
func TestCharSnapshotURI(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the vectors are POSIX paths; Windows paths gain a drive prefix")
	}
	for _, tc := range []struct {
		path  string
		query url.Values
		want  string
	}{
		{"/data/index.db", url.Values{"mode": {"rw"}}, "file:///data/index.db?mode=rw"},
		{"/tmp/a b?#%/index.db", url.Values{"mode": {"rw"}, "_pragma": {"busy_timeout(5000)"}}, "file:///tmp/a%20b%3F%23%25/index.db?_pragma=busy_timeout%285000%29&mode=rw"},
		{"/data/índice.db", nil, "file:///data/%C3%ADndice.db"},
	} {
		if got := fileURI(tc.path, tc.query); got != tc.want {
			t.Errorf("fileURI(%q) = %s, want %s", tc.path, got, tc.want)
		}
	}
}
