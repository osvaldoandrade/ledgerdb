package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestTableNamesTakenByOtherObjectsGetASuffix checks the rule of
// freeTableName beyond the two collisions the characterization tests pin.
// Any object of the schema takes a name, ignoring case: a reader's view
// Collection_Reports keeps the collection "reports" from collection_reports.
// A table the registry names takes its name even when it is gone from the
// schema (dropped by hand), so two collections never share a registered
// name. And a suffixed name that is taken too yields the next suffix.
func TestTableNamesTakenByOtherObjectsGetASuffix(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{}`}, nil)
	for _, stmt := range []string{
		`CREATE VIEW "Collection_Reports" AS SELECT 1 AS one`,
		`DROP TABLE collection_users`,
		`CREATE VIEW "collection_Users_b51f51ad" AS SELECT 1 AS one`,
	} {
		if _, err := store.DB().Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for _, c := range []struct{ name, want string }{
			{"reports", "collection_reports_6c5d9a37"},
			{"Users", "collection_Users_d457f20e"},
		} {
			if table, err := tx.EnsureCollection(ctx, c.name); err != nil || table != c.want {
				t.Errorf("EnsureCollection(%q) = %q, %v; want %q", c.name, table, err, c.want)
			}
			record := indexapp.DocRecord{DocID: "d1", Payload: []byte(`{}`), TxHash: "h", TxID: "t", Op: "put", UpdatedAt: 1}
			if err := tx.UpsertDoc(ctx, c.name, record); err != nil {
				t.Errorf("UpsertDoc(%q): %v", c.name, err)
			}
		}
	})
	testutil.EqualText(t, "registry", charRows(t, store.DB(), "SELECT collection, table_name FROM collection_registry ORDER BY collection"),
		"Users|collection_Users_d457f20e\nreports|collection_reports_6c5d9a37\nusers|collection_users\n")
}

// TestExistingCollidingNamesStay checks that a sidecar written before the
// collision rule keeps its names: two collections that differ only in case,
// registered by an older release to one physical table, keep their
// registry rows and that table, and ensuring them creates nothing.
func TestExistingCollidingNamesStay(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	writeDocs(t, store, "users", nil, map[string]string{"u1": `{}`}, nil)
	if _, err := store.DB().Exec(`INSERT INTO collection_registry (collection, table_name) VALUES ('Users', 'collection_Users')`); err != nil {
		t.Fatal(err)
	}
	schema := charSchemaDump(t, store.DB())
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		for name, want := range map[string]string{"users": "collection_users", "Users": "collection_Users"} {
			if table, err := tx.EnsureCollection(ctx, name); err != nil || table != want {
				t.Errorf("EnsureCollection(%q) = %q, %v; want %q", name, table, err, want)
			}
		}
	})
	testutil.EqualText(t, "sqlite_master", charSchemaDump(t, store.DB()), schema)
	testutil.EqualText(t, "registry", charRows(t, store.DB(), "SELECT collection, table_name FROM collection_registry ORDER BY collection"),
		"Users|collection_Users\nusers|collection_users\n")
}

// TestUpsertIsPreparedAtItsFifthCall checks how a transaction runs the row
// statements of a table: the upsert as text up to call prepareUpsertAt,
// which prepares it, and the same prepared statement for every later call;
// the read always as text, formatted once. It also checks that once the
// transaction ends, by a commit or a rollback, a call fails with
// sql.ErrTxDone, as when nothing was prepared, and not with "sql: statement
// is closed".
func TestUpsertIsPreparedAtItsFifthCall(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	ctx := context.Background()
	for _, end := range []string{"commit", "rollback"} {
		begun, err := store.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		tx := begun.(*storeTx)
		if _, err := tx.EnsureCollection(ctx, "docs"); err != nil {
			t.Fatalf("EnsureCollection: %v", err)
		}

		var prepared *sql.Stmt
		for call := 1; call <= prepareUpsertAt+2; call++ {
			id := "d" + strconv.Itoa(call)
			record := indexapp.DocRecord{DocID: id, Payload: []byte(`{"id":"` + id + `"}`), TxHash: "h-" + id, TxID: "t-" + id, Op: "put", UpdatedAt: 1}
			if err := tx.UpsertDoc(ctx, "docs", record); err != nil {
				t.Fatalf("%s: UpsertDoc(%s): %v", end, id, err)
			}
			if got, found, err := tx.GetDoc(ctx, "docs", id); err != nil || !found || string(got.Payload) != string(record.Payload) || got.TxHash != record.TxHash {
				t.Fatalf("%s: GetDoc(%s) = %+v, %v, %v", end, id, got, found, err)
			}
			table := tx.tables["docs"]
			switch {
			case !strings.Contains(table.upsertSQL, `INSERT INTO "collection_docs"`) || !strings.Contains(table.getSQL, `FROM "collection_docs"`):
				t.Fatalf("%s, call %d: statement texts %q and %q", end, call, table.upsertSQL, table.getSQL)
			case call < prepareUpsertAt && table.upsert != nil:
				t.Fatalf("%s, call %d: the upsert was prepared before call %d", end, call, prepareUpsertAt)
			case call == prepareUpsertAt && table.upsert == nil:
				t.Fatalf("%s, call %d: the upsert was not prepared", end, call)
			case call > prepareUpsertAt && table.upsert != prepared:
				t.Fatalf("%s, call %d: the upsert was prepared again", end, call)
			}
			prepared = table.upsert
		}

		if end == "commit" {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatalf("%s: %v", end, err)
		}
		if tx.tables["docs"].upsert != nil {
			t.Fatalf("%s: the prepared upsert outlived the transaction", end)
		}
		record := indexapp.DocRecord{DocID: "late", TxHash: "h", TxID: "t", Op: "put"}
		if err := tx.UpsertDoc(ctx, "docs", record); err == nil || !strings.HasPrefix(err.Error(), "upsert doc: ") || !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("UpsertDoc after a %s = %v, want sql.ErrTxDone", end, err)
		}
		if _, _, err := tx.GetDoc(ctx, "docs", "d1"); err == nil || !strings.HasPrefix(err.Error(), "read doc: ") || !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("GetDoc after a %s = %v, want sql.ErrTxDone", end, err)
		}
	}
	if n := queryInt(t, store.DB(), "SELECT COUNT(*) FROM collection_docs"); n != prepareUpsertAt+2 {
		t.Fatalf("collection_docs holds %d rows, want the %d of the committed transaction", n, prepareUpsertAt+2)
	}
}
