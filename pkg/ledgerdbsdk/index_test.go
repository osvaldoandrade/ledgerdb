package ledgerdbsdk

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestConcurrentOpenIndexKeepsOneHandle calls OpenIndex from eight
// goroutines at once on a client whose sidecar is closed, five times over.
// Every call must succeed, and the client must end with one handle: once
// Close has closed it, no connection to the sidecar may be left.
//
// The test sees an open connection through SQLite itself: the last
// connection to close removes the -wal and -shm files of the database, so
// they are still there exactly when a handle was left open. The sidecar is
// created before the race, so every racing call opens it with reads only.
//
// Of two calls that both found the sidecar closed, each opened a handle and
// set it as the client's: the first one set was replaced and never closed.
func TestConcurrentOpenIndexKeepsOneHandle(t *testing.T) {
	ctx := context.Background()
	cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
	client := newFormatTestClient(t, cfg)
	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	const callers = 8
	for round := 0; round < 5; round++ {
		begin := make(chan struct{})
		errs := make(chan error, callers)
		for i := 0; i < callers; i++ {
			go func() {
				<-begin
				errs <- client.OpenIndex(ctx)
			}()
		}
		close(begin)
		for i := 0; i < callers; i++ {
			if err := testutil.Receive(t, "the return of every OpenIndex call", errs); err != nil {
				t.Fatalf("round %d: OpenIndex: %v", round, err)
			}
		}
		if _, err := client.DB(); err != nil {
			t.Fatalf("round %d: DB after OpenIndex: %v", round, err)
		}
		if err := client.Close(); err != nil {
			t.Fatalf("round %d: Close: %v", round, err)
		}
		for _, suffix := range []string{"-wal", "-shm"} {
			if _, err := os.Stat(cfg.Index.DBPath + suffix); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("round %d: %s%s is still there after Close (stat error: %v): a racing OpenIndex left its handle open",
					round, cfg.Index.DBPath, suffix, err)
			}
		}
	}
}

// TestGetIndexedReadsTheTableOfItsOwnCollection checks GetIndexed on two
// collections whose names differ only in letter case. SQLite ignores the
// case of a table name, so the sidecar gives the second of them a table with
// a suffix and records it in its registry; a reader that derives the table
// from the name alone reads the rows of the other collection. Each
// collection must give back its own document under an id both hold, and
// find the id only it holds.
func TestGetIndexedReadsTheTableOfItsOwnCollection(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []IndexMode{IndexModeState, IndexModeHistory} {
		t.Run(string(mode), func(t *testing.T) {
			repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
			cfg := offlineTestConfig(repoPath)
			cfg.Index.Mode = mode
			client := newFormatTestClient(t, cfg)
			docs := []struct{ collection, id, payload string }{
				{"users", "shared", `{"of":"users"}`},
				{"Users", "shared", `{"of":"Users"}`},
				{"users", "lower-only", `{"of":"users"}`},
				{"Users", "upper-only", `{"of":"Users"}`},
			}
			for _, doc := range docs {
				if _, err := client.Put(ctx, doc.collection, doc.id, []byte(doc.payload)); err != nil {
					t.Fatalf("Put %s/%s: %v", doc.collection, doc.id, err)
				}
			}
			if err := client.OpenIndex(ctx); err != nil {
				t.Fatalf("OpenIndex: %v", err)
			}
			if result, err := client.SyncIndex(ctx); err != nil || result.DocsUpserted != len(docs) || result.Collections != 2 {
				t.Fatalf("SyncIndex = %+v, %v; want %d documents of 2 collections", result, err, len(docs))
			}

			for _, doc := range docs {
				indexed, err := client.GetIndexed(ctx, doc.collection, doc.id)
				if err != nil || indexed.DocID != doc.id || string(indexed.Payload) != doc.payload || indexed.Deleted {
					t.Errorf("GetIndexed(%s, %s) = %+v (payload %s), %v; want the document %s of that collection",
						doc.collection, doc.id, indexed, indexed.Payload, err, doc.payload)
				}
			}
			for _, miss := range [][2]string{{"users", "upper-only"}, {"Users", "lower-only"}} {
				if indexed, err := client.GetIndexed(ctx, miss[0], miss[1]); err != ErrNotFound {
					t.Errorf("GetIndexed(%s, %s) = %+v, %v; want ErrNotFound: the document belongs to the other collection", miss[0], miss[1], indexed, err)
				}
			}
		})
	}
}

// TestGetIndexedIntoDecodesThePayloadOfTheRow checks GetIndexedInto, the read
// of the sidecar that also decodes: it returns the row GetIndexed returns
// and decodes its payload into the target; the empty payload of a deleted
// document leaves the target as it was, with Deleted set; and every failure
// comes back as it is, with a zero row: ErrNotFound for an id the sidecar
// does not hold, the decoding error for a target the payload does not fit,
// and ErrIndexNotOpen once the sidecar is closed.
//
// No test called the function: a change of the decoding, or of what happens
// to the target of a deleted document, changed what programs read without
// any test noticing.
func TestGetIndexedIntoDecodesThePayloadOfTheRow(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []IndexMode{IndexModeState, IndexModeHistory} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
			cfg.Index.Mode = mode
			client := newFormatTestClient(t, cfg)
			for id, payload := range map[string]string{"kept": `{"name":"Ana","age":7}`, "gone": `{"name":"Bia","age":8}`} {
				if _, err := client.Put(ctx, "users", id, []byte(payload)); err != nil {
					t.Fatalf("Put users/%s: %v", id, err)
				}
			}
			if _, err := client.Delete(ctx, "users", "gone"); err != nil {
				t.Fatalf("Delete users/gone: %v", err)
			}
			if err := client.OpenIndex(ctx); err != nil {
				t.Fatalf("OpenIndex: %v", err)
			}
			if _, err := client.SyncIndex(ctx); err != nil {
				t.Fatalf("SyncIndex: %v", err)
			}
			type user struct {
				Name string `json:"name"`
				Age  int    `json:"age"`
			}

			var kept user
			row, err := client.GetIndexedInto(ctx, "users", "kept", &kept)
			if err != nil || kept != (user{Name: "Ana", Age: 7}) {
				t.Fatalf("GetIndexedInto(users, kept) decoded %+v, %v; want Ana, 7", kept, err)
			}
			plain, err := client.GetIndexed(ctx, "users", "kept")
			if err != nil || !reflect.DeepEqual(row, plain) || row.DocID != "kept" || row.Deleted {
				t.Errorf("GetIndexedInto(users, kept) = %+v; want the row of GetIndexed, %+v (%v)", row, plain, err)
			}

			untouched := user{Name: "as it was", Age: -1}
			gone := untouched
			row, err = client.GetIndexedInto(ctx, "users", "gone", &gone)
			if err != nil || !row.Deleted || len(row.Payload) != 0 || gone != untouched {
				t.Errorf("GetIndexedInto(users, gone) = %+v (payload %q), %v, target %+v; want the deleted row without payload and the target untouched",
					row, row.Payload, err, gone)
			}

			missing := untouched
			if row, err := client.GetIndexedInto(ctx, "users", "never", &missing); err != ErrNotFound || !reflect.DeepEqual(row, IndexedDoc{}) || missing != untouched {
				t.Errorf("GetIndexedInto(users, never) = %+v, %v, target %+v; want a zero row, ErrNotFound and the target untouched", row, err, missing)
			}
			var number int
			var typeErr *json.UnmarshalTypeError
			if row, err := client.GetIndexedInto(ctx, "users", "kept", &number); !errors.As(err, &typeErr) || !reflect.DeepEqual(row, IndexedDoc{}) {
				t.Errorf("GetIndexedInto(users, kept) into an int = %+v, %v; want a zero row and the decoding error", row, err)
			}

			if err := client.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if row, err := client.GetIndexedInto(ctx, "users", "kept", &kept); err != ErrIndexNotOpen || !reflect.DeepEqual(row, IndexedDoc{}) {
				t.Errorf("GetIndexedInto after Close = %+v, %v; want a zero row and ErrIndexNotOpen", row, err)
			}
		})
	}
}

// TestSyncIndexBuildsDeclaredIndexesAndCountsViolations checks that an index
// sync of the SDK is the sync the CLI runs: it materializes the secondary
// indexes a collection declares (collections/<name>/indexes.json) and
// re-checks the duplicate keys of the unique ones, so that
// IndexSyncResult.UniqueViolations is the count of the sidecar as the sync
// left it, as its documentation says, and drops to zero once the duplicate
// is resolved. A sync that reads no index spec builds no index and reports
// whatever an earlier sync of the CLI recorded.
func TestSyncIndexBuildsDeclaredIndexesAndCountsViolations(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []IndexMode{IndexModeState, IndexModeHistory} {
		t.Run(string(mode), func(t *testing.T) {
			repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
			specs := []domain.IndexSpec{
				{Name: "by_email", Fields: []string{"email"}, Unique: true},
				{Name: "by_name", Fields: []string{"name"}},
			}
			if err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}).WriteSchema(ctx, "users", []byte(`{}`), specs); err != nil {
				t.Fatalf("declare the indexes of users: %v", err)
			}
			cfg := offlineTestConfig(repoPath)
			cfg.Index.Mode = mode
			client := newFormatTestClient(t, cfg)
			for id, payload := range map[string]string{
				"u1": `{"email":"a@example.com","name":"A"}`,
				"u2": `{"email":"a@example.com","name":"B"}`,
				"u3": `{"email":"c@example.com","name":"C"}`,
			} {
				if _, err := client.Put(ctx, "users", id, []byte(payload)); err != nil {
					t.Fatalf("Put users/%s: %v", id, err)
				}
			}
			if err := client.OpenIndex(ctx); err != nil {
				t.Fatalf("OpenIndex: %v", err)
			}

			result, err := client.SyncIndex(ctx)
			if err != nil || result.DocsUpserted != 3 {
				t.Fatalf("SyncIndex = %+v, %v; want 3 documents", result, err)
			}
			if result.UniqueViolations != 1 {
				t.Errorf("UniqueViolations = %d, want 1: u1 and u2 share an email of the unique index by_email", result.UniqueViolations)
			}
			rows, err := client.Query(ctx, `SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'collection_users' AND name LIKE 'idx!_%' ESCAPE '!' ORDER BY name`)
			if err != nil {
				t.Fatalf("list the indexes of collection_users: %v", err)
			}
			var indexes []string
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					t.Fatal(err)
				}
				indexes = append(indexes, name)
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			if want := []string{"idx_collection_users_by_email", "idx_collection_users_by_name"}; !slices.Equal(indexes, want) {
				t.Errorf("indexes of collection_users = %v, want %v", indexes, want)
			}

			if _, err := client.Put(ctx, "users", "u2", []byte(`{"email":"b@example.com","name":"B"}`)); err != nil {
				t.Fatalf("Put users/u2: %v", err)
			}
			if result, err := client.SyncIndex(ctx); err != nil || result.UniqueViolations != 0 {
				t.Errorf("SyncIndex after the duplicate was resolved = %+v, %v; want no unique violation", result, err)
			}
		})
	}
}

// TestHistoryIndexSurvivesTheReplayOfItsCommit checks a history-mode
// sidecar of an append repository against the client's own Sync. The clone
// writes a document and patches it, without publishing, and indexes both
// commits; another clone publishes a document; Sync then replays the two
// local commits on top of origin's, so the commit the sidecar recorded is
// no longer in the history of main. The next index sync used to fail with
// "last indexed commit not found in repo", and so did every one after it:
// the SDK has no call that rebuilds a sidecar. It must rebuild the sidecar
// from main instead, say so, and leave each row as main has it, the patch
// applied once. With ConflictTheirs the local version of a document that
// both sides wrote leaves main altogether, and the rebuilt row is origin's.
func TestHistoryIndexSurvivesTheReplayOfItsCommit(t *testing.T) {
	remote := sdkSyncRemote(t)
	ctx := context.Background()
	a, b := sdkSyncRepos(t, remote)
	clientB := sdkSyncClient(t, b, true)
	cfg := DefaultConfig(a)
	cfg.AutoSync = false
	cfg.Index.Mode = IndexModeHistory
	clientA := newFormatTestClient(t, cfg)
	indexed := func(docID string) string {
		t.Helper()
		doc, err := clientA.GetIndexed(ctx, "users", docID)
		if err != nil {
			t.Fatalf("GetIndexed users/%s: %v", docID, err)
		}
		return string(doc.Payload)
	}

	if _, err := clientA.PutJSON(ctx, "users", "alice", map[string]any{"n": []int{1}}); err != nil {
		t.Fatalf("local put: %v", err)
	}
	if _, err := clientA.Patch(ctx, "users", "alice", []byte(`[{"op":"add","path":"/n/-","value":2}]`)); err != nil {
		t.Fatalf("local patch: %v", err)
	}
	if err := clientA.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	first, err := clientA.SyncIndex(ctx)
	if err != nil || first.Reset || first.LastCommit != sdkMainHead(t, a) {
		t.Fatalf("index sync of the local commits = %+v, %v", first, err)
	}
	if _, err := clientB.PutJSON(ctx, "users", "bob", map[string]any{"v": "b"}); err != nil {
		t.Fatalf("remote put: %v", err)
	}
	synced, err := clientA.Sync(ctx, SyncOptions{})
	if err != nil || synced.Replayed != 2 || !synced.Pushed {
		t.Fatalf("Sync = %+v, %v; want the two local commits replayed and pushed", synced, err)
	}

	second, err := clientA.SyncIndex(ctx)
	if err != nil {
		t.Fatalf("index sync after the replay: %v", err)
	}
	if !second.Reset || second.LastCommit != synced.LocalHead || second.DocsUpserted != 4 {
		t.Errorf("index sync after the replay = %+v; want a rebuild of the four transactions of main, at %s", second, synced.LocalHead)
	}
	if got := indexed("alice"); got != `{"n":[1,2]}` {
		t.Errorf("alice = %s, want the patch applied once: {\"n\":[1,2]}", got)
	}
	if got := indexed("bob"); got != `{"v":"b"}` {
		t.Errorf("bob = %s, want the document origin had", got)
	}
	if third, err := clientA.SyncIndex(ctx); err != nil || third.Reset || third.TxsApplied != 0 {
		t.Errorf("the index sync after the rebuild = %+v, %v; want nothing left to do", third, err)
	}

	// The local version of a document both sides wrote, indexed, then set
	// aside by the sync: the rebuilt row is the one main has.
	if _, err := clientA.PutJSON(ctx, "users", "bob", map[string]any{"v": "local"}); err != nil {
		t.Fatalf("local put of bob: %v", err)
	}
	if _, err := clientA.SyncIndex(ctx); err != nil || indexed("bob") != `{"v":"local"}` {
		t.Fatalf("index sync of the local version: %v, bob = %s", err, indexed("bob"))
	}
	if _, err := clientB.PutJSON(ctx, "users", "bob", map[string]any{"v": "remote"}); err != nil {
		t.Fatalf("remote put of bob: %v", err)
	}
	if resolved, err := clientA.Sync(ctx, SyncOptions{OnConflict: ConflictTheirs}); err != nil || len(resolved.Conflicts) != 1 {
		t.Fatalf("Sync with theirs = %+v, %v", resolved, err)
	}
	if fourth, err := clientA.SyncIndex(ctx); err != nil || !fourth.Reset || indexed("bob") != `{"v":"remote"}` {
		t.Errorf("index sync after the resolution = %+v, %v, bob = %s; want a rebuild and origin's version", fourth, err, indexed("bob"))
	}
}

// TestHistoryIndexOfACommitTheRepositoryLacksStillFails checks the error
// that remains: a history sidecar whose recorded commit the repository does
// not hold at all, as the sidecar of another repository, is not rebuilt.
// The sync fails with "last indexed commit not found in repo", every time,
// and leaves the rows alone.
func TestHistoryIndexOfACommitTheRepositoryLacksStillFails(t *testing.T) {
	ctx := context.Background()
	cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
	cfg.Index.Mode = IndexModeHistory
	client := newFormatTestClient(t, cfg)
	putFormatTestDocs(t, client, "users", "u1")
	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if _, err := client.SyncIndex(ctx); err != nil {
		t.Fatalf("SyncIndex: %v", err)
	}
	db, err := client.DB()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE ledger_index_state SET last_commit = ?", strings.Repeat("ab", 20)); err != nil {
		t.Fatalf("record a commit of another repository: %v", err)
	}
	for range 2 {
		result, err := client.SyncIndex(ctx)
		if !errors.Is(err, indexapp.ErrCommitNotFound) || err.Error() != "last indexed commit not found in repo" || result != (IndexSyncResult{}) {
			t.Fatalf("SyncIndex = %+v, %v; want \"last indexed commit not found in repo\"", result, err)
		}
	}
	if doc, err := client.GetIndexed(ctx, "users", "u1"); err != nil || string(doc.Payload) != `{"id":"u1"}` {
		t.Fatalf("the row of u1 after the failed syncs = %s, %v", doc.Payload, err)
	}
}
