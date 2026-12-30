package sqliteindex

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// The tests of this file hold the Store, and the index sync on it, to what
// they do at the edges of a sync: a transaction that panics, duplicates the
// Store may only vouch for after it checked them, the time they are stamped
// with, and what two state syncs of several transactions on one file leave
// when one of them does not finish.

// hookedLedger is a testLedger whose state streams call before ahead of
// every batch they deliver, with the number of batches the source delivered
// to this value so far, that one included: two syncs of one ledger then
// each have their own hook.
type hookedLedger struct {
	*testLedger
	before func(n int)
	n      *int
}

// StateTxsSince implements indexapp.CommitSource: the stream of the ledger,
// with before called ahead of each batch.
func (h hookedLedger) StateTxsSince(ctx context.Context, state indexapp.State, limits indexapp.BatchLimits, fn indexapp.StateBatchFunc) (indexapp.StateTxsResult, error) {
	return h.testLedger.StateTxsSince(ctx, state, limits, func(batch indexapp.StateBatch) error {
		*h.n++
		h.before(*h.n)
		return fn(batch)
	})
}

// hookedSync returns the index sync of store from ledger, whose state
// streams call before (see hookedLedger).
func hookedSync(ledger *testLedger, store indexapp.Store, before func(n int)) *indexapp.SyncService {
	codec := testCodec{}
	return indexapp.NewSyncService(indexapp.Ports{Commits: hookedLedger{testLedger: ledger, before: before, n: new(int)}, Store: store},
		chain.Codecs{Canonicalizer: codec, Decoder: codec, Patcher: codec, Hasher: codec}, indexapp.Options{IndexSpecs: ledger})
}

// TestCharOverlappingStateSyncsOfSeveralTransactions pins what the package
// comment of indexapp says is left to two state syncs that overlap while
// each spans several transactions, on two handles of one sidecar as two
// processes have them, one document per transaction. The first reads the
// head c2 and writes u1; then c3 changes every document, and the second
// sync writes u1 and u2 from c3; the first then writes u2, from c2, and its
// process ends; the second writes u3 and records c3. Both left the state
// tree they diff from recorded between their transactions, so neither saw
// the other in the state: the sidecar ends at c3 with the u2 of c2, and
// stays so, since no later diff from c3 lists a document that did not
// change after it. Had the first sync lived, its next transaction would
// have failed and it would have written u2 again from the head
// (TestStateSyncThatLostAfterCommittingDiffsAgainFromItsBase, in
// indexapp).
func TestCharOverlappingStateSyncsOfSeveralTransactions(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	ledger := newTestLedger()
	version := func(v int) []ledgerTx {
		var writes []ledgerTx
		for _, id := range []string{"u1", "u2", "u3"} {
			writes = append(writes, ledgerTx{collection: "users", docID: id, doc: map[string]any{"v": v}})
		}
		return writes
	}
	ledger.commit(version(1)...)
	opts := indexapp.SyncOptions{Mode: indexapp.ModeState, StateBatchSize: 1}
	older, newer := openTestStore(t, path, OpenOptions{Fast: true}), openTestStore(t, path, OpenOptions{Fast: true})
	if _, err := ledgerSync(ledger, older).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState}); err != nil {
		t.Fatalf("sync to c1: %v", err)
	}
	ledger.commit(version(2)...)

	blocked, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	second := hookedSync(ledger, newer, func(n int) {
		if n == 3 { // u1 and u2 are written from c3; u3 waits for the other sync
			blocked <- struct{}{}
			<-release
		}
	})
	olderCtx, endOlder := context.WithCancel(ctx)
	defer endOlder()
	first := hookedSync(ledger, older, func(n int) {
		switch n {
		case 2: // u1 is written from c2
			ledger.commit(version(3)...)
			go func() {
				_, err := second.Sync(ctx, opts)
				done <- err
			}()
			testutil.Receive(t, "the second sync to write two documents", blocked)
		case 3: // u2 is written from c2, over the row of c3
			endOlder()
		}
	})
	if _, err := first.Sync(olderCtx, opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("the sync whose process ends = %v, want its cancellation", err)
	}
	close(release)
	if err := testutil.Receive(t, "the end of the second sync", done); err != nil {
		t.Fatalf("the sync that finishes: %v", err)
	}

	testutil.EqualText(t, "the sidecar two overlapping syncs left", sidecarDump(t, newer),
		"c3|s:c3\nusers:\nu1|{\"v\":3}|tx000007|merge|0\nu2|{\"v\":2}|tx000005|merge|0\nu3|{\"v\":3}|tx000009|merge|0\n")
	if result, err := ledgerSync(ledger, newer).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState}); err != nil || result.TxsApplied != 0 {
		t.Fatalf("the next sync = %+v, %v; want nothing to apply: the state says c3", result, err)
	}
}

// panicCodec is the codec of the ledger tests, but for a canonicalizer that
// panics, as a codec with a defect would.
type panicCodec struct{ testCodec }

// Canonicalize panics with "canonicalizer defect".
func (panicCodec) Canonicalize(context.Context, []byte) ([]byte, error) {
	panic("canonicalizer defect")
}

// TestAPanicInASyncLeavesTheStoreUsable checks, on a real sidecar, that a
// panic inside a transaction of the sync does not leave that transaction
// open: the Store has one connection, which an open transaction holds
// together with the write lock of the file, so every later call of the
// Store, and every writer of the file, would wait for it for good. After
// the panic is recovered the Store answers at once, nothing of the
// transaction is in the file, and the next sync runs.
func TestAPanicInASyncLeavesTheStoreUsable(t *testing.T) {
	for _, mode := range []indexapp.Mode{indexapp.ModeHistory, indexapp.ModeState} {
		t.Run(string(mode), func(t *testing.T) {
			store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
			ledger := newTestLedger()
			ledger.commit(ledgerTx{collection: "users", docID: "u1", doc: map[string]any{"v": 1}})
			codec := panicCodec{}
			broken := indexapp.NewSyncService(indexapp.Ports{Commits: ledger, Store: store},
				chain.Codecs{Canonicalizer: codec, Decoder: codec, Patcher: codec, Hasher: codec}, indexapp.Options{})
			func() {
				defer func() {
					if got := recover(); got != "canonicalizer defect" {
						t.Errorf("recovered %v, want the panic of the canonicalizer", got)
					}
				}()
				_, _ = broken.Sync(context.Background(), indexapp.SyncOptions{Mode: mode})
			}()

			soon, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			state, err := store.GetState(soon)
			if err != nil || state != (indexapp.State{}) {
				t.Fatalf("GetState after the panic = %+v, %v; want the state of an empty sidecar, at once", state, err)
			}
			if n := queryInt(t, store.DB(), "SELECT COUNT(*) FROM collection_registry"); n != 0 {
				t.Fatalf("the transaction that panicked left %d collection(s)", n)
			}
			result, err := ledgerSync(ledger, store).Sync(soon, indexapp.SyncOptions{Mode: mode})
			if err != nil || result.DocsUpserted != 1 {
				t.Fatalf("the sync after the panic = %+v, %v", result, err)
			}
		})
	}
}

// TestStoreVouchesOnlyForTheSpecsItRefreshed checks what the Store may skip
// a scan for. Two documents with one email are written and re-checked, but
// for other specs than by_email (none, or another unique spec), so nobody
// looked at their emails; a later refresh for by_email names another
// document. The Store must not take the duplicates of by_email for exact in
// the next transaction: that one scans and records the duplicate. A refresh
// for other specs used to count as one for all, and the duplicate was never
// recorded. The two documents are written in the transaction of the full
// refresh, or in a later one that has none, where the Store compares the
// specs of the refresh when the transaction commits.
func TestStoreVouchesOnlyForTheSpecsItRefreshed(t *testing.T) {
	byEmail := []domain.IndexSpec{emailUnique()}
	c1, c2 := indexapp.State{LastCommit: "c1"}, indexapp.State{LastCommit: "c2"}
	twins := func(t *testing.T, ctx context.Context, tx indexapp.StoreTx, refreshed []domain.IndexSpec, again bool) {
		for _, id := range []string{"u1", "u2"} {
			record := indexapp.DocRecord{DocID: id, Payload: []byte(`{"email":"a","org":"` + id + `"}`), TxHash: "h", TxID: "t", Op: "put"}
			if err := tx.UpsertDoc(ctx, "users", record); err != nil {
				t.Errorf("UpsertDoc(%s): %v", id, err)
			}
		}
		if err := tx.RefreshUniqueViolations(ctx, "users", refreshed, indexapp.ViolationScope{DocIDs: []string{"u1", "u2"}}); err != nil {
			t.Errorf("refresh of the documents: %v", err)
		}
		if !again {
			return
		}
		// A later refresh for the right specs names another document: u1
		// and u2 stay unchecked.
		if err := tx.RefreshUniqueViolations(ctx, "users", byEmail, indexapp.ViolationScope{DocIDs: []string{"u9"}}); err != nil {
			t.Errorf("refresh of another document: %v", err)
		}
	}
	first := func(t *testing.T, ctx context.Context, tx indexapp.StoreTx, specs []domain.IndexSpec) {
		if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
			t.Errorf("EnsureCollection: %v", err)
		}
		if err := tx.EnsureIndexes(ctx, "users", specs); err != nil {
			t.Errorf("EnsureIndexes: %v", err)
		}
		if err := tx.RefreshUniqueViolations(ctx, "users", byEmail, indexapp.ViolationScope{Full: true}); err != nil {
			t.Errorf("full refresh: %v", err)
		}
	}
	// scanned runs the transaction of a sync that writes nothing, at state,
	// and returns how many duplicates are recorded after it.
	scanned := func(t *testing.T, store *Store, state indexapp.State) int {
		t.Helper()
		charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
			if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
				t.Errorf("EnsureCollection: %v", err)
			}
			if err := tx.RefreshUniqueViolations(ctx, "users", byEmail, indexapp.ViolationScope{Full: true, Recorded: state}); err != nil {
				t.Errorf("full refresh: %v", err)
			}
			if err := tx.SetState(ctx, state, state); err != nil {
				t.Errorf("SetState: %v", err)
			}
		})
		return len(violations(t, store, "users"))
	}
	for name, other := range map[string][]domain.IndexSpec{
		"no spec":      nil,
		"another spec": {{Name: "by_org", Fields: []string{"org"}, Unique: true}},
	} {
		t.Run(name+", in the transaction of the full refresh", func(t *testing.T) {
			store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
			charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
				first(t, ctx, tx, append(byEmail[:1:1], other...))
				twins(t, ctx, tx, other, true)
				if err := tx.SetState(ctx, indexapp.State{}, c1); err != nil {
					t.Errorf("SetState: %v", err)
				}
			})
			if n := len(violations(t, store, "users")); n != 0 {
				t.Fatalf("%d violation(s) recorded before anything checked the emails", n)
			}
			if n := scanned(t, store, c1); n != 1 {
				t.Fatalf("the full refresh recorded %d violation(s), want the duplicate email of u1 and u2: the Store vouched for specs it had not refreshed", n)
			}
		})
		for _, again := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, in a transaction without a full refresh (another refresh after: %v)", name, again), func(t *testing.T) {
				store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
				charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
					first(t, ctx, tx, append(byEmail[:1:1], other...))
					if err := tx.SetState(ctx, indexapp.State{}, c1); err != nil {
						t.Errorf("SetState: %v", err)
					}
				})
				charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
					if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
						t.Errorf("EnsureCollection: %v", err)
					}
					twins(t, ctx, tx, other, again)
					if err := tx.SetState(ctx, c1, c2); err != nil {
						t.Errorf("SetState: %v", err)
					}
				})
				if n := scanned(t, store, c2); n != 1 {
					t.Fatalf("the full refresh recorded %d violation(s), want the duplicate email of u1 and u2: the Store vouched for specs it had not refreshed", n)
				}
			})
		}
	}

	// The same transactions with the documents re-checked for by_email: the
	// Store then vouches, and the next full refresh does not scan, which
	// shows in a duplicate erased behind its back that stays erased.
	t.Run("the specs vouched for, in a transaction without a full refresh", func(t *testing.T) {
		store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
		charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
			first(t, ctx, tx, byEmail)
			if err := tx.SetState(ctx, indexapp.State{}, c1); err != nil {
				t.Errorf("SetState: %v", err)
			}
		})
		charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
			if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
				t.Errorf("EnsureCollection: %v", err)
			}
			for _, id := range []string{"u1", "u2"} {
				if err := tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: id, Payload: []byte(`{"email":"a"}`), TxHash: "h", TxID: "t", Op: "put"}); err != nil {
					t.Errorf("UpsertDoc(%s): %v", id, err)
				}
			}
			if err := tx.RefreshUniqueViolations(ctx, "users", byEmail, indexapp.ViolationScope{DocIDs: []string{"u1", "u2"}}); err != nil {
				t.Errorf("refresh of the documents: %v", err)
			}
			if err := tx.SetState(ctx, c1, c2); err != nil {
				t.Errorf("SetState: %v", err)
			}
		})
		if n := len(violations(t, store, "users")); n != 1 {
			t.Fatalf("the refresh of the documents recorded %d violation(s), want 1", n)
		}
		if _, err := store.DB().Exec("DELETE FROM ledger_index_violations"); err != nil {
			t.Fatalf("erase the violation: %v", err)
		}
		if n := scanned(t, store, c2); n != 0 {
			t.Fatalf("the full refresh scanned (%d violation(s) back), want the Store to vouch for the specs it refreshed", n)
		}
	})
}

// fixedClock is a clock that always reads at.
type fixedClock struct{ at time.Time }

// Now returns the fixed time.
func (c fixedClock) Now() time.Time { return c.at }

// TestViolationsAreStampedByTheClockOfTheStore checks where detected_at
// comes from: the clock given to the Store when it was opened, not the wall
// clock read where the violation is written. A key that keeps colliding
// keeps the time it was first seen at, whatever the clock reads later.
func TestViolationsAreStampedByTheClockOfTheStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	first := time.Date(2001, 2, 3, 4, 5, 6, 789, time.UTC)
	byEmail := []domain.IndexSpec{emailUnique()}
	detected := func(store *Store) string {
		return charRows(t, store.DB(), "SELECT doc_ids_json, detected_at FROM ledger_index_violations ORDER BY 1")
	}

	store := openTestStore(t, path, OpenOptions{Fast: true, Clock: fixedClock{first}})
	refreshUnit(t, store, byEmail, map[string]string{"u1": `{"email":"a"}`, "u2": `{"email":"a"}`}, indexapp.State{LastCommit: "c1"})
	want := `["u1","u2"]|` + "981173106000000789\n"
	if got := detected(store); got != want {
		t.Fatalf("violations = %q, want the time of the Store's clock: %q", got, want)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	later := openTestStore(t, path, OpenOptions{Fast: true, Clock: fixedClock{first.Add(time.Hour)}})
	refreshUnit(t, later, byEmail, map[string]string{"u3": `{"email":"a"}`, "u4": `{"email":"b"}`, "u5": `{"email":"b"}`}, indexapp.State{LastCommit: "c2"})
	want = `["u1","u2","u3"]|` + "981173106000000789\n" + `["u4","u5"]|` + "981176706000000789\n"
	if got := detected(later); got != want {
		t.Fatalf("violations = %q, want the first key at its first time and the new one an hour later: %q", got, want)
	}

	// Without a clock the Store reads the wall clock.
	plain := openTestStore(t, filepath.Join(t.TempDir(), "plain.db"), OpenOptions{Fast: true})
	before := time.Now().UnixNano()
	refreshUnit(t, plain, byEmail, map[string]string{"u1": `{"email":"a"}`, "u2": `{"email":"a"}`}, indexapp.State{LastCommit: "c1"})
	if at := int64(queryInt(t, plain.DB(), "SELECT detected_at FROM ledger_index_violations")); at < before || at > time.Now().UnixNano() {
		t.Fatalf("detected_at = %d, want the wall clock's time, between %d and now", at, before)
	}
}

// BenchmarkReadDoc measures the read the SDK's GetIndexed makes of a
// document of the sidecar, with the statement of its collection kept: the
// time and the allocations of one row.
func BenchmarkReadDoc(b *testing.B) {
	ctx := context.Background()
	store, err := OpenWithOptions(ctx, filepath.Join(b.TempDir(), "index.db"), OpenOptions{Fast: true})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	tx, err := store.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := tx.EnsureCollection(ctx, "users"); err != nil {
		b.Fatal(err)
	}
	record := indexapp.DocRecord{DocID: "u1", Payload: []byte(`{"email":"a@example.com","name":"A"}`), TxHash: "h", TxID: "t", Op: "put", SchemaVersion: "1", UpdatedAt: 1}
	if err := tx.UpsertDoc(ctx, "users", record); err != nil {
		b.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if _, found, err := store.ReadDoc(ctx, "users", "u1"); err != nil || !found {
		b.Fatalf("ReadDoc: %v, %v", found, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, found, err := store.ReadDoc(ctx, "users", "u1"); err != nil || !found {
			b.Fatalf("ReadDoc: %v, %v", found, err)
		}
	}
}

// BenchmarkLedgerSync measures the index sync on a real sidecar, from the
// ledger in memory, on the two paths the gated benchmark of ./bench does not
// take. "unique" is the steady state of a collection with a unique spec:
// one document written, then a sync, which asks for a full refresh of the
// duplicates (the Store vouches for it) and re-checks the document written.
// "batches" builds a sidecar of 3,000 documents in three transactions of a
// state sync. "history" replays 200 commits of that collection with the
// unique spec, a transaction each: only the first asks for a full refresh,
// and each of the others re-checks its document against what the Store
// vouches for.
func BenchmarkLedgerSync(b *testing.B) {
	ctx := context.Background()
	open := func(b *testing.B, name string) *Store {
		b.Helper()
		store, err := OpenWithOptions(ctx, filepath.Join(b.TempDir(), name), OpenOptions{Fast: true})
		if err != nil {
			b.Fatal(err)
		}
		return store
	}
	b.Run("unique", func(b *testing.B) {
		ledger := newTestLedger()
		ledger.specs["users"] = []domain.IndexSpec{emailUnique()}
		write := func(i int) {
			id := "u" + strconv.Itoa(i)
			ledger.commit(ledgerTx{collection: "users", docID: id, doc: map[string]any{"email": id + "@example.com"}})
		}
		for i := range 100 {
			write(i)
		}
		store := open(b, "index.db")
		defer func() { _ = store.Close() }()
		service := ledgerSync(ledger, store)
		opts := indexapp.SyncOptions{Mode: indexapp.ModeState}
		if _, err := service.Sync(ctx, opts); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			write(100 + i)
			b.StartTimer()
			if result, err := service.Sync(ctx, opts); err != nil || result.DocsUpserted != 1 {
				b.Fatalf("Sync = %+v, %v", result, err)
			}
		}
	})
	b.Run("history", func(b *testing.B) {
		ledger := newTestLedger()
		ledger.specs["users"] = []domain.IndexSpec{emailUnique()}
		for i := range 200 {
			id := "u" + strconv.Itoa(i)
			ledger.commit(ledgerTx{collection: "users", docID: id, doc: map[string]any{"email": id + "@example.com"}})
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			store := open(b, "index-"+strconv.Itoa(i)+".db")
			b.StartTimer()
			result, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeHistory, BatchCommits: 1})
			b.StopTimer()
			if err != nil || result.DocsUpserted != 200 || result.Batches != 200 {
				b.Fatalf("Sync = %+v, %v", result, err)
			}
			_ = store.Close()
			b.StartTimer()
		}
	})
	b.Run("batches", func(b *testing.B) {
		ledger := newTestLedger()
		writes := make([]ledgerTx, 3000)
		for i := range writes {
			writes[i] = ledgerTx{collection: "users", docID: "u" + strconv.Itoa(i), doc: map[string]any{"n": i}}
		}
		ledger.commit(writes...)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			store := open(b, "index-"+strconv.Itoa(i)+".db")
			b.StartTimer()
			result, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState, StateBatchSize: 1000})
			b.StopTimer()
			if err != nil || result.DocsUpserted != 3000 || result.Batches != 3 {
				b.Fatalf("Sync = %+v, %v", result, err)
			}
			_ = store.Close()
			b.StartTimer()
		}
	})
}
