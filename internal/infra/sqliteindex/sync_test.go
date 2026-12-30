package sqliteindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// The tests of this file run the index sync (indexapp.SyncService) on real
// sidecars, from testLedger, a repository in memory that serves the history
// and the state of its documents as the git adapter does. They check what
// only the two together can show: the state as a precondition of every
// transaction, and the duplicates the Store vouches for instead of
// scanning.

// testLedger is a repository in memory: commits of transactions, oldest
// first, and the state tree after each, which holds for every document the
// transaction that carries it whole. Transactions are JSON (testCodec
// decodes them), and a patch is a JSON object whose members replace those of
// the document.
//
// The hooks: failList and failState end a listing or a state stream with
// an error, the stream after it delivered failState batches; onList and
// onBatch run before a listing returns and before each batch of a stream
// is delivered, for a test that lets another sync run in between.
// Concurrency: not safe for concurrent use; a sync calls it from one
// goroutine.
type testLedger struct {
	commits []string
	txs     map[string][]indexapp.CommitTx
	states  map[string]map[string][]byte // state tree → "collection/doc" → its state transaction
	docs    map[string]map[string]any    // "collection/doc" → the live document
	specs   map[string][]domain.IndexSpec
	seq     int

	failList  error
	failState int
	onList    func()
	onBatch   func(n int)
}

// newTestLedger returns an empty repository: no commit, no state, no spec.
func newTestLedger() *testLedger {
	return &testLedger{
		txs:    map[string][]indexapp.CommitTx{},
		states: map[string]map[string][]byte{"": {}},
		docs:   map[string]map[string]any{},
		specs:  map[string][]domain.IndexSpec{},
	}
}

// ledgerTx is one write of a commit: a put of doc (a patch of it when patch
// is set and the document is live), or a delete when doc is nil.
type ledgerTx struct {
	collection, docID string
	doc               map[string]any
	patch             bool
}

// head returns the hash of the last commit, "" when there is none.
func (l *testLedger) head() string {
	if len(l.commits) == 0 {
		return ""
	}
	return l.commits[len(l.commits)-1]
}

// commit adds a commit that holds writes, in order, and the state tree
// after it, and returns its hash. A patch of a document that is not live is
// written as a put, as the document service refuses the patch.
//
// Time: O(w + n) | Space: O(w + n), where w is len(writes) and n the number
// of documents, whose state entries the new tree copies.
func (l *testLedger) commit(writes ...ledgerTx) string {
	hash := "c" + strconv.Itoa(len(l.commits)+1)
	state := map[string][]byte{}
	for key, blob := range l.states["s:"+l.head()] {
		state[key] = blob
	}
	for _, w := range writes {
		l.seq++
		key := w.collection + "/" + w.docID
		tx := domain.Transaction{TxID: fmt.Sprintf("tx%06d", l.seq), Timestamp: int64(l.seq), Collection: w.collection, DocID: w.docID}
		live := l.docs[key]
		switch {
		case w.doc == nil:
			tx.Op = domain.TxOpDelete
			delete(l.docs, key)
		case w.patch && live != nil:
			tx.Op, tx.Patch = domain.TxOpPatch, ledgerJSON(w.doc)
			merged := map[string]any{}
			for name, value := range live {
				merged[name] = value
			}
			for name, value := range w.doc {
				merged[name] = value
			}
			l.docs[key] = merged
		default:
			tx.Op, tx.Snapshot = domain.TxOpPut, ledgerJSON(w.doc)
			l.docs[key] = w.doc
		}
		l.txs[hash] = append(l.txs[hash], indexapp.CommitTx{Path: "documents/" + key + "/" + tx.TxID, Bytes: ledgerJSON(tx)})

		whole := tx
		whole.Patch = nil
		if tx.Op != domain.TxOpDelete {
			whole.Op, whole.Snapshot = domain.TxOpMerge, ledgerJSON(l.docs[key])
		}
		state[key] = ledgerJSON(whole)
	}
	l.commits = append(l.commits, hash)
	l.states["s:"+hash] = state
	return hash
}

// ledgerJSON encodes value, whose members encoding/json writes in the order
// of their names, so that a document has one text however it was built.
func ledgerJSON(value any) []byte {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}

// ListCommitHashes implements indexapp.CommitSource: the commits after
// sinceHash, ErrCommitNotFound for one the repository does not have.
func (l *testLedger) ListCommitHashes(_ context.Context, sinceHash string) ([]string, error) {
	if l.onList != nil {
		l.onList()
	}
	if l.failList != nil {
		return nil, l.failList
	}
	at := slices.Index(l.commits, sinceHash)
	if sinceHash != "" && at < 0 {
		return nil, indexapp.ErrCommitNotFound
	}
	return slices.Clone(l.commits[at+1:]), nil
}

// CommitTxs implements indexapp.CommitSource.
func (l *testLedger) CommitTxs(_ context.Context, commitHash string) ([]indexapp.CommitTx, error) {
	return l.txs[commitHash], nil
}

// StateTxsSince implements indexapp.CommitSource as the git adapter does:
// it pins the head, takes the recorded state tree as the base, or else the
// state tree of the recorded commit, or else nothing, and streams the state
// transactions that differ, by document, in batches of limits.MaxTxs.
//
// Time: O(n·log n) | Space: O(n), where n is the number of documents.
func (l *testLedger) StateTxsSince(_ context.Context, state indexapp.State, limits indexapp.BatchLimits, fn indexapp.StateBatchFunc) (indexapp.StateTxsResult, error) {
	if len(l.commits) == 0 {
		return indexapp.StateTxsResult{}, nil
	}
	base := l.states[state.LastStateTree]
	if state.LastStateTree == "" && state.LastCommit != "" {
		known := false
		if base, known = l.states["s:"+state.LastCommit]; !known {
			return indexapp.StateTxsResult{}, indexapp.ErrCommitNotFound
		}
	}
	result := indexapp.StateTxsResult{HeadHash: l.head(), StateHash: "s:" + l.head()}
	var changed []indexapp.CommitTx
	for key, blob := range l.states[result.StateHash] {
		if string(base[key]) != string(blob) {
			changed = append(changed, indexapp.CommitTx{Path: "state/" + key, Bytes: blob})
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i].Path < changed[j].Path })
	for n := 1; ; n++ {
		if l.onBatch != nil {
			l.onBatch(n)
		}
		if l.failState > 0 && n > l.failState {
			return result, errors.New("state stream interrupted")
		}
		size := min(limits.MaxTxs, len(changed))
		batch := indexapp.StateBatch{HeadHash: result.HeadHash, StateHash: result.StateHash, Txs: changed[:size], Last: size == len(changed)}
		if err := fn(batch); err != nil || batch.Last {
			return result, err
		}
		changed = changed[size:]
	}
}

// ReadCollectionIndexes implements indexapp.SpecReader.
func (l *testLedger) ReadCollectionIndexes(_ context.Context, collection string) ([]domain.IndexSpec, error) {
	return l.specs[collection], nil
}

// testCodec is the codecs of the ledger's transactions: it decodes their
// JSON, keeps a document as it is (ledgerJSON's text is canonical), applies
// a patch by replacing the members it names, and names bytes by their
// length and first bytes, which is enough for a row's tx_hash.
type testCodec struct{}

// Decode implements chain.Decoder.
func (testCodec) Decode(data []byte) (domain.Transaction, error) {
	var tx domain.Transaction
	err := json.Unmarshal(data, &tx)
	return tx, err
}

// Canonicalize implements chain.Canonicalizer.
func (testCodec) Canonicalize(_ context.Context, input []byte) ([]byte, error) { return input, nil }

// Apply implements chain.Patcher.
func (testCodec) Apply(_ context.Context, doc, patch []byte) ([]byte, error) {
	var merged, members map[string]any
	if err := json.Unmarshal(doc, &merged); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(patch, &members); err != nil {
		return nil, err
	}
	for name, value := range members {
		merged[name] = value
	}
	return ledgerJSON(merged), nil
}

// SumHex implements chain.Hasher.
func (testCodec) SumHex(data []byte) string {
	return fmt.Sprintf("%d:%.16x", len(data), data)
}

// ledgerSync returns the index sync of store from ledger, with its specs.
func ledgerSync(ledger *testLedger, store indexapp.Store) *indexapp.SyncService {
	codec := testCodec{}
	return indexapp.NewSyncService(indexapp.Ports{Commits: ledger, Store: store},
		chain.Codecs{Canonicalizer: codec, Decoder: codec, Patcher: codec, Hasher: codec}, indexapp.Options{IndexSpecs: ledger})
}

// sidecarDump returns what a sync leaves in a sidecar, as text: the state,
// every violation but for the time it was detected, and every row of every
// collection, each list in a fixed order.
//
// Time: O(r·log r) | Space: O(r), where r is the number of rows dumped.
func sidecarDump(t *testing.T, store *Store) string {
	t.Helper()
	var b strings.Builder
	b.WriteString(charRows(t, store.DB(), "SELECT last_commit, last_state_tree FROM ledger_index_state"))
	b.WriteString(charRows(t, store.DB(), "SELECT collection, index_name, key_json, doc_ids_json FROM ledger_index_violations ORDER BY 1, 2, 3"))
	rows, err := store.DB().Query("SELECT collection, table_name FROM collection_registry ORDER BY collection")
	if err != nil {
		t.Fatalf("list collections: %v", err)
	}
	tables := map[string]string{}
	var names []string
	for rows.Next() {
		var collection, table string
		if err := rows.Scan(&collection, &table); err != nil {
			t.Fatalf("scan collection: %v", err)
		}
		tables[collection] = table
		names = append(names, collection)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close collections: %v", err)
	}
	for _, collection := range names {
		b.WriteString(collection + ":\n")
		b.WriteString(charRows(t, store.DB(), "SELECT doc_id, CAST(payload AS TEXT), tx_id, op, deleted FROM "+QuoteIdent(tables[collection])+" ORDER BY doc_id"))
	}
	return b.String()
}

// TestSetStateIsConditionalOnTheRecordedState checks the precondition of a
// transaction: SetState records the next state where the sidecar records
// the expected one, also when the two are equal, and fails with
// indexapp.ErrStateChanged, writing nothing, where it records another, as
// after a commit through another handle of the file. A state row someone
// removed counts as nothing indexed, for a transaction that expects that
// and for no other.
func TestSetStateIsConditionalOnTheRecordedState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	store := openTestStore(t, path, OpenOptions{Fast: true})
	other := openTestStore(t, path, OpenOptions{Fast: true})
	c1, c2 := indexapp.State{LastCommit: "c1", LastStateTree: "s1"}, indexapp.State{LastCommit: "c2"}
	set := func(s *Store, expected, next indexapp.State) error {
		t.Helper()
		tx, err := s.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, err := tx.EnsureCollection(ctx, "docs"); err != nil {
			t.Fatalf("EnsureCollection: %v", err)
		}
		record := indexapp.DocRecord{DocID: next.LastCommit, Payload: []byte(`{}`), TxHash: "h", TxID: "t", Op: "put"}
		if err := tx.UpsertDoc(ctx, "docs", record); err != nil {
			t.Fatalf("UpsertDoc: %v", err)
		}
		if err := tx.SetState(ctx, expected, next); err != nil {
			if rollback := tx.Rollback(); rollback != nil {
				t.Fatalf("rollback: %v", rollback)
			}
			return err
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		return nil
	}
	state := func() indexapp.State {
		t.Helper()
		got, err := store.GetState(ctx)
		if err != nil {
			t.Fatalf("GetState: %v", err)
		}
		return got
	}

	if err := set(store, indexapp.State{}, c1); err != nil || state() != c1 {
		t.Fatalf("from a new sidecar: %v, state %+v", err, state())
	}
	if err := set(store, c1, c1); err != nil || state() != c1 {
		t.Fatalf("a check that records the same state: %v, state %+v", err, state())
	}
	if err := set(other, c1, c2); err != nil {
		t.Fatalf("through another handle: %v", err)
	}
	for _, stale := range []indexapp.State{c1, {}, {LastCommit: "c2", LastStateTree: "s1"}, {LastCommit: "C2"}} {
		err := set(store, stale, indexapp.State{LastCommit: "lost"})
		if !errors.Is(err, indexapp.ErrStateChanged) || err.Error() != "update index state: index state changed by another sync" {
			t.Fatalf("expecting %+v where the sidecar records c2: %v", stale, err)
		}
	}
	if state() != c2 || queryInt(t, store.DB(), "SELECT COUNT(*) FROM collection_docs WHERE doc_id = 'lost'") != 0 {
		t.Fatalf("a transaction that lost left something: state %+v", state())
	}
	if err := set(store, c2, c1); err != nil || state() != c1 {
		t.Fatalf("expecting what the sidecar records: %v, state %+v", err, state())
	}

	if _, err := store.DB().Exec("DELETE FROM ledger_index_state"); err != nil {
		t.Fatalf("delete the state row: %v", err)
	}
	if err := set(store, c1, c2); !errors.Is(err, indexapp.ErrStateChanged) {
		t.Fatalf("expecting c1 where the state row is gone: %v", err)
	}
	if err := set(store, indexapp.State{}, c2); err != nil || state() != c2 {
		t.Fatalf("expecting nothing indexed where the state row is gone: %v, state %+v", err, state())
	}
}

// TestGetStateKeepsOneStatementUntilClose checks the statement the Store
// keeps prepared for GetState: the first read prepares it, the reads after
// it run it and see what transactions recorded since, through this Store or
// another, and Close drops it, after which a read fails as it always did,
// with the error of the closed database and not of a closed statement.
func TestGetStateKeepsOneStatementUntilClose(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	store := openTestStore(t, path, OpenOptions{Fast: true})
	other := openTestStore(t, path, OpenOptions{Fast: true})
	if store.stateRead != nil {
		t.Fatal("a statement is prepared before the first read")
	}
	last := indexapp.State{}
	for i, writer := range []*Store{store, other, store} {
		next := indexapp.State{LastCommit: "c" + strconv.Itoa(i), LastStateTree: "s" + strconv.Itoa(i)}
		charTx(t, writer, func(ctx context.Context, tx indexapp.StoreTx) {
			if err := tx.SetState(ctx, last, next); err != nil {
				t.Errorf("SetState: %v", err)
			}
		})
		last = next
		kept := store.stateRead
		if got, err := store.GetState(ctx); err != nil || got != next {
			t.Fatalf("GetState after write %d = %+v, %v; want %+v", i, got, err, next)
		}
		if store.stateRead == nil || i > 0 && store.stateRead != kept {
			t.Fatalf("GetState after write %d did not keep its statement", i)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if store.stateRead != nil {
		t.Fatal("Close left the statement of GetState")
	}
	if _, err := store.GetState(ctx); err == nil || err.Error() != "read index state: sql: database is closed" || store.stateRead != nil {
		t.Fatalf("GetState on a closed store = %v", err)
	}
}

// TestOverlappingSyncsOfOneSidecarApplyAPatchOnce is the probe of the
// review on real sidecars, in both pairings it named: two handles of one
// file, as `index watch` and `index sync` are in two processes, and one
// handle, as a watch and a manual sync of one SDK client are. Both syncs
// read the sidecar at the first commit; the second runs to its end while
// the first lists its commits. The document holds the patch once: the
// first sync's transaction fails on the state and it starts again.
func TestOverlappingSyncsOfOneSidecarApplyAPatchOnce(t *testing.T) {
	for _, handles := range []string{"two handles", "one handle"} {
		t.Run(handles, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "index.db")
			first := openTestStore(t, path, OpenOptions{Fast: true})
			second := first
			if handles == "two handles" {
				second = openTestStore(t, path, OpenOptions{Fast: true})
			}
			ledger := newTestLedger()
			ledger.commit(ledgerTx{collection: "docs", docID: "d", doc: map[string]any{"n": 1}})
			if _, err := ledgerSync(ledger, first).Sync(ctx, indexapp.SyncOptions{}); err != nil {
				t.Fatalf("first sync: %v", err)
			}
			ledger.commit(ledgerTx{collection: "docs", docID: "d", doc: map[string]any{"m": 2}, patch: true})

			ledger.onList = func() {
				ledger.onList = nil
				if _, err := ledgerSync(ledger, second).Sync(ctx, indexapp.SyncOptions{}); err != nil {
					t.Errorf("the sync that overlaps: %v", err)
				}
			}
			result, err := ledgerSync(ledger, first).Sync(ctx, indexapp.SyncOptions{})
			if err != nil {
				t.Fatalf("the sync that lost: %v", err)
			}
			if result.TxsApplied != 0 || result.LastCommit != "c2" {
				t.Errorf("the sync that lost = %+v, want nothing applied and c2", result)
			}
			record, found, err := first.ReadDoc(ctx, "docs", "d")
			if err != nil || !found || string(record.Payload) != `{"m":2,"n":1}` || record.Op != "patch" {
				t.Fatalf("ReadDoc(docs/d) = %s (%s), %v, %v", record.Payload, record.Op, found, err)
			}
			if state, err := first.GetState(ctx); err != nil || state != (indexapp.State{LastCommit: "c2"}) {
				t.Fatalf("state = %+v, %v", state, err)
			}
		})
	}
}

// TestHistorySyncAfterInterruptedStateSyncOnARealSidecar interrupts a state
// sync of three documents after its first transaction and then syncs the
// history: the sidecar records the state tree the state sync diffed from
// and no commit, so the history sync replays every commit, and the rows
// are those of a sidecar built by the history sync alone.
func TestHistorySyncAfterInterruptedStateSyncOnARealSidecar(t *testing.T) {
	ctx := context.Background()
	ledger := newTestLedger()
	for _, id := range []string{"a", "b", "c"} {
		ledger.commit(ledgerTx{collection: "docs", docID: id, doc: map[string]any{"v": 1}})
	}
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	if _, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState}); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	base, err := store.GetState(ctx)
	if err != nil {
		t.Fatalf("GetState: %v", err)
	}
	for _, id := range []string{"a", "b", "c"} {
		ledger.commit(ledgerTx{collection: "docs", docID: id, doc: map[string]any{"w": 2}, patch: true})
	}

	ledger.failState = 1
	if _, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState, StateBatchSize: 1}); err == nil {
		t.Fatal("expected the interruption")
	}
	ledger.failState = 0
	if state, err := store.GetState(ctx); err != nil || state != (indexapp.State{LastStateTree: base.LastStateTree}) {
		t.Fatalf("state after the interruption = %+v, %v; want the tree diffed from and no commit", state, err)
	}
	result, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{})
	if err != nil || result.Commits != 6 || result.LastCommit != ledger.head() {
		t.Fatalf("history sync after the interruption = %+v, %v; want every commit replayed", result, err)
	}

	clean := openTestStore(t, filepath.Join(t.TempDir(), "clean.db"), OpenOptions{Fast: true})
	if _, err := ledgerSync(ledger, clean).Sync(ctx, indexapp.SyncOptions{}); err != nil {
		t.Fatalf("clean history sync: %v", err)
	}
	testutil.EqualText(t, "the sidecar after the interruption and the replay", sidecarDump(t, store), sidecarDump(t, clean))
}

// refreshUnit runs what a sync runs in one transaction for the collection
// users (refreshUnitOf).
func refreshUnit(t *testing.T, store *Store, specs []domain.IndexSpec, docs map[string]string, next indexapp.State) {
	t.Helper()
	refreshUnitOf(t, store, "users", specs, docs, next)
}

// refreshUnitOf runs what a sync runs in one transaction for one
// collection: it reads the state, ensures the collection and the indexes of
// specs, asks for a full refresh of the duplicates of the unique ones at
// that state, writes docs, records next and refreshes the documents
// written.
func refreshUnitOf(t *testing.T, store *Store, collection string, specs []domain.IndexSpec, docs map[string]string, next indexapp.State) {
	t.Helper()
	ctx := context.Background()
	recorded, err := store.GetState(ctx)
	if err != nil {
		t.Fatalf("GetState: %v", err)
	}
	charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
		if _, err := tx.EnsureCollection(ctx, collection); err != nil {
			t.Errorf("EnsureCollection: %v", err)
		}
		if err := tx.EnsureIndexes(ctx, collection, specs); err != nil {
			t.Errorf("EnsureIndexes: %v", err)
		}
		unique := uniqueOnly(specs)
		if err := tx.RefreshUniqueViolations(ctx, collection, unique, indexapp.ViolationScope{Full: true, Recorded: recorded}); err != nil {
			t.Errorf("full refresh: %v", err)
		}
		var ids []string
		for id, payload := range docs {
			ids = append(ids, id)
			record := indexapp.DocRecord{DocID: id, Payload: []byte(payload), TxHash: "h", TxID: "t", Op: "put"}
			if err := tx.UpsertDoc(ctx, collection, record); err != nil {
				t.Errorf("UpsertDoc(%s): %v", id, err)
			}
		}
		if err := tx.SetState(ctx, recorded, next); err != nil {
			t.Errorf("SetState: %v", err)
		}
		if err := tx.RefreshUniqueViolations(ctx, collection, unique, indexapp.ViolationScope{DocIDs: ids}); err != nil {
			t.Errorf("refresh of the documents: %v", err)
		}
	})
}

// TestFullRefreshScansOnlyWhenTheStoreCannotVouch checks when a full
// refresh of the duplicates scans every key. The test erases the recorded
// duplicate of two documents, straight from the table and without moving
// the state, and then syncs a third document: only a scan of every key
// records the duplicate again. It stays erased when the Store vouches for
// the duplicates (same specs, the state it left, no index rebuilt), which
// is also what the Store cannot see; it is back after everything that takes
// the vouching away: a spec that changed, an index that was rebuilt, a
// commit through another handle, a transaction that did not check the
// state, and another Store of the same file.
func TestFullRefreshScansOnlyWhenTheStoreCannotVouch(t *testing.T) {
	ctx := context.Background()
	byEmail := []domain.IndexSpec{emailUnique()}
	twins := map[string]string{"u1": `{"email":"a","org":"x"}`, "u2": `{"email":"a","org":"x"}`}
	state := func(n int) indexapp.State { return indexapp.State{LastCommit: "c" + strconv.Itoa(n)} }
	open := func(t *testing.T) (*Store, string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "index.db")
		store := openTestStore(t, path, OpenOptions{Fast: true})
		refreshUnit(t, store, byEmail, twins, state(1))
		if n := len(violations(t, store, "users")); n != 1 {
			t.Fatalf("the duplicate of u1 and u2 is recorded %d times, want once", n)
		}
		if _, err := store.DB().Exec("DELETE FROM ledger_index_violations"); err != nil {
			t.Fatalf("erase the violation: %v", err)
		}
		return store, path
	}

	for _, tc := range []struct {
		name string
		// between runs after the duplicate was erased and returns the Store
		// and the specs of the next unit.
		between func(t *testing.T, store *Store, path string) (*Store, []domain.IndexSpec)
		scanned bool
	}{
		{name: "nothing changed", between: func(_ *testing.T, store *Store, _ string) (*Store, []domain.IndexSpec) { return store, byEmail }},
		{name: "a spec of another name added", scanned: true, between: func(_ *testing.T, store *Store, _ string) (*Store, []domain.IndexSpec) {
			return store, append([]domain.IndexSpec{{Name: "by_org", Fields: []string{"org"}, Unique: true}}, byEmail...)
		}},
		{name: "the fields of the spec changed", scanned: true, between: func(_ *testing.T, store *Store, _ string) (*Store, []domain.IndexSpec) {
			return store, []domain.IndexSpec{{Name: "by_email", Fields: []string{"email", "org"}, Unique: true}}
		}},
		{name: "an index rebuilt", scanned: true, between: func(t *testing.T, store *Store, _ string) (*Store, []domain.IndexSpec) {
			if _, err := store.DB().Exec(`DROP INDEX "idx_collection_users_by_email"`); err != nil {
				t.Fatalf("drop the index: %v", err)
			}
			return store, byEmail
		}},
		{name: "a commit through another handle", scanned: true, between: func(t *testing.T, store *Store, path string) (*Store, []domain.IndexSpec) {
			charTx(t, openTestStore(t, path, OpenOptions{Fast: true}), func(ctx context.Context, tx indexapp.StoreTx) {
				if err := tx.SetState(ctx, state(1), state(5)); err != nil {
					t.Errorf("SetState: %v", err)
				}
			})
			return store, byEmail
		}},
		{name: "a transaction that did not check the state", scanned: true, between: func(t *testing.T, store *Store, _ string) (*Store, []domain.IndexSpec) {
			writeDocs(t, store, "users", byEmail, map[string]string{"u9": `{"email":"z"}`}, nil)
			return store, byEmail
		}},
		{name: "another Store of the file", scanned: true, between: func(t *testing.T, _ *Store, path string) (*Store, []domain.IndexSpec) {
			return openTestStore(t, path, OpenOptions{Fast: true}), byEmail
		}},
		// The Store meets the commit of the other handle in a transaction
		// that does not touch users: what it remembered of users goes too.
		{name: "a commit through another handle, met through another collection", scanned: true, between: func(t *testing.T, store *Store, path string) (*Store, []domain.IndexSpec) {
			charTx(t, openTestStore(t, path, OpenOptions{Fast: true}), func(ctx context.Context, tx indexapp.StoreTx) {
				if err := tx.SetState(ctx, state(1), state(5)); err != nil {
					t.Errorf("SetState: %v", err)
				}
			})
			refreshUnitOf(t, store, "orders", nil, map[string]string{"o1": `{}`}, state(6))
			return store, byEmail
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, path := open(t)
			store, specs := tc.between(t, store, path)
			refreshUnit(t, store, specs, map[string]string{"u3": `{"email":"b"}`}, state(2))
			back := queryInt(t, store.DB(), `SELECT COUNT(*) FROM ledger_index_violations WHERE doc_ids_json = '["u1","u2"]'`)
			if scanned := back > 0; scanned != tc.scanned {
				t.Fatalf("the full refresh scanned = %v, want %v", scanned, tc.scanned)
			}
		})
	}

	t.Run("a reset", func(t *testing.T) {
		store, _ := open(t)
		unique := fingerprint(byEmail)
		if !store.vouch.vouches("users", unique, state(1)) {
			t.Fatal("the Store does not vouch for the duplicates it left exact")
		}
		if err := store.Reset(ctx); err != nil {
			t.Fatalf("Reset: %v", err)
		}
		if store.vouch.vouches("users", unique, state(1)) || store.vouch.vouches("users", unique, indexapp.State{}) {
			t.Fatal("the Store vouches for duplicates of a sidecar it emptied")
		}
	})

	t.Run("a collection without unique specs", func(t *testing.T) {
		store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
		refreshUnit(t, store, nil, map[string]string{"u1": `{"email":"a"}`}, state(1))
		if !store.vouch.vouches("users", "", state(1)) {
			t.Fatal("the Store does not vouch for a collection it left without violations")
		}
		// Rows written without a refresh leave nothing to check without
		// unique specs: the Store still vouches after the next unit.
		refreshUnit(t, store, nil, map[string]string{"u2": `{"email":"a"}`}, state(2))
		if !store.vouch.vouches("users", "", state(2)) || store.vouch.vouches("users", "", state(1)) {
			t.Fatal("the Store vouches at the wrong state")
		}
		if store.vouch.vouches("users", fingerprint([]domain.IndexSpec{emailUnique()}), state(2)) {
			t.Fatal("the Store vouches for specs it never checked")
		}
	})

	t.Run("rows written after the last refresh", func(t *testing.T) {
		store, _ := open(t)
		charTx(t, store, func(ctx context.Context, tx indexapp.StoreTx) {
			if err := tx.UpsertDoc(ctx, "users", indexapp.DocRecord{DocID: "u4", Payload: []byte(`{"email":"b"}`), TxHash: "h", TxID: "t", Op: "put"}); err != nil {
				t.Errorf("UpsertDoc: %v", err)
			}
			if err := tx.SetState(ctx, state(1), state(2)); err != nil {
				t.Errorf("SetState: %v", err)
			}
		})
		if store.vouch.vouches("users", fingerprint(byEmail), state(2)) {
			t.Fatal("the Store vouches for a collection whose rows a transaction wrote without refreshing its duplicates")
		}
	})
}

// TestSteadySyncWithoutSpecsRunsNothingOnTheViolations guards what a sync
// of a collection that declares no index costs the sidecar once the Store
// has synced it: nothing for its duplicates. The violations table is
// dropped behind the Store's back, so that any statement on it would fail:
// the next syncs of a document each still commit their transaction, in both
// modes, and fail only where the sync counts the violations, after it. A
// Store that has not synced the collection yet cannot vouch for it and runs
// the statement that clears what earlier specs may have left, which fails.
func TestSteadySyncWithoutSpecsRunsNothingOnTheViolations(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	store := openTestStore(t, path, OpenOptions{Fast: true})
	ledger := newTestLedger()
	write := func(id string) {
		ledger.commit(ledgerTx{collection: "docs", docID: id, doc: map[string]any{"v": id}})
	}
	write("a")
	if _, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState}); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	if _, err := store.DB().Exec("DROP TABLE ledger_index_violations"); err != nil {
		t.Fatalf("drop the violations table: %v", err)
	}

	for i, mode := range []indexapp.Mode{indexapp.ModeState, indexapp.ModeHistory, indexapp.ModeState} {
		id := "b" + strconv.Itoa(i)
		write(id)
		result, err := ledgerSync(ledger, store).Sync(ctx, indexapp.SyncOptions{Mode: mode})
		if err == nil || !strings.HasPrefix(err.Error(), "count unique violations: ") || result.TxsApplied != 1 || result.LastCommit != ledger.head() {
			t.Fatalf("%s sync of %s = %+v, %v; want its transaction committed and only the count to fail", mode, id, result, err)
		}
		if _, found, err := store.ReadDoc(ctx, "docs", id); err != nil || !found {
			t.Fatalf("ReadDoc(docs/%s) = %v, %v", id, found, err)
		}
	}

	write("c")
	result, err := ledgerSync(ledger, openTestStore(t, path, OpenOptions{Fast: true})).Sync(ctx, indexapp.SyncOptions{Mode: indexapp.ModeState})
	if err == nil || !strings.Contains(err.Error(), "prune unique violations: ") || result.TxsApplied != 0 {
		t.Fatalf("sync through a Store that never synced the collection = %+v, %v; want the statement on the violations to fail", result, err)
	}
}

// TestFingerprintTellsSpecsApart checks that no two lists of specs render
// alike, whatever bytes their names and fields hold, and that no spec
// renders as the empty string without allocating.
func TestFingerprintTellsSpecsApart(t *testing.T) {
	lists := [][]domain.IndexSpec{
		nil,
		{{Name: "a", Fields: []string{"b"}}},
		{{Name: "a", Fields: []string{"b", "c"}}},
		{{Name: "a", Fields: []string{"b"}}, {Name: "c"}},
		{{Name: "a b", Fields: []string{"c"}}},
		{{Name: "a", Fields: []string{"b c"}}},
		{{Name: "a 1:b", Fields: []string{"c"}}},
		{{Name: "a", Fields: []string{"b;1 1:c"}}},
		{{Name: "a"}, {Name: "b"}},
		{{Name: "b"}, {Name: "a"}},
		{{Name: "a;0 1:b"}},
	}
	seen := map[string]int{}
	for i, list := range lists {
		print := fingerprint(list)
		if j, dup := seen[print]; dup {
			t.Errorf("lists %d and %d render alike: %q", j, i, print)
		}
		seen[print] = i
	}
	if fingerprint([]domain.IndexSpec{}) != "" || fingerprint(nil) != "" {
		t.Error("no spec must render as the empty string")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = fingerprint(nil) }); allocs != 0 {
		t.Errorf("fingerprint of no spec allocates %v times", allocs)
	}
}

// scanAlways is a Store none of whose transactions lets a full refresh be
// vouched for: each one scans, as every sync did before the Store
// remembered what it left exact.
type scanAlways struct{ *Store }

// Begin implements indexapp.Store.
func (s scanAlways) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := s.Store.Begin(ctx)
	return scanAlwaysTx{tx}, err
}

// scanAlwaysTx is a transaction of a scanAlways.
type scanAlwaysTx struct{ indexapp.StoreTx }

// RefreshUniqueViolations forwards the refresh without the state the caller
// read, so the Store vouches for nothing.
func (t scanAlwaysTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope indexapp.ViolationScope) error {
	scope.Recorded = indexapp.State{}
	return t.StoreTx.RefreshUniqueViolations(ctx, collection, specs, scope)
}

// equivalenceSpecs are the lists of specs a collection of the equivalence
// test moves between: none, plain and unique indexes of one field, two
// unique specs, a composite one, and a spec that keeps its name and changes
// its fields.
var equivalenceSpecs = [][]domain.IndexSpec{
	nil,
	{{Name: "by_email", Fields: []string{"email"}}},
	{{Name: "by_email", Fields: []string{"email"}, Unique: true}},
	{{Name: "by_email", Fields: []string{"org"}, Unique: true}},
	{{Name: "by_email", Fields: []string{"email"}, Unique: true}, {Name: "by_org", Fields: []string{"org"}, Unique: true}},
	{{Name: "by_org", Fields: []string{"org"}, Unique: true}, {Name: "by_email", Fields: []string{"email"}}},
	{{Name: "by_key", Fields: []string{"org", "email"}, Unique: true}},
}

// TestSyncLeavesTheViolationsOfAFullScan is the equivalence test of the
// rule "scan every key only when the Store cannot vouch": random sequences
// of commits, of changes of the specs and of syncs run against two
// sidecars, one through Stores that vouch (the same handle, a second
// handle of the file standing for another process, or a new one, at
// random) and one through a Store that scans at every sync. After every
// sync, also one that an interruption ended, both sidecars hold the same
// state, the same violations and the same rows. The syncs are of both
// modes, in transactions of one or several documents and commits.
func TestSyncLeavesTheViolationsOfAFullScan(t *testing.T) {
	const seeds, steps = 12, 60
	for seed := range uint64(seeds) {
		t.Run("seed "+strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(seed, 2026))
			ledger := newTestLedger()
			path := filepath.Join(t.TempDir(), "vouching.db")
			handles := []*Store{openTestStore(t, path, OpenOptions{Fast: true}), openTestStore(t, path, OpenOptions{Fast: true})}
			reference := scanAlways{openTestStore(t, filepath.Join(t.TempDir(), "scanning.db"), OpenOptions{Fast: true})}
			vouched := 0

			pick := func(values ...any) any { return values[rng.IntN(len(values))] }
			for step := range steps {
				for range rng.IntN(3) {
					var writes []ledgerTx
					for range 1 + rng.IntN(4) {
						w := ledgerTx{collection: pick("users", "orders").(string), docID: "d" + strconv.Itoa(rng.IntN(6))}
						if rng.IntN(6) > 0 {
							w.doc, w.patch = map[string]any{}, rng.IntN(2) == 0
							for _, field := range []string{"email", "org"} {
								if value := pick("a", "b", nil, 1, 1.5, "skip"); value != "skip" {
									w.doc[field] = value
								}
							}
						}
						writes = append(writes, w)
					}
					ledger.commit(writes...)
				}
				if rng.IntN(4) == 0 {
					ledger.specs[pick("users", "orders").(string)] = equivalenceSpecs[rng.IntN(len(equivalenceSpecs))]
				}

				opts := indexapp.SyncOptions{
					Mode:           pick(indexapp.ModeHistory, indexapp.ModeState).(indexapp.Mode),
					BatchCommits:   pick(1, 3).(int),
					StateBatchSize: pick(1, 2, 1000).(int),
				}
				ledger.failState = pick(0, 0, 0, 0, 1).(int)
				switch rng.IntN(8) {
				case 0: // another process syncs
					handles[0], handles[1] = handles[1], handles[0]
				case 1: // the process starts again
					handles[0] = openTestStore(t, path, OpenOptions{Fast: true})
				}
				store := handles[0]
				before, _ := store.GetState(ctx)
				for collection, specs := range ledger.specs {
					if store.vouch.vouches(collection, fingerprint(uniqueOnly(specs)), before) {
						vouched++
					}
				}

				_, err := ledgerSync(ledger, store).Sync(ctx, opts)
				_, wantErr := ledgerSync(ledger, reference).Sync(ctx, opts)
				if (err == nil) != (wantErr == nil) {
					t.Fatalf("step %d (%+v): the sync that vouches ended with %v, the one that scans with %v", step, opts, err, wantErr)
				}
				if got, want := sidecarDump(t, store), sidecarDump(t, reference.Store); got != want {
					t.Fatalf("step %d (%+v, error %v): the sidecars differ.\n--- vouching ---\n%s--- scanning ---\n%s", step, opts, err, got, want)
				}
			}
			if vouched == 0 {
				t.Fatal("no sync started with duplicates the Store vouched for: the test compared two scans")
			}
		})
	}
}
