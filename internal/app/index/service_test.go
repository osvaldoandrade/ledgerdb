package index

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// fakeFetcher records that a fetch happened and fails it with err when err
// is set.
type fakeFetcher struct {
	called bool
	err    error
}

// Fetch records the call and returns err.
func (f *fakeFetcher) Fetch(ctx context.Context) error {
	f.called = true
	return f.err
}

// fakeSource serves history commits and a state snapshot. The state diff is
// simulated: when the indexed state tree equals the snapshot nothing changed,
// otherwise every state tx is delivered (in batches bounded like gitrepo's,
// see deliverStateBatches). stateCalls and limits record the StateTxsSince
// calls. Not safe for concurrent use: a sync calls it from one goroutine.
type fakeSource struct {
	commits     []string
	txs         map[string][]CommitTx
	stateResult StateTxsResult
	stateTxs    []CommitTx
	stateErr    error
	// missingIndexed makes a non-empty indexed state fail with
	// ErrCommitNotFound, like a rewritten history.
	missingIndexed bool

	stateCalls int
	limits     []BatchLimits
}

// ListCommitHashes returns every scripted commit, whatever sinceHash: the
// fake keeps no history to cut, so a test that needs ErrCommitNotFound from
// the listing uses resetSource.
func (f *fakeSource) ListCommitHashes(ctx context.Context, sinceHash string) ([]string, error) {
	return f.commits, nil
}

// CommitTxs returns the scripted transaction files of commitHash, none for
// an unknown commit.
func (f *fakeSource) CommitTxs(ctx context.Context, commitHash string) ([]CommitTx, error) {
	return f.txs[commitHash], nil
}

// StateTxsSince counts the call and records its limits, then fails with
// stateErr when it is set, or with ErrCommitNotFound for a non-empty indexed
// state when missingIndexed is; returns the zero result, calling nothing,
// when stateResult has no head (no main branch); and otherwise streams the
// snapshot through deliverStateBatches: every state tx when the indexed
// state tree differs from the snapshot's, none when it is the same.
//
// Time: O(n) | Space: O(1), where n is len(stateTxs), plus what fn costs.
func (f *fakeSource) StateTxsSince(ctx context.Context, state State, limits BatchLimits, fn StateBatchFunc) (StateTxsResult, error) {
	f.stateCalls++
	f.limits = append(f.limits, limits)
	if f.stateErr != nil {
		return StateTxsResult{}, f.stateErr
	}
	if f.missingIndexed && state != (State{}) {
		return StateTxsResult{}, ErrCommitNotFound
	}
	if f.stateResult.HeadHash == "" {
		return StateTxsResult{}, nil
	}
	var changed []CommitTx
	if state.LastStateTree != f.stateResult.StateHash {
		changed = f.stateTxs
	}
	return f.stateResult, deliverStateBatches(f.stateResult, changed, limits.Normalize(), fn)
}

// deliverStateBatches hands txs to fn in the batches gitrepo's
// readStateBatch cuts: a batch closes at limits.MaxTxs transactions or once
// it holds limits.MaxBytes bytes, one larger transaction still forms a batch
// of its own, and only the last batch, empty when txs is, has Last set.
// Every batch carries the snapshot of result, and shares txs' memory. It
// stops at fn's first error and returns it.
//
// Requires: limits is normalized; with a MaxTxs of zero it would cut empty
// batches forever when txs is not empty.
//
// Time: O(n) | Space: O(1), where n is len(txs), plus what fn costs.
func deliverStateBatches(result StateTxsResult, txs []CommitTx, limits BatchLimits, fn StateBatchFunc) error {
	start := 0
	for {
		end := start
		var size int64
		for end < len(txs) && end-start < limits.MaxTxs && (end == start || size < limits.MaxBytes) {
			size += int64(len(txs[end].Bytes))
			end++
		}
		last := end >= len(txs)
		batch := StateBatch{HeadHash: result.HeadHash, StateHash: result.StateHash, Txs: txs[start:end], Last: last}
		if err := fn(batch); err != nil {
			return err
		}
		if last {
			return nil
		}
		start = end
	}
}

// memStore is a transactional in-memory Store: writes become visible on
// Commit and are discarded on Rollback, so tests can inject failures between
// batches and check what survived. violations holds, per collection, the
// number of duplicate keys of each unique index. Not safe for concurrent
// use: a sync drives it, and its transactions, from one goroutine.
type memStore struct {
	state       State
	collections map[string]map[string]DocRecord
	indexes     map[string][]domain.IndexSpec
	violations  map[string]map[string]int
	resetCalled bool

	beginCount  int
	commitCount int
	// failCommitAt makes the n-th Commit (1-based) fail.
	failCommitAt int
	// committedUpserts records the upserts of every committed transaction.
	committedUpserts []int
	// stateCommits records the commit numbers that moved ledger_index_state
	// (every transaction checks it; one that records what was there moves
	// nothing).
	stateCommits []int
	refreshes    []refreshCall
}

// refreshCall is one RefreshUniqueViolations call as memStoreTx records it:
// the collection, whether the scope was full, and a copy of its documents.
type refreshCall struct {
	collection string
	full       bool
	docIDs     []string
}

// newMemStore returns an empty memStore, as a new sidecar, with its maps
// made.
func newMemStore() *memStore {
	return &memStore{
		collections: make(map[string]map[string]DocRecord),
		indexes:     make(map[string][]domain.IndexSpec),
		violations:  make(map[string]map[string]int),
	}
}

// GetState returns the committed state; it never fails.
func (m *memStore) GetState(ctx context.Context) (State, error) {
	return m.state, nil
}

// Begin counts the transaction and opens one with empty buffers.
func (m *memStore) Begin(ctx context.Context) (StoreTx, error) {
	m.beginCount++
	return &memStoreTx{
		store:      m,
		docs:       make(map[string]map[string]DocRecord),
		indexes:    make(map[string][]domain.IndexSpec),
		violations: make(map[string]map[string]int),
	}, nil
}

// Reset empties the rows, the indexes, the violations and the state, as a
// rebuild does, and records that it ran; it never fails.
func (m *memStore) Reset(ctx context.Context) error {
	m.state = State{}
	m.collections = make(map[string]map[string]DocRecord)
	m.indexes = make(map[string][]domain.IndexSpec)
	m.violations = make(map[string]map[string]int)
	m.resetCalled = true
	return nil
}

// UniqueViolationCount sums the committed duplicate keys of every unique
// index of every collection; it never fails.
//
// Time: O(c·u) | Space: O(1), where c is the number of collections and u the
// most unique indexes of one.
func (m *memStore) UniqueViolationCount(ctx context.Context) (int, error) {
	total := 0
	for _, byIndex := range m.violations {
		for _, count := range byIndex {
			total += count
		}
	}
	return total, nil
}

// memStoreTx is one open transaction of a memStore. Rows, indexes,
// violations and the state are buffered here and reach the store only on
// Commit, with upserts and refreshes, which Commit books in the store's
// records. A transaction that is not committed leaves no trace.
type memStoreTx struct {
	store      *memStore
	docs       map[string]map[string]DocRecord
	indexes    map[string][]domain.IndexSpec
	violations map[string]map[string]int
	state      *State
	upserts    int
	refreshes  []refreshCall
}

// EnsureCollection makes the collection's buffer and returns the
// collection's name as its table.
func (m *memStoreTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	if m.docs[collection] == nil {
		m.docs[collection] = make(map[string]DocRecord)
	}
	return collection, nil
}

// EnsureIndexes buffers a copy of specs as the indexes of collection.
func (m *memStoreTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	m.indexes[collection] = append([]domain.IndexSpec(nil), specs...)
	return nil
}

// GetDoc returns the row as the transaction sees it: its own write first,
// then the committed row.
func (m *memStoreTx) GetDoc(ctx context.Context, collection, docID string) (DocRecord, bool, error) {
	if record, ok := m.docs[collection][docID]; ok {
		return record, true, nil
	}
	record, ok := m.store.collections[collection][docID]
	return record, ok, nil
}

// UpsertDoc buffers record as the row of its document and counts the upsert.
func (m *memStoreTx) UpsertDoc(ctx context.Context, collection string, record DocRecord) error {
	if m.docs[collection] == nil {
		m.docs[collection] = make(map[string]DocRecord)
	}
	m.docs[collection][record.DocID] = record
	m.upserts++
	return nil
}

// RefreshUniqueViolations recomputes the duplicates of the visible rows; the
// scope only matters for the SQLite store's efficiency. It records the call
// for the tests that check what the service asked, and buffers the number of
// duplicate keys of each spec until Commit.
//
// Time: O(s·r·d) | Space: O(r + d), where s is len(specs), r the number of
// rows visible in the collection and d the size of a payload, which
// uniqueKey decodes once per row and spec.
func (m *memStoreTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope ViolationScope) error {
	m.refreshes = append(m.refreshes, refreshCall{collection: collection, full: scope.Full, docIDs: append([]string(nil), scope.DocIDs...)})
	visible := make(map[string]DocRecord)
	for id, record := range m.store.collections[collection] {
		visible[id] = record
	}
	for id, record := range m.docs[collection] {
		visible[id] = record
	}
	byIndex := make(map[string]int)
	for _, spec := range specs {
		keys := make(map[string]int)
		for _, record := range visible {
			if key, ok := uniqueKey(record, spec); ok {
				keys[key]++
			}
		}
		for _, count := range keys {
			if count > 1 {
				byIndex[spec.Name]++
			}
		}
	}
	m.violations[collection] = byIndex
	return nil
}

// uniqueKey returns the key of record under spec, the values of its fields
// joined by NUL, and false when the row cannot collide: it is deleted, its
// payload is not a JSON object, or a field is missing or null, as SQL UNIQUE
// ignores NULL values. A value is printed with fmt.Sprint, which is enough for
// these tests: JSON numbers decode to float64, so 1 and 1.0 meet.
//
// Time: O(d + f) | Space: O(d), where d is the size of the payload and f
// len(spec.Fields).
func uniqueKey(record DocRecord, spec domain.IndexSpec) (string, bool) {
	if record.Deleted {
		return "", false
	}
	var payload map[string]any
	if err := json.Unmarshal(record.Payload, &payload); err != nil {
		return "", false
	}
	parts := make([]string, 0, len(spec.Fields))
	for _, field := range spec.Fields {
		value, ok := payload[field]
		if !ok || value == nil {
			return "", false
		}
		parts = append(parts, fmt.Sprint(value))
	}
	return strings.Join(parts, "\x00"), true
}

// SetState buffers next as the state the commit records, when the store
// still holds expected as its committed state; else another transaction
// committed since expected was read, and it fails with ErrStateChanged.
func (m *memStoreTx) SetState(ctx context.Context, expected, next State) error {
	if m.store.state != expected {
		return ErrStateChanged
	}
	m.state = &next
	return nil
}

// Commit counts the commit and fails it, writing nothing, when it is the
// store's failCommitAt-th (counting from one); otherwise it copies every
// buffer into the store and books the transaction: its number in
// stateCommits when it moved the state, its upserts in committedUpserts and
// its refresh calls in refreshes.
//
// Time: O(w) | Space: O(w), where w is the number of rows, index lists and
// violation counts the transaction buffered.
func (m *memStoreTx) Commit() error {
	m.store.commitCount++
	if m.store.failCommitAt == m.store.commitCount {
		return errors.New("injected commit failure")
	}
	for collection, docs := range m.docs {
		if m.store.collections[collection] == nil {
			m.store.collections[collection] = make(map[string]DocRecord)
		}
		for id, record := range docs {
			m.store.collections[collection][id] = record
		}
	}
	for collection, specs := range m.indexes {
		m.store.indexes[collection] = specs
	}
	for collection, byIndex := range m.violations {
		m.store.violations[collection] = byIndex
	}
	if m.state != nil && *m.state != m.store.state {
		m.store.state = *m.state
		m.store.stateCommits = append(m.store.stateCommits, m.store.commitCount)
	}
	m.store.committedUpserts = append(m.store.committedUpserts, m.upserts)
	m.store.refreshes = append(m.store.refreshes, m.refreshes...)
	return nil
}

// Rollback discards the transaction, which only means not committing it: its
// buffers go with it. It never fails.
func (m *memStoreTx) Rollback() error {
	return nil
}

// passCanonicalizer is a chain.Canonicalizer that keeps the bytes it gets,
// so rows hold what the tests wrote. The shared fakes.Canonicalizer scripts
// one output for every input, which would give every row the same document.
type passCanonicalizer struct{}

// Canonicalize returns input as it is.
func (passCanonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	return input, nil
}

// mapDecoder is a chain.Decoder that looks the bytes of a blob up in txs. A
// value shares its map with its copies, so a test may fill the map after
// building the service with it. It is not fakes.MapDecoder on purpose: the
// error it answers for unknown bytes, "unknown tx", is part of what the
// characterization tests of the sync pin (the reason a sync reports, the
// line an observer gets), and the shared decoder answers "missing tx".
type mapDecoder struct {
	txs map[string]domain.Transaction
}

// Decode returns the transaction mapped to data, or the error "unknown tx",
// whose text a characterization test pins.
func (d mapDecoder) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := d.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("unknown tx")
	}
	return tx, nil
}

// testHasher is a chain.Hasher that names bytes after themselves, so a test
// can tell from a row's TxHash which blob wrote it. The shared hashers script
// a sum or look one up; this one needs no table for blobs a test makes up.
type testHasher struct{}

// SumHex returns "hash:" followed by data.
func (testHasher) SumHex(data []byte) string {
	return "hash:" + string(data)
}

// recordingObserver captures observer callbacks: the events, the reasons of
// the failures and the results of the successes. Not safe for concurrent
// use; the sync calls it from one goroutine.
type recordingObserver struct {
	events    []TxEvent
	errors    []string
	successes []SyncResult
}

// OnTxApplied records event.
func (r *recordingObserver) OnTxApplied(event TxEvent) { r.events = append(r.events, event) }

// OnSyncError records the reason and ignores the collection, which a sync
// always leaves empty.
func (r *recordingObserver) OnSyncError(_ string, reason string) { r.errors = append(r.errors, reason) }

// OnSyncDuration ignores the duration, which depends on the clock.
func (r *recordingObserver) OnSyncDuration(float64) {}

// OnSyncSuccess records result.
func (r *recordingObserver) OnSyncSuccess(result SyncResult) {
	r.successes = append(r.successes, result)
}

// putTxs builds one put per payload for collection: the blob of the i-th is
// "<collection>-tx-<i>" (i in six digits) under state/, and the map, for a
// mapDecoder, turns those bytes into a put of doc-<i> with timestamp i+1, so
// the order of the payloads is the order in which they apply.
//
// Time: O(n) | Space: O(n), where n is len(payloads).
func putTxs(collection string, payloads []string) ([]CommitTx, map[string]domain.Transaction) {
	blobs := make([]CommitTx, 0, len(payloads))
	txs := make(map[string]domain.Transaction, len(payloads))
	for i, payload := range payloads {
		raw := fmt.Sprintf("%s-tx-%06d", collection, i)
		blobs = append(blobs, CommitTx{Path: "state/" + raw, Bytes: []byte(raw)})
		txs[raw] = domain.Transaction{
			TxID:       raw,
			Timestamp:  int64(i + 1),
			Collection: collection,
			DocID:      fmt.Sprintf("doc-%06d", i),
			Op:         domain.TxOpPut,
			Snapshot:   []byte(payload),
		}
	}
	return blobs, txs
}

// newTestService builds a SyncService over source, store and decoder, with
// no fetcher, the pass-through canonicalizer, a patcher that returns nothing,
// testHasher and no clock (the tests that read the duration build their
// own), and the optional ports of opts: the observer and the spec reader a
// test wants are given at construction.
func newTestService(source CommitSource, store Store, decoder chain.Decoder, opts Options) *SyncService {
	return NewSyncService(Ports{Commits: source, Store: store},
		chain.Codecs{Canonicalizer: passCanonicalizer{}, Decoder: decoder, Patcher: fakes.Patcher{}, Hasher: testHasher{}}, opts)
}

// TestSyncServiceAppliesTxs checks a history sync of one commit holding a
// put, a patch and a delete of one document: the counts of the result, the
// last commit, and the row the delete leaves, marked deleted and named by
// the hash of the last transaction.
func TestSyncServiceAppliesTxs(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		commits: []string{"c1"},
		txs: map[string][]CommitTx{
			"c1": {
				{Bytes: []byte("tx1")},
				{Bytes: []byte("tx2")},
				{Bytes: []byte("tx3")},
			},
		},
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
			"tx2": {
				TxID:       "tx2",
				Timestamp:  2,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPatch,
				Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
			},
			"tx3": {
				TxID:       "tx3",
				Timestamp:  3,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpDelete,
			},
		},
	}

	service := NewSyncService(
		Ports{Commits: source, Store: store},
		chain.Codecs{
			Canonicalizer: passCanonicalizer{},
			Decoder:       decoder,
			Patcher:       fakes.Patcher{Out: []byte(`{"a":2}`)},
			Hasher:        testHasher{},
		},
		Options{},
	)

	result, err := service.Sync(context.Background(), SyncOptions{Fetch: false})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}

	if result.Commits != 1 || result.TxsApplied != 3 || result.DocsUpserted != 2 || result.DocsDeleted != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Collections != 1 || result.LastCommit != "c1" {
		t.Fatalf("unexpected index metadata: %+v", result)
	}

	record := store.collections["users"]["u1"]
	if !record.Deleted || record.Op != "delete" {
		t.Fatalf("expected deleted record, got %+v", record)
	}
	if record.TxHash != "hash:tx3" {
		t.Fatalf("expected tx hash to match last tx, got %s", record.TxHash)
	}
}

// TestSyncServiceStateModeAppliesTxs checks a small state sync: the row and
// the new state, head and state tree, are written in one transaction, so
// readers never see one without the other.
func TestSyncServiceStateModeAppliesTxs(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		stateResult: StateTxsResult{HeadHash: "c9", StateHash: "s9"},
		stateTxs:    []CommitTx{{Bytes: []byte("tx1")}},
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
		},
	}

	service := newTestService(source, store, decoder, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Fetch: false, Mode: ModeState})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}
	if result.Commits != 1 || result.TxsApplied != 1 || result.DocsUpserted != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.LastCommit != "c9" || store.state.LastCommit != "c9" || store.state.LastStateTree != "s9" {
		t.Fatalf("expected last commit to be c9, got %s", result.LastCommit)
	}
	// A small diff is a single transaction carrying both the docs and the
	// state, so readers never see them apart.
	if store.commitCount != 1 || !reflect.DeepEqual(store.stateCommits, []int{1}) {
		t.Fatalf("expected one transaction writing docs and state, got commits=%d stateCommits=%v", store.commitCount, store.stateCommits)
	}
}

// TestSyncServiceStateModeStreamsBoundedBatches checks that a state sync of
// 10000 documents asks for the default limits and commits five transactions
// of 2000 upserts, the state moving only with the last one, so neither
// memory nor a transaction grows with the size of the state.
func TestSyncServiceStateModeStreamsBoundedBatches(t *testing.T) {
	const docs = 10000
	payloads := make([]string, docs)
	for i := range payloads {
		payloads[i] = fmt.Sprintf(`{"n":%d}`, i)
	}
	blobs, txs := putTxs("users", payloads)
	store := newMemStore()
	source := &fakeSource{
		stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"},
		stateTxs:    blobs,
	}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if len(source.limits) != 1 || source.limits[0].MaxTxs != DefaultStateBatchSize || source.limits[0].MaxBytes != DefaultStateBatchBytes {
		t.Fatalf("expected default batch limits, got %+v", source.limits)
	}
	want := []int{2000, 2000, 2000, 2000, 2000}
	if !reflect.DeepEqual(store.committedUpserts, want) {
		t.Fatalf("expected %v upserts per transaction, got %v", want, store.committedUpserts)
	}
	if !reflect.DeepEqual(store.stateCommits, []int{5}) {
		t.Fatalf("index state must move only with the last batch, got %v", store.stateCommits)
	}
	if result.Batches != 5 || result.TxsApplied != docs || result.DocsUpserted != docs || result.LastCommit != "c1" {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(store.collections["users"]) != docs {
		t.Fatalf("expected %d docs, got %d", docs, len(store.collections["users"]))
	}
}

// TestSyncServiceStateModeHonoursBatchSizeOption checks that
// SyncOptions.StateBatchSize (`--batch-docs`) sets the documents per
// transaction: five documents by two make transactions of 2, 2 and 1.
func TestSyncServiceStateModeHonoursBatchSizeOption(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`, `{}`, `{}`, `{}`, `{}`})
	store := newMemStore()
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState, StateBatchSize: 2})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if !reflect.DeepEqual(store.committedUpserts, []int{2, 2, 1}) || result.Batches != 3 {
		t.Fatalf("expected batches of 2, got %v (%+v)", store.committedUpserts, result)
	}
}

// TestSyncServiceStateModeConvergesAfterCrashBetweenBatches checks the
// recovery state mode relies on: a sync whose third commit fails keeps the
// two batches it committed and records the state tree it diffed from,
// without a commit, since its rows are ahead of the commit recorded before;
// the next sync diffs from that tree again, re-applies every document and
// reaches the head.
func TestSyncServiceStateModeConvergesAfterCrashBetweenBatches(t *testing.T) {
	const docs = 10
	payloads := make([]string, docs)
	for i := range payloads {
		payloads[i] = fmt.Sprintf(`{"n":%d}`, i)
	}
	blobs, txs := putTxs("users", payloads)
	store := newMemStore()
	store.state = State{LastCommit: "c0", LastStateTree: "s0"}
	store.failCommitAt = 3
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{})
	opts := SyncOptions{Mode: ModeState, StateBatchSize: 3}

	if _, err := service.Sync(context.Background(), opts); err == nil {
		t.Fatal("expected the injected commit failure")
	}
	if store.state != (State{LastStateTree: "s0"}) {
		t.Fatalf("a failed sync must keep the state tree it diffed from, and no commit, got %+v", store.state)
	}
	if got := len(store.collections["users"]); got != 6 {
		t.Fatalf("expected the two committed batches (6 docs) to survive, got %d", got)
	}

	store.failCommitAt = 0
	result, err := service.Sync(context.Background(), opts)
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if store.state != (State{LastCommit: "c1", LastStateTree: "s1"}) {
		t.Fatalf("expected state to reach the head, got %+v", store.state)
	}
	if len(store.collections["users"]) != docs || result.DocsUpserted != docs {
		t.Fatalf("expected the resync to re-apply every doc, got %d docs (%+v)", len(store.collections["users"]), result)
	}
}

// TestSyncServiceStateModeUpToDateDoesNotWrite checks that a state sync of
// an up-to-date sidecar opens no transaction, so it never takes the write
// lock that readers and other syncs would wait for.
func TestSyncServiceStateModeUpToDateDoesNotWrite(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`})
	store := newMemStore()
	store.state = State{LastCommit: "c1", LastStateTree: "s1"}
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if store.beginCount != 0 || result.Commits != 0 || result.LastCommit != "c1" {
		t.Fatalf("expected an idle sync without transactions, got begins=%d result=%+v", store.beginCount, result)
	}
}

// TestSyncServiceStateModeAdvancesHeadWithoutStateChanges checks that a new
// head with an unchanged state tree still moves the recorded commit,
// counting one commit and no transaction applied.
func TestSyncServiceStateModeAdvancesHeadWithoutStateChanges(t *testing.T) {
	store := newMemStore()
	store.state = State{LastCommit: "c1", LastStateTree: "s1"}
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c2", StateHash: "s1"}}
	service := newTestService(source, store, mapDecoder{}, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if store.state.LastCommit != "c2" || result.Commits != 1 || result.TxsApplied != 0 {
		t.Fatalf("expected the state to move to c2 without txs, got state=%+v result=%+v", store.state, result)
	}
}

// TestSyncServiceStateModeResetsOnMissingCommit checks a state sync whose
// recorded commit is gone (a rewritten history): without AllowReset it fails
// with ErrCommitNotFound; with it, it rebuilds the sidecar from scratch,
// dropping the rows of the old history.
func TestSyncServiceStateModeResetsOnMissingCommit(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{"a":1}`})
	store := newMemStore()
	store.state = State{LastCommit: "gone", LastStateTree: "gone-tree"}
	store.collections["users"] = map[string]DocRecord{"stale": {DocID: "stale"}}
	source := &fakeSource{
		stateResult:    StateTxsResult{HeadHash: "c1", StateHash: "s1"},
		stateTxs:       blobs,
		missingIndexed: true,
	}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{})

	if _, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState}); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("expected ErrCommitNotFound without AllowReset, got %v", err)
	}
	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState, AllowReset: true})
	if err != nil {
		t.Fatalf("sync with reset: %v", err)
	}
	if !result.Reset || !store.resetCalled || store.state.LastCommit != "c1" {
		t.Fatalf("expected a reset rebuild, got result=%+v state=%+v", result, store.state)
	}
	if _, ok := store.collections["users"]["stale"]; ok {
		t.Fatal("reset must drop rows of the old history")
	}
}

// TestSyncServiceMissingDoc checks that a patch of a document the sidecar
// does not hold fails with ErrMissingDocument.
func TestSyncServiceMissingDoc(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		commits: []string{"c1"},
		txs: map[string][]CommitTx{
			"c1": {
				{Bytes: []byte("tx1")},
			},
		},
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPatch,
				Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
			},
		},
	}

	service := NewSyncService(
		Ports{Commits: source, Store: store},
		chain.Codecs{
			Canonicalizer: passCanonicalizer{},
			Decoder:       decoder,
			Patcher:       fakes.Patcher{Out: []byte(`{"a":2}`)},
			Hasher:        testHasher{},
		},
		Options{},
	)

	if _, err := service.Sync(context.Background(), SyncOptions{Fetch: false}); err == nil || !errors.Is(err, ErrMissingDocument) {
		t.Fatalf("expected ErrMissingDocument, got %v", err)
	}
}

// TestSyncServiceStateModeFallsBackToHistory checks that a state sync of a
// head without a state tree (ErrStateUnavailable, a repository written
// before state entries existed) falls back to a history sync and succeeds.
func TestSyncServiceStateModeFallsBackToHistory(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		commits: []string{"c1"},
		txs: map[string][]CommitTx{
			"c1": {
				{Bytes: []byte("tx1")},
			},
		},
		stateErr: ErrStateUnavailable,
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
		},
	}

	service := newTestService(source, store, decoder, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Fetch: false, Mode: ModeState})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}
	if result.Commits != 1 || result.LastCommit != "c1" {
		t.Fatalf("unexpected result: %+v", result)
	}
}

// resetSource is a fakeSource whose history holds none of the commits a
// sidecar may have recorded, as after a rewritten history.
type resetSource struct {
	fakeSource
}

// ListCommitHashes fails with ErrCommitNotFound for any commit to start
// after, and lists every commit from the beginning.
func (r *resetSource) ListCommitHashes(ctx context.Context, sinceHash string) ([]string, error) {
	if sinceHash != "" {
		return nil, ErrCommitNotFound
	}
	return r.commits, nil
}

// TestSyncServiceResetsOnMissingCommit checks that a history sync whose
// recorded commit is gone resets the store and replays from the first
// commit when AllowReset is set, and reports the reset.
func TestSyncServiceResetsOnMissingCommit(t *testing.T) {
	store := newMemStore()
	store.state = State{LastCommit: "old"}
	store.collections["users"] = map[string]DocRecord{
		"u1": {DocID: "u1", Payload: []byte(`{"a":9}`)},
	}
	source := &resetSource{fakeSource{
		commits: []string{"c1"},
		txs: map[string][]CommitTx{
			"c1": {
				{Bytes: []byte("tx1")},
			},
		},
	}}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
		},
	}

	service := newTestService(source, store, decoder, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Fetch: false, AllowReset: true})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}
	if !result.Reset {
		t.Fatalf("expected reset to be reported")
	}
	if !store.resetCalled {
		t.Fatalf("expected store reset to be called")
	}
	if store.state.LastCommit != "c1" {
		t.Fatalf("expected last commit to be c1, got %s", store.state.LastCommit)
	}
}

// TestSyncServiceBatchesCommits checks that BatchCommits groups the commits
// of a history sync per transaction, three commits by two making two
// transactions, and that the state ends at the last commit.
func TestSyncServiceBatchesCommits(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		commits: []string{"c1", "c2", "c3"},
		txs: map[string][]CommitTx{
			"c1": {{Bytes: []byte("tx1")}},
			"c2": {{Bytes: []byte("tx2")}},
			"c3": {{Bytes: []byte("tx3")}},
		},
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
			"tx2": {
				TxID:       "tx2",
				Timestamp:  2,
				Collection: "users",
				DocID:      "u2",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"b":2}`),
			},
			"tx3": {
				TxID:       "tx3",
				Timestamp:  3,
				Collection: "users",
				DocID:      "u3",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"c":3}`),
			},
		},
	}

	service := newTestService(source, store, decoder, Options{})

	result, err := service.Sync(context.Background(), SyncOptions{Fetch: false, BatchCommits: 2})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}
	if result.Commits != 3 || result.LastCommit != "c3" {
		t.Fatalf("unexpected result: %+v", result)
	}
	if store.beginCount != 2 {
		t.Fatalf("expected 2 batches, got %d", store.beginCount)
	}
	if store.state.LastCommit != "c3" {
		t.Fatalf("expected last commit to be c3, got %s", store.state.LastCommit)
	}
}

// stubSpecReader is an IndexSpecReader that serves the specs of each
// collection from a map and counts the calls.
type stubSpecReader struct {
	specs map[string][]domain.IndexSpec
	calls int
}

// ReadCollectionIndexes counts the call and returns the specs of
// collection, none for an unknown one.
func (s *stubSpecReader) ReadCollectionIndexes(ctx context.Context, collection string) ([]domain.IndexSpec, error) {
	s.calls++
	return s.specs[collection], nil
}

// TestSyncServiceMaterializesCompositeIndexes checks that the specs of a
// collection, a unique and a composite one, reach the store as they are,
// and that the reader is asked once for the collection, not once per
// transaction of it.
func TestSyncServiceMaterializesCompositeIndexes(t *testing.T) {
	store := newMemStore()
	source := &fakeSource{
		commits: []string{"c1"},
		txs: map[string][]CommitTx{
			"c1": {
				{Bytes: []byte("tx1")},
				{Bytes: []byte("tx2")},
			},
		},
	}
	decoder := mapDecoder{
		txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "tx1",
				Timestamp:  1,
				Collection: "users",
				DocID:      "u1",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
			"tx2": {
				TxID:       "tx2",
				Timestamp:  2,
				Collection: "users",
				DocID:      "u2",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":2}`),
			},
		},
	}
	reader := &stubSpecReader{specs: map[string][]domain.IndexSpec{
		"users": {
			{Name: "by_email", Fields: []string{"email"}, Unique: true},
			{Name: "by_org_status", Fields: []string{"org_id", "status"}},
		},
	}}

	service := newTestService(source, store, decoder, Options{IndexSpecs: reader})

	if _, err := service.Sync(context.Background(), SyncOptions{Fetch: false}); err != nil {
		t.Fatalf("sync failed: %v", err)
	}

	got := store.indexes["users"]
	want := []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org_status", Fields: []string{"org_id", "status"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
	if reader.calls != 1 {
		t.Fatalf("expected reader to be called once per collection per sync, got %d", reader.calls)
	}
}

// TestSyncServiceRecordsUniqueViolationsInsteadOfFailing checks that a
// duplicate key of a unique spec is recorded, not refused: the sync succeeds,
// indexes every document, reports the count in its result and to the
// observer, and re-checks the keys with one full scan, then once per
// committed batch. A refused duplicate would fail every sync until the
// ledger was fixed.
func TestSyncServiceRecordsUniqueViolationsInsteadOfFailing(t *testing.T) {
	blobs, txs := putTxs("users", []string{
		`{"email":"a@x"}`,
		`{"email":"a@x"}`,
		`{"email":"b@x"}`,
		`{"other":1}`,
	})
	store := newMemStore()
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	reader := &stubSpecReader{specs: map[string][]domain.IndexSpec{
		"users": {
			{Name: "by_email", Fields: []string{"email"}, Unique: true},
			{Name: "by_other", Fields: []string{"other"}},
		},
	}}
	observer := &recordingObserver{}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{IndexSpecs: reader, Observer: observer})

	result, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState, StateBatchSize: 2})
	if err != nil {
		t.Fatalf("a duplicate key must not fail the sync: %v", err)
	}
	if result.UniqueViolations != 1 || result.DocsUpserted != 4 {
		t.Fatalf("expected one recorded violation and every doc indexed, got %+v", result)
	}
	if len(observer.successes) != 1 || observer.successes[0].UniqueViolations != 1 {
		t.Fatalf("expected the success callback to carry the violation count, got %+v", observer.successes)
	}

	// One full baseline scan when the collection is first seen, then one
	// incremental refresh per committed batch with only the unique-spec docs
	// that batch wrote.
	want := []refreshCall{
		{collection: "users", full: true},
		{collection: "users", docIDs: []string{"doc-000000", "doc-000001"}},
		{collection: "users", docIDs: []string{"doc-000002", "doc-000003"}},
	}
	if !reflect.DeepEqual(store.refreshes, want) {
		t.Fatalf("unexpected refreshes:\n got %+v\nwant %+v", store.refreshes, want)
	}
}

// TestSyncServicePublishesTxEventsOnlyAfterCommit checks that the observer
// hears the transactions of a batch only once its SQLite transaction
// committed: with the second commit failing, only the two documents of the
// first batch are reported, with one sync error and no success. The audit
// log must never describe a change that was rolled back.
func TestSyncServicePublishesTxEventsOnlyAfterCommit(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`, `{}`, `{}`})
	store := newMemStore()
	store.failCommitAt = 2
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	observer := &recordingObserver{}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{Observer: observer})

	if _, err := service.Sync(context.Background(), SyncOptions{Mode: ModeState, StateBatchSize: 2}); err == nil {
		t.Fatal("expected the injected commit failure")
	}
	// Batch 1 (2 txs) committed; batch 2 failed to commit and must not be
	// audited.
	if len(observer.events) != 2 || len(observer.errors) != 1 || len(observer.successes) != 0 {
		t.Fatalf("expected events only for the committed batch, got events=%d errors=%v successes=%d",
			len(observer.events), observer.errors, len(observer.successes))
	}
	ids := []string{observer.events[0].DocID, observer.events[1].DocID}
	sort.Strings(ids)
	if !reflect.DeepEqual(ids, []string{"doc-000000", "doc-000001"}) {
		t.Fatalf("unexpected audited docs: %v", ids)
	}
}

// TestSyncServiceHistoryModeAuditsOnlyCommittedBatches checks the same in
// history mode: a commit that fails reports none of its transactions and
// leaves the state where it was.
func TestSyncServiceHistoryModeAuditsOnlyCommittedBatches(t *testing.T) {
	store := newMemStore()
	store.failCommitAt = 1
	_, txs := putTxs("users", []string{`{}`})
	source := &fakeSource{
		commits: []string{"c1"},
		txs:     map[string][]CommitTx{"c1": {{Bytes: []byte("users-tx-000000")}}},
	}
	observer := &recordingObserver{}
	service := newTestService(source, store, mapDecoder{txs: txs}, Options{Observer: observer})

	if _, err := service.Sync(context.Background(), SyncOptions{}); err == nil {
		t.Fatal("expected the injected commit failure")
	}
	if len(observer.events) != 0 {
		t.Fatalf("rolled back txs must not be audited, got %+v", observer.events)
	}
	if store.state.LastCommit != "" {
		t.Fatalf("state must not advance on a failed commit, got %+v", store.state)
	}
}

// TestSyncServiceFetchesBeforeIndexing checks SyncOptions.Fetch: the fetch
// runs before the sync, which then says Fetched; a failed fetch is returned
// as it is and indexes nothing; a service without a fetcher fails with
// ErrFetchUnavailable.
func TestSyncServiceFetchesBeforeIndexing(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}}
	fetcher := &fakeFetcher{}
	service := NewSyncService(Ports{Fetcher: fetcher, Commits: source, Store: store},
		chain.Codecs{Canonicalizer: passCanonicalizer{}, Decoder: mapDecoder{}, Patcher: fakes.Patcher{}, Hasher: testHasher{}}, Options{})

	result, err := service.Sync(ctx, SyncOptions{Fetch: true, Mode: ModeState})
	if err != nil || !fetcher.called || !result.Fetched || store.state.LastCommit != "c1" {
		t.Fatalf("expected fetch then index, got result=%+v err=%v", result, err)
	}

	fetcher.err = errors.New("remote unreachable")
	if _, err := service.Sync(ctx, SyncOptions{Fetch: true, Mode: ModeState}); !errors.Is(err, fetcher.err) {
		t.Fatalf("expected the fetch error, got %v", err)
	}
	if source.stateCalls != 1 {
		t.Fatalf("a failed fetch must not index, got %d state reads", source.stateCalls)
	}

	if _, err := newTestService(source, store, mapDecoder{}, Options{}).Sync(ctx, SyncOptions{Fetch: true}); !errors.Is(err, ErrFetchUnavailable) {
		t.Fatalf("expected ErrFetchUnavailable, got %v", err)
	}
}

// scriptedClock is a chain.Clock that returns its times in order, one per
// reading, and counts the readings; past the last time it keeps returning
// it. Not safe for concurrent use: a sync reads it from one goroutine. It is
// none of the shared clocks (internal/testutil/fakes) on purpose: those
// stand still or move by a fixed step, and the test that uses this one sets
// the clock back between two readings.
type scriptedClock struct {
	times    []time.Time
	readings int
}

// Now returns the next scripted time.
func (c *scriptedClock) Now() time.Time {
	t := c.times[min(c.readings, len(c.times)-1)]
	c.readings++
	return t
}

// durationObserver is a recordingObserver that also records the durations
// a sync reports.
type durationObserver struct {
	recordingObserver
	durations []float64
}

// OnSyncDuration records seconds.
func (o *durationObserver) OnSyncDuration(seconds float64) {
	o.durations = append(o.durations, seconds)
}

// TestSyncTimesItselfWithTheClock pins how a sync is timed for the observer:
// the clock port is read once before and once after, and the observer gets
// the difference in seconds, for a sync that fails as for one that succeeds.
// The production clock carries no monotonic reading, so a clock set back
// during a sync would give a negative duration: the observer gets 0
// instead. A service built without a clock reports syncs of 0 seconds and
// does not panic, and a service without an observer never reads its clock.
// A refactor back to time.Now would leave the use case reading the wall
// clock directly, which its ring may not do.
func TestSyncTimesItselfWithTheClock(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := newMemStore()
	for _, tc := range []struct {
		name  string
		clock chain.Clock
		opts  SyncOptions
		want  float64
	}{
		{"a sync", &scriptedClock{times: []time.Time{start, start.Add(1500 * time.Millisecond)}}, SyncOptions{}, 1.5},
		{"a failed sync", &scriptedClock{times: []time.Time{start, start.Add(250 * time.Millisecond)}}, SyncOptions{Fetch: true}, 0.25},
		{"a clock set back", &scriptedClock{times: []time.Time{start, start.Add(-time.Second)}}, SyncOptions{}, 0},
		{"no clock", nil, SyncOptions{}, 0},
	} {
		observer := &durationObserver{}
		service := NewSyncService(Ports{Commits: &fakeSource{}, Store: store},
			chain.Codecs{Canonicalizer: passCanonicalizer{}, Decoder: mapDecoder{}, Patcher: fakes.Patcher{}, Hasher: testHasher{}, Clock: tc.clock},
			Options{Observer: observer})
		_, err := service.Sync(ctx, tc.opts)
		if (tc.opts.Fetch && err != ErrFetchUnavailable) || (!tc.opts.Fetch && err != nil) {
			t.Fatalf("%s: Sync = %v", tc.name, err)
		}
		if !reflect.DeepEqual(observer.durations, []float64{tc.want}) {
			t.Errorf("%s: durations = %v, want [%v]", tc.name, observer.durations, tc.want)
		}
		if clock, ok := tc.clock.(*scriptedClock); ok && clock.readings != 2 {
			t.Errorf("%s: the clock was read %d times, want 2", tc.name, clock.readings)
		}
	}

	clock := &scriptedClock{times: []time.Time{start}}
	unobserved := NewSyncService(Ports{Commits: &fakeSource{}, Store: store},
		chain.Codecs{Canonicalizer: passCanonicalizer{}, Decoder: mapDecoder{}, Patcher: fakes.Patcher{}, Hasher: testHasher{}, Clock: clock}, Options{})
	if _, err := unobserved.Sync(ctx, SyncOptions{}); err != nil {
		t.Fatalf("Sync without an observer: %v", err)
	}
	if clock.readings != 0 {
		t.Fatalf("a service without an observer read its clock %d times", clock.readings)
	}
}

// TestClassifyErr checks classifyErr, which turns the error of a sync into
// the reason Observer.OnSyncError receives.
func TestClassifyErr(t *testing.T) {
	cases := map[error]string{
		nil:                       "",
		context.Canceled:          "canceled",
		ErrCommitNotFound:         "commit_not_found",
		ErrFetchUnavailable:       "fetch_unavailable",
		ErrMissingDocument:        "missing_document",
		ErrPatchUnsupported:       "patch_unsupported",
		ErrStateUnavailable:       "state_unavailable",
		ErrMergeCommitUnsupported: "merge_unsupported",
		errors.New("boom"):        "other",
	}
	for err, want := range cases {
		if got := classifyErr(err); got != want {
			t.Fatalf("classifyErr(%v) = %q, want %q", err, got, want)
		}
	}
}
