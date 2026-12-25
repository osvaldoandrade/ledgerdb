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

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type fakeFetcher struct {
	called bool
	err    error
}

func (f *fakeFetcher) Fetch(ctx context.Context, repoPath string) error {
	f.called = true
	return f.err
}

// fakeSource serves history commits and a state snapshot. The state diff is
// simulated: when the indexed state tree equals the snapshot nothing changed,
// otherwise every state tx is delivered (in batches bounded like gitrepo's).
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

func (f *fakeSource) ListCommitHashes(ctx context.Context, repoPath, sinceHash string) ([]string, error) {
	return f.commits, nil
}

func (f *fakeSource) CommitTxs(ctx context.Context, repoPath, commitHash string) ([]CommitTx, error) {
	return f.txs[commitHash], nil
}

func (f *fakeSource) CommitStateTxs(ctx context.Context, repoPath, commitHash string) ([]CommitTx, error) {
	return f.txs[commitHash], nil
}

func (f *fakeSource) StateTxsSince(ctx context.Context, repoPath string, state State, limits BatchLimits, fn StateBatchFunc) (StateTxsResult, error) {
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
// batches and check what survived.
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
	// stateCommits records the commit numbers that wrote ledger_index_state.
	stateCommits []int
	refreshes    []refreshCall
}

type refreshCall struct {
	collection string
	full       bool
	docIDs     []string
}

func newMemStore() *memStore {
	return &memStore{
		collections: make(map[string]map[string]DocRecord),
		indexes:     make(map[string][]domain.IndexSpec),
		violations:  make(map[string]map[string]int),
	}
}

func (m *memStore) GetState(ctx context.Context) (State, error) {
	return m.state, nil
}

func (m *memStore) Begin(ctx context.Context) (StoreTx, error) {
	m.beginCount++
	return &memStoreTx{
		store:      m,
		docs:       make(map[string]map[string]DocRecord),
		indexes:    make(map[string][]domain.IndexSpec),
		violations: make(map[string]map[string]int),
	}, nil
}

func (m *memStore) Reset(ctx context.Context) error {
	m.state = State{}
	m.collections = make(map[string]map[string]DocRecord)
	m.indexes = make(map[string][]domain.IndexSpec)
	m.violations = make(map[string]map[string]int)
	m.resetCalled = true
	return nil
}

func (m *memStore) UniqueViolationCount(ctx context.Context) (int, error) {
	total := 0
	for _, byIndex := range m.violations {
		for _, count := range byIndex {
			total += count
		}
	}
	return total, nil
}

type memStoreTx struct {
	store      *memStore
	docs       map[string]map[string]DocRecord
	indexes    map[string][]domain.IndexSpec
	violations map[string]map[string]int
	state      *State
	upserts    int
	refreshes  []refreshCall
}

func (m *memStoreTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	if m.docs[collection] == nil {
		m.docs[collection] = make(map[string]DocRecord)
	}
	return collection, nil
}

func (m *memStoreTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	m.indexes[collection] = append([]domain.IndexSpec(nil), specs...)
	return nil
}

func (m *memStoreTx) GetDoc(ctx context.Context, collection, docID string) (DocRecord, bool, error) {
	if record, ok := m.docs[collection][docID]; ok {
		return record, true, nil
	}
	record, ok := m.store.collections[collection][docID]
	return record, ok, nil
}

func (m *memStoreTx) UpsertDoc(ctx context.Context, collection string, record DocRecord) error {
	if m.docs[collection] == nil {
		m.docs[collection] = make(map[string]DocRecord)
	}
	m.docs[collection][record.DocID] = record
	m.upserts++
	return nil
}

// RefreshUniqueViolations recomputes the duplicates of the visible rows; the
// scope only matters for the SQLite store's efficiency.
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

func (m *memStoreTx) SetState(ctx context.Context, state State) error {
	m.state = &state
	return nil
}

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
	if m.state != nil {
		m.store.state = *m.state
		m.store.stateCommits = append(m.store.stateCommits, m.store.commitCount)
	}
	m.store.committedUpserts = append(m.store.committedUpserts, m.upserts)
	m.store.refreshes = append(m.store.refreshes, m.refreshes...)
	return nil
}

func (m *memStoreTx) Rollback() error {
	return nil
}

type passCanonicalizer struct{}

func (passCanonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	return input, nil
}

type mapDecoder struct {
	txs map[string]domain.Transaction
}

func (d mapDecoder) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := d.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("unknown tx")
	}
	return tx, nil
}

type fakePatcher struct {
	out []byte
	err error
}

func (f fakePatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	return f.out, f.err
}

type testHasher struct{}

func (testHasher) SumHex(data []byte) string {
	return "hash:" + string(data)
}

// recordingObserver captures observer callbacks.
type recordingObserver struct {
	events    []TxEvent
	errors    []string
	successes []SyncResult
}

func (r *recordingObserver) OnTxApplied(event TxEvent)           { r.events = append(r.events, event) }
func (r *recordingObserver) OnSyncError(_ string, reason string) { r.errors = append(r.errors, reason) }
func (r *recordingObserver) OnSyncDuration(float64)              {}
func (r *recordingObserver) OnSyncSuccess(result SyncResult) {
	r.successes = append(r.successes, result)
}

// putTxs builds n put transactions for collection with the given payloads.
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

func newTestService(source CommitSource, store Store, decoder Decoder) *SyncService {
	return NewSyncService(nil, source, store, passCanonicalizer{}, decoder, fakePatcher{}, testHasher{})
}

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
		nil,
		source,
		store,
		passCanonicalizer{},
		decoder,
		fakePatcher{out: []byte(`{"a":2}`)},
		testHasher{},
	)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false})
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

	service := newTestService(source, store, decoder)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false, Mode: ModeState})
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
	service := newTestService(source, store, mapDecoder{txs: txs})

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState})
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

func TestSyncServiceStateModeHonoursBatchSizeOption(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`, `{}`, `{}`, `{}`, `{}`})
	store := newMemStore()
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	service := newTestService(source, store, mapDecoder{txs: txs})

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState, StateBatchSize: 2})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if !reflect.DeepEqual(store.committedUpserts, []int{2, 2, 1}) || result.Batches != 3 {
		t.Fatalf("expected batches of 2, got %v (%+v)", store.committedUpserts, result)
	}
}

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
	service := newTestService(source, store, mapDecoder{txs: txs})
	opts := SyncOptions{Mode: ModeState, StateBatchSize: 3}

	if _, err := service.Sync(context.Background(), "repo", opts); err == nil {
		t.Fatal("expected the injected commit failure")
	}
	if store.state != (State{LastCommit: "c0", LastStateTree: "s0"}) {
		t.Fatalf("a failed sync must keep the previous state, got %+v", store.state)
	}
	if got := len(store.collections["users"]); got != 6 {
		t.Fatalf("expected the two committed batches (6 docs) to survive, got %d", got)
	}

	store.failCommitAt = 0
	result, err := service.Sync(context.Background(), "repo", opts)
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

func TestSyncServiceStateModeUpToDateDoesNotWrite(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`})
	store := newMemStore()
	store.state = State{LastCommit: "c1", LastStateTree: "s1"}
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	service := newTestService(source, store, mapDecoder{txs: txs})

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if store.beginCount != 0 || result.Commits != 0 || result.LastCommit != "c1" {
		t.Fatalf("expected an idle sync without transactions, got begins=%d result=%+v", store.beginCount, result)
	}
}

func TestSyncServiceStateModeAdvancesHeadWithoutStateChanges(t *testing.T) {
	store := newMemStore()
	store.state = State{LastCommit: "c1", LastStateTree: "s1"}
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c2", StateHash: "s1"}}
	service := newTestService(source, store, mapDecoder{})

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if store.state.LastCommit != "c2" || result.Commits != 1 || result.TxsApplied != 0 {
		t.Fatalf("expected the state to move to c2 without txs, got state=%+v result=%+v", store.state, result)
	}
}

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
	service := newTestService(source, store, mapDecoder{txs: txs})

	if _, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState}); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("expected ErrCommitNotFound without AllowReset, got %v", err)
	}
	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState, AllowReset: true})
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
		nil,
		source,
		store,
		passCanonicalizer{},
		decoder,
		fakePatcher{out: []byte(`{"a":2}`)},
		testHasher{},
	)

	if _, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false}); err == nil || !errors.Is(err, ErrMissingDocument) {
		t.Fatalf("expected ErrMissingDocument, got %v", err)
	}
}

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

	service := newTestService(source, store, decoder)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false, Mode: ModeState})
	if err != nil {
		t.Fatalf("expected sync to succeed: %v", err)
	}
	if result.Commits != 1 || result.LastCommit != "c1" {
		t.Fatalf("unexpected result: %+v", result)
	}
}

type resetSource struct {
	fakeSource
}

func (r *resetSource) ListCommitHashes(ctx context.Context, repoPath, sinceHash string) ([]string, error) {
	if sinceHash != "" {
		return nil, ErrCommitNotFound
	}
	return r.commits, nil
}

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

	service := newTestService(source, store, decoder)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false, AllowReset: true})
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

	service := newTestService(source, store, decoder)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false, BatchCommits: 2})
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

type stubSpecReader struct {
	specs map[string][]domain.IndexSpec
	calls int
}

func (s *stubSpecReader) ReadCollectionIndexes(ctx context.Context, repoPath, collection string) ([]domain.IndexSpec, error) {
	s.calls++
	return s.specs[collection], nil
}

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

	service := newTestService(source, store, decoder).WithIndexSpecReader(reader)

	if _, err := service.Sync(context.Background(), "repo", SyncOptions{Fetch: false}); err != nil {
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
		t.Fatalf("expected reader to be called once per collection per batch, got %d", reader.calls)
	}
}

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
	service := newTestService(source, store, mapDecoder{txs: txs}).WithIndexSpecReader(reader)
	service.SetObserver(observer)

	result, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState, StateBatchSize: 2})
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

func TestSyncServicePublishesTxEventsOnlyAfterCommit(t *testing.T) {
	blobs, txs := putTxs("users", []string{`{}`, `{}`, `{}`})
	store := newMemStore()
	store.failCommitAt = 2
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}, stateTxs: blobs}
	observer := &recordingObserver{}
	service := newTestService(source, store, mapDecoder{txs: txs})
	service.SetObserver(observer)

	if _, err := service.Sync(context.Background(), "repo", SyncOptions{Mode: ModeState, StateBatchSize: 2}); err == nil {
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

func TestSyncServiceHistoryModeAuditsOnlyCommittedBatches(t *testing.T) {
	store := newMemStore()
	store.failCommitAt = 1
	_, txs := putTxs("users", []string{`{}`})
	source := &fakeSource{
		commits: []string{"c1"},
		txs:     map[string][]CommitTx{"c1": {{Bytes: []byte("users-tx-000000")}}},
	}
	observer := &recordingObserver{}
	service := newTestService(source, store, mapDecoder{txs: txs})
	service.SetObserver(observer)

	if _, err := service.Sync(context.Background(), "repo", SyncOptions{}); err == nil {
		t.Fatal("expected the injected commit failure")
	}
	if len(observer.events) != 0 {
		t.Fatalf("rolled back txs must not be audited, got %+v", observer.events)
	}
	if store.state.LastCommit != "" {
		t.Fatalf("state must not advance on a failed commit, got %+v", store.state)
	}
}

func TestSyncServiceFetchesBeforeIndexing(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	source := &fakeSource{stateResult: StateTxsResult{HeadHash: "c1", StateHash: "s1"}}
	fetcher := &fakeFetcher{}
	service := NewSyncService(fetcher, source, store, passCanonicalizer{}, mapDecoder{}, fakePatcher{}, testHasher{})

	result, err := service.Sync(ctx, "repo", SyncOptions{Fetch: true, Mode: ModeState})
	if err != nil || !fetcher.called || !result.Fetched || store.state.LastCommit != "c1" {
		t.Fatalf("expected fetch then index, got result=%+v err=%v", result, err)
	}

	fetcher.err = errors.New("remote unreachable")
	if _, err := service.Sync(ctx, "repo", SyncOptions{Fetch: true, Mode: ModeState}); !errors.Is(err, fetcher.err) {
		t.Fatalf("expected the fetch error, got %v", err)
	}
	if source.stateCalls != 1 {
		t.Fatalf("a failed fetch must not index, got %d state reads", source.stateCalls)
	}

	if _, err := newTestService(source, store, mapDecoder{}).Sync(ctx, "repo", SyncOptions{Fetch: true}); !errors.Is(err, ErrFetchUnavailable) {
		t.Fatalf("expected ErrFetchUnavailable, got %v", err)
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
