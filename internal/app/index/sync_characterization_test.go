package index

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of the sync use case (service.go, types.go,
// errors.go). They pin, call by call, what a sync asks of its ports, what it
// writes, the result it returns on success and on every failure, and the
// errors it produces, so that a rewrite of the service keeps the sidecar and
// the output of `index sync` as they are.

// charLog is the ordered record of what one sync asked of its ports. Not
// safe for concurrent use: the sync calls its ports, and so the log, from
// one goroutine.
type charLog struct {
	entries []string
}

// add appends one entry, formatted as by fmt.Sprintf.
func (l *charLog) add(format string, args ...any) {
	l.entries = append(l.entries, fmt.Sprintf(format, args...))
}

// charFailures makes the named calls of the fakes fail. A call fails when
// its name is listed: every time when at is 0, otherwise only the at-th time.
// counts holds how many times each listed call ran.
type charFailures struct {
	errs   map[string]error
	at     map[string]int
	counts map[string]int
}

// charFailOn returns failures that make call fail with err every time; set
// at[call] to fail only its at-th run.
func charFailOn(call string, err error) *charFailures {
	return &charFailures{errs: map[string]error{call: err}, at: map[string]int{}, counts: map[string]int{}}
}

// check returns the error scripted for this run of call, or nil. A nil
// receiver fails nothing, so a fake needs no failures to work. Every run of
// a listed call is counted, whether it fails or not.
func (f *charFailures) check(call string) error {
	if f == nil || f.errs[call] == nil {
		return nil
	}
	f.counts[call]++
	if at := f.at[call]; at != 0 && at != f.counts[call] {
		return nil
	}
	return f.errs[call]
}

// charStore is the package's memStore with every call logged and failures
// injected by name. rollbacks and commits count the transactions that ended
// each way; a commit failed by injection counts as neither.
type charStore struct {
	*memStore
	log       *charLog
	failures  *charFailures
	rollbacks int
	commits   int
}

// newCharStore returns a charStore over an empty memStore that logs to log
// and fails nothing.
func newCharStore(log *charLog) *charStore {
	return &charStore{memStore: newMemStore(), log: log}
}

// GetState logs the call, fails it when GetState is scripted to, and
// returns the committed state.
func (s *charStore) GetState(ctx context.Context) (State, error) {
	s.log.add("store.GetState")
	if err := s.failures.check("GetState"); err != nil {
		return State{}, err
	}
	return s.memStore.GetState(ctx)
}

// Begin logs the call, fails it when Begin is scripted to, and wraps the
// memStore transaction so that its calls are logged and failed too.
func (s *charStore) Begin(ctx context.Context) (StoreTx, error) {
	s.log.add("store.Begin")
	if err := s.failures.check("Begin"); err != nil {
		return nil, err
	}
	tx, err := s.memStore.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &charStoreTx{StoreTx: tx, store: s}, nil
}

// Reset logs the call, fails it when Reset is scripted to, and empties the
// memStore.
func (s *charStore) Reset(ctx context.Context) error {
	s.log.add("store.Reset")
	if err := s.failures.check("Reset"); err != nil {
		return err
	}
	return s.memStore.Reset(ctx)
}

// UniqueViolationCount logs the call, fails it when UniqueViolationCount is
// scripted to, and returns the memStore's count.
func (s *charStore) UniqueViolationCount(ctx context.Context) (int, error) {
	s.log.add("store.UniqueViolationCount")
	if err := s.failures.check("UniqueViolationCount"); err != nil {
		return 0, err
	}
	return s.memStore.UniqueViolationCount(ctx)
}

// charStoreTx is a memStore transaction whose calls are logged, and failed
// by name, through the charStore that opened it.
type charStoreTx struct {
	StoreTx
	store *charStore
}

// charSpecNames renders specs for the log as "[name name(unique) ...]", in
// their order.
//
// Time: O(n) | Space: O(n), where n is the total length of the names.
func charSpecNames(specs []domain.IndexSpec) string {
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		name := spec.Name
		if spec.Unique {
			name += "(unique)"
		}
		names = append(names, name)
	}
	return "[" + strings.Join(names, " ") + "]"
}

// EnsureCollection logs the call and fails it when EnsureCollection is
// scripted to.
func (t *charStoreTx) EnsureCollection(ctx context.Context, collection string) (string, error) {
	t.store.log.add("tx.EnsureCollection %s", collection)
	if err := t.store.failures.check("EnsureCollection"); err != nil {
		return "", err
	}
	return t.StoreTx.EnsureCollection(ctx, collection)
}

// EnsureIndexes logs the call with the names of the specs and fails it when
// EnsureIndexes is scripted to.
func (t *charStoreTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	t.store.log.add("tx.EnsureIndexes %s %s", collection, charSpecNames(specs))
	if err := t.store.failures.check("EnsureIndexes"); err != nil {
		return err
	}
	return t.StoreTx.EnsureIndexes(ctx, collection, specs)
}

// GetDoc logs the call and fails it when GetDoc is scripted to.
func (t *charStoreTx) GetDoc(ctx context.Context, collection, docID string) (DocRecord, bool, error) {
	t.store.log.add("tx.GetDoc %s/%s", collection, docID)
	if err := t.store.failures.check("GetDoc"); err != nil {
		return DocRecord{}, false, err
	}
	return t.StoreTx.GetDoc(ctx, collection, docID)
}

// UpsertDoc logs the call with the document and its operation, and fails it
// when UpsertDoc is scripted to.
func (t *charStoreTx) UpsertDoc(ctx context.Context, collection string, record DocRecord) error {
	t.store.log.add("tx.UpsertDoc %s/%s %s", collection, record.DocID, record.Op)
	if err := t.store.failures.check("UpsertDoc"); err != nil {
		return err
	}
	return t.StoreTx.UpsertDoc(ctx, collection, record)
}

// RefreshUniqueViolations logs the call with the specs and the scope, and
// fails it when RefreshFull (a full scope) or RefreshDocs (an incremental
// one) is scripted to: two names, because the service makes the two calls
// at different steps and a test fails one without the other.
func (t *charStoreTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope ViolationScope) error {
	call := "RefreshDocs"
	if scope.Full {
		call = "RefreshFull"
		t.store.log.add("tx.RefreshUniqueViolations %s %s full", collection, charSpecNames(specs))
	} else {
		t.store.log.add("tx.RefreshUniqueViolations %s %s docs=%v", collection, charSpecNames(specs), scope.DocIDs)
	}
	if err := t.store.failures.check(call); err != nil {
		return err
	}
	return t.StoreTx.RefreshUniqueViolations(ctx, collection, specs, scope)
}

// SetState logs the state written (next; expected is the state the run read
// or wrote last) and fails it when SetState is scripted to.
func (t *charStoreTx) SetState(ctx context.Context, expected, next State) error {
	t.store.log.add("tx.SetState %q %q", next.LastCommit, next.LastStateTree)
	if err := t.store.failures.check("SetState"); err != nil {
		return err
	}
	return t.StoreTx.SetState(ctx, expected, next)
}

// Commit logs the call and fails it, committing nothing, when Commit is
// scripted to; otherwise it counts the commit and commits the memStore
// transaction.
func (t *charStoreTx) Commit() error {
	t.store.log.add("tx.Commit")
	if err := t.store.failures.check("Commit"); err != nil {
		return err
	}
	t.store.commits++
	return t.StoreTx.Commit()
}

// Rollback logs and counts the rollback; it never fails.
func (t *charStoreTx) Rollback() error {
	t.store.log.add("tx.Rollback")
	t.store.rollbacks++
	return t.StoreTx.Rollback()
}

// charSource is a scripted CommitSource. list answers ListCommitHashes and
// state answers StateTxsSince; either may be nil when a test does not reach
// it. Of its calls only CommitTxs fails by name (failures); the other two
// fail through list and state.
type charSource struct {
	log      *charLog
	failures *charFailures
	list     func(sinceHash string) ([]string, error)
	txs      map[string][]CommitTx
	state    func(call int, indexed State, fn StateBatchFunc) (StateTxsResult, error)

	stateCalls int
}

// ListCommitHashes logs the call and answers with list.
func (s *charSource) ListCommitHashes(_ context.Context, sinceHash string) ([]string, error) {
	s.log.add("source.ListCommitHashes since=%q", sinceHash)
	return s.list(sinceHash)
}

// CommitTxs logs the call, fails it when CommitTxs is scripted to, and
// returns the commit's files, none for an unknown commit.
func (s *charSource) CommitTxs(_ context.Context, commitHash string) ([]CommitTx, error) {
	s.log.add("source.CommitTxs %s", commitHash)
	if err := s.failures.check("CommitTxs"); err != nil {
		return nil, err
	}
	return s.txs[commitHash], nil
}

// StateTxsSince counts and logs the call, with the indexed state and the
// limits it was given, and answers with state, which also gets the number
// of the call, 1 for the first, so that a reset's second stream can differ.
func (s *charSource) StateTxsSince(_ context.Context, indexed State, limits BatchLimits, fn StateBatchFunc) (StateTxsResult, error) {
	s.stateCalls++
	s.log.add("source.StateTxsSince indexed=%q/%q limits=%d/%d", indexed.LastCommit, indexed.LastStateTree, limits.MaxTxs, limits.MaxBytes)
	return s.state(s.stateCalls, indexed, fn)
}

// charCommits lists the given commits whatever the starting point.
func charCommits(hashes ...string) func(string) ([]string, error) {
	return func(string) ([]string, error) { return hashes, nil }
}

// charSpecs is an IndexSpecReader that serves the specs of each collection
// from a map and logs every call; err, when set, comes with them.
type charSpecs struct {
	log   *charLog
	specs map[string][]domain.IndexSpec
	err   error
}

// ReadCollectionIndexes logs the call and returns the specs of collection
// with err.
func (r *charSpecs) ReadCollectionIndexes(_ context.Context, collection string) ([]domain.IndexSpec, error) {
	r.log.add("specs.ReadCollectionIndexes %s", collection)
	return r.specs[collection], r.err
}

// charFetcher is a Fetcher that logs every fetch and fails it with err when
// err is set.
type charFetcher struct {
	log *charLog
	err error
}

// Fetch logs the call and returns err.
func (f *charFetcher) Fetch(_ context.Context) error {
	f.log.add("fetcher.Fetch")
	return f.err
}

// charSyncObserver logs the callbacks. The duration is measured with the
// fixture's clock, which moves forward on every reading, so only its sign
// is checked.
type charSyncObserver struct {
	t   *testing.T
	log *charLog
}

// OnTxApplied logs the event.
func (o *charSyncObserver) OnTxApplied(event TxEvent) {
	o.log.add("observer.OnTxApplied %s %s/%s %s", event.TxID, event.Collection, event.DocID, event.Op)
}

// OnSyncError logs the collection and the reason.
func (o *charSyncObserver) OnSyncError(collection, reason string) {
	o.log.add("observer.OnSyncError %q %q", collection, reason)
}

// OnSyncDuration fails the test (t.Errorf) for a negative duration and logs
// the call without its value.
func (o *charSyncObserver) OnSyncDuration(seconds float64) {
	if seconds < 0 {
		o.t.Errorf("negative sync duration %v", seconds)
	}
	o.log.add("observer.OnSyncDuration")
}

// OnSyncSuccess logs the result.
func (o *charSyncObserver) OnSyncSuccess(result SyncResult) {
	o.log.add("observer.OnSyncSuccess %+v", result)
}

// charCanon marks what went through the canonicalizer: "canon(<input>)", or
// err when it is set.
type charCanon struct {
	err error
}

// Canonicalize returns "canon(<input>)", or err when it is set.
func (c charCanon) Canonicalize(_ context.Context, input []byte) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	return []byte("canon(" + string(input) + ")"), nil
}

// charPatcher marks what went through the patcher and records its inputs.
type charPatcher struct {
	calls []string
	err   error
}

// Apply records "<doc> + <patch>" and returns "patched(<doc>,<patch>)", or
// err when it is set.
func (p *charPatcher) Apply(_ context.Context, doc, patch []byte) ([]byte, error) {
	p.calls = append(p.calls, string(doc)+" + "+string(patch))
	if p.err != nil {
		return nil, p.err
	}
	return []byte("patched(" + string(doc) + "," + string(patch) + ")"), nil
}

// charPut returns the put id, at timestamp ts, of docID in collection, with
// snapshot as the document.
func charPut(id string, ts int64, collection, docID, snapshot string) domain.Transaction {
	return domain.Transaction{TxID: id, Timestamp: ts, Collection: collection, DocID: docID, Op: domain.TxOpPut, Snapshot: []byte(snapshot)}
}

// charPatch returns the patch id, at timestamp ts, of docID in collection.
func charPatch(id string, ts int64, collection, docID, patch string) domain.Transaction {
	return domain.Transaction{TxID: id, Timestamp: ts, Collection: collection, DocID: docID, Op: domain.TxOpPatch, Patch: []byte(patch)}
}

// charDelete returns the delete id, at timestamp ts, of docID in collection.
func charDelete(id string, ts int64, collection, docID string) domain.Transaction {
	return domain.Transaction{TxID: id, Timestamp: ts, Collection: collection, DocID: docID, Op: domain.TxOpDelete}
}

// charBlobs encodes txs the way the fakes understand: the blob of a tx is
// "blob:<tx id>", and the decoder maps it back. It writes into decoder's
// map, which the service of the fixture shares.
//
// Time: O(n) | Space: O(n), where n is len(txs).
func charBlobs(decoder mapDecoder, txs ...domain.Transaction) []CommitTx {
	blobs := make([]CommitTx, 0, len(txs))
	for _, tx := range txs {
		raw := "blob:" + tx.TxID
		decoder.txs[raw] = tx
		blobs = append(blobs, CommitTx{Path: "tree/" + tx.TxID, Bytes: []byte(raw)})
	}
	return blobs
}

// charClock is a chain.Clock that moves forward one millisecond on every
// reading, from the Unix epoch, so a sync always lasts a positive time.
//
// Concurrency: not safe for concurrent use; a sync reads it from one
// goroutine.
type charClock struct{ readings int64 }

// Now returns the next instant.
func (c *charClock) Now() time.Time {
	c.readings++
	return time.Unix(0, c.readings*int64(time.Millisecond))
}

// charFixture is one sync service on logged fakes, for one test or sub-test.
type charFixture struct {
	clock    *charClock
	log      *charLog
	store    *charStore
	source   *charSource
	specs    *charSpecs
	fetcher  *charFetcher
	patcher  *charPatcher
	decoder  mapDecoder
	service  *SyncService
	observer *charSyncObserver
}

// newCharFixture builds the fixture: every fake logs to one charLog, and
// the service has every port, the clock and the observer, which reports a
// negative duration through t, but no spec reader: a test that wants one,
// or no observer, builds the service again with those options (build).
func newCharFixture(t *testing.T) *charFixture {
	t.Helper()
	log := &charLog{}
	f := &charFixture{
		clock:    &charClock{},
		log:      log,
		store:    newCharStore(log),
		source:   &charSource{log: log, txs: map[string][]CommitTx{}},
		specs:    &charSpecs{log: log, specs: map[string][]domain.IndexSpec{}},
		fetcher:  &charFetcher{log: log},
		patcher:  &charPatcher{},
		decoder:  mapDecoder{txs: map[string]domain.Transaction{}},
		observer: &charSyncObserver{t: t, log: log},
	}
	f.build(Options{Observer: f.observer})
	return f
}

// build replaces f.service with a service on the fakes of the fixture,
// every port, the codecs and the clock, and the optional ports of opts. It
// stands for the mutators SetObserver and WithIndexSpecReader, which are
// gone: the options of a service are given at construction, and the fakes,
// which hold all the state, are shared by the old service and the new one.
func (f *charFixture) build(opts Options) {
	f.service = NewSyncService(
		Ports{Fetcher: f.fetcher, Commits: f.source, Store: f.store},
		chain.Codecs{Canonicalizer: charCanon{}, Decoder: f.decoder, Patcher: f.patcher, Hasher: testHasher{}, Clock: f.clock},
		opts)
}

// commit adds a commit holding txs to the history the source serves.
func (f *charFixture) commit(hash string, txs ...domain.Transaction) {
	f.source.txs[hash] = charBlobs(f.decoder, txs...)
}

// charEqualLog fails with the first call that differs, which reads better
// than two long lists side by side; the message also lists every call got.
// It fails the test with t.Fatalf.
//
// Time: O(n) | Space: O(1), where n is the length of the longer log (O(n)
// for the message of a failure).
func charEqualLog(t *testing.T, got, want []string) {
	t.Helper()
	for i := 0; i < len(got) || i < len(want); i++ {
		var g, w string
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Fatalf("calls differ at position %d:\n got: %q\nwant: %q\n\nall calls:\n%s", i+1, g, w, strings.Join(got, "\n"))
		}
	}
}

// TestCharSyncHistoryCallSequence pins a whole history sync, call by call:
// what is read from the source, in which order the store is written, where
// the index specs are read and materialized, when the state moves, when the
// observer hears about a tx, and the result. Two commits are applied in two
// transactions; inside a commit the txs are applied by timestamp and then by
// tx id, whatever order the source lists them in. This is the hot path of
// `index sync`, and the order matters: the state and the documents of a
// commit share one transaction, and nothing is announced before its commit.
func TestCharSyncHistoryCallSequence(t *testing.T) {
	f := newCharFixture(t)
	f.build(Options{Observer: f.observer, IndexSpecs: f.specs})
	f.specs.specs["users"] = []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org", Fields: []string{"org"}},
	}
	f.source.list = charCommits("c1", "c2")
	// Listed newest first on purpose.
	f.commit("c1",
		charPut("tx2", 20, "users", "u1", `{"email":"a@x"}`),
		charPut("tx1", 10, "orders", "o1", `{"n":1}`),
	)
	f.commit("c2",
		charDelete("tx6", 40, "orders", "o1"),
		domain.Transaction{TxID: "tx5", Timestamp: 30, Collection: "users", DocID: "u2", Op: domain.TxOpMerge, Snapshot: []byte(`{"email":"b@x"}`)},
		charPatch("tx4", 30, "users", "u1", `[p]`),
	)
	f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}

	result, err := f.service.Sync(context.Background(), SyncOptions{Fetch: true})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	wantResult := SyncResult{Fetched: true, Commits: 2, TxsApplied: 5, DocsUpserted: 4, DocsDeleted: 1, Collections: 2, LastCommit: "c2", Batches: 2}
	if result != wantResult {
		t.Fatalf("result = %+v, want %+v", result, wantResult)
	}
	charEqualLog(t, f.log.entries, []string{
		"fetcher.Fetch",
		"store.GetState",
		`source.ListCommitHashes since="c0"`,

		"store.Begin",
		"source.CommitTxs c1",
		"tx.EnsureCollection orders",
		"specs.ReadCollectionIndexes orders",
		"tx.RefreshUniqueViolations orders [] full",
		"tx.UpsertDoc orders/o1 put",
		"tx.EnsureCollection users",
		"specs.ReadCollectionIndexes users",
		"tx.EnsureIndexes users [by_email(unique) by_org]",
		"tx.RefreshUniqueViolations users [by_email(unique)] full",
		"tx.UpsertDoc users/u1 put",
		`tx.SetState "c1" ""`,
		"tx.RefreshUniqueViolations users [by_email(unique)] docs=[u1]",
		"tx.Commit",
		"observer.OnTxApplied tx1 orders/o1 put",
		"observer.OnTxApplied tx2 users/u1 put",

		"store.Begin",
		"source.CommitTxs c2",
		"tx.EnsureCollection users",
		"tx.GetDoc users/u1",
		"tx.UpsertDoc users/u1 patch",
		"tx.EnsureCollection users",
		"tx.UpsertDoc users/u2 merge",
		"tx.EnsureCollection orders",
		"tx.UpsertDoc orders/o1 delete",
		`tx.SetState "c2" ""`,
		"tx.RefreshUniqueViolations users [by_email(unique)] docs=[u1 u2]",
		"tx.Commit",
		"observer.OnTxApplied tx4 users/u1 patch",
		"observer.OnTxApplied tx5 users/u2 merge",
		"observer.OnTxApplied tx6 orders/o1 delete",

		"store.UniqueViolationCount",
		"observer.OnSyncDuration",
		"observer.OnSyncSuccess {Reset:false Fetched:true Commits:2 TxsApplied:5 DocsUpserted:4 DocsDeleted:1 Collections:2 LastCommit:c2 Batches:2 UniqueViolations:0}",
	})

	// History mode writes an empty state tree: it forgets the one a state
	// sync recorded.
	if f.store.state != (State{LastCommit: "c2"}) {
		t.Fatalf("stored state = %+v", f.store.state)
	}
}

// TestCharSyncStateCallSequence pins a whole state sync the same way. The
// source streams three batches of one pinned snapshot: each batch with txs
// is one transaction, an empty batch that is not the last is skipped
// without touching the store, and only the transaction of the last batch
// records the head and the state tree of the snapshot; the one before it
// records the state tree the sync diffs from and no commit, since its rows
// are ahead of the commit recorded before. However many commits the head
// moved, the result counts one.
func TestCharSyncStateCallSequence(t *testing.T) {
	f := newCharFixture(t)
	f.build(Options{Observer: f.observer, IndexSpecs: f.specs})
	f.specs.specs["users"] = []domain.IndexSpec{{Name: "by_email", Fields: []string{"email"}, Unique: true}}
	f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}

	first := charBlobs(f.decoder,
		charPut("tx2", 20, "users", "u2", `{"email":"b@x"}`),
		charPut("tx1", 10, "users", "u1", `{"email":"a@x"}`),
	)
	last := charBlobs(f.decoder, charDelete("tx3", 30, "users", "u1"))
	f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
		snapshot := StateTxsResult{HeadHash: "c9", StateHash: "s9"}
		for _, batch := range []StateBatch{
			{HeadHash: "c9", StateHash: "s9", Txs: first},
			{HeadHash: "c9", StateHash: "s9"},
			{HeadHash: "c9", StateHash: "s9", Txs: last, Last: true},
		} {
			if err := fn(batch); err != nil {
				return snapshot, err
			}
		}
		return snapshot, nil
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState, StateBatchSize: 2})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	wantResult := SyncResult{Commits: 1, TxsApplied: 3, DocsUpserted: 2, DocsDeleted: 1, Collections: 1, LastCommit: "c9", Batches: 2}
	if result != wantResult {
		t.Fatalf("result = %+v, want %+v", result, wantResult)
	}
	charEqualLog(t, f.log.entries, []string{
		"store.GetState",
		`source.StateTxsSince indexed="c0"/"s0" limits=2/33554432`,

		"store.Begin",
		"tx.EnsureCollection users",
		"specs.ReadCollectionIndexes users",
		"tx.EnsureIndexes users [by_email(unique)]",
		"tx.RefreshUniqueViolations users [by_email(unique)] full",
		"tx.UpsertDoc users/u1 put",
		"tx.EnsureCollection users",
		"tx.UpsertDoc users/u2 put",
		`tx.SetState "" "s0"`,
		"tx.RefreshUniqueViolations users [by_email(unique)] docs=[u1 u2]",
		"tx.Commit",
		"observer.OnTxApplied tx1 users/u1 put",
		"observer.OnTxApplied tx2 users/u2 put",

		"store.Begin",
		"tx.EnsureCollection users",
		"tx.UpsertDoc users/u1 delete",
		`tx.SetState "c9" "s9"`,
		"tx.RefreshUniqueViolations users [by_email(unique)] docs=[u1]",
		"tx.Commit",
		"observer.OnTxApplied tx3 users/u1 delete",

		"store.UniqueViolationCount",
		"observer.OnSyncDuration",
		"observer.OnSyncSuccess {Reset:false Fetched:false Commits:1 TxsApplied:3 DocsUpserted:2 DocsDeleted:1 Collections:1 LastCommit:c9 Batches:2 UniqueViolations:0}",
	})
	if f.store.state != (State{LastCommit: "c9", LastStateTree: "s9"}) {
		t.Fatalf("stored state = %+v", f.store.state)
	}
}

// TestCharSyncStoresOneRecordPerOperation pins the row written for each kind
// of tx: the payload is what the canonicalizer returns (of the snapshot, or
// of the patched document), a patch is applied to the payload the index
// already holds, a delete stores no payload and sets the deleted flag, and
// the other columns come from the tx: its hash (of the tx bytes as read),
// id, operation name, schema version and timestamp. External readers query
// these rows; a rewrite of applyTx must fill every column the same way.
func TestCharSyncStoresOneRecordPerOperation(t *testing.T) {
	f := newCharFixture(t)
	put := charPut("tx1", 100, "users", "u1", `{"a":1}`)
	put.SchemaVersion = "sha256:0123456789abcdef"
	patch := charPatch("tx2", 200, "users", "u1", `[p1]`)
	mergePatch := domain.Transaction{TxID: "tx3", Timestamp: 300, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[p2]`)}
	mergeSnapshot := domain.Transaction{TxID: "tx4", Timestamp: 400, Collection: "users", DocID: "u2", Op: domain.TxOpMerge, Snapshot: []byte(`{"b":2}`), SchemaVersion: "v2"}
	del := charDelete("tx5", 500, "users", "u3")
	f.commit("c1", put)
	f.commit("c2", patch)
	f.commit("c3", mergePatch)
	f.commit("c4", mergeSnapshot)
	f.commit("c5", del)

	// One sync per commit, to look at the row after each tx.
	type step struct {
		batch   int
		doc     string
		want    DocRecord
		patched []string
	}
	steps := []step{
		{1, "u1", DocRecord{DocID: "u1", Payload: []byte(`canon({"a":1})`), TxHash: "hash:blob:tx1", TxID: "tx1", Op: "put", SchemaVersion: "sha256:0123456789abcdef", UpdatedAt: 100}, nil},
		{2, "u1", DocRecord{DocID: "u1", Payload: []byte(`canon(patched(canon({"a":1}),[p1]))`), TxHash: "hash:blob:tx2", TxID: "tx2", Op: "patch", UpdatedAt: 200},
			[]string{`canon({"a":1}) + [p1]`}},
		{3, "u1", DocRecord{DocID: "u1", Payload: []byte(`canon(patched(canon(patched(canon({"a":1}),[p1])),[p2]))`), TxHash: "hash:blob:tx3", TxID: "tx3", Op: "merge", UpdatedAt: 300},
			[]string{`canon({"a":1}) + [p1]`, `canon(patched(canon({"a":1}),[p1])) + [p2]`}},
		{4, "u2", DocRecord{DocID: "u2", Payload: []byte(`canon({"b":2})`), TxHash: "hash:blob:tx4", TxID: "tx4", Op: "merge", SchemaVersion: "v2", UpdatedAt: 400}, nil},
		// A delete of a document the index never held still writes its row.
		{5, "u3", DocRecord{DocID: "u3", TxHash: "hash:blob:tx5", TxID: "tx5", Op: "delete", UpdatedAt: 500, Deleted: true}, nil},
	}
	all := []string{"c1", "c2", "c3", "c4", "c5"}
	for _, s := range steps {
		f.source.list = charCommits(all[s.batch-1])
		if _, err := f.service.Sync(context.Background(), SyncOptions{}); err != nil {
			t.Fatalf("sync of c%d: %v", s.batch, err)
		}
		got := f.store.collections["users"][s.doc]
		if !reflect.DeepEqual(got, s.want) {
			t.Fatalf("row of %s after c%d:\n got %+v (payload %s)\nwant %+v (payload %s)", s.doc, s.batch, got, got.Payload, s.want, s.want.Payload)
		}
		if s.patched != nil && !reflect.DeepEqual(f.patcher.calls, s.patched) {
			t.Fatalf("patcher calls after c%d = %q, want %q", s.batch, f.patcher.calls, s.patched)
		}
	}
	if got := f.store.collections["users"]["u3"].Payload; got != nil {
		t.Fatalf("a deleted row keeps the payload %q, want none", got)
	}
}

// TestCharSyncTxErrors pins the error of every tx that cannot be applied,
// each returned as the sentinel itself (the CLI and the metrics classify by
// it), and what such a failure leaves behind: the transaction is rolled back
// once, nothing is committed, the state does not move, and the result only
// says how many commits were listed. The reason given to the observer is
// pinned next to each case.
func TestCharSyncTxErrors(t *testing.T) {
	boom := errors.New("boom")
	seed := charPut("tx0", 1, "users", "u1", `{"a":1}`)
	gone := charDelete("tx0d", 2, "users", "u1")
	patch := charPatch("tx1", 3, "users", "u1", `[p]`)
	mergePatch := domain.Transaction{TxID: "tx1", Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[p]`)}

	cases := []struct {
		name      string
		before    []domain.Transaction // applied by an earlier, successful sync
		tx        domain.Transaction
		arrange   func(f *charFixture)
		want      error
		reason    string
		rollbacks int
	}{
		{name: "patch of a document the index does not hold", tx: patch, want: ErrMissingDocument, reason: "missing_document", rollbacks: 1},
		{name: "patch of a deleted document", before: []domain.Transaction{seed, gone}, tx: patch, want: ErrMissingDocument, reason: "missing_document", rollbacks: 1},
		{name: "merge patch of a missing document", tx: mergePatch, want: ErrMissingDocument, reason: "missing_document", rollbacks: 1},
		{name: "patch without a patcher", before: []domain.Transaction{seed}, tx: patch, want: ErrPatchUnsupported, reason: "patch_unsupported", rollbacks: 1,
			arrange: func(f *charFixture) {
				f.service = NewSyncService(Ports{Commits: f.source, Store: f.store},
					chain.Codecs{Canonicalizer: charCanon{}, Decoder: f.decoder, Hasher: testHasher{}, Clock: f.clock}, Options{Observer: f.observer})
			}},
		{name: "merge patch without a patcher", before: []domain.Transaction{seed}, tx: mergePatch, want: ErrPatchUnsupported, reason: "patch_unsupported", rollbacks: 1,
			arrange: func(f *charFixture) {
				f.service = NewSyncService(Ports{Commits: f.source, Store: f.store},
					chain.Codecs{Canonicalizer: charCanon{}, Decoder: f.decoder, Hasher: testHasher{}, Clock: f.clock}, Options{Observer: f.observer})
			}},
		{name: "patcher failure", before: []domain.Transaction{seed}, tx: patch, want: boom, reason: "other", rollbacks: 1,
			arrange: func(f *charFixture) { f.patcher.err = boom }},
		{name: "patcher failure on a merge patch", before: []domain.Transaction{seed}, tx: mergePatch, want: boom, reason: "other", rollbacks: 1,
			arrange: func(f *charFixture) { f.patcher.err = boom }},
		{name: "canonicalizer failure", tx: charPut("tx1", 3, "users", "u9", `{`), want: boom, reason: "other", rollbacks: 1,
			arrange: func(f *charFixture) {
				f.service = NewSyncService(Ports{Commits: f.source, Store: f.store},
					chain.Codecs{Canonicalizer: charCanon{err: boom}, Decoder: f.decoder, Patcher: f.patcher, Hasher: testHasher{}, Clock: f.clock}, Options{Observer: f.observer})
			}},
		{name: "tx without id", tx: domain.Transaction{Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}, want: domain.ErrTxIDRequired, reason: "other", rollbacks: 1},
		{name: "tx with an unknown operation", tx: domain.Transaction{TxID: "tx1", Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOp(9), Snapshot: []byte(`{}`)}, want: domain.ErrInvalidOp, reason: "other", rollbacks: 1},
		{name: "put without snapshot", tx: domain.Transaction{TxID: "tx1", Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOpPut}, want: domain.ErrMissingPayload, reason: "other", rollbacks: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newCharFixture(t)
			if len(tc.before) > 0 {
				f.source.list = charCommits("c0")
				f.commit("c0", tc.before...)
				if _, err := f.service.Sync(context.Background(), SyncOptions{}); err != nil {
					t.Fatalf("arrange: %v", err)
				}
			}
			stateBefore, docsBefore := f.store.state, len(f.store.collections["users"])
			commitsBefore := f.store.commits
			f.source.list = charCommits("c1")
			f.commit("c1", tc.tx)
			if tc.arrange != nil {
				tc.arrange(f)
			}
			f.log.entries = nil

			result, err := f.service.Sync(context.Background(), SyncOptions{})
			if err != tc.want {
				t.Fatalf("Sync = %v, want the error %v itself", err, tc.want)
			}
			if result != (SyncResult{Commits: 1}) {
				t.Fatalf("result = %+v, want only the listed commit", result)
			}
			if f.store.rollbacks != tc.rollbacks || f.store.commits != commitsBefore {
				t.Fatalf("rollbacks = %d, new commits = %d", f.store.rollbacks, f.store.commits-commitsBefore)
			}
			if f.store.state != stateBefore || len(f.store.collections["users"]) != docsBefore {
				t.Fatalf("a failed sync changed the index: state %+v", f.store.state)
			}
			last := f.log.entries[len(f.log.entries)-2:]
			if want := []string{"observer.OnSyncDuration", fmt.Sprintf("observer.OnSyncError %q %q", "", tc.reason)}; !reflect.DeepEqual(last, want) {
				t.Fatalf("observer calls = %q, want %q", last, want)
			}
		})
	}
}

// TestCharSyncUndecodableTxFailsBeforeTheStoreIsWritten pins where a tx blob
// that does not decode stops the sync, and that the decoder's own error is
// returned unwrapped. In history mode the transaction of the commit is
// already open and is rolled back; in state mode the batch is decoded before
// a transaction is opened, so the store is not touched at all.
func TestCharSyncUndecodableTxFailsBeforeTheStoreIsWritten(t *testing.T) {
	garbage := []CommitTx{{Path: "tree/garbage", Bytes: []byte("garbage")}}

	history := newCharFixture(t)
	history.source.list = charCommits("c1")
	history.source.txs["c1"] = garbage
	result, err := history.service.Sync(context.Background(), SyncOptions{})
	if err == nil || err.Error() != "unknown tx" || result != (SyncResult{Commits: 1}) {
		t.Fatalf("history: Sync = %+v, %v", result, err)
	}
	charEqualLog(t, history.log.entries, []string{
		"store.GetState",
		`source.ListCommitHashes since=""`,
		"store.Begin",
		"source.CommitTxs c1",
		"tx.Rollback",
		"observer.OnSyncDuration",
		`observer.OnSyncError "" "other"`,
	})

	state := newCharFixture(t)
	state.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
		snapshot := StateTxsResult{HeadHash: "c1", StateHash: "s1"}
		return snapshot, fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: garbage, Last: true})
	}
	result, err = state.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err == nil || err.Error() != "unknown tx" || result != (SyncResult{}) {
		t.Fatalf("state: Sync = %+v, %v", result, err)
	}
	charEqualLog(t, state.log.entries, []string{
		"store.GetState",
		`source.StateTxsSince indexed=""/"" limits=2000/33554432`,
		"observer.OnSyncDuration",
		`observer.OnSyncError "" "other"`,
	})
}

// TestCharSyncPortErrors pins, for every call of the store and of the source
// that can fail during a history sync, the error the sync returns (as it is,
// or with the context the service adds), whether the open transaction is
// rolled back, and the result that comes with the error. Three details are
// easy to lose in a rewrite: a failed Commit is wrapped and not followed by
// a Rollback; a failed count of the unique violations fails a sync whose
// documents are already committed, and still returns the full result; and
// the partial result of a failure never counts collections.
func TestCharSyncPortErrors(t *testing.T) {
	boom := errors.New("boom")
	specs := []domain.IndexSpec{{Name: "by_email", Fields: []string{"email"}, Unique: true}}
	cases := []struct {
		call       string
		at         int
		wantErr    string
		wantResult SyncResult
		rollbacks  int
		commits    int
	}{
		{call: "GetState", wantErr: "boom"},
		{call: "Begin", wantErr: "boom", wantResult: SyncResult{Commits: 2}},
		{call: "CommitTxs", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "EnsureCollection", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "ReadCollectionIndexes", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "EnsureIndexes", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "RefreshFull", wantErr: "scan unique violations for users: boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "UpsertDoc", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "SetState", wantErr: "boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "RefreshDocs", wantErr: "refresh unique violations for users: boom", wantResult: SyncResult{Commits: 2}, rollbacks: 1},
		{call: "Commit", wantErr: "commit index transaction: boom", wantResult: SyncResult{Commits: 2}},
		// The second commit fails: the first one stays committed and counted.
		{call: "GetDoc", wantErr: "boom", wantResult: SyncResult{Commits: 2, TxsApplied: 1, DocsUpserted: 1, LastCommit: "c1", Batches: 1}, rollbacks: 1, commits: 1},
		{call: "Commit", at: 2, wantErr: "commit index transaction: boom", wantResult: SyncResult{Commits: 2, TxsApplied: 1, DocsUpserted: 1, LastCommit: "c1", Batches: 1}, commits: 1},
		{call: "UniqueViolationCount", wantErr: "count unique violations: boom",
			wantResult: SyncResult{Commits: 2, TxsApplied: 2, DocsUpserted: 2, Collections: 1, LastCommit: "c2", Batches: 2}, commits: 2},
	}
	for _, tc := range cases {
		name := tc.call
		if tc.at != 0 {
			name = fmt.Sprintf("%s #%d", tc.call, tc.at)
		}
		t.Run(name, func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{Observer: f.observer, IndexSpecs: f.specs})
			f.specs.specs["users"] = specs
			f.source.list = charCommits("c1", "c2")
			f.commit("c1", charPut("tx1", 1, "users", "u1", `{"email":"a@x"}`))
			f.commit("c2", charPatch("tx2", 2, "users", "u1", `[p]`))

			failures := charFailOn(tc.call, boom)
			failures.at[tc.call] = tc.at
			f.store.failures, f.source.failures = failures, failures
			if tc.call == "ReadCollectionIndexes" {
				f.specs.err = boom
			}

			result, err := f.service.Sync(context.Background(), SyncOptions{})
			if err == nil || err.Error() != tc.wantErr || !errors.Is(err, boom) {
				t.Fatalf("Sync = %v, want %q wrapping the port's error", err, tc.wantErr)
			}
			if result != tc.wantResult {
				t.Fatalf("result = %+v, want %+v", result, tc.wantResult)
			}
			if f.store.rollbacks != tc.rollbacks || f.store.commits != tc.commits {
				t.Fatalf("rollbacks = %d, commits = %d; want %d and %d", f.store.rollbacks, f.store.commits, tc.rollbacks, tc.commits)
			}
			wantState := State{}
			if tc.commits > 0 {
				wantState = State{LastCommit: fmt.Sprintf("c%d", tc.commits)}
			}
			if f.store.state != wantState {
				t.Fatalf("stored state = %+v, want %+v", f.store.state, wantState)
			}
		})
	}
}

// TestCharSyncStatePortErrors pins the same for a state sync, where a batch
// is applied by another code path. The differences from history mode are
// part of today's behaviour: the partial result of a failure counts the
// collections seen so far (history mode leaves them at zero), and a
// cancelled context is noticed at the first tx of a batch, after the
// transaction was opened.
func TestCharSyncStatePortErrors(t *testing.T) {
	boom := errors.New("boom")
	indexed := State{LastCommit: "c1", LastStateTree: "s1"}
	cases := []struct {
		call       string
		wantErr    string
		wantResult SyncResult
		rollbacks  int
	}{
		{call: "GetState", wantErr: "boom"},
		{call: "Begin", wantErr: "boom"},
		{call: "EnsureCollection", wantErr: "boom", rollbacks: 1},
		{call: "UpsertDoc", wantErr: "boom", wantResult: SyncResult{Collections: 1}, rollbacks: 1},
		{call: "GetDoc", wantErr: "boom", wantResult: SyncResult{Collections: 1}, rollbacks: 1},
		{call: "SetState", wantErr: "boom", wantResult: SyncResult{Collections: 1}, rollbacks: 1},
		{call: "Commit", wantErr: "commit index transaction: boom", wantResult: SyncResult{Collections: 1}},
	}
	arrange := func(t *testing.T) *charFixture {
		f := newCharFixture(t)
		f.build(Options{})
		f.store.state = indexed
		blobs := charBlobs(f.decoder,
			charPut("tx1", 1, "users", "u1", `{"a":1}`),
			domain.Transaction{TxID: "tx2", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[p]`)},
		)
		f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
			snapshot := StateTxsResult{HeadHash: "c2", StateHash: "s2"}
			return snapshot, fn(StateBatch{HeadHash: "c2", StateHash: "s2", Txs: blobs, Last: true})
		}
		return f
	}
	for _, tc := range cases {
		t.Run(tc.call, func(t *testing.T) {
			f := arrange(t)
			f.store.failures = charFailOn(tc.call, boom)
			result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
			if err == nil || err.Error() != tc.wantErr || !errors.Is(err, boom) {
				t.Fatalf("Sync = %v, want %q wrapping the port's error", err, tc.wantErr)
			}
			if result != tc.wantResult || f.store.rollbacks != tc.rollbacks || f.store.commits != 0 || f.store.state != indexed {
				t.Fatalf("result = %+v, rollbacks = %d, commits = %d, state = %+v", result, f.store.rollbacks, f.store.commits, f.store.state)
			}
		})
	}

	t.Run("cancelled context", func(t *testing.T) {
		f := arrange(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		result, err := f.service.Sync(ctx, SyncOptions{Mode: ModeState})
		if err != context.Canceled || result != (SyncResult{}) || f.store.state != indexed {
			t.Fatalf("Sync = %+v, %v; state = %+v", result, err, f.store.state)
		}
		charEqualLog(t, f.log.entries, []string{
			"store.GetState", `source.StateTxsSince indexed="c1"/"s1" limits=2000/33554432`, "store.Begin", "tx.Rollback",
		})
	})

	// The same batch, with nothing failing.
	f := arrange(t)
	result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	want := SyncResult{Commits: 1, TxsApplied: 2, DocsUpserted: 2, Collections: 1, LastCommit: "c2", Batches: 1}
	if err != nil || result != want {
		t.Fatalf("Sync = %+v, %v; want %+v", result, err, want)
	}
	charEqualLog(t, f.log.entries, []string{
		"store.GetState", `source.StateTxsSince indexed="c1"/"s1" limits=2000/33554432`,
		"store.Begin",
		"tx.EnsureCollection users", "tx.UpsertDoc users/u1 put",
		"tx.EnsureCollection users", "tx.GetDoc users/u1", "tx.UpsertDoc users/u1 merge",
		`tx.SetState "c2" "s2"`, "tx.Commit",
		"store.UniqueViolationCount",
	})
}

// TestCharSyncMissingDependencies pins the guard of a service built without
// one of its required ports: the error "missing dependencies", returned
// before the fetch and before any port is called. The fetcher and the
// patcher are optional and have errors of their own; the clock is optional
// too (without one the observer gets syncs of 0 seconds, and these services
// have an observer). Each service is built from its ports and codecs with
// an observer of its own, which the options give at construction.
func TestCharSyncMissingDependencies(t *testing.T) {
	log := &charLog{}
	source := &charSource{log: log, list: charCommits()}
	store := newCharStore(log)
	fetcher := &charFetcher{log: log}
	decoder := mapDecoder{}
	for name, deps := range map[string]struct {
		ports  Ports
		codecs chain.Codecs
	}{
		"no source":        {Ports{Fetcher: fetcher, Store: store}, chain.Codecs{Canonicalizer: charCanon{}, Decoder: decoder, Hasher: testHasher{}}},
		"no store":         {Ports{Fetcher: fetcher, Commits: source}, chain.Codecs{Canonicalizer: charCanon{}, Decoder: decoder, Hasher: testHasher{}}},
		"no canonicalizer": {Ports{Fetcher: fetcher, Commits: source, Store: store}, chain.Codecs{Decoder: decoder, Hasher: testHasher{}}},
		"no decoder":       {Ports{Fetcher: fetcher, Commits: source, Store: store}, chain.Codecs{Canonicalizer: charCanon{}, Hasher: testHasher{}}},
		"no hasher":        {Ports{Fetcher: fetcher, Commits: source, Store: store}, chain.Codecs{Canonicalizer: charCanon{}, Decoder: decoder}},
	} {
		observer := &recordingObserver{}
		service := NewSyncService(deps.ports, deps.codecs, Options{Observer: observer})
		result, err := service.Sync(context.Background(), SyncOptions{Fetch: true})
		if err == nil || err.Error() != "missing dependencies" || result != (SyncResult{}) {
			t.Errorf("%s: Sync = %+v, %v", name, result, err)
		}
		if !reflect.DeepEqual(observer.errors, []string{"other"}) {
			t.Errorf("%s: observer errors = %v", name, observer.errors)
		}
	}
	if len(log.entries) != 0 {
		t.Fatalf("a service without its dependencies called %q", log.entries)
	}

	// Without a fetcher, a patcher and a clock an ordinary sync works.
	bare := NewSyncService(Ports{Commits: source, Store: store}, chain.Codecs{Canonicalizer: charCanon{}, Decoder: decoder, Hasher: testHasher{}}, Options{})
	if _, err := bare.Sync(context.Background(), SyncOptions{}); err != nil {
		t.Fatalf("sync without the optional ports: %v", err)
	}
}

// TestCharSyncHistoryResetRules pins when a history sync throws the index
// away: only when the listing fails with ErrCommitNotFound (wrapped or not)
// and AllowReset is set. It then resets the store, lists again from the
// beginning and reports Reset. Without AllowReset, or for any other listing
// error, the error is returned and the index is left alone. An idle sync
// keeps the last commit it had; after a reset onto an empty history the last
// commit is empty.
func TestCharSyncHistoryResetRules(t *testing.T) {
	boom := errors.New("boom")
	rewritten := fmt.Errorf("resolve c-old: %w", ErrCommitNotFound)
	cases := []struct {
		name       string
		allowReset bool
		list       func(since string) ([]string, error)
		resetErr   error
		wantErr    error
		wantResult SyncResult
		wantCalls  []string
		wantState  State
	}{
		{
			name:       "idle",
			list:       charCommits(),
			wantResult: SyncResult{LastCommit: "c-old"},
			wantCalls:  []string{"store.GetState", `source.ListCommitHashes since="c-old"`, "store.UniqueViolationCount"},
			wantState:  State{LastCommit: "c-old", LastStateTree: "s-old"},
		},
		{
			name:      "commit not found, reset not allowed",
			list:      func(string) ([]string, error) { return nil, rewritten },
			wantErr:   rewritten,
			wantCalls: []string{"store.GetState", `source.ListCommitHashes since="c-old"`},
			wantState: State{LastCommit: "c-old", LastStateTree: "s-old"},
		},
		{
			name:       "another listing error, reset allowed",
			allowReset: true,
			list:       func(string) ([]string, error) { return nil, boom },
			wantErr:    boom,
			wantCalls:  []string{"store.GetState", `source.ListCommitHashes since="c-old"`},
			wantState:  State{LastCommit: "c-old", LastStateTree: "s-old"},
		},
		{
			name:       "commit not found, reset allowed, empty history",
			allowReset: true,
			list: func(since string) ([]string, error) {
				if since != "" {
					return nil, rewritten
				}
				return nil, nil
			},
			wantResult: SyncResult{Reset: true},
			wantCalls: []string{"store.GetState", `source.ListCommitHashes since="c-old"`, "store.Reset",
				`source.ListCommitHashes since=""`, "store.UniqueViolationCount"},
		},
		{
			name:       "commit not found, reset allowed, second listing fails",
			allowReset: true,
			list: func(since string) ([]string, error) {
				if since != "" {
					return nil, ErrCommitNotFound
				}
				return nil, boom
			},
			wantErr:   boom,
			wantCalls: []string{"store.GetState", `source.ListCommitHashes since="c-old"`, "store.Reset", `source.ListCommitHashes since=""`},
		},
		{
			name:       "commit not found, reset fails",
			allowReset: true,
			list:       func(string) ([]string, error) { return nil, ErrCommitNotFound },
			resetErr:   boom,
			wantErr:    boom,
			wantCalls:  []string{"store.GetState", `source.ListCommitHashes since="c-old"`, "store.Reset"},
			wantState:  State{LastCommit: "c-old", LastStateTree: "s-old"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{})
			f.store.state = State{LastCommit: "c-old", LastStateTree: "s-old"}
			f.source.list = tc.list
			if tc.resetErr != nil {
				f.store.failures = charFailOn("Reset", tc.resetErr)
			}
			result, err := f.service.Sync(context.Background(), SyncOptions{AllowReset: tc.allowReset})
			if err != tc.wantErr || result != tc.wantResult {
				t.Fatalf("Sync = %+v, %v; want %+v, %v", result, err, tc.wantResult, tc.wantErr)
			}
			charEqualLog(t, f.log.entries, tc.wantCalls)
			if f.store.state != tc.wantState {
				t.Fatalf("stored state = %+v, want %+v", f.store.state, tc.wantState)
			}
		})
	}
}

// TestCharSyncHistoryBatches pins how BatchCommits groups commits into
// transactions: zero or a negative value means one commit per transaction,
// and each transaction records the last commit of its group, so an
// interrupted sync resumes after the last group that committed. A commit
// without txs still gets its transaction, which only moves the state.
func TestCharSyncHistoryBatches(t *testing.T) {
	for _, tc := range []struct {
		batchCommits int
		wantStates   []string
	}{
		{0, []string{"c1", "c2", "c3", "c4", "c5"}},
		{-3, []string{"c1", "c2", "c3", "c4", "c5"}},
		{1, []string{"c1", "c2", "c3", "c4", "c5"}},
		{2, []string{"c2", "c4", "c5"}},
		{5, []string{"c5"}},
		{50, []string{"c5"}},
	} {
		f := newCharFixture(t)
		f.build(Options{})
		f.source.list = charCommits("c1", "c2", "c3", "c4", "c5")
		for i, hash := range []string{"c1", "c2", "c3", "c4"} { // c5 holds no tx
			f.commit(hash, charPut(fmt.Sprintf("tx%d", i+1), int64(i+1), "users", fmt.Sprintf("u%d", i+1), `{}`))
		}
		result, err := f.service.Sync(context.Background(), SyncOptions{BatchCommits: tc.batchCommits})
		if err != nil {
			t.Fatalf("BatchCommits %d: %v", tc.batchCommits, err)
		}
		var states []string
		for _, entry := range f.log.entries {
			if hash, ok := strings.CutPrefix(entry, `tx.SetState "`); ok {
				states = append(states, strings.TrimSuffix(hash, `" ""`))
			}
		}
		if !reflect.DeepEqual(states, tc.wantStates) {
			t.Errorf("BatchCommits %d: states written = %v, want %v", tc.batchCommits, states, tc.wantStates)
		}
		want := SyncResult{Commits: 5, TxsApplied: 4, DocsUpserted: 4, Collections: 1, LastCommit: "c5", Batches: len(tc.wantStates)}
		if result != want {
			t.Errorf("BatchCommits %d: result = %+v, want %+v", tc.batchCommits, result, want)
		}
	}
}

// TestCharSyncStateResetRules pins when a state sync throws the index away.
// It needs ErrCommitNotFound from the source, AllowReset, and no batch
// committed yet; then the store is reset, the diff is asked again from an
// empty state and the result says Reset. A reset whose second attempt fails
// returns that failure with Reset still set. When the second attempt says
// the state tree is unavailable, the sync falls back to history on the
// freshly reset index, and the result still says that a reset happened. A
// batch that committed before the source failed leaves the state tree the
// sync diffed from, and no commit, as the recorded state.
func TestCharSyncStateResetRules(t *testing.T) {
	boom := errors.New("boom")
	tx := charPut("tx1", 1, "users", "u1", `{}`)
	deliver := func(f *charFixture) func(StateBatchFunc) (StateTxsResult, error) {
		blobs := charBlobs(f.decoder, tx)
		return func(fn StateBatchFunc) (StateTxsResult, error) {
			snapshot := StateTxsResult{HeadHash: "c1", StateHash: "s1"}
			return snapshot, fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: blobs, Last: true})
		}
	}
	old := State{LastCommit: "c-old", LastStateTree: "s-old"}
	stateCall := func(indexed State) string {
		return fmt.Sprintf(`source.StateTxsSince indexed=%q/%q limits=2000/33554432`, indexed.LastCommit, indexed.LastStateTree)
	}
	applied := []string{"store.Begin", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put", `tx.SetState "c1" "s1"`, "tx.Commit"}

	cases := []struct {
		name       string
		allowReset bool
		state      func(f *charFixture) func(call int, indexed State, fn StateBatchFunc) (StateTxsResult, error)
		resetErr   error
		wantErr    error
		wantResult SyncResult
		wantCalls  []string
		wantState  State
	}{
		{
			name: "commit not found, reset not allowed",
			state: func(*charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				return func(int, State, StateBatchFunc) (StateTxsResult, error) { return StateTxsResult{}, ErrCommitNotFound }
			},
			wantErr:   ErrCommitNotFound,
			wantCalls: []string{"store.GetState", stateCall(old)},
			wantState: old,
		},
		{
			name:       "commit not found, reset allowed",
			allowReset: true,
			state: func(f *charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				rebuild := deliver(f)
				return func(call int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
					if call == 1 {
						return StateTxsResult{}, fmt.Errorf("resolve c-old: %w", ErrCommitNotFound)
					}
					return rebuild(fn)
				}
			},
			wantResult: SyncResult{Reset: true, Commits: 1, TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c1", Batches: 1},
			wantCalls: append(append([]string{"store.GetState", stateCall(old), "store.Reset", stateCall(State{})}, applied...),
				"store.UniqueViolationCount"),
			wantState: State{LastCommit: "c1", LastStateTree: "s1"},
		},
		{
			name:       "commit not found after a batch was committed",
			allowReset: true,
			state: func(f *charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				blobs := charBlobs(f.decoder, tx)
				return func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
					if err := fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: blobs}); err != nil {
						return StateTxsResult{}, err
					}
					return StateTxsResult{}, ErrCommitNotFound
				}
			},
			wantErr:    ErrCommitNotFound,
			wantResult: SyncResult{TxsApplied: 1, DocsUpserted: 1, Collections: 1, Batches: 1},
			wantCalls: []string{"store.GetState", stateCall(old), "store.Begin", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put",
				`tx.SetState "" "s-old"`, "tx.Commit"},
			// The rows of the batch are ahead of c-old: no commit is recorded
			// with them, only the state tree the sync diffed from.
			wantState: State{LastStateTree: "s-old"},
		},
		{
			name:       "reset fails",
			allowReset: true,
			state: func(*charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				return func(int, State, StateBatchFunc) (StateTxsResult, error) { return StateTxsResult{}, ErrCommitNotFound }
			},
			resetErr:  boom,
			wantErr:   boom,
			wantCalls: []string{"store.GetState", stateCall(old), "store.Reset"},
			wantState: old,
		},
		{
			name:       "second attempt fails",
			allowReset: true,
			state: func(*charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				return func(call int, _ State, _ StateBatchFunc) (StateTxsResult, error) {
					if call == 1 {
						return StateTxsResult{}, ErrCommitNotFound
					}
					return StateTxsResult{}, boom
				}
			},
			wantErr:    boom,
			wantResult: SyncResult{Reset: true},
			wantCalls:  []string{"store.GetState", stateCall(old), "store.Reset", stateCall(State{})},
		},
		{
			name:       "second attempt has no state tree",
			allowReset: true,
			state: func(*charFixture) func(int, State, StateBatchFunc) (StateTxsResult, error) {
				return func(call int, _ State, _ StateBatchFunc) (StateTxsResult, error) {
					if call == 1 {
						return StateTxsResult{}, ErrCommitNotFound
					}
					return StateTxsResult{}, ErrStateUnavailable
				}
			},
			// The index was reset, and the result of the history sync that
			// rebuilds it says so.
			wantResult: SyncResult{Reset: true},
			wantCalls: []string{"store.GetState", stateCall(old), "store.Reset", stateCall(State{}),
				"store.GetState", `source.ListCommitHashes since=""`, "store.UniqueViolationCount"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{})
			f.store.state = old
			f.store.collections["users"] = map[string]DocRecord{"stale": {DocID: "stale"}}
			f.source.state = tc.state(f)
			f.source.list = charCommits()
			if tc.resetErr != nil {
				f.store.failures = charFailOn("Reset", tc.resetErr)
			}
			result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState, AllowReset: tc.allowReset})
			if err != tc.wantErr || result != tc.wantResult {
				t.Fatalf("Sync = %+v, %v; want %+v, %v", result, err, tc.wantResult, tc.wantErr)
			}
			charEqualLog(t, f.log.entries, tc.wantCalls)
			if f.store.state != tc.wantState {
				t.Fatalf("stored state = %+v, want %+v", f.store.state, tc.wantState)
			}
		})
	}
}

// TestCharSyncStateBatchRules pins what the service does with one batch of a
// state diff, by the three things that decide it: whether the batch is the
// last, whether it carries txs, and whether the snapshot differs from the
// indexed state in its head or in its state tree. Only a last batch records
// the snapshot; a batch with txs that is not the last records the state
// tree the sync diffs from and no commit; every transaction checks the state
// it was read at, also the one that has nothing new to record; a batch with
// nothing to write opens no transaction, so an up-to-date index is not
// locked for writing.
func TestCharSyncStateBatchRules(t *testing.T) {
	indexed := State{LastCommit: "c1", LastStateTree: "s1"}
	for _, tc := range []struct {
		name      string
		head      string
		stateTree string
		withTx    bool
		last      bool
		wantCalls []string
		wantState State
		want      SyncResult
	}{
		{name: "last, empty, same snapshot", head: "c1", stateTree: "s1", last: true,
			wantState: indexed, want: SyncResult{LastCommit: "c1"}},
		{name: "last, empty, new head only", head: "c2", stateTree: "s1", last: true,
			wantCalls: []string{"store.Begin", `tx.SetState "c2" "s1"`, "tx.Commit"},
			wantState: State{LastCommit: "c2", LastStateTree: "s1"}, want: SyncResult{Commits: 1, LastCommit: "c2", Batches: 1}},
		{name: "last, empty, new state tree only", head: "c1", stateTree: "s2", last: true,
			wantCalls: []string{"store.Begin", `tx.SetState "c1" "s2"`, "tx.Commit"},
			wantState: State{LastCommit: "c1", LastStateTree: "s2"}, want: SyncResult{LastCommit: "c1", Batches: 1}},
		{name: "last, with a tx, same snapshot", head: "c1", stateTree: "s1", withTx: true, last: true,
			wantCalls: []string{"store.Begin", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put", `tx.SetState "c1" "s1"`, "tx.Commit"},
			wantState: indexed, want: SyncResult{TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c1", Batches: 1}},
		{name: "not last, empty, new snapshot", head: "c2", stateTree: "s2",
			wantState: indexed, want: SyncResult{Commits: 1, LastCommit: "c2"}},
		{name: "not last, with a tx, new snapshot", head: "c2", stateTree: "s2", withTx: true,
			wantCalls: []string{"store.Begin", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put", `tx.SetState "" "s1"`, "tx.Commit"},
			wantState: State{LastStateTree: "s1"}, want: SyncResult{Commits: 1, TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c2", Batches: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{})
			f.store.state = indexed
			var txs []CommitTx
			if tc.withTx {
				txs = charBlobs(f.decoder, charPut("tx1", 1, "users", "u1", `{}`))
			}
			f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
				snapshot := StateTxsResult{HeadHash: tc.head, StateHash: tc.stateTree}
				return snapshot, fn(StateBatch{HeadHash: tc.head, StateHash: tc.stateTree, Txs: txs, Last: tc.last})
			}
			result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
			if err != nil || result != tc.want {
				t.Fatalf("Sync = %+v, %v; want %+v", result, err, tc.want)
			}
			wantCalls := append([]string{"store.GetState", `source.StateTxsSince indexed="c1"/"s1" limits=2000/33554432`}, tc.wantCalls...)
			charEqualLog(t, f.log.entries, append(wantCalls, "store.UniqueViolationCount"))
			if f.store.state != tc.wantState {
				t.Fatalf("stored state = %+v, want %+v", f.store.state, tc.wantState)
			}
		})
	}
}

// TestCharSyncStateModeEdges pins the remaining ways a state sync ends. A
// repository without main (the source calls nothing and returns no
// snapshot) is a successful idle sync that keeps the indexed commit. An
// unavailable state tree falls back to a history sync, which reads the
// state again and returns its own result; but only while no batch was
// committed, so the two sources never mix in one index. Any other error of
// the source is returned as it is, with the progress made so far. The batch
// size option only sets the count limit: the byte limit is always the
// default.
func TestCharSyncStateModeEdges(t *testing.T) {
	boom := errors.New("boom")
	indexed := State{LastCommit: "c1", LastStateTree: "s1"}
	const stateCall = `source.StateTxsSince indexed="c1"/"s1" limits=2000/33554432`

	t.Run("no main branch", func(t *testing.T) {
		f := newCharFixture(t)
		f.build(Options{})
		f.store.state = indexed
		f.source.state = func(int, State, StateBatchFunc) (StateTxsResult, error) { return StateTxsResult{}, nil }
		result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState, Fetch: true})
		if err != nil || result != (SyncResult{Fetched: true, LastCommit: "c1"}) {
			t.Fatalf("Sync = %+v, %v", result, err)
		}
		charEqualLog(t, f.log.entries, []string{"fetcher.Fetch", "store.GetState", stateCall, "store.UniqueViolationCount"})
	})

	t.Run("no state tree falls back to history", func(t *testing.T) {
		f := newCharFixture(t)
		f.build(Options{})
		f.store.state = indexed
		f.source.state = func(int, State, StateBatchFunc) (StateTxsResult, error) {
			return StateTxsResult{}, fmt.Errorf("main has no state: %w", ErrStateUnavailable)
		}
		f.source.list = charCommits("c2")
		f.commit("c2", charPut("tx1", 1, "users", "u1", `{}`))
		result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
		want := SyncResult{Commits: 1, TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c2", Batches: 1}
		if err != nil || result != want {
			t.Fatalf("Sync = %+v, %v; want %+v", result, err, want)
		}
		charEqualLog(t, f.log.entries, []string{
			"store.GetState", stateCall,
			"store.GetState", `source.ListCommitHashes since="c1"`,
			"store.Begin", "source.CommitTxs c2", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put", `tx.SetState "c2" ""`, "tx.Commit",
			"store.UniqueViolationCount",
		})
	})

	for _, sourceErr := range []error{ErrStateUnavailable, boom} {
		t.Run("after a committed batch: "+sourceErr.Error(), func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{})
			f.store.state = indexed
			blobs := charBlobs(f.decoder, charPut("tx1", 1, "users", "u1", `{}`))
			f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
				if err := fn(StateBatch{HeadHash: "c2", StateHash: "s2", Txs: blobs}); err != nil {
					return StateTxsResult{}, err
				}
				return StateTxsResult{}, sourceErr
			}
			result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
			want := SyncResult{TxsApplied: 1, DocsUpserted: 1, Collections: 1, Batches: 1}
			if err != sourceErr || result != want {
				t.Fatalf("Sync = %+v, %v; want %+v, %v", result, err, want, sourceErr)
			}
			charEqualLog(t, f.log.entries, []string{
				"store.GetState", stateCall,
				"store.Begin", "tx.EnsureCollection users", "tx.UpsertDoc users/u1 put", `tx.SetState "" "s1"`, "tx.Commit",
			})
		})
	}

	t.Run("batch limits", func(t *testing.T) {
		for size, want := range map[int]string{0: "limits=2000/33554432", -7: "limits=2000/33554432", 1: "limits=1/33554432", 5000: "limits=5000/33554432"} {
			f := newCharFixture(t)
			f.source.state = func(int, State, StateBatchFunc) (StateTxsResult, error) { return StateTxsResult{}, nil }
			if _, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState, StateBatchSize: size}); err != nil {
				t.Fatalf("size %d: %v", size, err)
			}
			if !strings.HasSuffix(f.log.entries[1], want) {
				t.Errorf("StateBatchSize %d asked the source for %q, want %s", size, f.log.entries[1], want)
			}
		}
	})
}

// TestCharSyncUniqueViolationBookkeeping pins how a sync keeps the recorded
// duplicates exact. The specs of a collection are read once per sync, at its
// first tx. Every collection gets one full scan then, also a collection
// without specs (with an empty list, which clears what earlier specs left).
// After that, each transaction re-checks only the documents it wrote, in the
// order written and without removing repeats, deletes included, and only
// for collections with a unique spec, in the order of their names. Without
// a spec reader none of this happens, but the count is still read.
func TestCharSyncUniqueViolationBookkeeping(t *testing.T) {
	refreshes := func(entries []string) []string {
		var out []string
		for _, entry := range entries {
			if strings.HasPrefix(entry, "tx.RefreshUniqueViolations") || strings.HasPrefix(entry, "tx.EnsureIndexes") ||
				strings.HasPrefix(entry, "specs.") || entry == "tx.Commit" {
				out = append(out, entry)
			}
		}
		return out
	}
	arrange := func(f *charFixture) {
		f.source.list = charCommits("c1", "c2")
		f.commit("c1",
			charPut("tx1", 1, "zebras", "z1", `{"tag":"a"}`),
			charPut("tx2", 2, "plain", "p1", `{}`),
			charPut("tx3", 3, "apes", "a1", `{"tag":"a"}`),
			charPut("tx4", 4, "zebras", "z1", `{"tag":"b"}`),
			charPut("tx5", 5, "indexed", "i1", `{}`),
		)
		f.commit("c2",
			charDelete("tx6", 6, "zebras", "z1"),
			charPut("tx7", 7, "plain", "p2", `{}`),
		)
	}
	unique := []domain.IndexSpec{{Name: "by_tag", Fields: []string{"tag"}, Unique: true}}

	with := newCharFixture(t)
	with.build(Options{Observer: with.observer, IndexSpecs: with.specs})
	with.specs.specs = map[string][]domain.IndexSpec{
		"zebras":  unique,
		"apes":    unique,
		"indexed": {{Name: "by_tag", Fields: []string{"tag"}}},
	}
	arrange(with)
	with.store.violations["left"] = map[string]int{"by_old": 3}
	result, err := with.service.Sync(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	charEqualLog(t, refreshes(with.log.entries), []string{
		"specs.ReadCollectionIndexes zebras",
		"tx.EnsureIndexes zebras [by_tag(unique)]",
		"tx.RefreshUniqueViolations zebras [by_tag(unique)] full",
		"specs.ReadCollectionIndexes plain",
		"tx.RefreshUniqueViolations plain [] full",
		"specs.ReadCollectionIndexes apes",
		"tx.EnsureIndexes apes [by_tag(unique)]",
		"tx.RefreshUniqueViolations apes [by_tag(unique)] full",
		"specs.ReadCollectionIndexes indexed",
		"tx.EnsureIndexes indexed [by_tag]",
		"tx.RefreshUniqueViolations indexed [] full",
		"tx.RefreshUniqueViolations apes [by_tag(unique)] docs=[a1]",
		"tx.RefreshUniqueViolations zebras [by_tag(unique)] docs=[z1 z1]",
		"tx.Commit",
		"tx.RefreshUniqueViolations zebras [by_tag(unique)] docs=[z1]",
		"tx.Commit",
	})
	// The result reports what the store counts, whatever collection it is in.
	if result.UniqueViolations != 3 || result.Collections != 4 {
		t.Fatalf("result = %+v, want the 3 violations the store holds and 4 collections", result)
	}

	without := newCharFixture(t)
	arrange(without)
	without.store.violations["left"] = map[string]int{"by_old": 2}
	result, err = without.service.Sync(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatalf("Sync without a spec reader: %v", err)
	}
	charEqualLog(t, refreshes(without.log.entries), []string{"tx.Commit", "tx.Commit"})
	if result.UniqueViolations != 2 || without.log.entries[len(without.log.entries)-3] != "store.UniqueViolationCount" {
		t.Fatalf("result = %+v, want the count read from the store", result)
	}
}

// TestCharSyncObserverProtocol pins what an observer hears and in which
// order: the txs of a transaction right after its commit, then, once per
// sync, the duration followed by either the success with the returned result
// or an error with an empty collection and the reason of classifyErr. A
// failed fetch and a cancelled sync are reported the same way. Metrics and
// the audit log are both fed from these calls.
func TestCharSyncObserverProtocol(t *testing.T) {
	observed := func(entries []string) []string {
		var out []string
		for _, entry := range entries {
			if strings.HasPrefix(entry, "observer.") || entry == "tx.Commit" || entry == "tx.Rollback" {
				out = append(out, entry)
			}
		}
		return out
	}

	failing := newCharFixture(t)
	failing.source.list = charCommits("c1", "c2")
	failing.commit("c1", charPut("tx1", 1, "users", "u1", `{}`), charPut("tx2", 2, "users", "u2", `{}`))
	failing.commit("c2", charPut("tx3", 3, "users", "u3", `{}`), charPatch("tx4", 4, "users", "missing", `[p]`))
	if _, err := failing.service.Sync(context.Background(), SyncOptions{}); !errors.Is(err, ErrMissingDocument) {
		t.Fatalf("Sync = %v", err)
	}
	charEqualLog(t, observed(failing.log.entries), []string{
		"tx.Commit",
		"observer.OnTxApplied tx1 users/u1 put",
		"observer.OnTxApplied tx2 users/u2 put",
		"tx.Rollback", // tx3 was applied in the transaction that failed: never announced
		"observer.OnSyncDuration",
		`observer.OnSyncError "" "missing_document"`,
	})

	fetch := newCharFixture(t)
	fetch.fetcher.err = errors.New("remote unreachable")
	if _, err := fetch.service.Sync(context.Background(), SyncOptions{Fetch: true}); err != fetch.fetcher.err {
		t.Fatalf("Sync = %v", err)
	}
	charEqualLog(t, fetch.log.entries, []string{"fetcher.Fetch", "observer.OnSyncDuration", `observer.OnSyncError "" "other"`})

	noFetcher := newCharFixture(t)
	noFetcher.service = NewSyncService(Ports{Commits: noFetcher.source, Store: noFetcher.store},
		chain.Codecs{Canonicalizer: charCanon{}, Decoder: noFetcher.decoder, Hasher: testHasher{}, Clock: noFetcher.clock}, Options{Observer: noFetcher.observer})
	if _, err := noFetcher.service.Sync(context.Background(), SyncOptions{Fetch: true}); err != ErrFetchUnavailable {
		t.Fatalf("Sync = %v", err)
	}
	charEqualLog(t, noFetcher.log.entries, []string{"observer.OnSyncDuration", `observer.OnSyncError "" "fetch_unavailable"`})

	// A cancelled context is noticed when there is a commit to apply.
	cancelled := newCharFixture(t)
	cancelled.source.list = charCommits("c1")
	cancelled.commit("c1", charPut("tx1", 1, "users", "u1", `{}`))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := cancelled.service.Sync(ctx, SyncOptions{})
	if err != context.Canceled || result != (SyncResult{Commits: 1}) {
		t.Fatalf("Sync with a cancelled context = %+v, %v", result, err)
	}
	charEqualLog(t, cancelled.log.entries, []string{
		"store.GetState", `source.ListCommitHashes since=""`, "store.Begin", "tx.Rollback",
		"observer.OnSyncDuration", `observer.OnSyncError "" "canceled"`,
	})

	// With nothing to apply, the service itself never looks at the context.
	idle := newCharFixture(t)
	idle.source.list = charCommits()
	if _, err := idle.service.Sync(ctx, SyncOptions{}); err != nil {
		t.Fatalf("idle sync with a cancelled context: %v", err)
	}
}

// TestCharClassifyErrTable extends the table of metric reasons of
// TestClassifyErr with what it leaves open: a deadline counts as
// "canceled", wrapped errors are classified by what they wrap, a
// cancellation wins over every other cause in the same chain, and the
// errors the service builds itself, like those of the domain, are "other".
// The reason is a label value of ledgerdb_sync_errors_total; alerts match on
// it.
func TestCharClassifyErrTable(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{context.DeadlineExceeded, "canceled"},
		{fmt.Errorf("list commits: %w", context.Canceled), "canceled"},
		{errors.Join(ErrCommitNotFound, context.DeadlineExceeded), "canceled"},
		{fmt.Errorf("resolve: %w", ErrCommitNotFound), "commit_not_found"},
		{errors.Join(ErrMissingDocument, ErrCommitNotFound), "commit_not_found"},
		{errors.Join(ErrStateUnavailable, ErrFetchUnavailable), "fetch_unavailable"},
		{errors.Join(ErrPatchUnsupported, ErrMissingDocument), "missing_document"},
		{errors.Join(ErrStateUnavailable, ErrPatchUnsupported), "patch_unsupported"},
		{errors.Join(ErrMergeCommitUnsupported, ErrStateUnavailable), "state_unavailable"},
		{fmt.Errorf("commit abc: %w", ErrMergeCommitUnsupported), "merge_unsupported"},
		{fmt.Errorf("count unique violations: %w", errors.New("database is locked")), "other"},
		{errors.New("missing dependencies"), "other"},
		{domain.ErrInvalidOp, "other"},
		{domain.ErrHeadChanged, "other"},
		{ErrInvalidInterval, "other"},
		{ErrInvalidJitter, "other"},
		{ErrInvalidBatchCommits, "other"},
		{ErrWatchGaveUp, "other"},
	} {
		if got := classifyErr(tc.err); got != tc.want {
			t.Errorf("classifyErr(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

// TestCharIndexErrorTexts pins the text of the exported errors of the sync
// service and of the watch loop (the error of the metrics endpoint,
// telemetry.ErrPublicBindRefused, is pinned with the endpoint in
// internal/infra/telemetry). The CLI prints them and maps them to exit
// codes; their text is part of what a caller sees.
func TestCharIndexErrorTexts(t *testing.T) {
	for err, want := range map[error]string{
		ErrCommitNotFound:         "last indexed commit not found in repo",
		ErrMergeCommitUnsupported: "merge commits are not supported",
		ErrFetchUnavailable:       "fetch is not configured",
		ErrMissingDocument:        "document missing for patch",
		ErrPatchUnsupported:       "patch operations not supported",
		ErrStateUnavailable:       "state tree not available",
		ErrInvalidInterval:        "invalid sync interval",
		ErrInvalidJitter:          "invalid sync jitter",
		ErrInvalidBatchCommits:    "invalid commit batch size",
		ErrWatchGaveUp:            "index watch gave up",
	} {
		if err.Error() != want {
			t.Errorf("error text %q, want %q", err.Error(), want)
		}
	}
}

// TestCharIndexModesAndLimits pins the small value types of the package:
// the two mode names, how a mode is parsed (trimmed, with the two errors and
// the untrimmed value in the message), what an unknown mode falls back to,
// and the batch limits with their defaults. The CLI's `--mode` and
// `--batch-docs` go through these.
func TestCharIndexModesAndLimits(t *testing.T) {
	if ModeHistory != "history" || ModeState != "state" {
		t.Fatalf("mode names: %q, %q", ModeHistory, ModeState)
	}
	for _, tc := range []struct {
		in      string
		want    Mode
		wantErr string
	}{
		{"history", ModeHistory, ""},
		{"state", ModeState, ""},
		{"  state\n", ModeState, ""},
		{"", "", "index mode is required"},
		{"   ", "", "index mode is required"},
		{"State", "", "invalid index mode: State"},
		{" full ", "", "invalid index mode:  full "},
	} {
		got, err := ParseMode(tc.in)
		if got != tc.want || (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
			t.Errorf("ParseMode(%q) = %q, %v; want %q, %q", tc.in, got, err, tc.want, tc.wantErr)
		}
	}
	for mode, want := range map[Mode]Mode{ModeHistory: ModeHistory, ModeState: ModeState, "": ModeHistory, "State": ModeHistory, " state": ModeHistory} {
		if got := NormalizeMode(mode); got != want || mode.IsValid() != (mode == want) {
			t.Errorf("NormalizeMode(%q) = %q (valid: %v), want %q", mode, got, mode.IsValid(), want)
		}
	}

	if DefaultStateBatchSize != 2000 || DefaultStateBatchBytes != 33554432 {
		t.Fatalf("default batch limits: %d txs, %d bytes", DefaultStateBatchSize, DefaultStateBatchBytes)
	}
	for in, want := range map[BatchLimits]BatchLimits{
		{}:                         {MaxTxs: 2000, MaxBytes: 33554432},
		{MaxTxs: -1, MaxBytes: -1}: {MaxTxs: 2000, MaxBytes: 33554432},
		{MaxTxs: 7}:                {MaxTxs: 7, MaxBytes: 33554432},
		{MaxBytes: 1}:              {MaxTxs: 2000, MaxBytes: 1},
		{MaxTxs: 3, MaxBytes: 4}:   {MaxTxs: 3, MaxBytes: 4},
	} {
		if got := in.Normalize(); got != want {
			t.Errorf("%+v.Normalize() = %+v, want %+v", in, got, want)
		}
	}
}
