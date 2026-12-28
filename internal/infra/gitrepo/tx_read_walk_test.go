package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"path"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// walkFixture writes real transactions for one document through PutTx.
//
// The document is users/<docID> in the sharded layout; head is the hash of
// its last transaction, ts the timestamp of the last write, seq the number
// of writes (it makes the tx ids). Tests may build one by hand to share a
// repository between documents.
// Concurrency: one goroutine, the test's (t).
type walkFixture struct {
	t      testing.TB
	ctx    context.Context
	store  *Store
	repo   string
	docID  string
	stream string
	state  bool // also write the state/ entry, like the doc services
	head   string
	ts     int64
	seq    int
}

// newWalkFixture creates a repository in a temporary directory (Init
// through a store of testRuntime bound to it) and a fixture for users/<docID>
// in it,
// whose writes start 1 µs after 2023-11-14T22:13:20Z. Fails the test with
// t.Fatalf when Init fails.
//
// Time: O(1) | Space: O(1): one repository created on disk.
func newWalkFixture(t testing.TB, docID string) *walkFixture {
	t.Helper()
	repo := t.TempDir()
	store := NewStore(repo)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return &walkFixture{
		t:      t,
		ctx:    context.Background(),
		store:  store,
		repo:   repo,
		docID:  docID,
		stream: domain.StreamPath(domain.StreamLayoutSharded, "users", docID),
		ts:     1_700_000_000_000_000_000,
	}
}

// writeAt appends tx with an explicit timestamp (tests use it to fake skew).
//
// It fills in the id, the timestamp, the document and the parent (the
// fixture's head), writes the transaction with PutTx (with a state entry
// when f.state is set), moves the head and returns the transaction's hash.
// Fails the test with t.Fatalf when encoding or the write fails.
//
// Time: O(x + w) | Space: O(x), where x is the size of the transaction and
// w the cost of one write (PutTx).
func (f *walkFixture) writeAt(ts int64, tx domain.Transaction) string {
	f.t.Helper()
	f.seq++
	tx.TxID = fmt.Sprintf("01WALK%020d", f.seq)
	tx.Timestamp = ts
	tx.Collection, tx.DocID = "users", f.docID
	tx.ParentHash = f.head
	data, err := txv3.Encode(tx)
	if err != nil {
		f.t.Fatalf("encode: %v", err)
	}
	write := doc.TxWrite{StreamPath: f.stream, TxBytes: data, TxHash: hashBytes(data), Tx: tx}
	if f.state {
		write.StatePath = domain.StatePath(domain.StreamLayoutSharded, "users", f.docID)
		write.StateTxBytes = data
		write.StateTxHash = write.TxHash
		write.StateTx = tx
	}
	if _, err := f.store.PutTx(f.ctx, write); err != nil {
		f.t.Fatalf("PutTx: %v", err)
	}
	f.head = write.TxHash
	return write.TxHash
}

// write appends tx 1 µs after the fixture's previous write (writeAt).
//
// Time: O(x + w) | Space: O(x), as for writeAt.
func (f *walkFixture) write(tx domain.Transaction) string {
	f.ts += 1000
	return f.writeAt(f.ts, tx)
}

// put appends a put of the whole document docJSON and returns its hash.
//
// Time: O(x + w) | Space: O(x), as for writeAt.
func (f *walkFixture) put(docJSON string) string {
	return f.write(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(docJSON)})
}

// patch appends the JSON Patch ops and returns its hash.
//
// Time: O(x + w) | Space: O(x), as for writeAt.
func (f *walkFixture) patch(ops string) string {
	return f.write(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

// snapshot appends a merge transaction that carries the whole document
// docJSON, what `maintenance snapshot` writes, and returns its hash.
//
// Time: O(x + w) | Space: O(x), as for writeAt.
func (f *walkFixture) snapshot(docJSON string) string {
	return f.write(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)})
}

// walk walks the fixture's stream with WalkStreamTxs and returns the base
// names of the files it visited, in order, stopping after limit of them (0
// for no limit).
//
// Errors: those of WalkStreamTxs, as they are.
//
// Time: O(v·x) | Space: O(v), where v is the number of files visited and x
// the size of one.
func (f *walkFixture) walk(opts doc.WalkOptions, limit int) ([]string, error) {
	var names []string
	err := f.store.WalkStreamTxs(f.ctx, f.stream, opts, func(blob doc.TxBlob) (bool, error) {
		names = append(names, path.Base(blob.Path))
		return limit > 0 && len(names) >= limit, nil
	})
	return names, err
}

// txName is the file name of a transaction written at ts with op:
// "<ts>_<op>.txpb".
func txName(ts int64, op domain.TxOp) string {
	return fmt.Sprintf("%d_%s.txpb", ts, op)
}

// TestWalkStreamTxsVisitsHeadThenOlderNames checks the order of
// WalkStreamTxs: the transaction HEAD names first, then the others newest
// name first; the first blob has the path and bytes LoadStreamTxs returns
// for it; and a callback that returns stop=true ends the walk after one
// visit. The get service stops at the newest snapshot it meets, which is
// what bounds a read.
func TestWalkStreamTxsVisitsHeadThenOlderNames(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	f.put(`{"a":0}`)
	f.patch(`[{"op":"replace","path":"/a","value":1}]`)
	f.patch(`[{"op":"replace","path":"/a","value":2}]`)

	names, err := f.walk(doc.WalkOptions{}, 0)
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	want := []string{
		txName(f.ts, domain.TxOpPatch),
		txName(f.ts-1000, domain.TxOpPatch),
		txName(f.ts-2000, domain.TxOpPut),
	}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("walk order %v, want %v", names, want)
	}

	// Paths and bytes match LoadStreamTxs, and stop=true ends the walk.
	all, err := f.store.LoadStreamTxs(f.ctx, f.stream)
	if err != nil {
		t.Fatalf("LoadStreamTxs: %v", err)
	}
	var first doc.TxBlob
	visits := 0
	err = f.store.WalkStreamTxs(f.ctx, f.stream, doc.WalkOptions{}, func(blob doc.TxBlob) (bool, error) {
		visits++
		first = blob
		return true, nil
	})
	if err != nil || visits != 1 {
		t.Fatalf("expected a single visit, got %d (%v)", visits, err)
	}
	if hashBytes(first.Bytes) != f.head {
		t.Fatal("the first blob must be the HEAD target")
	}
	found := false
	for _, blob := range all {
		found = found || (blob.Path == first.Path && string(blob.Bytes) == string(first.Bytes))
	}
	if !found {
		t.Fatalf("walk path %q does not match LoadStreamTxs", first.Path)
	}
}

// TestWalkStreamTxsOrdersTimestampsNumerically checks that the walk orders
// names by their timestamp as a number (11, 10, 9), not as a string, which
// would put 9 first: names do not pad their timestamps to a fixed width, so
// only the numeric order follows the writes.
func TestWalkStreamTxsOrdersTimestampsNumerically(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	f.writeAt(9, domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{}`)})
	f.writeAt(10, domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(`[]`)})
	f.writeAt(11, domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(`[]`)})

	names, err := f.walk(doc.WalkOptions{}, 0)
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	want := []string{"11_patch.txpb", "10_patch.txpb", "9_put.txpb"}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("walk order %v, want %v (string order would put 9 first)", names, want)
	}
}

// TestWalkStreamTxsStartsAtHeadEvenWhenNotNewest checks that the walk starts
// at the transaction HEAD names even when a writer with a slow clock gave it
// an older name than its parent's, and that the get service then rebuilds
// the document from the walk without a full load of the stream. Taking the
// newest name for the head would return a stale document.
func TestWalkStreamTxsStartsAtHeadEvenWhenNotNewest(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	f.writeAt(2000, domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`)})
	// Written by a machine whose clock is behind: its name sorts older than
	// its parent's.
	f.writeAt(1000, domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/a","value":2}]`)})

	names, err := f.walk(doc.WalkOptions{}, 0)
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if fmt.Sprint(names) != fmt.Sprint([]string{"1000_patch.txpb", "2000_put.txpb"}) {
		t.Fatalf("unexpected order %v", names)
	}

	store := &countingStore{Store: f.store}
	result, err := doc.NewGetService(f.repo, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, domain.StreamLayoutSharded).
		Get(f.ctx, "users", "doc1")
	if err != nil || string(result.Payload) != `{"a":2}` {
		t.Fatalf("Get: %s %v", result.Payload, err)
	}
	if store.fullLoads != 0 {
		t.Fatal("a skewed head must not force a full load")
	}
}

// TestWalkStreamTxsFrom checks WalkOptions.From: the walk starts at that
// file and visits only older names; a start that does not exist visits
// nothing; and a start that is not a plain file name of the tx directory
// (.., ../HEAD, x/y.txpb) is refused, so a caller cannot walk out of the
// stream.
func TestWalkStreamTxsFrom(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	f.put(`{"a":0}`)
	f.patch(`[{"op":"replace","path":"/a","value":1}]`)
	f.patch(`[{"op":"replace","path":"/a","value":2}]`)

	middle := txName(f.ts-1000, domain.TxOpPatch)
	names, err := f.walk(doc.WalkOptions{From: middle}, 0)
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if fmt.Sprint(names) != fmt.Sprint([]string{middle, txName(f.ts-2000, domain.TxOpPut)}) {
		t.Fatalf("unexpected order %v", names)
	}

	if names, err := f.walk(doc.WalkOptions{From: "1_gone.txpb"}, 0); err != nil || len(names) != 0 {
		t.Fatalf("a missing start must visit nothing: %v %v", names, err)
	}
	for _, bad := range []string{"../HEAD", "..", "x/y.txpb"} {
		if _, err := f.walk(doc.WalkOptions{From: bad}, 0); err == nil {
			t.Fatalf("start %q must be rejected", bad)
		}
	}
}

// TestWalkStreamTxsMissingStream checks that walking a stream that does not
// exist fails with doc.ErrDocNotFound, in an empty repository and next to
// an existing document: callers report "not found" from it rather than an
// internal error.
func TestWalkStreamTxsMissingStream(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	if _, err := f.walk(doc.WalkOptions{}, 0); !errors.Is(err, doc.ErrDocNotFound) {
		t.Fatalf("empty repository: expected ErrDocNotFound, got %v", err)
	}
	f.put(`{"a":0}`)
	other := domain.StreamPath(domain.StreamLayoutSharded, "users", "other")
	err := f.store.WalkStreamTxs(f.ctx, other, doc.WalkOptions{}, func(doc.TxBlob) (bool, error) { return false, nil })
	if !errors.Is(err, doc.ErrDocNotFound) {
		t.Fatalf("missing stream: expected ErrDocNotFound, got %v", err)
	}
}

// countingStore counts lazy and full reads going through the git store.
//
// It stands for the doc.ReadStore of the get service, with the optional
// doc.StreamWalker the service detects by a type assertion: visits counts
// the blobs a walk hands to its callback, fullLoads the calls of
// LoadStreamTxs. Every other method is the wrapped store's. Not safe for
// concurrent use.
type countingStore struct {
	*Store
	visits    int
	fullLoads int
}

// WalkStreamTxs counts every blob the store hands to fn, then passes it on.
//
// Time: O(1) | Space: O(1) per blob, on top of the store's walk.
func (c *countingStore) WalkStreamTxs(ctx context.Context, streamPath string, opts doc.WalkOptions, fn func(doc.TxBlob) (bool, error)) error {
	return c.Store.WalkStreamTxs(ctx, streamPath, opts, func(blob doc.TxBlob) (bool, error) {
		c.visits++
		return fn(blob)
	})
}

// LoadStreamTxs counts a full load of the stream and forwards it.
//
// Time: O(1) | Space: O(1), on top of the store's load.
func (c *countingStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error) {
	c.fullLoads++
	return c.Store.LoadStreamTxs(ctx, streamPath)
}

// TestGetServiceReadsOnlyTheSnapshotSuffixFromGit checks the cost of a read
// with a snapshot: after a put, 25 patches, a snapshot and 3 more patches,
// Get returns the right document and head by reading 4 blobs lazily (the 3
// patches and the snapshot), never the whole stream. A read must cost the
// distance to the newest snapshot, not the length of the history.
func TestGetServiceReadsOnlyTheSnapshotSuffixFromGit(t *testing.T) {
	t.Parallel()
	f := newWalkFixture(t, "doc1")
	f.put(`{"n":0}`)
	for i := 1; i <= 25; i++ {
		f.patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	f.snapshot(`{"n":25,"snap":true}`)
	for i := 26; i <= 28; i++ {
		f.patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}

	store := &countingStore{Store: f.store}
	service := doc.NewGetService(f.repo, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, domain.StreamLayoutSharded)
	result, err := service.Get(f.ctx, "users", "doc1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(result.Payload) != `{"n":28,"snap":true}` || result.TxHash != f.head {
		t.Fatalf("unexpected result %s %s", result.Payload, result.TxHash)
	}
	if store.visits != 4 || store.fullLoads != 0 {
		t.Fatalf("expected 4 blobs read lazily, got visits=%d full=%d", store.visits, store.fullLoads)
	}
}
