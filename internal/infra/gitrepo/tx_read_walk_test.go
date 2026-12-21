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

func newWalkFixture(t testing.TB, docID string) *walkFixture {
	t.Helper()
	repo := t.TempDir()
	store := NewStore()
	if err := store.Init(context.Background(), repo); err != nil {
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
	write := doc.TxWrite{RepoPath: f.repo, StreamPath: f.stream, TxBytes: data, TxHash: hashBytes(data), Tx: tx}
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

func (f *walkFixture) write(tx domain.Transaction) string {
	f.ts += 1000
	return f.writeAt(f.ts, tx)
}

func (f *walkFixture) put(docJSON string) string {
	return f.write(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(docJSON)})
}

func (f *walkFixture) patch(ops string) string {
	return f.write(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

func (f *walkFixture) snapshot(docJSON string) string {
	return f.write(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)})
}

func (f *walkFixture) walk(opts doc.WalkOptions, limit int) ([]string, error) {
	var names []string
	err := f.store.WalkStreamTxs(f.ctx, f.repo, f.stream, opts, func(blob doc.TxBlob) (bool, error) {
		names = append(names, path.Base(blob.Path))
		return limit > 0 && len(names) >= limit, nil
	})
	return names, err
}

func txName(ts int64, op domain.TxOp) string {
	return fmt.Sprintf("%d_%s.txpb", ts, op)
}

func TestWalkStreamTxsVisitsHeadThenOlderNames(t *testing.T) {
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
	all, err := f.store.LoadStreamTxs(f.ctx, f.repo, f.stream)
	if err != nil {
		t.Fatalf("LoadStreamTxs: %v", err)
	}
	var first doc.TxBlob
	visits := 0
	err = f.store.WalkStreamTxs(f.ctx, f.repo, f.stream, doc.WalkOptions{}, func(blob doc.TxBlob) (bool, error) {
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

func TestWalkStreamTxsOrdersTimestampsNumerically(t *testing.T) {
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

func TestWalkStreamTxsStartsAtHeadEvenWhenNotNewest(t *testing.T) {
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
	result, err := doc.NewGetService(store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, domain.StreamLayoutSharded).
		Get(f.ctx, f.repo, "users", "doc1")
	if err != nil || string(result.Payload) != `{"a":2}` {
		t.Fatalf("Get: %s %v", result.Payload, err)
	}
	if store.fullLoads != 0 {
		t.Fatal("a skewed head must not force a full load")
	}
}

func TestWalkStreamTxsFrom(t *testing.T) {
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

func TestWalkStreamTxsMissingStream(t *testing.T) {
	f := newWalkFixture(t, "doc1")
	if _, err := f.walk(doc.WalkOptions{}, 0); !errors.Is(err, doc.ErrDocNotFound) {
		t.Fatalf("empty repository: expected ErrDocNotFound, got %v", err)
	}
	f.put(`{"a":0}`)
	other := domain.StreamPath(domain.StreamLayoutSharded, "users", "other")
	err := f.store.WalkStreamTxs(f.ctx, f.repo, other, doc.WalkOptions{}, func(doc.TxBlob) (bool, error) { return false, nil })
	if !errors.Is(err, doc.ErrDocNotFound) {
		t.Fatalf("missing stream: expected ErrDocNotFound, got %v", err)
	}
}

// countingStore counts lazy and full reads going through the git store.
type countingStore struct {
	*Store
	visits    int
	fullLoads int
}

func (c *countingStore) WalkStreamTxs(ctx context.Context, repoPath, streamPath string, opts doc.WalkOptions, fn func(doc.TxBlob) (bool, error)) error {
	return c.Store.WalkStreamTxs(ctx, repoPath, streamPath, opts, func(blob doc.TxBlob) (bool, error) {
		c.visits++
		return fn(blob)
	})
}

func (c *countingStore) LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]doc.TxBlob, error) {
	c.fullLoads++
	return c.Store.LoadStreamTxs(ctx, repoPath, streamPath)
}

func TestGetServiceReadsOnlyTheSnapshotSuffixFromGit(t *testing.T) {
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
	service := doc.NewGetService(store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, domain.StreamLayoutSharded)
	result, err := service.Get(f.ctx, f.repo, "users", "doc1")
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
