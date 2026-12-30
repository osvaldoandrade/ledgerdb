package maintenance

import (
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"google.golang.org/protobuf/proto"
)

// walkStore is a single-stream store with real encoded txs whose walk
// (chain.StreamWalker) delivers them, so the snapshot service takes the lazy
// path. Like the git adapter's, it stands for a store bound to the
// repository of the service, so no call names one. Writes are appended,
// which lets tests run the service repeatedly. It counts the files a walk
// visits and the full loads, so a test sees what a run read. Unlike
// charStore, no test pins the bytes it writes. Not safe for concurrent use.
// Why it is not memstore.Store: that store keeps any number of streams by
// path, with a writer apart from it. These tests work on one stream through
// one value: they read its files in write order (names), take its clock (ts)
// and its head to forge a transaction, and add one that does not validate
// (store), which a memstore.Writer, that encodes what it stores, cannot.
type walkStore struct {
	t      *testing.T
	stream string
	names  []string // write order
	files  map[string][]byte
	ts     int64

	visits    int
	fullLoads int
}

// newWalkStore returns an empty store of the stream testStream; its
// transaction times start after 1.7e18 ns (November 2023) and grow by
// 1000 ns per transaction.
func newWalkStore(t *testing.T) *walkStore {
	return &walkStore{t: t, stream: testStream, files: map[string][]byte{}, ts: 1_700_000_000_000_000_000}
}

// head returns the content hash of the newest file, which the stream's HEAD
// names, or "" while the stream is empty.
//
// Time: O(s) | Space: O(1), where s is the size of the newest file, hashed
// on every call.
func (w *walkStore) head() string {
	if len(w.names) == 0 {
		return ""
	}
	return hash.SHA256{}.SumHex(w.files[w.names[len(w.names)-1]])
}

// append encodes tx as the next transaction of the stream: an id (unless tx
// has one) and a time from the store's sequence, the document users/doc1,
// and the current head as parent. It fails the test when tx does not
// encode.
//
// Time: O(s) | Space: O(s), where s is the encoded size of tx.
func (w *walkStore) append(tx domain.Transaction) {
	w.t.Helper()
	w.ts += 1000
	if tx.TxID == "" {
		tx.TxID = fmt.Sprintf("01SEED%020d", len(w.names)+1)
	}
	tx.Timestamp = w.ts
	tx.Collection, tx.DocID = "users", "doc1"
	tx.ParentHash = w.head()
	data, err := txv3.Encode(tx)
	if err != nil {
		w.t.Fatalf("encode: %v", err)
	}
	w.store(tx, data)
}

// store adds data as the newest file of the stream, named
// "<timestamp>_<op>.txpb" as the git adapter names transaction files. data
// is kept as it is, whether or not it decodes.
func (w *walkStore) store(tx domain.Transaction, data []byte) {
	name := fmt.Sprintf("%d_%s.txpb", tx.Timestamp, tx.Op)
	w.files[name] = data
	w.names = append(w.names, name)
}

// LoadStreamHead returns the head; it never fails.
//
// Time: O(s) | Space: O(1), as head.
func (w *walkStore) LoadStreamHead(context.Context, string) (string, error) {
	return w.head(), nil
}

// LoadStreamTxs returns every file of the stream, oldest first, and counts
// the call in fullLoads: a test that expects the lazy path checks it stays
// zero.
//
// Time: O(n) | Space: O(n), where n is the number of files; their bytes are
// shared, not copied.
func (w *walkStore) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) {
	w.fullLoads++
	out := make([]chain.TxBlob, 0, len(w.names))
	for _, name := range w.names {
		out = append(out, chain.TxBlob{Path: path.Join(w.stream, "tx", name), Bytes: w.files[name]})
	}
	return out, nil
}

// WalkStreamTxs visits the files newest first, counting each visit in
// visits, until fn stops it or fails; an empty stream is
// domain.ErrDocNotFound, as the git adapter answers for a stream without
// HEAD. It ignores opts.From: the snapshot service always starts at the
// HEAD.
//
// Time: O(v) | Space: O(1), where v is the number of files visited.
func (w *walkStore) WalkStreamTxs(_ context.Context, _ string, _ chain.WalkOptions, fn func(chain.TxBlob) (bool, error)) error {
	if len(w.names) == 0 {
		return domain.ErrDocNotFound
	}
	for i := len(w.names) - 1; i >= 0; i-- {
		w.visits++
		stop, err := fn(chain.TxBlob{Path: path.Join(w.stream, "tx", w.names[i]), Bytes: w.files[w.names[i]]})
		if err != nil || stop {
			return err
		}
	}
	return nil
}

// PutTx stores the written transaction as the newest file, so the next run
// finds it at the HEAD. It never fails and does not check
// ExpectedStreamHead: nothing else writes the stream.
func (w *walkStore) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	w.store(write.Tx, write.TxBytes)
	return chain.PutResult{TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// newLazySnapshotService wires the production codecs around store, in
// append mode, with a fixed id generator and a clock that moves one
// nanosecond forward on every reading, from 1.8e18 ns, in a service bound to
// "repo", which neither it nor its fakes read. Its lister lists testStream
// alone.
// Why that clock: every snapshot gets a time, and so a file name in
// walkStore, of its own, later than the seeded transactions, which a clock
// that stands still, or one that counts from the zero time, would not give.
func newLazySnapshotService(store *walkStore) *SnapshotService {
	return NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: canonicaljson.Canonicalizer{},
			Encoder:       txv3.Encoder{},
			Decoder:       txv3.Decoder{},
			Patcher:       jsonpatch.Patcher{},
			Hasher:        hash.SHA256{},
			Clock:         &fakes.TickClock{Start: time.Unix(0, 1_800_000_000_000_000_000), Step: time.Nanosecond},
			IDs:           fakes.IDs{ID: "01HSNAPSHOT000000000000000"},
		},
		domain.HistoryModeAppend,
	)
}

// patchN appends n patches that set /n to from, from+1, ..., from+n-1.
//
// Time: O(n·s) | Space: O(n·s), where s is the encoded size of one patch.
func patchN(store *walkStore, from, n int) {
	for i := from; i < from+n; i++ {
		store.append(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))})
	}
}

// TestSnapshotIsNotRepeatedOnceTheChainIsShort checks the lazy path end to
// end: a stream of 21 transactions over a threshold of 5 is snapshotted
// without being loaded whole, the snapshot carries the rebuilt document,
// and a second run skips the stream after one read. That is what keeps
// repeated maintenance runs cheap.
func TestSnapshotIsNotRepeatedOnceTheChainIsShort(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	patchN(store, 1, 20)
	service := newLazySnapshotService(store)

	first, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 5})
	if err != nil || first.Snapshotted != 1 || len(first.Issues) != 0 {
		t.Fatalf("first run: %+v %v", first, err)
	}
	if store.fullLoads != 0 {
		t.Fatal("the snapshot service must read the stream lazily")
	}
	headTx, err := txv3.Decode(store.files[store.names[len(store.names)-1]])
	if err != nil || headTx.Op != domain.TxOpMerge || string(headTx.Snapshot) != `{"n":20}` {
		t.Fatalf("unexpected snapshot tx %+v (%v)", headTx, err)
	}

	// A second run must not snapshot again: the replay distance is now 1.
	store.visits = 0
	second, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 5})
	if err != nil || second.Snapshotted != 0 || second.Skipped != 1 {
		t.Fatalf("second run: %+v %v", second, err)
	}
	if store.visits != 1 {
		t.Fatalf("a snapshotted stream must cost one read, got %d", store.visits)
	}
}

// TestSnapshotThresholdCountsTxsSinceNewestSnapshot checks that the
// threshold counts the transactions since the newest self-contained one (a
// MERGE here), not the whole history: four to replay is not above a
// threshold of 4 and is above 3, and the walk stops at the MERGE after four
// reads.
func TestSnapshotThresholdCountsTxsSinceNewestSnapshot(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	patchN(store, 1, 30)
	store.append(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(`{"n":30}`)})
	patchN(store, 31, 3)
	service := newLazySnapshotService(store)

	// 3 patches + the snapshot = 4 txs to replay.
	skipped, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 4})
	if err != nil || skipped.Skipped != 1 || skipped.Snapshotted != 0 {
		t.Fatalf("threshold 4: %+v %v", skipped, err)
	}
	if store.visits != 4 {
		t.Fatalf("expected 4 reads, got %d", store.visits)
	}
	planned, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 3, DryRun: true})
	if err != nil || planned.Planned != 1 {
		t.Fatalf("threshold 3: %+v %v", planned, err)
	}
}

// TestSnapshotHandlesDocumentRecreatedAfterDelete checks that a document put
// again after a delete is snapshotted with what its patches built since the
// second put.
func TestSnapshotHandlesDocumentRecreatedAfterDelete(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	store.append(domain.Transaction{Op: domain.TxOpDelete})
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":1}`)})
	patchN(store, 2, 3)

	result, err := newLazySnapshotService(store).Snapshot(context.Background(), SnapshotOptions{Threshold: 2})
	if err != nil || result.Snapshotted != 1 || len(result.Issues) != 0 {
		t.Fatalf("a re-created document must be snapshotted: %+v %v", result, err)
	}
	headTx, err := txv3.Decode(store.files[store.names[len(store.names)-1]])
	if err != nil || string(headTx.Snapshot) != `{"n":4}` {
		t.Fatalf("unexpected snapshot %s (%v)", headTx.Snapshot, err)
	}
}

// TestSnapshotReportsInvalidTxOnTheReplayedSuffix checks that a transaction
// that decodes but fails validation (it has no collection) on the replayed
// suffix is reported as tx_invalid, not snapshotted over. It is marshalled
// by hand because txv3.Encode refuses to encode it.
func TestSnapshotReportsInvalidTxOnTheReplayedSuffix(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	// A patch without collection decodes fine but fails validation.
	store.ts += 1000
	invalid := domain.Transaction{TxID: "01BAD00000000000000000000X", Timestamp: store.ts, DocID: "doc1", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: store.head()}
	raw, err := proto.Marshal(&txv3.Transaction{
		TxId:       invalid.TxID,
		Timestamp:  invalid.Timestamp,
		DocId:      invalid.DocID,
		Op:         txv3.Transaction_PATCH,
		Payload:    &txv3.Transaction_Patch{Patch: invalid.Patch},
		ParentHash: invalid.ParentHash,
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	store.store(invalid, raw)

	result, err := newLazySnapshotService(store).Snapshot(context.Background(), SnapshotOptions{Threshold: 1})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(result.Issues) != 1 || result.Issues[0].Code != chain.IssueTxInvalid {
		t.Fatalf("expected a %s issue, got %+v", chain.IssueTxInvalid, result.Issues)
	}
}
