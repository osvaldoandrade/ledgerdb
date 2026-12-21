package maintenance

import (
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"google.golang.org/protobuf/proto"
)

// walkStore is a single-stream store with real encoded txs that implements
// doc.StreamWalker, so the snapshot service takes the lazy path. Writes are
// appended, which lets tests run the service repeatedly.
type walkStore struct {
	t      *testing.T
	stream string
	names  []string // write order
	files  map[string][]byte
	ts     int64

	visits    int
	fullLoads int
}

func newWalkStore(t *testing.T) *walkStore {
	return &walkStore{t: t, stream: testStream, files: map[string][]byte{}, ts: 1_700_000_000_000_000_000}
}

func (w *walkStore) head() string {
	if len(w.names) == 0 {
		return ""
	}
	return hash.SHA256{}.SumHex(w.files[w.names[len(w.names)-1]])
}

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

func (w *walkStore) store(tx domain.Transaction, data []byte) {
	name := fmt.Sprintf("%d_%s.txpb", tx.Timestamp, tx.Op)
	w.files[name] = data
	w.names = append(w.names, name)
}

func (w *walkStore) LoadStreamHead(context.Context, string, string) (string, error) {
	return w.head(), nil
}

func (w *walkStore) LoadStreamTxs(context.Context, string, string) ([]doc.TxBlob, error) {
	w.fullLoads++
	out := make([]doc.TxBlob, 0, len(w.names))
	for _, name := range w.names {
		out = append(out, doc.TxBlob{Path: path.Join(w.stream, "tx", name), Bytes: w.files[name]})
	}
	return out, nil
}

func (w *walkStore) WalkStreamTxs(_ context.Context, _, _ string, _ doc.WalkOptions, fn func(doc.TxBlob) (bool, error)) error {
	if len(w.names) == 0 {
		return doc.ErrDocNotFound
	}
	for i := len(w.names) - 1; i >= 0; i-- {
		w.visits++
		stop, err := fn(doc.TxBlob{Path: path.Join(w.stream, "tx", w.names[i]), Bytes: w.files[w.names[i]]})
		if err != nil || stop {
			return err
		}
	}
	return nil
}

func (w *walkStore) PutTx(_ context.Context, write doc.TxWrite) (doc.PutResult, error) {
	w.store(write.Tx, write.TxBytes)
	return doc.PutResult{TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

type ticker struct{ n int64 }

func (c *ticker) Now() time.Time {
	c.n++
	return time.Unix(0, 1_800_000_000_000_000_000+c.n)
}

func newLazySnapshotService(store *walkStore) *SnapshotService {
	return NewSnapshotService(
		fakeStreamLister{streams: []string{testStream}},
		store, store,
		canonicaljson.Canonicalizer{},
		txv3.Encoder{}, txv3.Decoder{},
		jsonpatch.Patcher{},
		hash.SHA256{},
		&ticker{},
		fakeIDGen{id: "01HSNAPSHOT000000000000000"},
		domain.HistoryModeAppend,
	)
}

func patchN(store *walkStore, from, n int) {
	for i := from; i < from+n; i++ {
		store.append(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))})
	}
}

func TestSnapshotIsNotRepeatedOnceTheChainIsShort(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	patchN(store, 1, 20)
	service := newLazySnapshotService(store)

	first, err := service.Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 5})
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
	second, err := service.Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 5})
	if err != nil || second.Snapshotted != 0 || second.Skipped != 1 {
		t.Fatalf("second run: %+v %v", second, err)
	}
	if store.visits != 1 {
		t.Fatalf("a snapshotted stream must cost one read, got %d", store.visits)
	}
}

func TestSnapshotThresholdCountsTxsSinceNewestSnapshot(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	patchN(store, 1, 30)
	store.append(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(`{"n":30}`)})
	patchN(store, 31, 3)
	service := newLazySnapshotService(store)

	// 3 patches + the snapshot = 4 txs to replay.
	skipped, err := service.Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 4})
	if err != nil || skipped.Skipped != 1 || skipped.Snapshotted != 0 {
		t.Fatalf("threshold 4: %+v %v", skipped, err)
	}
	if store.visits != 4 {
		t.Fatalf("expected 4 reads, got %d", store.visits)
	}
	planned, err := service.Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 3, DryRun: true})
	if err != nil || planned.Planned != 1 {
		t.Fatalf("threshold 3: %+v %v", planned, err)
	}
}

func TestSnapshotHandlesDocumentRecreatedAfterDelete(t *testing.T) {
	store := newWalkStore(t)
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	store.append(domain.Transaction{Op: domain.TxOpDelete})
	store.append(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":1}`)})
	patchN(store, 2, 3)

	result, err := newLazySnapshotService(store).Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 2})
	if err != nil || result.Snapshotted != 1 || len(result.Issues) != 0 {
		t.Fatalf("a re-created document must be snapshotted: %+v %v", result, err)
	}
	headTx, err := txv3.Decode(store.files[store.names[len(store.names)-1]])
	if err != nil || string(headTx.Snapshot) != `{"n":4}` {
		t.Fatalf("unexpected snapshot %s (%v)", headTx.Snapshot, err)
	}
}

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

	result, err := newLazySnapshotService(store).Snapshot(context.Background(), "repo", SnapshotOptions{Threshold: 1})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(result.Issues) != 1 || result.Issues[0].Code != IssueTxInvalid {
		t.Fatalf("expected a %s issue, got %+v", IssueTxInvalid, result.Issues)
	}
}
