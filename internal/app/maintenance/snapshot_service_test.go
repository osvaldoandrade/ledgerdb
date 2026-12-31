package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// testStream is the stream path of the single-stream tests of the package.
const testStream = "documents/users/DOC_deadbeef"

// fakeStreamLister is a chain.StreamLister that lists streams, in their
// order, or fails with err. Like the git adapter's, it and the stores below
// stand for ports bound to the repository of the service, so no call names
// one; the services of this file are bound to "repo", which they never read.
type fakeStreamLister struct {
	streams []string
	err     error
}

// ListDocStreams returns the scripted streams, or err when it is set.
func (f fakeStreamLister) ListDocStreams(ctx context.Context) ([]string, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.streams, nil
}

// fakeSnapshotStore is a chain.StreamStore and a WriteStore of one scripted
// stream: whatever stream it is asked for, it answers with head and blobs,
// keeps the last write, and fails where a test sets an error. Its walk
// visits nothing, so the snapshot service loads the stream whole, as it did
// when the store could not walk. It is not memstore.Store, which holds real
// transactions and never fails: these tests script the blobs and the error
// of every call. Not safe for concurrent use; the service visits the
// streams one at a time.
type fakeSnapshotStore struct {
	head     string
	blobs    []chain.TxBlob
	headErr  error
	blobErr  error
	write    chain.TxWrite
	writeErr error
}

// LoadStreamHead returns head, or headErr when it is set.
func (f *fakeSnapshotStore) LoadStreamHead(ctx context.Context, streamPath string) (string, int64, error) {
	if f.headErr != nil {
		return "", 0, f.headErr
	}
	return f.head, 0, nil
}

// LoadStreamTxs returns blobs, or blobErr when it is set.
func (f *fakeSnapshotStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	if f.blobErr != nil {
		return nil, f.blobErr
	}
	return f.blobs, nil
}

// WalkStreamTxs visits nothing and returns nil: a walk that links no chain,
// after which chain.Load reads the whole stream through LoadStreamHead and
// LoadStreamTxs, the way it read a store that could not walk.
func (f *fakeSnapshotStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// PutTx keeps write, also when it then fails with writeErr, and returns an
// empty result.
func (f *fakeSnapshotStore) PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error) {
	f.write = write
	if f.writeErr != nil {
		return chain.PutResult{}, f.writeErr
	}
	return chain.PutResult{}, nil
}

// fakePorts returns the ports of a service that a test stops before any
// of them is called but the lister: empty stores and fake codecs, over
// streams.
func fakePorts(streams chain.StreamLister) SnapshotPorts {
	return SnapshotPorts{Streams: streams, Read: &fakeSnapshotStore{}, Write: &fakeSnapshotStore{},
		Canonicalizer: fakes.Canonicalizer{}, Encoder: &fakes.Encoder{}, Decoder: fakes.MapDecoder{}, Patcher: fakes.Patcher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}}
}

// hashOf returns the content hash of blob, the bytes of a fake tx file: the
// tests that decode by name (fakes.MapDecoder) link their chains with the
// hashes a release computes.
func hashOf(blob string) string { return domain.TxHash([]byte(blob)) }

// TestSnapshotInvalidThreshold checks that a threshold of zero is refused
// with ErrInvalidThreshold: every read replays at least the head, so such a
// threshold would snapshot every stream again on every run.
func TestSnapshotInvalidThreshold(t *testing.T) {
	service := NewSnapshotService("repo", fakePorts(fakeStreamLister{}), domain.HistoryModeAppend)
	_, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 0})
	if !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("expected ErrInvalidThreshold, got %v", err)
	}
}

// TestSnapshotInvalidMax checks that a negative Max is refused with
// ErrInvalidMax; zero means no limit.
func TestSnapshotInvalidMax(t *testing.T) {
	service := NewSnapshotService("repo", fakePorts(fakeStreamLister{}), domain.HistoryModeAppend)
	_, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1, Max: -1})
	if !errors.Is(err, ErrInvalidMax) {
		t.Fatalf("expected ErrInvalidMax, got %v", err)
	}
}

// TestSnapshotCreatesMergeTx checks the snapshot of a stream of two
// transactions over a threshold of 1: one MERGE written to the stream, with
// the head as its parent, the head's schema version and the generated id.
func TestSnapshotCreatesMergeTx(t *testing.T) {
	store := &fakeSnapshotStore{
		head: hashOf("tx2"),
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
		"tx2": {
			TxID:          "t2",
			Timestamp:     2,
			Collection:    "users",
			DocID:         "doc1",
			Op:            domain.TxOpPatch,
			Patch:         []byte(`[{"op":"replace","path":"/a","value":2}]`),
			ParentHash:    hashOf("tx1"),
			SchemaVersion: "v1",
		},
	}}
	encoder := &fakes.Encoder{Out: []byte("encoded")}

	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store, Canonicalizer: fakes.Canonicalizer{Out: []byte(`{"a":2}`)}, Encoder: encoder, Decoder: decoder, Patcher: fakes.Patcher{Out: []byte(`{"a":2}`)}, Clock: fakes.Clock{At: time.Unix(0, 123)}, IDs: fakes.IDs{ID: "01HSNAP"}}, domain.HistoryModeAppend)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 1 || result.Planned != 0 || result.Skipped != 0 || result.Truncated || result.DryRun || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if store.write.StreamPath != testStream {
		t.Fatalf("unexpected stream path: %s", store.write.StreamPath)
	}
	if store.write.Tx.Op != domain.TxOpMerge {
		t.Fatalf("expected merge op, got %v", store.write.Tx.Op)
	}
	if store.write.Tx.ParentHash != hashOf("tx2") {
		t.Fatalf("expected parent hash h2, got %s", store.write.Tx.ParentHash)
	}
	if store.write.Tx.SchemaVersion != "v1" {
		t.Fatalf("expected schema version v1, got %s", store.write.Tx.SchemaVersion)
	}
	if store.write.Tx.TxID != "01HSNAP" {
		t.Fatalf("expected tx id 01HSNAP, got %s", store.write.Tx.TxID)
	}
}

// TestSnapshotSkipsShortChain checks that a stream whose read replays no
// more transactions than the threshold is counted as skipped.
func TestSnapshotSkipsShortChain(t *testing.T) {
	store := &fakeSnapshotStore{
		head: hashOf("tx1"),
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
		},
	}
	decoder := fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
	}}

	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store, Canonicalizer: fakes.Canonicalizer{Out: []byte(`{"a":1}`)}, Encoder: &fakes.Encoder{Out: []byte("encoded")}, Decoder: decoder, Patcher: fakes.Patcher{}, Clock: fakes.Clock{At: time.Unix(0, 123)}, IDs: fakes.IDs{ID: "01HSNAP"}}, domain.HistoryModeAppend)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 2})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 0 || result.Planned != 0 || result.Skipped != 1 || result.Truncated || result.DryRun || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

// TestSnapshotSkipsDeletedHead checks that a stream whose head deletes the
// document is skipped, however long it is: there is no document to carry.
func TestSnapshotSkipsDeletedHead(t *testing.T) {
	store := &fakeSnapshotStore{
		head: hashOf("tx2"),
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
		"tx2": {
			TxID:       "t2",
			Timestamp:  2,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpDelete,
			ParentHash: hashOf("tx1"),
		},
	}}

	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store, Canonicalizer: fakes.Canonicalizer{}, Encoder: &fakes.Encoder{Out: []byte("encoded")}, Decoder: decoder, Patcher: fakes.Patcher{}, Clock: fakes.Clock{At: time.Unix(0, 123)}, IDs: fakes.IDs{ID: "01HSNAP"}}, domain.HistoryModeAppend)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 0 || result.Planned != 0 || result.Skipped != 1 || result.Truncated || result.DryRun || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

// TestSnapshotDryRunPlansOnly checks that a dry run counts the snapshot it
// would write as planned and writes nothing.
func TestSnapshotDryRunPlansOnly(t *testing.T) {
	store := &fakeSnapshotStore{
		head: hashOf("tx2"),
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
		"tx2": {
			TxID:       "t2",
			Timestamp:  2,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPatch,
			Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
			ParentHash: hashOf("tx1"),
		},
	}}

	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store, Canonicalizer: fakes.Canonicalizer{Out: []byte(`{"a":2}`)}, Encoder: &fakes.Encoder{Out: []byte("encoded")}, Decoder: decoder, Patcher: fakes.Patcher{Out: []byte(`{"a":2}`)}, Clock: fakes.Clock{At: time.Unix(0, 123)}, IDs: fakes.IDs{ID: "01HSNAP"}}, domain.HistoryModeAppend)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1, DryRun: true})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 0 || result.Planned != 1 || result.Skipped != 0 || !result.DryRun || result.Truncated || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if store.write.Tx.TxID != "" {
		t.Fatalf("expected no write in dry-run")
	}
}

// TestSnapshotMaxLimitsProcessing checks that Max stops the run once that
// many snapshots are written, with the second stream unexamined and the run
// reported as truncated.
func TestSnapshotMaxLimitsProcessing(t *testing.T) {
	store := &fakeSnapshotStore{
		head: hashOf("tx2"),
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
		"tx2": {
			TxID:       "t2",
			Timestamp:  2,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPatch,
			Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
			ParentHash: hashOf("tx1"),
		},
	}}

	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream, testStream + "_2"}}, Read: store, Write: store, Canonicalizer: fakes.Canonicalizer{Out: []byte(`{"a":2}`)}, Encoder: &fakes.Encoder{Out: []byte("encoded")}, Decoder: decoder, Patcher: fakes.Patcher{Out: []byte(`{"a":2}`)}, Clock: fakes.Clock{At: time.Unix(0, 123)}, IDs: fakes.IDs{ID: "01HSNAP"}}, domain.HistoryModeAppend)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1, Max: 1})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 1 || result.Truncated != true || result.Skipped != 0 || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

// TestSnapshotOptionsValidate checks the one rule of a snapshot run's
// options, which the service applies first and the CLI before its fetch: a
// threshold below one is ErrInvalidThreshold, then a negative maximum is
// ErrInvalidMax, each itself; zero is no maximum.
func TestSnapshotOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		opts SnapshotOptions
		want error
	}{
		{SnapshotOptions{Threshold: 1}, nil},
		{SnapshotOptions{Threshold: 50, Max: 3, DryRun: true}, nil},
		{SnapshotOptions{Threshold: 0}, ErrInvalidThreshold},
		{SnapshotOptions{Threshold: -1, Max: 4}, ErrInvalidThreshold},
		{SnapshotOptions{Threshold: 0, Max: -1}, ErrInvalidThreshold},
		{SnapshotOptions{Threshold: 1, Max: -1}, ErrInvalidMax},
	} {
		if err := tc.opts.Validate(); err != tc.want {
			t.Errorf("%+v: Validate = %v, want %v", tc.opts, err, tc.want)
		}
	}
}
