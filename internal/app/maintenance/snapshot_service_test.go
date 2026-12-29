package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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
// when the store could not walk. Not safe for concurrent use; the service
// visits the streams one at a time.
type fakeSnapshotStore struct {
	head     string
	blobs    []chain.TxBlob
	headErr  error
	blobErr  error
	write    chain.TxWrite
	writeErr error
}

// LoadStreamHead returns head, or headErr when it is set.
func (f *fakeSnapshotStore) LoadStreamHead(ctx context.Context, streamPath string) (string, error) {
	if f.headErr != nil {
		return "", f.headErr
	}
	return f.head, nil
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

// mapDecoder is a chain.Decoder that maps the bytes of a blob to a scripted
// transaction, so a test chains transactions without encoding them; err,
// when set, fails every call.
type mapDecoder struct {
	txs map[string]domain.Transaction
	err error
}

// Decode returns the transaction scripted for data, err when it is set, or
// the error "missing tx" for bytes it does not know.
func (d mapDecoder) Decode(data []byte) (domain.Transaction, error) {
	if d.err != nil {
		return domain.Transaction{}, d.err
	}
	tx, ok := d.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("missing tx")
	}
	return tx, nil
}

// mapHasher is a chain.Hasher that maps bytes to a scripted hash, so the
// parent links of mapDecoder's transactions are short names such as "h1".
type mapHasher struct {
	values map[string]string
}

// SumHex returns the hash scripted for data, "" for bytes it does not know.
func (h mapHasher) SumHex(data []byte) string {
	return h.values[string(data)]
}

// fakeCanonicalizer is a chain.Canonicalizer that returns out whatever its
// input, or fails with err.
type fakeCanonicalizer struct {
	out []byte
	err error
}

// Canonicalize returns out, or err when it is set.
func (f fakeCanonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.out, nil
}

// fakeEncoder is a chain.Encoder that returns out whatever the transaction,
// or fails with err.
type fakeEncoder struct {
	out []byte
	err error
}

// Encode returns out, or err when it is set.
func (f *fakeEncoder) Encode(tx domain.Transaction) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.out, nil
}

// fakePatcher is a chain.Patcher that returns out whatever the document and
// the patch, or fails with err.
type fakePatcher struct {
	out []byte
	err error
}

// Apply returns out, or err when it is set.
func (f fakePatcher) Apply(ctx context.Context, docBytes, patch []byte) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.out, nil
}

// fakeClock is a chain.Clock that reports now however often it is read. A
// value gives a service one fixed instant; through a pointer a fake moves it
// between two readings, as charMaintainer does by the cost of each port
// call. A clock that is moved is not safe for concurrent use; the services
// read their clock from the goroutine of the call.
type fakeClock struct {
	now time.Time
}

// Now returns the clock's instant.
func (f fakeClock) Now() time.Time {
	return f.now
}

// fakeIDGen is a chain.IDGenerator that returns id and err on every call.
type fakeIDGen struct {
	id  string
	err error
}

// NewID returns the scripted id and error.
func (f fakeIDGen) NewID() (string, error) {
	return f.id, f.err
}

// fakeCodecs returns the codecs of a service that a test stops before any
// stream is read: every member a zero fake.
func fakeCodecs() chain.Codecs {
	return chain.Codecs{Canonicalizer: fakeCanonicalizer{}, Encoder: &fakeEncoder{}, Decoder: mapDecoder{}, Patcher: fakePatcher{}, Hasher: mapHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}}
}

// TestSnapshotInvalidThreshold checks that a threshold of zero is refused
// with ErrInvalidThreshold: every read replays at least the head, so such a
// threshold would snapshot every stream again on every run.
func TestSnapshotInvalidThreshold(t *testing.T) {
	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{}, Read: &fakeSnapshotStore{}, Write: &fakeSnapshotStore{}}, fakeCodecs(), domain.HistoryModeAppend)
	_, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 0})
	if !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("expected ErrInvalidThreshold, got %v", err)
	}
}

// TestSnapshotInvalidMax checks that a negative Max is refused with
// ErrInvalidMax; zero means no limit.
func TestSnapshotInvalidMax(t *testing.T) {
	service := NewSnapshotService("repo", SnapshotPorts{Streams: fakeStreamLister{}, Read: &fakeSnapshotStore{}, Write: &fakeSnapshotStore{}}, fakeCodecs(), domain.HistoryModeAppend)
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
		head: "h2",
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := mapDecoder{txs: map[string]domain.Transaction{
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
			ParentHash:    "h1",
			SchemaVersion: "v1",
		},
	}}
	hasher := mapHasher{values: map[string]string{
		"tx1":     "h1",
		"tx2":     "h2",
		"encoded": "h3",
	}}
	encoder := &fakeEncoder{out: []byte("encoded")}

	service := NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: fakeCanonicalizer{out: []byte(`{"a":2}`)},
			Encoder:       encoder,
			Decoder:       decoder,
			Patcher:       fakePatcher{out: []byte(`{"a":2}`)},
			Hasher:        hasher,
			Clock:         fakeClock{now: time.Unix(0, 123)},
			IDs:           fakeIDGen{id: "01HSNAP"},
		},
		domain.HistoryModeAppend,
	)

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
	if store.write.Tx.ParentHash != "h2" {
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
		head: "h1",
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
		},
	}
	decoder := mapDecoder{txs: map[string]domain.Transaction{
		"tx1": {
			TxID:       "t1",
			Timestamp:  1,
			Collection: "users",
			DocID:      "doc1",
			Op:         domain.TxOpPut,
			Snapshot:   []byte(`{"a":1}`),
		},
	}}
	hasher := mapHasher{values: map[string]string{
		"tx1": "h1",
	}}

	service := NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: fakeCanonicalizer{out: []byte(`{"a":1}`)},
			Encoder:       &fakeEncoder{out: []byte("encoded")},
			Decoder:       decoder,
			Patcher:       fakePatcher{},
			Hasher:        hasher,
			Clock:         fakeClock{now: time.Unix(0, 123)},
			IDs:           fakeIDGen{id: "01HSNAP"},
		},
		domain.HistoryModeAppend,
	)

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
		head: "h2",
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := mapDecoder{txs: map[string]domain.Transaction{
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
			ParentHash: "h1",
		},
	}}
	hasher := mapHasher{values: map[string]string{
		"tx1": "h1",
		"tx2": "h2",
	}}

	service := NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: fakeCanonicalizer{},
			Encoder:       &fakeEncoder{out: []byte("encoded")},
			Decoder:       decoder,
			Patcher:       fakePatcher{},
			Hasher:        hasher,
			Clock:         fakeClock{now: time.Unix(0, 123)},
			IDs:           fakeIDGen{id: "01HSNAP"},
		},
		domain.HistoryModeAppend,
	)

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
		head: "h2",
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := mapDecoder{txs: map[string]domain.Transaction{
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
			ParentHash: "h1",
		},
	}}
	hasher := mapHasher{values: map[string]string{
		"tx1":     "h1",
		"tx2":     "h2",
		"encoded": "h3",
	}}

	service := NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: fakeCanonicalizer{out: []byte(`{"a":2}`)},
			Encoder:       &fakeEncoder{out: []byte("encoded")},
			Decoder:       decoder,
			Patcher:       fakePatcher{out: []byte(`{"a":2}`)},
			Hasher:        hasher,
			Clock:         fakeClock{now: time.Unix(0, 123)},
			IDs:           fakeIDGen{id: "01HSNAP"},
		},
		domain.HistoryModeAppend,
	)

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
		head: "h2",
		blobs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := mapDecoder{txs: map[string]domain.Transaction{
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
			ParentHash: "h1",
		},
	}}
	hasher := mapHasher{values: map[string]string{
		"tx1":     "h1",
		"tx2":     "h2",
		"encoded": "h3",
	}}

	service := NewSnapshotService(
		"repo",
		SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream, testStream + "_2"}}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: fakeCanonicalizer{out: []byte(`{"a":2}`)},
			Encoder:       &fakeEncoder{out: []byte("encoded")},
			Decoder:       decoder,
			Patcher:       fakePatcher{out: []byte(`{"a":2}`)},
			Hasher:        hasher,
			Clock:         fakeClock{now: time.Unix(0, 123)},
			IDs:           fakeIDGen{id: "01HSNAP"},
		},
		domain.HistoryModeAppend,
	)

	result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1, Max: 1})
	if err != nil {
		t.Fatalf("Snapshot returned error: %v", err)
	}
	if result.Processed != 1 || result.Snapshotted != 1 || result.Truncated != true || result.Skipped != 0 || len(result.Issues) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}
