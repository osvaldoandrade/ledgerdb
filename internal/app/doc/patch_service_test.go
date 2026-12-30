package doc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// recordingPatcher patches any document into out and keeps the document it
// was asked to patch in lastDoc, so a test can see that the service found a
// base document and handed it over. It is not fakes.Patcher, which returns
// its scripted output too but keeps nothing of what it was asked.
//
// Concurrency: Apply writes lastDoc without a lock; one goroutine per
// patcher.
type recordingPatcher struct {
	lastDoc []byte
	out     []byte
}

// Apply keeps doc and returns the scripted output.
func (r *recordingPatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	r.lastDoc = doc
	return r.out, nil
}

// TestPatchRequiresPayload checks that a patch without operations fails with
// domain.ErrMissingPayload.
func TestPatchRequiresPayload(t *testing.T) {
	store := &fakeStore{}
	service := NewPatchService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: fakes.Canonicalizer{}, Encoder: &fakes.Encoder{}, Decoder: fakes.MapDecoder{}, Patcher: &recordingPatcher{}, Hasher: fakes.Hasher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})

	_, err := service.Patch(context.Background(), "users", "doc", nil)
	if !errors.Is(err, domain.ErrMissingPayload) {
		t.Fatalf("expected ErrMissingPayload, got %v", err)
	}
}

// TestPatchWritesTx checks a patch in append mode: with no state entry the
// service rebuilds the base document from the stream and hands it to the
// patcher, writes a PATCH transaction carrying the patch, and reports the
// hash of the encoded write and the generated id.
func TestPatchWritesTx(t *testing.T) {
	store := &fakeStore{
		head: "hash1",
		txs:  []chain.TxBlob{{Bytes: []byte("tx1")}},
	}
	decoder := fakes.MapDecoder{
		Txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "01HBASE",
				Timestamp:  1,
				Collection: "users",
				DocID:      "doc",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
		},
	}
	hasher := fakes.MapHasher{Values: map[string]string{
		"tx1":     "hash1",
		"encoded": "hash2",
	}}
	encoder := &fakes.Encoder{Out: []byte("encoded")}
	patcher := &recordingPatcher{out: []byte(`{"a":2}`)}
	clock := fakes.Clock{At: time.Unix(2, 0).UTC()}
	idGen := fakes.IDs{ID: "01HPATCH"}
	canonicalizer := fakes.Canonicalizer{Out: []byte(`[{"op":"replace","path":"/a","value":2}]`)}

	service := NewPatchService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: canonicalizer, Encoder: encoder, Decoder: decoder, Patcher: patcher, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})
	result, err := service.Patch(context.Background(), "users", "doc", []byte(`[]`))
	if err != nil {
		t.Fatalf("Patch returned error: %v", err)
	}

	if store.received.Tx.Op != domain.TxOpPatch {
		t.Fatalf("expected patch op, got %v", store.received.Tx.Op)
	}
	if string(store.received.Tx.Patch) == "" {
		t.Fatalf("expected patch payload")
	}
	if result.TxHash != "hash2" || result.TxID != "01HPATCH" {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(patcher.lastDoc) == 0 {
		t.Fatalf("expected patcher to be invoked")
	}
}

// TestPatchAmendWritesSnapshot checks a patch in amend mode: the stream gets
// a MERGE carrying the patched document and no parent, since amend keeps
// only the newest transaction.
func TestPatchAmendWritesSnapshot(t *testing.T) {
	store := &fakeStore{
		head: "hash1",
		txs:  []chain.TxBlob{{Bytes: []byte("tx1")}},
	}
	decoder := fakes.MapDecoder{
		Txs: map[string]domain.Transaction{
			"tx1": {
				TxID:       "01HBASE",
				Timestamp:  1,
				Collection: "users",
				DocID:      "doc",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"a":1}`),
			},
		},
	}
	hasher := fakes.MapHasher{Values: map[string]string{
		"tx1":     "hash1",
		"encoded": "hash2",
	}}
	encoder := &fakes.Encoder{Out: []byte("encoded")}
	patcher := &recordingPatcher{out: []byte(`{"a":2}`)}
	clock := fakes.Clock{At: time.Unix(2, 0).UTC()}
	idGen := fakes.IDs{ID: "01HPATCH"}
	canonicalizer := fakes.Canonicalizer{Out: []byte(`{"a":2}`)}

	service := NewPatchService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: canonicalizer, Encoder: encoder, Decoder: decoder, Patcher: patcher, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAmend, Options{})
	result, err := service.Patch(context.Background(), "users", "doc", []byte(`[]`))
	if err != nil {
		t.Fatalf("Patch returned error: %v", err)
	}

	if store.received.Tx.Op != domain.TxOpMerge {
		t.Fatalf("expected merge op, got %v", store.received.Tx.Op)
	}
	if store.received.Tx.ParentHash != "" {
		t.Fatalf("expected empty parent hash, got %q", store.received.Tx.ParentHash)
	}
	if len(store.received.Tx.Snapshot) == 0 {
		t.Fatalf("expected snapshot payload")
	}
	if result.TxHash != "hash2" || result.TxID != "01HPATCH" {
		t.Fatalf("unexpected result: %+v", result)
	}
}
