package doc

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// passCanonicalizer returns its input unchanged, so the document a revert
// restores reaches the store as the replay produced it.
type passCanonicalizer struct{}

// Canonicalize returns input as it is.
func (passCanonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	return input, nil
}

// dataHasher hashes bytes to "hash:" followed by the bytes themselves, so a
// test writes the parent links of its fake blobs by hand.
type dataHasher struct{}

// SumHex returns "hash:" and data.
func (dataHasher) SumHex(data []byte) string {
	return "hash:" + string(data)
}

// TestRevertRequiresReference checks that a revert that names neither a tx
// id nor a tx hash fails with ErrTxReferenceRequired.
func TestRevertRequiresReference(t *testing.T) {
	store := &fakeStore{}
	service := NewRevertService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: passCanonicalizer{}, Encoder: &fakeEncoder{}, Decoder: mapDecoder{}, Hasher: dataHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})

	_, err := service.Revert(context.Background(), "users", "u1", RevertOptions{})
	if !errors.Is(err, ErrTxReferenceRequired) {
		t.Fatalf("expected ErrTxReferenceRequired, got %v", err)
	}
}

// TestRevertUsesTargetSnapshot checks that a revert to the first of two
// transactions writes a put of that transaction's document, not of the
// current one. The service has no patcher: the target is a snapshot, so
// nothing is replayed on top of it.
func TestRevertUsesTargetSnapshot(t *testing.T) {
	store := &fakeStore{
		head: "hash:tx2",
		txs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
		},
	}
	decoder := mapDecoder{
		values: map[string]domain.Transaction{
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
				ParentHash: "hash:tx1",
			},
		},
	}
	encoder := &fakeEncoder{out: []byte("encoded")}
	clock := fakeClock{now: time.Unix(1, 0).UTC()}
	idGen := fakeIDGen{id: "01HREV"}

	service := NewRevertService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: passCanonicalizer{}, Encoder: encoder, Decoder: decoder, Hasher: dataHasher{}, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})

	_, err := service.Revert(context.Background(), "users", "u1", RevertOptions{TxID: "tx1"})
	if err != nil {
		t.Fatalf("expected revert to succeed: %v", err)
	}
	if !bytes.Equal(store.received.Tx.Snapshot, []byte(`{"a":1}`)) {
		t.Fatalf("expected snapshot to match tx1")
	}
}
