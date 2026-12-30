package doc

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// TestGetRequiresCollection checks that a get with a blank collection fails
// with domain.ErrCollectionRequired.
func TestGetRequiresCollection(t *testing.T) {
	service := NewGetService("repo", Ports{Read: &fakeStore{}}, chain.Codecs{Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Patcher: fakes.Patcher{}}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), " ", "doc")
	if !errors.Is(err, domain.ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestGetRejectsInvalidCollection checks that a collection name that is not
// one portable path component fails with domain.ErrInvalidCollectionName.
func TestGetRejectsInvalidCollection(t *testing.T) {
	service := NewGetService("repo", Ports{Read: &fakeStore{}}, chain.Codecs{Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Patcher: fakes.Patcher{}}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), "users/..", "doc")
	if !errors.Is(err, domain.ErrInvalidCollectionName) {
		t.Fatalf("expected ErrInvalidCollectionName, got %v", err)
	}
}

// TestGetRequiresDocID checks that a get with a blank document id fails with
// domain.ErrDocIDRequired.
func TestGetRequiresDocID(t *testing.T) {
	service := NewGetService("repo", Ports{Read: &fakeStore{}}, chain.Codecs{Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Patcher: fakes.Patcher{}}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), "users", " ")
	if !errors.Is(err, domain.ErrDocIDRequired) {
		t.Fatalf("expected ErrDocIDRequired, got %v", err)
	}
}

// TestGetReturnsPayload checks a document without a state entry, rebuilt
// from its stream: payload, tx id and operation are those of the stream head,
// and the hash is the head's.
func TestGetReturnsPayload(t *testing.T) {
	store := &fakeStore{
		head: "hash1",
		txs:  []chain.TxBlob{{Bytes: []byte("tx")}},
	}
	decoder := fakes.Decoder{
		Tx: domain.Transaction{
			TxID:     "01H123",
			Op:       domain.TxOpPut,
			Snapshot: []byte(`{"a":1}`),
		},
	}
	service := NewGetService("repo", Ports{Read: store}, chain.Codecs{Decoder: decoder, Hasher: fakes.Hasher{Sum: "hash1"}, Patcher: fakes.Patcher{}}, domain.StreamLayoutFlat)

	result, err := service.Get(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	if string(result.Payload) != `{"a":1}` {
		t.Fatalf("unexpected payload: %s", string(result.Payload))
	}
	if result.TxHash != "hash1" || result.TxID != "01H123" || result.Op != domain.TxOpPut {
		t.Fatalf("unexpected metadata: %+v", result)
	}
}

// TestGetDeleteReturnsError checks that a document whose stream head is a
// tombstone reads as ErrDocDeleted, which the CLI reports as not found.
func TestGetDeleteReturnsError(t *testing.T) {
	store := &fakeStore{
		head: "hash1",
		txs:  []chain.TxBlob{{Bytes: []byte("tx")}},
	}
	decoder := fakes.Decoder{Tx: domain.Transaction{Op: domain.TxOpDelete}}
	service := NewGetService("repo", Ports{Read: store}, chain.Codecs{Decoder: decoder, Hasher: fakes.Hasher{Sum: "hash1"}, Patcher: fakes.Patcher{}}, domain.StreamLayoutFlat)

	_, err := service.Get(context.Background(), "users", "doc")
	if !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}
