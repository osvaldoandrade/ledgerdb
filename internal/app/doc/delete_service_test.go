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

// TestDeleteRequiresCollection checks that a delete with a blank collection
// fails with domain.ErrCollectionRequired.
func TestDeleteRequiresCollection(t *testing.T) {
	service := NewDeleteService("repo", Ports{Read: &fakeStore{}, Write: &fakeStore{}},
		chain.Codecs{Encoder: &fakes.Encoder{}, Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), " ", "doc")
	if !errors.Is(err, domain.ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestDeleteRejectsInvalidCollection checks that a collection name that is
// not one portable path component fails with
// domain.ErrInvalidCollectionName.
func TestDeleteRejectsInvalidCollection(t *testing.T) {
	service := NewDeleteService("repo", Ports{Read: &fakeStore{}, Write: &fakeStore{}},
		chain.Codecs{Encoder: &fakes.Encoder{}, Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), "users/..", "doc")
	if !errors.Is(err, domain.ErrInvalidCollectionName) {
		t.Fatalf("expected ErrInvalidCollectionName, got %v", err)
	}
}

// TestDeleteRequiresDocID checks that a delete with a blank document id fails
// with domain.ErrDocIDRequired.
func TestDeleteRequiresDocID(t *testing.T) {
	service := NewDeleteService("repo", Ports{Read: &fakeStore{}, Write: &fakeStore{}},
		chain.Codecs{Encoder: &fakes.Encoder{}, Decoder: fakes.Decoder{}, Hasher: fakes.Hasher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), "users", " ")
	if !errors.Is(err, domain.ErrDocIDRequired) {
		t.Fatalf("expected ErrDocIDRequired, got %v", err)
	}
}

// TestDeleteReturnsErrDocDeleted checks that deleting a document whose head
// is a tombstone already fails with ErrDocDeleted instead of writing a second
// tombstone.
func TestDeleteReturnsErrDocDeleted(t *testing.T) {
	store := &fakeStore{headTx: chain.TxBlob{Bytes: []byte("head")}}
	decoder := fakes.Decoder{Tx: domain.Transaction{Op: domain.TxOpDelete}}
	service := NewDeleteService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Encoder: &fakes.Encoder{}, Decoder: decoder, Hasher: fakes.Hasher{}, Clock: fakes.Clock{}, IDs: fakes.IDs{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend)

	_, err := service.Delete(context.Background(), "users", "doc")
	if !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}

// TestDeleteWritesTx checks that a delete hands the store a DELETE
// transaction and reports the hash and id the service computed, since the
// store returned none.
func TestDeleteWritesTx(t *testing.T) {
	store := &fakeStore{headTx: chain.TxBlob{Bytes: []byte("head")}}
	decoder := fakes.Decoder{Tx: domain.Transaction{Op: domain.TxOpPut}}
	encoder := &fakes.Encoder{Out: []byte("encoded")}
	hasher := fakes.Hasher{Sum: "hash"}
	clock := fakes.Clock{At: time.Unix(1, 0).UTC()}
	idGen := fakes.IDs{ID: "01H123"}
	service := NewDeleteService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Encoder: encoder, Decoder: decoder, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAppend)

	result, err := service.Delete(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}

	if store.received.Tx.Op != domain.TxOpDelete {
		t.Fatalf("expected delete op, got %v", store.received.Tx.Op)
	}
	if result.TxHash != "hash" || result.TxID != "01H123" {
		t.Fatalf("unexpected result: %+v", result)
	}
}

// TestDeleteAmendSkipsParentHash checks that in amend mode the tombstone
// names no parent.
func TestDeleteAmendSkipsParentHash(t *testing.T) {
	store := &fakeStore{headTx: chain.TxBlob{Bytes: []byte("head")}}
	decoder := fakes.Decoder{Tx: domain.Transaction{Op: domain.TxOpPut}}
	encoder := &fakes.Encoder{Out: []byte("encoded")}
	hasher := fakes.Hasher{Sum: "hash"}
	clock := fakes.Clock{At: time.Unix(1, 0).UTC()}
	idGen := fakes.IDs{ID: "01H123"}
	service := NewDeleteService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Encoder: encoder, Decoder: decoder, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAmend)

	_, err := service.Delete(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}

	if store.received.Tx.ParentHash != "" {
		t.Fatalf("expected empty parent hash, got %q", store.received.Tx.ParentHash)
	}
}
