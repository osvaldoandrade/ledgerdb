package doc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestDeleteRequiresCollection checks that a delete with a blank collection
// fails with ErrCollectionRequired.
func TestDeleteRequiresCollection(t *testing.T) {
	service := NewDeleteService("repo", &fakeStore{}, &fakeStore{}, &fakeEncoder{}, fakeDecoder{}, fakeHasher{}, fakeClock{}, fakeIDGen{}, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), " ", "doc")
	if !errors.Is(err, ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestDeleteRejectsInvalidCollection checks that a collection name that is
// not one portable path component fails with ErrInvalidCollection.
func TestDeleteRejectsInvalidCollection(t *testing.T) {
	service := NewDeleteService("repo", &fakeStore{}, &fakeStore{}, &fakeEncoder{}, fakeDecoder{}, fakeHasher{}, fakeClock{}, fakeIDGen{}, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), "users/..", "doc")
	if !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("expected ErrInvalidCollection, got %v", err)
	}
}

// TestDeleteRequiresDocID checks that a delete with a blank document id fails
// with ErrDocIDRequired.
func TestDeleteRequiresDocID(t *testing.T) {
	service := NewDeleteService("repo", &fakeStore{}, &fakeStore{}, &fakeEncoder{}, fakeDecoder{}, fakeHasher{}, fakeClock{}, fakeIDGen{}, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	_, err := service.Delete(context.Background(), "users", " ")
	if !errors.Is(err, ErrDocIDRequired) {
		t.Fatalf("expected ErrDocIDRequired, got %v", err)
	}
}

// TestDeleteReturnsErrDocDeleted checks that deleting a document whose head
// is a tombstone already fails with ErrDocDeleted instead of writing a second
// tombstone.
func TestDeleteReturnsErrDocDeleted(t *testing.T) {
	store := &fakeStore{headTx: TxBlob{Bytes: []byte("head")}}
	decoder := fakeDecoder{tx: domain.Transaction{Op: domain.TxOpDelete}}
	service := NewDeleteService("repo", store, store, &fakeEncoder{}, decoder, fakeHasher{}, fakeClock{}, fakeIDGen{}, domain.StreamLayoutFlat, domain.HistoryModeAppend)

	_, err := service.Delete(context.Background(), "users", "doc")
	if !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}

// TestDeleteWritesTx checks that a delete hands the store a DELETE
// transaction and reports the hash and id the service computed, since the
// store returned none.
func TestDeleteWritesTx(t *testing.T) {
	store := &fakeStore{headTx: TxBlob{Bytes: []byte("head")}}
	decoder := fakeDecoder{tx: domain.Transaction{Op: domain.TxOpPut}}
	encoder := &fakeEncoder{out: []byte("encoded")}
	hasher := fakeHasher{sum: "hash"}
	clock := fakeClock{now: time.Unix(1, 0).UTC()}
	idGen := fakeIDGen{id: "01H123"}
	service := NewDeleteService("repo", store, store, encoder, decoder, hasher, clock, idGen, domain.StreamLayoutFlat, domain.HistoryModeAppend)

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
	store := &fakeStore{headTx: TxBlob{Bytes: []byte("head")}}
	decoder := fakeDecoder{tx: domain.Transaction{Op: domain.TxOpPut}}
	encoder := &fakeEncoder{out: []byte("encoded")}
	hasher := fakeHasher{sum: "hash"}
	clock := fakeClock{now: time.Unix(1, 0).UTC()}
	idGen := fakeIDGen{id: "01H123"}
	service := NewDeleteService("repo", store, store, encoder, decoder, hasher, clock, idGen, domain.StreamLayoutFlat, domain.HistoryModeAmend)

	_, err := service.Delete(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}

	if store.received.Tx.ParentHash != "" {
		t.Fatalf("expected empty parent hash, got %q", store.received.Tx.ParentHash)
	}
}
