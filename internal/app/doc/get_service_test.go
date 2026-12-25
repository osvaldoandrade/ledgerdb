package doc

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeDecoder decodes any bytes into tx, or fails with err when it is set.
// The unit tests script the transaction a read or a delete finds; the
// characterization tests make a decode fail, or hand the services a
// transaction the TxV3 codec would refuse to write (a PUT without a
// snapshot).
type fakeDecoder struct {
	tx  domain.Transaction
	err error
}

// Decode returns the scripted error, or else the scripted transaction.
func (f fakeDecoder) Decode(data []byte) (domain.Transaction, error) {
	if f.err != nil {
		return domain.Transaction{}, f.err
	}
	return f.tx, nil
}

// fakePatcher fails every patch with err. The get tests never replay a
// patch, so there it only fills the port (with err nil it would return no
// document); the patch characterization tests set err to make the patcher
// fail, with an error of their own or with a context's.
type fakePatcher struct {
	err error
}

// Apply returns the scripted error and no document.
func (f fakePatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	return nil, f.err
}

// TestGetRequiresCollection checks that a get with a blank collection fails
// with ErrCollectionRequired.
func TestGetRequiresCollection(t *testing.T) {
	service := NewGetService(&fakeStore{}, fakeDecoder{}, fakeHasher{}, fakePatcher{}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), "repo", " ", "doc")
	if !errors.Is(err, ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestGetRejectsInvalidCollection checks that a collection name that is not
// one portable path component fails with ErrInvalidCollection.
func TestGetRejectsInvalidCollection(t *testing.T) {
	service := NewGetService(&fakeStore{}, fakeDecoder{}, fakeHasher{}, fakePatcher{}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), "repo", "users/..", "doc")
	if !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("expected ErrInvalidCollection, got %v", err)
	}
}

// TestGetRequiresDocID checks that a get with a blank document id fails with
// ErrDocIDRequired.
func TestGetRequiresDocID(t *testing.T) {
	service := NewGetService(&fakeStore{}, fakeDecoder{}, fakeHasher{}, fakePatcher{}, domain.StreamLayoutFlat)
	_, err := service.Get(context.Background(), "repo", "users", " ")
	if !errors.Is(err, ErrDocIDRequired) {
		t.Fatalf("expected ErrDocIDRequired, got %v", err)
	}
}

// TestGetReturnsPayload checks a document without a state entry, rebuilt
// from its stream: payload, tx id and operation are those of the stream head,
// and the hash is the head's.
func TestGetReturnsPayload(t *testing.T) {
	store := &fakeStore{
		head: "hash1",
		txs:  []TxBlob{{Bytes: []byte("tx")}},
	}
	decoder := fakeDecoder{
		tx: domain.Transaction{
			TxID:     "01H123",
			Op:       domain.TxOpPut,
			Snapshot: []byte(`{"a":1}`),
		},
	}
	service := NewGetService(store, decoder, fakeHasher{sum: "hash1"}, fakePatcher{}, domain.StreamLayoutFlat)

	result, err := service.Get(context.Background(), "repo", "users", "doc")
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
		txs:  []TxBlob{{Bytes: []byte("tx")}},
	}
	decoder := fakeDecoder{tx: domain.Transaction{Op: domain.TxOpDelete}}
	service := NewGetService(store, decoder, fakeHasher{sum: "hash1"}, fakePatcher{}, domain.StreamLayoutFlat)

	_, err := service.Get(context.Background(), "repo", "users", "doc")
	if !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}
