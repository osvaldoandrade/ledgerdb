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

// fakeStore is a ReadStore and a WriteStore that answers from its fields,
// for the unit tests of the services: LoadStreamHead returns head,
// LoadHeadTx headTx (for a stream and a state entry alike), LoadStreamTxs
// txs, and no read fails. PutTx keeps the write in received and returns an
// empty result, so the service fills in the tx hash and id itself. Its walk
// visits nothing, so the services read a stream through LoadStreamTxs.
//
// A test sets only the answers its service reads; a field left zero reads
// as nothing stored (no head, an empty head tx, no tx file).
// Concurrency: PutTx writes received without a lock; each test builds its
// own store and uses it from one goroutine.
// Why it never fails, unlike charStore: no unit test needs a failing store;
// the characterization tests script store failures through charStore.
type fakeStore struct {
	head     string
	headTx   chain.TxBlob
	txs      []chain.TxBlob
	received chain.TxWrite
}

// LoadStreamHead returns the scripted head hash, whatever stream is asked.
func (f *fakeStore) LoadStreamHead(context.Context, string) (string, error) {
	return f.head, nil
}

// LoadHeadTx returns the scripted head tx, whatever path is asked.
func (f *fakeStore) LoadHeadTx(context.Context, string) (chain.TxBlob, error) {
	return f.headTx, nil
}

// LoadStreamTxs returns the scripted tx files, whatever stream is asked.
func (f *fakeStore) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) {
	return f.txs, nil
}

// WalkStreamTxs visits nothing and returns nil, whatever stream is asked,
// so the services fall back to LoadStreamHead and LoadStreamTxs.
func (f *fakeStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// PutTx keeps write in received and succeeds with an empty result.
func (f *fakeStore) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	f.received = write
	return chain.PutResult{}, nil
}

// fakeCanonicalizer returns out whatever the input, so a test can tell the
// canonicalizer's output from the caller's payload in what is stored.
type fakeCanonicalizer struct {
	out []byte
}

// Canonicalize returns the scripted output.
func (f fakeCanonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	return f.out, nil
}

// fakeEncoder encodes every transaction as out and keeps the last one it
// was given in tx, so a test can read the transaction the service built.
//
// Concurrency: Encode writes tx without a lock; one goroutine per encoder.
type fakeEncoder struct {
	out []byte
	tx  domain.Transaction
}

// Encode keeps tx and returns the scripted bytes.
func (f *fakeEncoder) Encode(tx domain.Transaction) ([]byte, error) {
	f.tx = tx
	return f.out, nil
}

// fakeHasher hashes any bytes to sum, so a test knows the hash a service
// reports without computing a SHA-256.
type fakeHasher struct {
	sum string
}

// SumHex returns the scripted sum.
func (f fakeHasher) SumHex(data []byte) string {
	return f.sum
}

// fakeClock is a chain.Clock stopped at now.
type fakeClock struct {
	now time.Time
}

// Now returns the scripted time.
func (f fakeClock) Now() time.Time {
	return f.now
}

// fakeIDGen returns id and err from every call; the write characterization
// tests set err to make the id generator fail.
type fakeIDGen struct {
	id  string
	err error
}

// NewID returns the scripted id and error.
func (f fakeIDGen) NewID() (string, error) {
	return f.id, f.err
}

// TestPutRequiresCollection checks that a put with a blank collection fails
// with domain.ErrCollectionRequired, which the CLI reports as invalid input.
func TestPutRequiresCollection(t *testing.T) {
	service := NewPutService("repo", Ports{Write: &fakeStore{}},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{}, Encoder: &fakeEncoder{}, Hasher: fakeHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})
	_, err := service.Put(context.Background(), " ", "doc", []byte(`{}`))
	if !errors.Is(err, domain.ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestPutRejectsInvalidCollection checks that a collection name that is not
// one portable path component fails with domain.ErrInvalidCollectionName:
// the name becomes a directory of the repository, so a name like "users/.."
// must not reach the store.
func TestPutRejectsInvalidCollection(t *testing.T) {
	service := NewPutService("repo", Ports{Write: &fakeStore{}},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{}, Encoder: &fakeEncoder{}, Hasher: fakeHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})
	_, err := service.Put(context.Background(), "users/..", "doc", []byte(`{}`))
	if !errors.Is(err, domain.ErrInvalidCollectionName) {
		t.Fatalf("expected ErrInvalidCollectionName, got %v", err)
	}
}

// TestPutRequiresDocID checks that a put with a blank document id fails with
// domain.ErrDocIDRequired.
func TestPutRequiresDocID(t *testing.T) {
	service := NewPutService("repo", Ports{Write: &fakeStore{}},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{}, Encoder: &fakeEncoder{}, Hasher: fakeHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})
	_, err := service.Put(context.Background(), "users", " ", []byte(`{}`))
	if !errors.Is(err, domain.ErrDocIDRequired) {
		t.Fatalf("expected ErrDocIDRequired, got %v", err)
	}
}

// TestPutRequiresPayload checks that a put without a document fails with
// domain.ErrMissingPayload instead of storing an empty one.
func TestPutRequiresPayload(t *testing.T) {
	service := NewPutService("repo", Ports{Write: &fakeStore{}},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{}, Encoder: &fakeEncoder{}, Hasher: fakeHasher{}, Clock: fakeClock{}, IDs: fakeIDGen{}},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})
	_, err := service.Put(context.Background(), "users", "doc", nil)
	if !errors.Is(err, domain.ErrMissingPayload) {
		t.Fatalf("expected ErrMissingPayload, got %v", err)
	}
}

// TestPutBuildsTxAndWrites checks the write of a put in append mode: the
// transaction chains to the head the store reported and carries the
// canonicalizer's output and the generated id; the write carries the
// encoder's bytes and the hasher's sum; and the result reports that hash and
// id, which the service fills in because the store returned none.
func TestPutBuildsTxAndWrites(t *testing.T) {
	store := &fakeStore{head: "parent"}
	canonical := []byte(`{"a":1}`)
	encoder := &fakeEncoder{out: []byte("encoded")}
	hasher := fakeHasher{sum: "hash"}
	clock := fakeClock{now: time.Unix(1, 2).UTC()}
	idGen := fakeIDGen{id: "01H123"}
	service := NewPutService("repo", Ports{Write: store},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{out: canonical}, Encoder: encoder, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAppend, Options{})

	result, err := service.Put(context.Background(), "users", "doc1", []byte(`{"b":2}`))
	if err != nil {
		t.Fatalf("Put returned error: %v", err)
	}

	if store.received.Tx.ParentHash != "parent" {
		t.Fatalf("expected parent hash %q, got %q", "parent", store.received.Tx.ParentHash)
	}
	if !bytes.Equal(store.received.Tx.Snapshot, canonical) {
		t.Fatalf("expected canonical payload")
	}
	if store.received.Tx.TxID != "01H123" {
		t.Fatalf("expected tx id %q, got %q", "01H123", store.received.Tx.TxID)
	}

	if store.received.TxHash != "hash" {
		t.Fatalf("expected tx hash %q, got %q", "hash", store.received.TxHash)
	}
	if !bytes.Equal(store.received.TxBytes, []byte("encoded")) {
		t.Fatalf("expected encoded tx bytes")
	}
	if result.TxHash != "hash" {
		t.Fatalf("expected result hash %q, got %q", "hash", result.TxHash)
	}
	if result.TxID != "01H123" {
		t.Fatalf("expected result tx id %q, got %q", "01H123", result.TxID)
	}
}

// TestPutAmendSkipsParentHash checks that in amend mode the transaction names
// no parent although the stream has a head: amend keeps only the newest
// transaction, so there is nothing to chain to.
func TestPutAmendSkipsParentHash(t *testing.T) {
	store := &fakeStore{head: "parent"}
	canonical := []byte(`{"a":1}`)
	encoder := &fakeEncoder{out: []byte("encoded")}
	hasher := fakeHasher{sum: "hash"}
	clock := fakeClock{now: time.Unix(1, 2).UTC()}
	idGen := fakeIDGen{id: "01H123"}
	service := NewPutService("repo", Ports{Write: store},
		chain.Codecs{Canonicalizer: fakeCanonicalizer{out: canonical}, Encoder: encoder, Hasher: hasher, Clock: clock, IDs: idGen},
		domain.StreamLayoutFlat, domain.HistoryModeAmend, Options{})

	_, err := service.Put(context.Background(), "users", "doc1", []byte(`{"b":2}`))
	if err != nil {
		t.Fatalf("Put returned error: %v", err)
	}

	if encoder.tx.ParentHash != "" {
		t.Fatalf("expected empty parent hash, got %q", encoder.tx.ParentHash)
	}
}
