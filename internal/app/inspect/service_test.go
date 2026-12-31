package inspect

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// fakeReader is a BlobReader that returns data for any object. Unlike
// charReader it records nothing: these tests only look at the result. The
// decoder beside it is fakes.Decoder.
type fakeReader struct {
	data []byte
}

// ReadBlob returns the scripted bytes.
func (f fakeReader) ReadBlob(ctx context.Context, objectHash string) ([]byte, error) {
	return f.data, nil
}

// TestInspectRequiresHash checks that a blank object id fails with
// ErrHashRequired, which the CLI reports as invalid input.
func TestInspectRequiresHash(t *testing.T) {
	service := NewService("repo", fakeReader{}, fakes.Decoder{})
	_, err := service.InspectBlob(context.Background(), " ")
	if !errors.Is(err, ErrHashRequired) {
		t.Fatalf("expected ErrHashRequired, got %v", err)
	}
}

// TestInspectRejectsInvalidHash checks that an object id that is not 40
// hexadecimal digits fails with ErrInvalidHash.
func TestInspectRejectsInvalidHash(t *testing.T) {
	service := NewService("repo", fakeReader{}, fakes.Decoder{})
	_, err := service.InspectBlob(context.Background(), "nope")
	if !errors.Is(err, ErrInvalidHash) {
		t.Fatalf("expected ErrInvalidHash, got %v", err)
	}
}

// TestInspectReadsAndDecodes checks that InspectBlob returns the object id
// it was given, the hash of the blob as the tx hash, and the decoded
// transaction.
func TestInspectReadsAndDecodes(t *testing.T) {
	tx := domain.Transaction{TxID: "01HINSPECT", Op: domain.TxOpPut}
	service := NewService("repo", fakeReader{data: []byte("tx")}, fakes.Decoder{Tx: tx})

	result, err := service.InspectBlob(context.Background(), "8ab686eafeb1f44702738c8b0f24f2567c36da6d")
	if err != nil {
		t.Fatalf("InspectBlob returned error: %v", err)
	}
	if result.ObjectHash != "8ab686eafeb1f44702738c8b0f24f2567c36da6d" {
		t.Fatalf("unexpected object hash: %s", result.ObjectHash)
	}
	if result.TxHash != domain.TxHash([]byte("tx")) {
		t.Fatalf("unexpected tx hash: %s", result.TxHash)
	}
	if result.Tx.TxID != "01HINSPECT" {
		t.Fatalf("unexpected tx id: %s", result.Tx.TxID)
	}
}
