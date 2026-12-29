package inspect

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// BlobReader reads one git object of the repository it is bound to as blob
// bytes; the git adapter's store implements it.
//
// Errors: ErrBlobNotFound when no blob has that id, ErrInvalidHash for a
// malformed id, the context's error, or the adapter's own; InspectBlob
// returns them unchanged.
// Concurrency: Service calls it from the caller's goroutine; an
// implementation shared by concurrent calls must allow that.
type BlobReader interface {
	ReadBlob(ctx context.Context, objectHash string) ([]byte, error)
}

// Decoder turns the bytes of a stored transaction into a Transaction; the
// TxV3 codec implements it.
//
// Errors: any failure to decode; InspectBlob wraps it as "decode tx: ...".
// Concurrency: as BlobReader.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Hasher returns the lower-case hex SHA-256 of data, the hash a child
// transaction names as its parent; package hash implements it.
//
// Concurrency: as BlobReader.
type Hasher interface {
	SumHex(data []byte) string
}
