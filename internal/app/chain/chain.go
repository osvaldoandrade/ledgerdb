package chain

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Decoder turns the encoded bytes of a transaction into a Transaction; the
// TxV3 codec implements it.
//
// Errors: any failure to decode; decodeTx wraps it in ErrDecode.
// Concurrency: called from the goroutine that drives a Follow, an Index or
// Load; an implementation shared by several of them must allow concurrent
// calls.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Patcher applies an RFC 6902 JSON patch to a document; package jsonpatch
// implements it.
//
// Requires: Apply leaves doc and patch unchanged, since both may be shared
// with stored entries.
// Errors: any failure to apply; Replay returns it unwrapped.
// Concurrency: as Decoder.
type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

// Entry is one decoded transaction together with its content hash and the
// tree path of the file it was read from (empty when unknown).
//
// Invariants: in a chain, Hash is the content hash of the bytes Tx was
// decoded from, and the next, older entry has Tx.ParentHash as its Hash.
// Concurrency: a plain value; copies share the payloads of Tx, which no
// reader modifies.
type Entry struct {
	Hash string
	Path string
	Tx   domain.Transaction
}

// decodeTx decodes one blob and, when validate is set, checks it with
// domain.Transaction.Validate: the step Follow and Index share.
//
// Errors: ErrDecode or ErrInvalidTx, wrapped with the path and the cause by
// wrapTxErr; the transaction is the zero value with any error.
// Concurrency: as safe as decoder.
//
// Time: O(b) | Space: O(b), where b is len(data), for a linear decoder.
func decodeTx(decoder Decoder, validate bool, path string, data []byte) (domain.Transaction, error) {
	tx, err := decoder.Decode(data)
	if err != nil {
		return domain.Transaction{}, wrapTxErr(ErrDecode, path, err)
	}
	if validate {
		if err := tx.Validate(); err != nil {
			return domain.Transaction{}, wrapTxErr(ErrInvalidTx, path, err)
		}
	}
	return tx, nil
}

// wrapTxErr joins kind and cause into "<kind> <path>: <cause>", or
// "<kind>: <cause>" when the path is unknown, so that errors.Is matches both
// the kind and the cause.
//
// Concurrency: pure; safe from any goroutine.
func wrapTxErr(kind error, path string, err error) error {
	if path == "" {
		return fmt.Errorf("%w: %w", kind, err)
	}
	return fmt.Errorf("%w %s: %w", kind, path, err)
}

// cycleErr reports a chain that came back to hash, the error Follow and Index
// share.
//
// Concurrency: pure; safe from any goroutine.
func cycleErr(hash string) error {
	return fmt.Errorf("%w at %s", ErrCycle, hash)
}
