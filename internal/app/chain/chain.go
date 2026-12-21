// Package chain holds the per-document transaction chain logic shared by the
// read path, maintenance, integrity verification and disaster recovery.
//
// A stream's transactions form a singly linked list: the head is the tx the
// stream HEAD file points to and every tx names its parent by the sha256 of
// the parent's encoded bytes, back to a root without parent. Because links are
// content hashes, a chain is proven by content alone, whatever the tx files are
// called. Replay only needs the suffix of the chain that starts at the newest
// self-contained transaction (a PUT, a MERGE carrying a snapshot, or a DELETE):
// nothing older can change the document, which is what makes snapshots bound
// the cost of a read.
package chain

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Decoder turns encoded tx bytes into a transaction.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Hasher returns the content hash used for parent links (hex sha256).
type Hasher interface {
	SumHex(data []byte) string
}

// Patcher applies a JSON patch to a document.
type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

// Entry is one decoded transaction together with its content hash and the
// tree path of the file it was read from (empty when unknown).
type Entry struct {
	Hash string
	Path string
	Tx   domain.Transaction
}

// Structural errors: the stored transactions cannot be linked into a chain.
var (
	ErrDecode        = errors.New("decode tx")
	ErrInvalidTx     = errors.New("invalid tx")
	ErrDuplicateHash = errors.New("duplicate tx hash")
	ErrCycle         = errors.New("cycle detected")
	ErrMissingTx     = errors.New("missing tx")
)

// Lookup errors reported by Load.
var (
	// ErrStreamNotFound reports a stream without HEAD.
	ErrStreamNotFound = errors.New("stream not found")
	// ErrNoTxs reports a stream whose HEAD exists but holds no tx file.
	ErrNoTxs = errors.New("no tx blobs found")
	// ErrWalkUnsupported is returned by a Source that cannot walk lazily; Load
	// then reads every transaction instead.
	ErrWalkUnsupported = errors.New("lazy stream walk not supported")
)

// Replay errors: the chain links but cannot be turned into a document.
var (
	ErrPatcherRequired  = errors.New("patcher not configured")
	ErrPatchWithoutBase = errors.New("patch without base document")
	ErrMergeWithoutBase = errors.New("merge patch without base document")
	ErrPatchAfterDelete = errors.New("patch applied to a deleted document")
)

// IsStructural reports whether err means the chain itself is malformed
// (duplicate content, cycle or dangling parent link).
func IsStructural(err error) bool {
	return errors.Is(err, ErrDuplicateHash) || errors.Is(err, ErrCycle) || errors.Is(err, ErrMissingTx)
}

// decodeTx decodes one tx and, when requested, validates it. Errors wrap
// ErrDecode or ErrInvalidTx together with the underlying cause.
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

func wrapTxErr(kind error, path string, err error) error {
	if path == "" {
		return fmt.Errorf("%w: %w", kind, err)
	}
	return fmt.Errorf("%w %s: %w", kind, path, err)
}

func cycleErr(hash string) error {
	return fmt.Errorf("%w at %s", ErrCycle, hash)
}

func missingErr(hash string) error {
	return fmt.Errorf("%w %s", ErrMissingTx, hash)
}
