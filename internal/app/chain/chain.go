// Package chain is the kernel the use cases of documents share: the
// stored-transaction vocabulary (stream.go: the files of a stream, the write
// of its next transaction and the ports that read streams), the codecs that
// make and read transactions (codecs.go), the issues of the use cases that
// check every stream (issue.go), and the per-document transaction chain
// logic of the read path, maintenance, integrity verification and history
// truncation.
//
// A stream's transactions form a singly linked list: the head is the tx the
// stream HEAD file points to and every tx names its parent by the sha256 of
// the parent's encoded bytes, back to a root without parent. Because links are
// content hashes, a chain is proven by content alone, whatever the tx files are
// called. Replay only needs the suffix of the chain that starts at the newest
// self-contained transaction (a PUT, a MERGE carrying a snapshot, or a DELETE):
// nothing older can change the document, which is what makes snapshots bound
// the cost of a read.
//
// A chain is built in one of two ways. Follow links blobs as a lazy walk
// delivers them, newest first, and stops as soon as the chain is resolved;
// Index decodes every blob of the stream and links from any head. Load tries
// the first and falls back to the second, and both give the same entries.
// Rehydrate and Replay then turn a chain into the document.
//
// Invariants: the package does no I/O of its own. It reaches storage through
// Source and the codecs through Decoder, Hasher and Patcher, the ports it
// declares; every error text it builds is pinned by the characterization
// tests, because issue reports and the CLI print them.
// Concurrency: the functions keep no state; a Follow or an Index belongs to
// one goroutine at a time.
// Why the vocabulary lives here: the document, maintenance, integrity and
// truncate use cases all read streams and link their chains, and none of
// them may depend on another use case for the types it shares with the git
// adapter.
package chain

import (
	"context"
	"errors"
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

// Hasher returns the content hash used for parent links: the lower-case hex
// SHA-256 of data. Package hash implements it.
//
// Invariants: the same bytes always give the same hash; linking relies on
// it.
// Concurrency: as Decoder.
type Hasher interface {
	SumHex(data []byte) string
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

// Structural errors: the stored transactions cannot be linked into a chain.
// Each is returned wrapped with what it is about: "decode tx <path>: <cause>",
// "invalid tx <path>: <cause>" (the path is left out when unknown),
// "duplicate tx hash <hash>", "cycle detected at <hash>" and
// "missing tx <hash>". Real SHA-256 links cannot form a cycle; only damaged
// or forged data can.
var (
	ErrDecode        = errors.New("decode tx")
	ErrInvalidTx     = errors.New("invalid tx")
	ErrDuplicateHash = errors.New("duplicate tx hash")
	ErrCycle         = errors.New("cycle detected")
	ErrMissingTx     = errors.New("missing tx")
)

// Lookup errors: what Load and its Source report about a stream, unwrapped.
var (
	// ErrStreamNotFound reports a stream without HEAD.
	ErrStreamNotFound = errors.New("stream not found")
	// ErrNoTxs reports a stream whose HEAD exists but holds no tx file, and
	// an empty chain given to Rehydrate or Replay.
	ErrNoTxs = errors.New("no tx blobs found")
	// ErrWalkUnsupported is the answer of a walk, a Source's or a
	// StreamWalker's, that cannot walk lazily: it delivered nothing, and
	// every reader that walks then reads the whole stream instead, by the
	// one rule of Follow.Linked. No production store returns it: every
	// store walks (StreamStore), and NewStreamSource always walks. It stays
	// because the tests' sources and stores return it, and the full read
	// they pin is the one a walk that cannot link the chain takes.
	ErrWalkUnsupported = errors.New("lazy stream walk not supported")
)

// Replay errors: the chain links but cannot be turned into a document.
// ErrPatcherRequired is returned unwrapped; the others name the transaction
// at fault when its hash is known (see replayErr). No composition root
// replays without a patcher, so only the tests reach ErrPatcherRequired; it
// stays because they pin it and the texts the document use cases build on
// it.
var (
	ErrPatcherRequired  = errors.New("patcher not configured")
	ErrPatchWithoutBase = errors.New("patch without base document")
	ErrMergeWithoutBase = errors.New("merge patch without base document")
	ErrPatchAfterDelete = errors.New("patch applied to a deleted document")
)

// IsStructural reports whether err means the chain itself is malformed: a
// duplicate, a cycle or a dangling parent, bare or wrapped. IssueOf uses it
// to tell a "chain_invalid" issue from a "tx_read" one.
//
// Concurrency: pure; safe from any goroutine.
func IsStructural(err error) bool {
	return errors.Is(err, ErrDuplicateHash) || errors.Is(err, ErrCycle) || errors.Is(err, ErrMissingTx)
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
