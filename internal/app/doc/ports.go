package doc

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of the services. The git adapter (internal/infra/gitrepo)
// implements the stores, internal/infra the codecs and the id generator,
// internal/platform the clock. A store is bound to one repository, the one
// the services built on it are bound to, so no store method takes a
// repository path. An implementation must be safe for the concurrent use
// its caller makes of the services; the codecs are pure.

// Canonicalizer turns JSON into canonical JSON (RFC 8785 member order,
// numbers kept as written), the form every stored document and patch takes.
type Canonicalizer interface {
	// Canonicalize returns the canonical form of input; it fails on input
	// that is not one valid JSON value, and with ctx.Err() when ctx ends.
	Canonicalize(ctx context.Context, input []byte) ([]byte, error)
}

// Encoder turns a transaction into its stored bytes (TxV3). It is
// deterministic: one transaction always gives the same bytes, so they hash
// the same.
type Encoder interface {
	// Encode fails on a transaction that domain.Transaction.Validate
	// rejects.
	Encode(tx domain.Transaction) ([]byte, error)
}

// Decoder turns stored bytes back into a transaction. It does not run
// domain.Transaction.Validate, so a document stays readable as long as its
// chain links; each reader decides what a damaged transaction means.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Patcher applies a JSON Patch (RFC 6902) to a JSON document.
type Patcher interface {
	// Apply returns doc with patch applied; it fails on a malformed patch,
	// an operation that does not apply (a missing path, a failed test), and
	// with ctx.Err() when ctx ends.
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

// Hasher returns the content hash that names a transaction and links it to
// its parent (hex SHA-256).
type Hasher interface {
	SumHex(data []byte) string
}

// Clock reports the current time, the timestamp of a new transaction; tests
// inject a fixed or scripted one.
type Clock interface {
	Now() time.Time
}

// IDGenerator returns a new transaction id (a ULID).
type IDGenerator interface {
	NewID() (string, error)
}

// WriteStore appends transactions to the document streams of its
// repository.
type WriteStore interface {
	// LoadStreamHead returns the content hash of the transaction the
	// stream's HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// PutTx writes write in one commit: write.TxBytes becomes the stream's
	// head and write.StateTxBytes its state entry. It fails with
	// domain.ErrHeadChanged when the stream's head is no longer
	// write.ExpectedStreamHead (or, in append mode, write.Tx.ParentHash),
	// and returns the commit, with the transaction's hash and id when the
	// store knows them.
	PutTx(ctx context.Context, write TxWrite) (PutResult, error)
}

// ReadStore reads the document streams and state entries of its
// repository.
type ReadStore interface {
	// LoadStreamHead returns the content hash of the transaction the
	// stream's HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// LoadHeadTx returns the transaction the HEAD of streamPath names, a
	// stream or a state entry alike; ErrDocNotFound when there is none.
	LoadHeadTx(ctx context.Context, streamPath string) (TxBlob, error)
	// LoadStreamTxs returns every transaction file of the stream in the
	// store's order (callers link them by content hash, not by order);
	// ErrDocNotFound when the stream does not exist.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]TxBlob, error)
}

// StreamWalker is an optional ReadStore capability: read a stream newest
// first inside one repository acquisition and stop as soon as the caller has
// what it needs. Services detect it with a type assertion and fall back to
// LoadStreamHead + LoadStreamTxs when a store does not provide it, so plain
// stores and test fakes keep working (only slower).
type StreamWalker interface {
	// WalkStreamTxs calls fn with the stream's tx blobs until fn returns
	// stop=true or an error, or the blobs run out.
	//
	// Order: with opts.From empty, the first blob is the tx the stream HEAD
	// points to, followed by every other tx file newest name first (names are
	// "<unix-nanos>_<op>.txpb"; non-numeric names sort as oldest). With
	// opts.From set, the first blob is that file and only older names follow;
	// nothing is visited when it does not exist.
	//
	// Names only order the walk: callers must link blobs by content hash and
	// fall back to a full load when the walk cannot prove the chain (writer
	// clock skew can put a parent out of place).
	//
	// fn runs while the store holds the repository handle: it must not call
	// back into the store. A stream without HEAD returns ErrDocNotFound; an
	// error of fn is returned as it is.
	WalkStreamTxs(ctx context.Context, streamPath string, opts WalkOptions, fn func(blob TxBlob) (stop bool, err error)) error
}

// WalkOptions selects where StreamWalker.WalkStreamTxs starts.
type WalkOptions struct {
	// From is the base name of the tx file to start at (as found under the
	// stream's tx/ directory). Empty starts at the HEAD target.
	From string
}
