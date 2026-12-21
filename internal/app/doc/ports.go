package doc

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type Canonicalizer interface {
	Canonicalize(ctx context.Context, input []byte) ([]byte, error)
}

type Encoder interface {
	Encode(tx domain.Transaction) ([]byte, error)
}

type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

type Hasher interface {
	SumHex(data []byte) string
}

type Clock interface {
	Now() time.Time
}

type IDGenerator interface {
	NewID() (string, error)
}

type WriteStore interface {
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	PutTx(ctx context.Context, write TxWrite) (PutResult, error)
}

type ReadStore interface {
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	LoadHeadTx(ctx context.Context, repoPath, streamPath string) (TxBlob, error)
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]TxBlob, error)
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
	// back into the store. A stream without HEAD returns ErrDocNotFound.
	WalkStreamTxs(ctx context.Context, repoPath, streamPath string, opts WalkOptions, fn func(blob TxBlob) (stop bool, err error)) error
}

// WalkOptions selects where StreamWalker.WalkStreamTxs starts.
type WalkOptions struct {
	// From is the base name of the tx file to start at (as found under the
	// stream's tx/ directory). Empty starts at the HEAD target.
	From string
}
