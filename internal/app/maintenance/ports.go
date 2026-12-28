package maintenance

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of SnapshotService and GCService, and the clock every service of
// the package reads. The git adapter implements the stores and the executor,
// internal/infra the codecs, internal/platform the clock. The stores and the
// executor are bound to the repository the service is bound to, so none of
// their methods takes a repository path. An implementation must be safe for
// the concurrent use its caller makes of the service.

// StreamLister lists the document streams of its repository.
type StreamLister interface {
	// ListDocStreams returns the path of every document stream on the main
	// branch (e.g. "documents/users/DOC_<hash>"); a snapshot run visits them
	// in this order. An empty repository has none.
	ListDocStreams(ctx context.Context) ([]string, error)
}

// ReadStore reads the document streams of its repository. It is the store
// doc.NewChainSource reads a chain from; a store that also implements
// doc.StreamWalker lets a snapshot run read only the transactions after each
// stream's newest snapshot instead of its whole history.
type ReadStore interface {
	// LoadStreamHead returns the content hash of the transaction the stream's
	// HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// LoadStreamTxs returns every transaction file of the stream.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error)
}

// WriteStore appends a transaction to a stream of its repository.
type WriteStore interface {
	// PutTx writes write.TxBytes to the stream and moves its HEAD. It fails
	// with domain.ErrHeadChanged when the HEAD is no longer
	// write.ExpectedStreamHead.
	PutTx(ctx context.Context, write doc.TxWrite) (doc.PutResult, error)
}

// GCExecutor runs `git gc` on its repository.
type GCExecutor interface {
	// RunGC runs git gc while holding the repository lock exclusively. A
	// blank prune keeps git's default expiry of unreachable objects.
	RunGC(ctx context.Context, prune string) error
}

// Canonicalizer turns a JSON document into canonical JSON, the form every
// stored document takes.
type Canonicalizer interface {
	Canonicalize(ctx context.Context, input []byte) ([]byte, error)
}

// Encoder turns a transaction into its stored bytes (TxV3).
type Encoder interface {
	Encode(tx domain.Transaction) ([]byte, error)
}

// Decoder turns stored bytes back into a transaction.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Patcher applies a JSON patch to a document.
type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

// Hasher returns the content hash that links a transaction to its parent
// (hex SHA-256).
type Hasher interface {
	SumHex(data []byte) string
}

// Clock reports the current time; tests inject a fixed or scripted one.
type Clock interface {
	Now() time.Time
}

// IDGenerator returns a new transaction id (a ULID).
type IDGenerator interface {
	NewID() (string, error)
}
