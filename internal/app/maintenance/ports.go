package maintenance

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type StreamLister interface {
	ListDocStreams(ctx context.Context, repoPath string) ([]string, error)
}

// ReadStore reads document streams. Stores that also implement
// doc.StreamWalker let the snapshot service read only the txs after the
// newest snapshot of each stream instead of the whole history.
type ReadStore interface {
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]doc.TxBlob, error)
}

type WriteStore interface {
	PutTx(ctx context.Context, write doc.TxWrite) (doc.PutResult, error)
}

type GCExecutor interface {
	RunGC(ctx context.Context, repoPath, prune string) error
}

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
