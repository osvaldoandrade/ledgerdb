package doc

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The ports of the services. The git adapter (internal/infra/gitrepo)
// implements the stores; the codecs, the clock and the id generator come in
// a chain.Codecs that the composition root builds once per process. A store
// is bound to one repository, the one the services built on it are bound
// to, so no store method takes a repository path. An implementation must be
// safe for the concurrent use its caller makes of the services; the codecs
// are pure.

// WriteStore appends transactions to the document streams of its
// repository.
type WriteStore interface {
	// LoadStreamHead returns the content hash of the transaction the
	// stream's HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// PutTx writes write in one commit: write.TxBytes becomes the stream's
	// head and write.StateTxBytes its state entry, as write.HistoryMode
	// says. It fails with domain.ErrHeadChanged when the stream's head is no
	// longer write.ExpectedStreamHead (or, in append mode,
	// write.Tx.ParentHash), and returns the commit, with the transaction's
	// hash and id when the store knows them.
	PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error)
}

// ReadStore reads the document streams and state entries of its
// repository: what chain.Load reads a stream through, the lazy walk
// included, and the transaction a HEAD names.
//
// Requires: WalkStreamTxs walks as chain.StreamWalker says. The services
// try the walk first and read the whole stream only when the walk did not
// link the chain they need (chain.Follow.Linked is the one rule: a walk
// that delivers nothing, or answers chain.ErrWalkUnsupported, is read in
// full, and a walk that fails is not), so a store that cannot walk is still
// correct, only slower. Two answers depend on which of the two served them:
// a log page resumed from a cursor (LogService.LogPaginated) and a revert
// by a tx id that a second transaction carries (RevertService.Revert).
type ReadStore interface {
	chain.StreamStore
	// LoadHeadTx returns the transaction the HEAD of streamPath names, a
	// stream or a state entry alike; domain.ErrDocNotFound when there is
	// none.
	LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error)
}

// Ports are the stores the services are built on, both bound to the
// repository of the service: Write is what the writes go through, Read what
// the reads, and the reads of the writes, go through. A read service (get,
// log) uses only Read, a put only Write.
//
// Why named fields: one git store implements both, so two positional
// arguments could be swapped and still compile.
type Ports struct {
	Read  ReadStore
	Write WriteStore
}

// Options are the optional ports of the writes that validate what they
// store (put, patch, revert).
type Options struct {
	// Schema validates the document a write stores against the schema of a
	// collection that enforces one; nil validates nothing and records no
	// schema version.
	Schema SchemaValidator
}
