package doc

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The ports of the services. The git adapter (internal/infra/gitrepo)
// implements the stores; the codecs, the clock and the id generator are the
// adapters of internal/infra a composition root builds once per process. A
// store is bound to one repository, the one the services built on it are
// bound to, so no store method takes a repository path. An implementation
// must be safe for the concurrent use its caller makes of the services; the
// codecs are pure. Each service has a struct of the ports it calls, and no
// other: what a constructor takes is what its service depends on.

// WriteStore appends transactions to the document streams of its
// repository.
type WriteStore interface {
	// LoadStreamHead returns the content hash of the transaction the
	// stream's HEAD names, or "" when the stream has no HEAD, and that
	// transaction's timestamp when the name of its file tells it (see
	// chain.StreamReader): what a put, which reads no transaction, stamps
	// later than.
	LoadStreamHead(ctx context.Context, streamPath string) (hash string, at int64, err error)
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

// GetPorts are the ports of GetService.
type GetPorts struct {
	Read    ReadStore
	Decoder chain.Decoder
	// Patcher replays the patches of a stream whose state entry cannot
	// answer; nil: such a document cannot be rebuilt.
	Patcher chain.Patcher
}

// LogPorts are the ports of LogService.
type LogPorts struct {
	Read    ReadStore
	Decoder chain.Decoder
}

// PutPorts are the ports of PutService: the store it writes through and
// what makes its transaction (canonical JSON, TxV3, the time, the id).
type PutPorts struct {
	Write         WriteStore
	Canonicalizer chain.Canonicalizer
	Encoder       chain.Encoder
	Clock         chain.Clock
	IDs           chain.IDGenerator
}

// DeletePorts are the ports of DeleteService: both stores, bound to one
// repository, the decoder of the head it reads and what makes its
// tombstone.
//
// Why named fields, here and in the other structs: one git store implements
// both stores, so positional arguments could be swapped and still compile.
type DeletePorts struct {
	Read    ReadStore
	Write   WriteStore
	Decoder chain.Decoder
	Encoder chain.Encoder
	Clock   chain.Clock
	IDs     chain.IDGenerator
}

// PatchPorts are the ports of PatchService: both stores, bound to one
// repository, the codecs that read the current document and apply the
// patch, and what makes its transactions.
type PatchPorts struct {
	Read          ReadStore
	Write         WriteStore
	Canonicalizer chain.Canonicalizer
	Encoder       chain.Encoder
	Decoder       chain.Decoder
	// Patcher applies the patch; nil: every patch fails with
	// ErrPatchUnsupported.
	Patcher chain.Patcher
	Clock   chain.Clock
	IDs     chain.IDGenerator
}

// RevertPorts are the ports of RevertService, those of a patch: a revert
// reads and replays the stream, and writes through a put or a delete.
type RevertPorts PatchPorts

// Options are the optional ports of the writes that validate what they
// store (put, patch, revert).
type Options struct {
	// Schema validates the document a write stores against the schema of a
	// collection that enforces one; nil validates nothing and records no
	// schema version.
	Schema DocumentValidator
}
