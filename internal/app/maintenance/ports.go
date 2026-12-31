package maintenance

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The ports of SnapshotService. The git adapter implements the stores,
// bound to the repository the service is bound to, so none of their
// methods takes a repository path; the codecs, the clock
// and the id generator of a snapshot are the ones the composition root
// builds once per process. An implementation must be safe for the
// concurrent use its caller makes of the service.

// WriteStore appends a transaction to a stream of its repository.
type WriteStore interface {
	// PutTx writes write.TxBytes to the stream and moves its HEAD, as
	// write.HistoryMode says. It fails with domain.ErrHeadChanged when the
	// HEAD is no longer write.ExpectedStreamHead.
	PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error)
}

// SnapshotPorts are the ports of a snapshot run: the streams it visits, the
// store it reads them through and the store it writes the snapshots to,
// all bound to its repository, and what reads a stream and makes its
// snapshot (TxV3, JSON Patch, canonical JSON, the time, the id).
//
// Requires: Read walks (chain.StreamStore): a run reads only the
// transactions after each stream's newest snapshot when the walk links
// them, and the whole stream when it cannot.
// Why named fields: one git store implements the three stores, so
// positional arguments could be swapped and still compile.
type SnapshotPorts struct {
	// Streams lists the streams a run visits, in its order.
	Streams       chain.StreamLister
	Read          chain.StreamStore
	Write         WriteStore
	Canonicalizer chain.Canonicalizer
	Encoder       chain.Encoder
	Decoder       chain.Decoder
	Patcher       chain.Patcher
	Clock         chain.Clock
	IDs           chain.IDGenerator
}
