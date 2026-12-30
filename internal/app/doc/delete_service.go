package doc

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// DeleteService deletes a document by writing a tombstone: a DELETE
// transaction without payload, which reads report as ErrDocDeleted and a
// later put supersedes. The history before it stays in the stream.
//
// Concurrency: see the package comment.
type DeleteService struct {
	writer
	readStore ReadStore
	decoder   chain.Decoder
}

// NewDeleteService builds a DeleteService bound to the repository at
// repoPath, over both stores of ports, which must be bound to the same
// repository, and the codecs (encoder, decoder, hasher, clock, ids). layout
// and mode as in NewPutService.
func NewDeleteService(repoPath string, ports Ports, codecs chain.Codecs, layout domain.StreamLayout, mode domain.HistoryMode) *DeleteService {
	return &DeleteService{writer: newWriter(repoPath, ports, codecs, layout, mode), readStore: ports.Read, decoder: codecs.Decoder}
}

// Delete writes the tombstone of the document collection/docID of the
// repository the service is bound to.
//
// Guarantees: one commit appends the DELETE to the stream (chained, in
// append mode, to the head transaction it read, and stamped later than it:
// see writer.newTx) and makes that same transaction the state entry; the
// write is conditional on that head.
// Errors, in this order: those of locate; the store's when the head
// transaction cannot be read (domain.ErrDocNotFound for a document without
// a stream, as the store returns it); domain.ErrDocNotFound for an empty
// head; the
// decoder's; ErrDocDeleted when the head is a tombstone already; the id
// generator's; the encoder's; the store's write (domain.ErrHeadChanged;
// domain.ErrDurabilityUnknown, wrapped).
// Nothing is written after an error, but for domain.ErrDurabilityUnknown,
// which comes with the result of the write: the tombstone is committed, and
// only the flush that makes the commit durable failed.
// Concurrency: see the package comment.
// Why the head transaction is read, not only its hash: its operation tells
// whether the document is deleted already.
//
// Time: O(h + n) | Space: O(h + n), plus the store's two calls, where h is
// the size of the head transaction and n the length of the arguments.
func (s *DeleteService) Delete(ctx context.Context, collection, docID string) (chain.PutResult, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, nil)
	if err != nil {
		return chain.PutResult{}, err
	}
	streamPath := ref.stream()
	blob, err := s.readStore.LoadHeadTx(ctx, streamPath)
	if err != nil {
		return chain.PutResult{}, err
	}
	if len(blob.Bytes) == 0 {
		return chain.PutResult{}, domain.ErrDocNotFound
	}
	headTx, err := s.decoder.Decode(blob.Bytes)
	if err != nil {
		return chain.PutResult{}, err
	}
	if headTx.Op == domain.TxOpDelete {
		return chain.PutResult{}, ErrDocDeleted
	}
	head := s.hasher.SumHex(blob.Bytes)
	tx, err := s.newTx(ref, domain.TxOpDelete, head, headTx.Timestamp, "")
	if err != nil {
		return chain.PutResult{}, err
	}
	tombstone, err := s.seal(&tx)
	if err != nil {
		return chain.PutResult{}, err
	}
	// The tombstone is stored once: the state entry is the stream tx itself.
	return s.commit(ctx, streamPath, ref.state(), head, &tombstone, &tombstone)
}
