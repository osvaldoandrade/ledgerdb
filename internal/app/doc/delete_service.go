package doc

import (
	"context"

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
	decoder   Decoder
}

// NewDeleteService builds a DeleteService bound to the repository at
// repoPath, over its ports; both stores must be bound to the same
// repository. layout and historyMode as in NewPutService.
func NewDeleteService(repoPath string, writeStore WriteStore, readStore ReadStore, encoder Encoder, decoder Decoder, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *DeleteService {
	return &DeleteService{writer: newWriter(repoPath, writeStore, encoder, hasher, clock, idGen, layout, historyMode), readStore: readStore, decoder: decoder}
}

// Delete writes the tombstone of the document collection/docID of the
// repository the service is bound to.
//
// Guarantees: one commit appends the DELETE to the stream (chained, in
// append mode, to the head transaction it read) and makes that same
// transaction the state entry; the write is conditional on that head.
// Errors, in this order: those of locate; the store's when the head
// transaction cannot be read (ErrDocNotFound for a document without a
// stream, as the store returns it); ErrDocNotFound for an empty head; the
// decoder's; ErrDocDeleted when the head is a tombstone already; the id
// generator's; the encoder's; the store's write (domain.ErrHeadChanged).
// Nothing is written after an error.
// Concurrency: see the package comment.
// Why the head transaction is read, not only its hash: its operation tells
// whether the document is deleted already.
//
// Time: O(h + n) | Space: O(h + n), plus the store's two calls, where h is
// the size of the head transaction and n the length of the arguments.
func (s *DeleteService) Delete(ctx context.Context, collection, docID string) (PutResult, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, nil)
	if err != nil {
		return PutResult{}, err
	}
	streamPath := ref.stream()
	blob, err := s.readStore.LoadHeadTx(ctx, streamPath)
	if err != nil {
		return PutResult{}, err
	}
	if len(blob.Bytes) == 0 {
		return PutResult{}, ErrDocNotFound
	}
	headTx, err := s.decoder.Decode(blob.Bytes)
	if err != nil {
		return PutResult{}, err
	}
	if headTx.Op == domain.TxOpDelete {
		return PutResult{}, ErrDocDeleted
	}
	head := s.hasher.SumHex(blob.Bytes)
	tx, err := s.newTx(ref, domain.TxOpDelete, head, "")
	if err != nil {
		return PutResult{}, err
	}
	tombstone, err := s.seal(&tx)
	if err != nil {
		return PutResult{}, err
	}
	// The tombstone is stored once: the state entry is the stream tx itself.
	return s.commit(ctx, streamPath, ref.state(), head, &tombstone, &tombstone)
}
