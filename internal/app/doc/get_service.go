package doc

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// GetService reads the current version of a document.
//
// Concurrency: see the package comment.
type GetService struct {
	repoPath string // the repository store is bound to; only checked (see locate)
	store    ReadStore
	decoder  Decoder
	hasher   Hasher
	patcher  Patcher             // nil: a document whose replay needs a patch cannot be rebuilt
	layout   domain.StreamLayout // flat or sharded
}

// NewGetService builds a GetService bound to the repository at repoPath,
// over its ports; store must be bound to the same repository. A layout that
// is not valid falls back to sharded.
func NewGetService(repoPath string, store ReadStore, decoder Decoder, hasher Hasher, patcher Patcher, layout domain.StreamLayout) *GetService {
	return &GetService{repoPath: repoPath, store: store, decoder: decoder, hasher: hasher, patcher: patcher, layout: domain.NormalizeStreamLayout(layout)}
}

// Get returns the current version of the document collection/docID of the
// repository the service is bound to.
//
// Guarantees: a state entry that carries the document answers alone, with
// the hash of the state transaction's bytes and its id and operation; the
// stream is not read. Otherwise the document is rebuilt from the stream,
// and hash, id and operation are those of the stream head.
// Errors, in this order: those of locate; the store's when the state entry
// cannot be read (ErrDocNotFound there means no state entry); the decoder's
// for a state entry that does not decode (unlike a patch, which falls back
// to the stream); ErrDocDeleted for a state tombstone; then those of rebuild
// (ErrDocNotFound for a document without a stream).
// Concurrency: see the package comment.
// Why the stream path is computed only for the fallback: the state entry
// answers nearly every read, and the path costs a hash.
//
// Time: O(s) | Space: O(s) when the state entry answers, where s is its size
// and the length of the arguments; plus rebuild's otherwise.
func (s *GetService) Get(ctx context.Context, collection, docID string) (GetResult, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, nil)
	if err != nil {
		return GetResult{}, err
	}
	blob, err := s.store.LoadHeadTx(ctx, ref.state())
	if err != nil && !errors.Is(err, ErrDocNotFound) {
		return GetResult{}, err
	}
	if err == nil && len(blob.Bytes) > 0 {
		tx, err := s.decoder.Decode(blob.Bytes)
		switch {
		case err != nil:
			return GetResult{}, err
		case tx.Op == domain.TxOpDelete:
			return GetResult{}, ErrDocDeleted
		case carriesDoc(tx):
			return GetResult{Payload: tx.Snapshot, TxHash: s.hasher.SumHex(blob.Bytes), TxID: tx.TxID, Op: tx.Op}, nil
		}
	}
	// No usable state entry: rebuild from the stream. The lazy walk reads
	// only the txs after the newest snapshot, so `maintenance snapshot`
	// bounds this cost.
	doc, head, err := rebuild(ctx, s.store, s.decoder, s.hasher, s.patcher, ref.stream(), "")
	if err != nil {
		return GetResult{}, err
	}
	return GetResult{Payload: doc, TxHash: head.Hash, TxID: head.Tx.TxID, Op: head.Tx.Op}, nil
}

// carriesDoc reports whether tx, a decoded state entry, carries the whole
// document: a PUT or a MERGE with a snapshot. Any other entry (a PATCH, a
// PUT or MERGE without snapshot) leaves the answer to the stream; unlike
// chain.IsSnapshot, a PUT without snapshot does not count.
func carriesDoc(tx domain.Transaction) bool {
	return (tx.Op == domain.TxOpPut || tx.Op == domain.TxOpMerge) && len(tx.Snapshot) > 0
}
