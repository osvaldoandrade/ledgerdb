package doc

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// RevertService restores a document to what it was at an earlier
// transaction. It never rewinds the stream: on top of the current head it
// writes a put of the document as it was at that transaction, or a delete
// when that transaction is a tombstone.
//
// Concurrency: see the package comment.
type RevertService struct {
	writer
	readStore     ReadStore
	canonicalizer Canonicalizer
	decoder       Decoder
	patcher       Patcher
	schema        SchemaValidator // nil: documents are not validated
}

// NewRevertService builds a RevertService bound to the repository at
// repoPath, over its ports; both stores must be bound to the same
// repository. layout and historyMode as in NewPutService.
func NewRevertService(repoPath string, readStore ReadStore, writeStore WriteStore, canonical Canonicalizer, encoder Encoder, decoder Decoder, patcher Patcher, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *RevertService {
	return &RevertService{
		writer:        newWriter(repoPath, writeStore, encoder, hasher, clock, idGen, layout, historyMode),
		readStore:     readStore,
		canonicalizer: canonical,
		decoder:       decoder,
		patcher:       patcher,
	}
}

// WithSchemaValidator validates the reverted document for collections that
// enforce a schema, and returns s; nil disables it.
//
// Concurrency: it changes s, so call it while building the service.
func (s *RevertService) WithSchemaValidator(validator SchemaValidator) *RevertService {
	s.schema = validator
	return s
}

// Revert restores the document collection/docID of the repository the
// service is bound to, to what it was at the transaction opts names.
//
// Guarantees: every transaction stays in the stream; the restore is a new
// transaction on top of the current head, written by PutService.Put (the
// document as of the target; a patch target is replayed up to it) or by
// DeleteService.Delete (a tombstone target), with their guarantees. The
// target may be the head itself. A store that walks and one that does not
// restore the same document.
// Errors, in this order: those of locate, with ErrTxReferenceRequired or
// ErrTxReferenceAmbiguous as its check; those of resolve (ErrDocNotFound for
// a document without a stream, ErrTxReferenceAmbiguous for a tx id that two
// transactions carry, ErrTxNotFound, the store's and the chain's errors);
// those of rehydrateHead (ErrPatchUnsupported, wrapped, for a target whose
// history cannot be replayed); then those of Put or Delete (ErrDocDeleted
// for a deleted document reverted to a tombstone).
// Concurrency: see the package comment. The write reads the head again, so a
// write that lands after the target was resolved is not lost: the restore
// goes on top of it.
//
// Time: O(b + k·d) | Space: O(b + d), plus the write's, where b is the bytes
// read to find the target (see resolve), k the number of transactions
// replayed and d the size of the document.
func (s *RevertService) Revert(ctx context.Context, collection, docID string, opts RevertOptions) (PutResult, error) {
	id, hash := strings.TrimSpace(opts.TxID), strings.TrimSpace(opts.TxHash)
	want := txRef{key: hash, byHash: true}
	var check error
	switch {
	case id == "" && hash == "":
		check = ErrTxReferenceRequired
	case id != "" && hash != "":
		check = ErrTxReferenceAmbiguous
	case id != "":
		want = txRef{key: id}
	}
	ref, err := locate(s.layout, s.repoPath, collection, docID, check)
	if err != nil {
		return PutResult{}, err
	}
	target, history, err := s.resolve(ctx, ref.stream(), want)
	if err != nil {
		return PutResult{}, err
	}
	// The write is an ordinary put or delete: a service of the same ports,
	// bound to the same repository (the writer carries it), built on the
	// stack.
	if target.Tx.Op == domain.TxOpDelete {
		del := DeleteService{writer: s.writer, readStore: s.readStore, decoder: s.decoder}
		return del.Delete(ctx, ref.collection, ref.docID)
	}
	doc, _, err := rehydrateHead(ctx, history, s.patcher)
	if err != nil {
		return PutResult{}, err
	}
	put := PutService{writer: s.writer, canonicalizer: s.canonicalizer, schema: s.schema}
	return put.Put(ctx, ref.collection, ref.docID, doc)
}

// resolve finds the transaction want names in the stream at streamPath, and
// the history the document as of it is replayed from: the chain from the
// target (its first entry) down to the newest self-contained transaction at
// or below it. The history of a tombstone target may be nil: nothing is
// replayed for it.
//
// The lazy walk answers for a target on the head chain, reading from the
// head down to that self-contained transaction. Anything else goes through
// the full read of the stream, which keeps the historical semantics: a store
// that cannot walk, a walk that cannot link the chain, a target off the head
// chain (an orphan transaction left by a merge), an unknown reference.
//
// Errors: those of resolveLazy, then those of resolveFull.
// Concurrency: as the read store.
//
// Time: O(b) | Space: O(b), where b is the bytes read: from the head to the
// target's history when the walk answers, the whole stream (and what the
// walk read) otherwise.
func (s *RevertService) resolve(ctx context.Context, streamPath string, want txRef) (chain.Entry, []chain.Entry, error) {
	if walker, ok := s.readStore.(StreamWalker); ok {
		if target, history, found, err := s.resolveLazy(ctx, walker, streamPath, want); err != nil || found {
			return target, history, err
		}
	}
	return s.resolveFull(ctx, streamPath, want)
}

// resolveLazy is resolve over a walk of the stream from its head. found
// reports that the walk linked the target; when it is false and err is nil
// the caller must read the whole stream.
//
// Errors: the walker's and the chain's, through mapChainErr (a failing walk
// is not retried through the full read); ErrTxReferenceAmbiguous for a tx id
// that two walked transactions carry.
// Concurrency: as the read store.
//
// Time: O(b + k·c) | Space: O(b), where b is the bytes of the blobs the walk
// visits, k the number of entries linked and c the number of them that are
// self-contained (the stop condition scans the entries at each of those).
func (s *RevertService) resolveLazy(ctx context.Context, walker StreamWalker, streamPath string, want txRef) (chain.Entry, []chain.Entry, bool, error) {
	// Stop once the target is linked and the walk reached a tx replay can
	// start from (the target itself when it is a snapshot or a tombstone).
	until := func(entries []chain.Entry) bool {
		if !chain.IsSelfContained(entries[len(entries)-1].Tx) {
			return false
		}
		for i := range entries {
			if want.matches(&entries[i]) {
				return true
			}
		}
		return false
	}
	f := chain.NewFollow(s.decoder, s.hasher, chain.FollowOptions{Until: until})
	if err := walkChain(ctx, walker, streamPath, WalkOptions{}, f); err != nil {
		return chain.Entry{}, nil, false, mapChainErr(err)
	}
	if !f.Complete() {
		return chain.Entry{}, nil, false, nil
	}
	entries := f.Entries()
	at, err := want.find(entries)
	if err != nil || at < 0 {
		return chain.Entry{}, nil, false, err
	}
	return entries[at], entries[at:], true, nil
}

// resolveFull is resolve over every transaction of the stream, those off the
// head chain included.
//
// Errors: those of loadStream (ErrDocNotFound for a stream without HEAD);
// ErrTxNotFound and ErrTxReferenceAmbiguous (see txRef.lookup); the
// structural errors of chain.Index.Chain for the target's history.
// Concurrency: as the read store.
//
// Time: O(b + n) | Space: O(b + n), where b is the bytes of the stream's
// transactions and n their number.
func (s *RevertService) resolveFull(ctx context.Context, streamPath string, want txRef) (chain.Entry, []chain.Entry, error) {
	index, _, err := loadStream(ctx, s.readStore, s.decoder, s.hasher, streamPath)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	target, err := want.lookup(index)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	if target.Tx.Op == domain.TxOpDelete {
		return target, nil, nil
	}
	history, err := index.Chain(target.Hash)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	return target, history, nil
}

// txRef names the target of a revert: key is its content hash when byHash is
// set, its tx id otherwise.
//
// Why one key and a flag rather than an id and a hash: the stop condition of
// the lazy walk captures it, and the smaller closure fits a smaller size
// class of the allocator.
type txRef struct {
	key    string
	byHash bool
}

// matches reports whether e is the transaction r names.
func (r txRef) matches(e *chain.Entry) bool {
	if r.byHash {
		return e.Hash == r.key
	}
	return e.Tx.TxID == r.key
}

// find returns the position of the only entry of entries that r names, or
// -1 when none does.
//
// Errors: ErrTxReferenceAmbiguous when two do; only a tx id can, since
// neither a chain nor an index holds one content hash twice.
//
// Time: O(n) | Space: O(1), where n is len(entries).
func (r txRef) find(entries []chain.Entry) (int, error) {
	at := -1
	for i := range entries {
		if !r.matches(&entries[i]) {
			continue
		}
		if at >= 0 {
			return -1, ErrTxReferenceAmbiguous
		}
		at = i
	}
	return at, nil
}

// lookup finds the transaction r names among every transaction of index,
// those off the head chain included.
//
// Errors: ErrTxNotFound when none has it; ErrTxReferenceAmbiguous when two
// carry the tx id.
//
// Time: O(1) by hash, O(n) by tx id | Space: O(1) by hash, O(n) by tx id,
// where n is the number of indexed transactions (index.Entries copies them).
func (r txRef) lookup(index *chain.Index) (chain.Entry, error) {
	if r.byHash {
		if e, ok := index.Get(r.key); ok {
			return e, nil
		}
		return chain.Entry{}, ErrTxNotFound
	}
	entries := index.Entries()
	at, err := r.find(entries)
	switch {
	case err != nil:
		return chain.Entry{}, err
	case at < 0:
		return chain.Entry{}, ErrTxNotFound
	}
	return entries[at], nil
}
