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
	canonicalizer chain.Canonicalizer
	decoder       chain.Decoder
	patcher       chain.Patcher
	schema        SchemaValidator // nil: documents are not validated
}

// NewRevertService builds a RevertService bound to the repository at
// repoPath, over both stores of ports, which must be bound to the same
// repository, and the codecs (canonicalizer, encoder, decoder, patcher,
// hasher, clock, ids); opts.Schema validates the reverted document of the
// collections that enforce a schema. layout and mode as in NewPutService.
func NewRevertService(repoPath string, ports Ports, codecs chain.Codecs, layout domain.StreamLayout, mode domain.HistoryMode, opts Options) *RevertService {
	return &RevertService{
		writer:        newWriter(repoPath, ports, codecs, layout, mode),
		readStore:     ports.Read,
		canonicalizer: codecs.Canonicalizer,
		decoder:       codecs.Decoder,
		patcher:       codecs.Patcher,
		schema:        opts.Schema,
	}
}

// Revert restores the document collection/docID of the repository the
// service is bound to, to what it was at the transaction opts names.
//
// Guarantees: every transaction stays in the stream; the restore is a new
// transaction on top of the current head, written by PutService.Put (the
// document as of the target; a patch target is replayed up to it) or by
// DeleteService.Delete (a tombstone target), with their guarantees, and
// stamped later than the head the revert read (see writer.newTx): a put
// that restores a PUT of the same nanosecond would otherwise take its file.
// The target may be the head itself. A content hash names one transaction, and
// whether the walk or the full read finds it, the same document is
// restored.
// Not guaranteed: that a tx id names its target only when no other
// transaction of the stream carries it. The walk goes from the head down to
// the transaction a replay of its first match starts from, and takes that
// match; a second transaction with the id that is older than the walk goes
// (below that snapshot) or off the head chain (a file a merge left beside
// it, which `integrity verify` reports as orphan_tx) is not seen, where the
// full read of the stream answers ErrTxReferenceAmbiguous. Two transactions
// with the id among those the walk links are ErrTxReferenceAmbiguous on
// both paths.
// Errors, in this order: those of locate, with ErrTxReferenceRequired or
// ErrTxReferenceAmbiguous as its check; those of resolve
// (domain.ErrDocNotFound for a document without a stream,
// ErrTxReferenceAmbiguous for a tx id that two
// transactions carry, ErrTxNotFound, the store's and the chain's errors);
// those of rehydrateHead (ErrPatchUnsupported, wrapped, for a target whose
// history cannot be replayed); then those of Put or Delete (ErrDocDeleted
// for a deleted document reverted to a tombstone).
// Concurrency: see the package comment. The write reads the head again, so a
// write that lands after the target was resolved is not lost: the restore
// goes on top of it.
// Why the walk does not look for a second transaction with the id: that
// reads every transaction of the stream, where a revert reads those since
// the snapshot below its target; measured on a stream of 800 transactions
// with a snapshot five transactions below the head, the whole revert of
// `ledgerdb doc revert --tx-id` took 56% more instructions (148 M against
// 93 M), and the cost grows with the stream.
// TestCharRevertByTxIDTakesTheFirstMatchOfTheWalk pins the divergence.
//
// Time: O(b + k·d) | Space: O(b + d), plus the write's, where b is the bytes
// read to find the target (see resolve), k the number of transactions
// replayed and d the size of the document.
func (s *RevertService) Revert(ctx context.Context, collection, docID string, opts RevertOptions) (chain.PutResult, error) {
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
		return chain.PutResult{}, err
	}
	target, history, after, err := s.resolve(ctx, ref.stream(), want)
	if err != nil {
		return chain.PutResult{}, err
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
		return chain.PutResult{}, err
	}
	put := PutService{writer: s.writer, canonicalizer: s.canonicalizer, schema: s.schema, after: after}
	return put.Put(ctx, ref.collection, ref.docID, doc)
}

// resolve finds the transaction want names in the stream at streamPath, and
// the history the document as of it is replayed from: the chain from the
// target (its first entry) down to the newest self-contained transaction at
// or below it. The history of a tombstone target may be nil: nothing is
// replayed for it. With them comes the timestamp of the head of the stream
// as the revert read it, which its write is stamped later than.
//
// The lazy walk answers for a target on the head chain, reading from the
// head down to that self-contained transaction; for a tx id it answers with
// the first transaction of the head chain that carries it, and reads no
// further (see Revert for what that leaves unseen). Anything else goes
// through the full read of the stream, which sees every transaction of it:
// a walk that cannot link the chain (chain.Follow.Linked: a store that
// cannot walk among them), a target off the head chain (an orphan
// transaction left by a merge), an unknown reference.
//
// Errors: those of resolveLazy, then those of resolveFull.
// Concurrency: as the read store.
//
// Time: O(b) | Space: O(b), where b is the bytes read: from the head to the
// target's history when the walk answers, the whole stream (and what the
// walk read) otherwise.
func (s *RevertService) resolve(ctx context.Context, streamPath string, want txRef) (target chain.Entry, history []chain.Entry, after int64, err error) {
	entries, at, err := s.resolveLazy(ctx, streamPath, want)
	switch {
	case err != nil:
		return chain.Entry{}, nil, 0, err
	case at >= 0:
		return entries[at], entries[at:], entries[0].Tx.Timestamp, nil
	}
	return s.resolveFull(ctx, streamPath, want)
}

// resolveLazy is resolve over a walk of the stream from its head: the chain
// the walk linked, newest first, so that its first entry is the head, and
// the position of the target in it. A position of -1 without an error says
// that the walk did not link the target: the caller must read the whole
// stream.
//
// Errors: the walker's and the chain's, through mapChainErr (a failing walk
// is not retried through the full read); ErrTxReferenceAmbiguous for a tx id
// that two walked transactions carry.
// Concurrency: as the read store.
//
// Time: O(b + k·c) | Space: O(b), where b is the bytes of the blobs the walk
// visits, k the number of entries linked and c the number of them that are
// self-contained (the stop condition scans the entries at each of those).
func (s *RevertService) resolveLazy(ctx context.Context, streamPath string, want txRef) ([]chain.Entry, int, error) {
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
	linked, err := walkChain(ctx, s.readStore, streamPath, chain.WalkOptions{}, f)
	if err != nil || !linked {
		return nil, -1, mapChainErr(err)
	}
	entries := f.Entries()
	at, err := want.find(entries)
	return entries, at, err
}

// resolveFull is resolve over every transaction of the stream, those off the
// head chain included.
//
// Errors: those of loadStream (domain.ErrDocNotFound for a stream without
// HEAD);
// ErrTxNotFound and ErrTxReferenceAmbiguous (see txRef.lookup); the
// structural errors of chain.Index.Chain for the target's history.
// Concurrency: as the read store.
//
// Time: O(b + n) | Space: O(b + n), where b is the bytes of the stream's
// transactions and n their number.
func (s *RevertService) resolveFull(ctx context.Context, streamPath string, want txRef) (chain.Entry, []chain.Entry, int64, error) {
	index, head, err := loadStream(ctx, s.readStore, s.decoder, s.hasher, streamPath)
	if err != nil {
		return chain.Entry{}, nil, 0, err
	}
	target, err := want.lookup(index)
	if err != nil {
		return chain.Entry{}, nil, 0, err
	}
	at, _ := index.Get(head) // the zero entry, stamped 0, for a head the index lacks
	if target.Tx.Op == domain.TxOpDelete {
		return target, nil, at.Tx.Timestamp, nil
	}
	history, err := index.Chain(target.Hash)
	if err != nil {
		return chain.Entry{}, nil, 0, err
	}
	return target, history, at.Tx.Timestamp, nil
}

// txRef names the target of a revert: key is its content hash when byHash is
// set, its tx id otherwise.
//
// Why one key and a flag rather than an id and a hash: the stop condition of
// the lazy walk captures it, and the smaller closure fits a smaller size
// class of the allocator. Measured over a stream of 27 transactions, a
// resolve allocates 10016 B with the key and the flag and 10032 B with an
// id and a hash, in 85 allocations each and within the noise of one another
// in time: the packing saves 16 bytes a revert and costs nothing, so it
// stays.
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
