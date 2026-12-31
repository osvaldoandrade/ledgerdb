package doc

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// docRef is a document named by a caller, once its arguments have passed the
// checks of locate: the trimmed collection and document id, and the stream
// layout that places the document in the tree.
type docRef struct {
	collection string
	docID      string
	layout     domain.StreamLayout
}

// locate checks the arguments that name a document and returns the
// document: the collection and the document id, trimmed; check, the use
// case's own check, already evaluated (a missing payload or tx reference,
// nil when there is none); and repoPath, the repository path the service is
// bound to.
//
// Guarantees: no port is called, so a call with a mistake never reaches the
// store.
// Errors, in this order, the first that applies winning:
// domain.ErrCollectionRequired and domain.ErrInvalidCollectionName
// (domain.CheckCollectionName, the name rule the collection use cases
// share), domain.ErrDocIDRequired, check itself, then
// domain.ErrRepoPathRequired for a blank repoPath.
// Concurrency: no shared state; safe from any goroutine.
// Why this order, and why check is a value: the order decides which error a
// caller with several mistakes sees, and the characterization tests pin it
// for every use case. A use case's own check is pure and cheap, so it is
// evaluated up front and returned here in its place; every use case then
// runs the same sequence instead of repeating it.
// Why the bound path is only checked: the driver resolved it once, before it
// built the service, and the stores are bound to the same repository, so no
// port takes it. A blank path, which a driver passes on unresolved, is
// reported last, the place the characterization tests pin for it.
// Why check is a value and not a function locate would call in its place:
// measured, the value costs 22.5 ns a call and the function 25.5, neither
// allocating; the value is the plainer of the two and no slower.
//
// Time: O(n) | Space: O(1), where n is the length of the arguments.
func locate(layout domain.StreamLayout, repoPath, collection, docID string, check error) (docRef, error) {
	collection = strings.TrimSpace(collection)
	if err := domain.CheckCollectionName(collection, domain.ErrCollectionRequired); err != nil {
		return docRef{}, err
	}
	docID = strings.TrimSpace(docID)
	if docID == "" {
		return docRef{}, domain.ErrDocIDRequired
	}
	if check != nil {
		return docRef{}, check
	}
	if err := domain.RequireRepoPath(repoPath); err != nil {
		return docRef{}, err
	}
	return docRef{collection: collection, docID: docID, layout: layout}, nil
}

// stream is the tree path of the document's transaction stream.
//
// Time: O(n) | Space: O(n), where n is the length of the collection and the
// document id, which the path hashes.
func (r docRef) stream() string { return domain.StreamPath(r.layout, r.collection, r.docID) }

// state is the tree path of the document's state entry.
//
// Time: O(n) | Space: O(n), where n is the length of the collection and the
// document id, as for stream.
func (r docRef) state() string { return domain.StatePath(r.layout, r.collection, r.docID) }

// required is the check of locate for the use cases that take a payload: a
// document to put, or patch operations; domain.ErrMissingPayload without one.
func required(payload []byte) error {
	if len(payload) == 0 {
		return domain.ErrMissingPayload
	}
	return nil
}

// writer is what the write use cases share: the repository path they are
// bound to, the store they write through, the encoder, clock and id
// generator that make a transaction, the stream layout and the history
// mode; and the three steps every write repeats: newTx starts the
// transaction, seal encodes and hashes it, commit hands it to the store.
//
// Invariants: writeStore is bound to the repository at repoPath, which
// locate only checks for blankness; mode is append or amend.
// Concurrency: set by newWriter and never changed, so it may be used from
// several goroutines at once when its ports allow it.
// Why the path lives here and not in each service: RevertService writes
// through a PutService or a DeleteService built on the stack from its
// writer, and they must be bound to its repository.
type writer struct {
	repoPath   string
	writeStore WriteStore
	encoder    chain.Encoder
	clock      chain.Clock
	ids        chain.IDGenerator
	layout     domain.StreamLayout // flat or sharded
	mode       domain.HistoryMode  // append or amend
}

// newWriter builds a writer bound to repoPath, over store and the ports
// that make a transaction. A layout or a history mode that is not valid
// falls back to the default, sharded and append
// (domain.NormalizeStreamLayout, domain.NormalizeHistoryMode).
func newWriter(repoPath string, store WriteStore, encoder chain.Encoder, clock chain.Clock, ids chain.IDGenerator, layout domain.StreamLayout, mode domain.HistoryMode) writer {
	return writer{
		repoPath:   repoPath,
		writeStore: store,
		encoder:    encoder,
		clock:      clock,
		ids:        ids,
		layout:     domain.NormalizeStreamLayout(layout),
		mode:       domain.NormalizeHistoryMode(mode),
	}
}

// newTx starts the transaction a write appends to ref's stream after head:
// the document's collection and id, op and schemaVersion, completed by
// domain.NextTx with a new id, the clock's time and, in append mode, head as
// its parent. after is the timestamp of the transaction at head: the one
// the writer read (or its copy in the state entry), or the one the store
// told a put with the head's hash; 0 when neither is known.
//
// Guarantees: in append mode the transaction is stamped later than after:
// the clock's time, or one nanosecond past after when the clock has not
// passed it (a clock coarser than a write, a clock set back, a head
// another replica stamped ahead of this one). In amend mode, and with
// after 0, the stamp is the clock's time as it is.
// Errors: the id generator's, as it is; the clock is not read then.
// Concurrency: as the clock and the id generator.
// Why later than the head: the file of an append-mode transaction is named
// after its timestamp and its operation, so a transaction stamped as its
// head is would take the head's place in the stream, and one stamped
// earlier would sort before it. The store refuses a write that would
// replace a file (domain.ErrHeadChanged); a writer that knows the head's
// time does not ask it to, and every writer knows it: a patch, a delete and
// a revert read the head transaction, and a put is told its timestamp with
// its hash (WriteStore.LoadStreamHead). It is the rule of the sync writer
// (remote.laterThan), for the one head a document write reads.
//
// Time: O(1) | Space: O(1), plus the id generator's and the clock's.
func (w *writer) newTx(ref docRef, op domain.TxOp, head string, after int64, schemaVersion string) (domain.Transaction, error) {
	id, err := w.ids.NewID()
	if err != nil {
		return domain.Transaction{}, err
	}
	now := w.clock.Now()
	if after != 0 && w.mode != domain.HistoryModeAmend && now.UnixNano() <= after {
		now = time.Unix(0, after+1)
	}
	tx := domain.Transaction{Collection: ref.collection, DocID: ref.docID, Op: op, SchemaVersion: schemaVersion}
	return domain.NextTx(tx, id, now, head, w.mode), nil
}

// sealed is a transaction with its encoded bytes and their hash: what the
// store writes, and what the next transaction names as its parent.
type sealed struct {
	tx   domain.Transaction
	data []byte
	hash string
}

// seal encodes *tx and hashes the bytes.
//
// Errors: the encoder's, as it is.
// Concurrency: as the encoder.
// Why a pointer: a transaction is large, and seal is called on every write.
// Measured alone, on the transaction of a put, the two forms cost the same
// (335 ns through a pointer, 332 ns by value, 288 B and 3 allocations
// each); measured in a put over a store in memory, by value cost 6 to 9 ns
// more in 1800, so the pointer stays.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded transaction.
func (w *writer) seal(tx *domain.Transaction) (sealed, error) {
	data, err := w.encoder.Encode(*tx)
	if err != nil {
		return sealed{}, err
	}
	return sealed{tx: *tx, data: data, hash: domain.TxHash(data)}, nil
}

// commit hands the store one write to its repository, in the writer's
// history mode: stream becomes the head of the stream at streamPath, on
// condition that the stream's head is still head, and state the state entry
// at statePath. A put, a delete and an amend-mode patch pass one sealed
// value as both, so git stores one blob for the two paths.
//
// Requires: stream and state are not nil; head is the hash the writer read
// (chain.ExpectNoStream when the stream did not exist).
// Guarantees: the result is the store's, its commit hash always, with only
// an empty tx hash or tx id filled in from stream: a store that does not
// report them still tells the caller what it wrote. It is zero with every
// error but domain.ErrDurabilityUnknown, which comes with the result of the
// write it is about: that write is committed, and its caller must be able
// to say so.
// Errors: the store's, as it is: domain.ErrHeadChanged when the stream moved
// since head was read, or holds a transaction file of the name this one
// would get; domain.ErrDurabilityUnknown, wrapped, when the write is
// committed and its last flush failed.
// Concurrency: as the store; the conditional write is what keeps concurrent
// writers of one document from losing an update.
// Why pointers and loose arguments: the TxWrite is built once, as the
// argument of PutTx, and no transaction is copied on the way.
// Why StateTxHash and StateTx are filled, and an empty hash or id of the
// result filled in: no production code reads the first two (the git store
// reads the state bytes and returns the hash and the id of every write),
// but the characterization tests of the writes compare the whole TxWrite
// and the result over a store that returns neither, so both stay as those
// tests pin them. The hash of the state entry of an append-mode patch (see
// PatchService.merge) is the one value computed only for them.
//
// Time: O(1) | Space: O(1), plus the store's write.
func (w *writer) commit(ctx context.Context, streamPath, statePath, head string, stream, state *sealed) (chain.PutResult, error) {
	result, err := w.writeStore.PutTx(ctx, chain.TxWrite{
		StreamPath:         streamPath,
		TxBytes:            stream.data,
		TxHash:             stream.hash,
		Tx:                 stream.tx,
		HistoryMode:        w.mode,
		ExpectedStreamHead: head,
		StatePath:          statePath,
		StateTxBytes:       state.data,
		StateTxHash:        state.hash,
		StateTx:            state.tx,
	})
	if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
		return chain.PutResult{}, err
	}
	if result.TxHash == "" {
		result.TxHash = stream.hash
	}
	if result.TxID == "" {
		result.TxID = stream.tx.TxID
	}
	return result, err
}

// PutService writes a whole document: it creates the document, or replaces
// its current version, with a PUT transaction carrying the canonical JSON of
// the payload.
//
// Concurrency: see the package comment.
type PutService struct {
	writer
	canonicalizer chain.Canonicalizer
	schema        DocumentValidator // nil: documents are not validated
	// after is the timestamp of the head transaction when whoever built the
	// service holds it: a revert, which read the head on its way to its
	// target. A put by itself leaves it 0 and stamps later than the
	// timestamp the store tells with the head's hash (see writer.newTx).
	after int64
}

// NewPutService builds a PutService bound to the repository at repoPath,
// over ports, whose store must be bound to the same repository; opts.Schema
// validates the documents of the collections that enforce a schema. layout
// and mode are the repository's; a value that is not valid falls back to
// the default (sharded, append).
func NewPutService(repoPath string, ports PutPorts, layout domain.StreamLayout, mode domain.HistoryMode, opts Options) *PutService {
	return &PutService{
		writer:        newWriter(repoPath, ports.Write, ports.Encoder, ports.Clock, ports.IDs, layout, mode),
		canonicalizer: ports.Canonicalizer,
		schema:        opts.Schema,
	}
}

// Put writes payload, a JSON document, as the new version of the document
// collection/docID of the repository the service is bound to.
//
// Guarantees: one commit appends a PUT carrying the canonical payload to the
// stream (chained to the head it read and stamped later than it, in append
// mode: see writer.newTx) and makes that same transaction the state entry.
// The write is conditional on the stream's head not having moved since it
// was read (chain.ExpectNoStream for a new document).
// When the collection enforces a schema, its version is recorded.
// Errors, in this order: those of locate, with domain.ErrMissingPayload as
// its check; domain.ErrInvalidCollectionName for a collection named as git
// names its own directory (domain.IsGitDirName); the store's head read;
// ErrInvalidJSON wrapped with the canonicalizer's error (a cancelled context
// comes back as it is); the validator's (ErrSchemaViolation); the id
// generator's; the encoder's; the store's write: domain.ErrHeadChanged when
// the stream moved since its head was read, and when, in append mode, the
// stream holds a PUT of the stamp this one got, which only a head whose
// file name tells no timestamp leaves possible (the store then answers 0,
// and the put is stamped as the clock says); domain.ErrDurabilityUnknown,
// wrapped.
// Nothing is written after an error, but for domain.ErrDurabilityUnknown,
// which comes with the result of the write: the document is written and
// committed, and only the flush that makes the commit durable failed.
// Concurrency: see the package comment.
// Why the head is read in amend mode too: append chains the transaction to
// it, and both modes ask PutTx to check that it did not move (no lost
// updates).
// Why a put refuses a name the other use cases take: a put is the only
// write that needs no document to be there, so it is the one that could
// store a document under ".git"; the store then cannot read the document
// back (see domain.IsGitDirName), and a get, a log, a patch, a delete and a
// revert of it answer domain.ErrDocNotFound.
//
// Time: O(n log n) | Space: O(n), plus the store's two calls and the
// validator, where n is the size of the arguments, the payload's dominating
// (canonical JSON sorts the members of every object).
func (s *PutService) Put(ctx context.Context, collection, docID string, payload []byte) (chain.PutResult, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, required(payload))
	if err != nil {
		return chain.PutResult{}, err
	}
	// The first byte answers for nearly every name (see domain.IsGitDirName,
	// which tests it again): asked here, a put pays no call for the rule.
	if c := ref.collection[0]; (c == '.' || c|0x20 == 'g' || c >= 0x80) && domain.IsGitDirName(ref.collection) {
		return chain.PutResult{}, domain.ErrInvalidCollectionName
	}
	streamPath := ref.stream()
	head, at, err := s.writeStore.LoadStreamHead(ctx, streamPath)
	if err != nil {
		return chain.PutResult{}, err
	}
	canonical, err := s.canonicalizer.Canonicalize(ctx, payload)
	if err != nil {
		return chain.PutResult{}, invalidInput(ErrInvalidJSON, err)
	}
	version, err := validateDocument(ctx, s.schema, ref.collection, canonical)
	if err != nil {
		return chain.PutResult{}, err
	}
	tx, err := s.newTx(ref, domain.TxOpPut, head, max(at, s.after), version)
	if err != nil {
		return chain.PutResult{}, err
	}
	tx.Snapshot = canonical
	put, err := s.seal(&tx)
	if err != nil {
		return chain.PutResult{}, err
	}
	expected := head
	if expected == "" {
		expected = chain.ExpectNoStream
	}
	// The state entry is the stream tx itself (same bytes, parent included).
	return s.commit(ctx, streamPath, ref.state(), expected, &put, &put)
}
