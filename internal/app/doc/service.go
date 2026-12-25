package doc

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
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

// locate checks the arguments that name a document, in this order: the
// collection (trimmed; required, then a valid name), the document id
// (trimmed; required), check, then the repository path. check is the use
// case's own check, already evaluated: a missing payload or tx reference, nil
// when there is none. It returns the absolute repository path and the
// document.
//
// Guarantees: no port is called, so a call with a mistake never reaches the
// store.
// Errors: ErrCollectionRequired, ErrInvalidCollection, ErrDocIDRequired,
// check itself, then paths.ErrRepoPathRequired or the error resolving a
// relative path; the first that applies wins.
// Concurrency: no shared state; safe from any goroutine.
// Why this order, and why check is a value: the order decides which error a
// caller with several mistakes sees, and the characterization tests pin it
// for every use case. A use case's own check is pure and cheap, so it is
// evaluated up front and returned here in its place; every use case then
// runs the same sequence instead of repeating it.
// Why the repository path is not part of docRef: escape analysis does not
// tell the fields of a struct apart, and the path always flows into a port,
// so in docRef it would make the reads' collection and document id escape
// to the heap too.
//
// Time: O(n) | Space: O(n), where n is the length of the arguments (a
// relative repository path also costs a system call for the working
// directory).
func locate(layout domain.StreamLayout, repoPath, collection, docID string, check error) (string, docRef, error) {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return "", docRef{}, ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return "", docRef{}, ErrInvalidCollection
	}
	docID = strings.TrimSpace(docID)
	if docID == "" {
		return "", docRef{}, ErrDocIDRequired
	}
	if check != nil {
		return "", docRef{}, check
	}
	repo, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return "", docRef{}, err
	}
	return repo, docRef{collection: collection, docID: docID, layout: layout}, nil
}

// stream is the tree path of the document's transaction stream.
//
// Time: O(n) | Space: O(n), where n is the length of the collection and the
// document id, which the path hashes.
func (r docRef) stream() string { return domain.StreamPath(r.layout, r.collection, r.docID) }

// state is the tree path of the document's state entry.
//
// Time: O(n) | Space: O(n), as stream.
func (r docRef) state() string { return domain.StatePath(r.layout, r.collection, r.docID) }

// required is the check of locate for the use cases that take a payload: a
// document to put, or patch operations.
func required(payload []byte) error {
	if len(payload) == 0 {
		return ErrPayloadRequired
	}
	return nil
}

// writer is what the write use cases share: the store they write through,
// the codecs, clock and id generator that make a transaction, the stream
// layout and the history mode; and the three steps every write repeats:
// newTx starts the transaction, seal encodes and hashes it, commit hands it
// to the store.
//
// Concurrency: set by newWriter and never changed, so it may be used from
// several goroutines at once when its ports allow it.
type writer struct {
	writeStore  WriteStore
	encoder     Encoder
	hasher      Hasher
	clock       Clock
	idGen       IDGenerator
	layout      domain.StreamLayout // flat or sharded
	historyMode domain.HistoryMode  // append or amend
}

// newWriter builds a writer. A layout or a history mode that is not valid
// falls back to the default, sharded and append
// (domain.NormalizeStreamLayout, domain.NormalizeHistoryMode).
func newWriter(writeStore WriteStore, encoder Encoder, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) writer {
	return writer{
		writeStore:  writeStore,
		encoder:     encoder,
		hasher:      hasher,
		clock:       clock,
		idGen:       idGen,
		layout:      domain.NormalizeStreamLayout(layout),
		historyMode: domain.NormalizeHistoryMode(historyMode),
	}
}

// newTx starts the transaction a write appends to ref's stream: a new id,
// the clock's time, the document's collection and id, op and schemaVersion,
// and, in append mode, head as its parent. Amend mode keeps only the newest
// transaction, so it names no parent.
//
// Errors: the id generator's, as it is; the clock is not read then.
// Concurrency: as the clock and the id generator.
//
// Time: O(1) | Space: O(1), plus the id generator's and the clock's.
func (w *writer) newTx(ref docRef, op domain.TxOp, head, schemaVersion string) (domain.Transaction, error) {
	id, err := w.idGen.NewID()
	if err != nil {
		return domain.Transaction{}, err
	}
	tx := domain.Transaction{TxID: id, Timestamp: w.clock.Now().UnixNano(), Collection: ref.collection, DocID: ref.docID, Op: op, SchemaVersion: schemaVersion}
	if w.historyMode != domain.HistoryModeAmend {
		tx.ParentHash = head
	}
	return tx, nil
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
// Concurrency: as the encoder and the hasher.
// Why a pointer: a transaction is large, and seal is called on every write.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded transaction.
func (w *writer) seal(tx *domain.Transaction) (sealed, error) {
	data, err := w.encoder.Encode(*tx)
	if err != nil {
		return sealed{}, err
	}
	return sealed{tx: *tx, data: data, hash: w.hasher.SumHex(data)}, nil
}

// commit hands the store one write to the repository at repoPath: stream
// becomes the head of the stream at streamPath, on condition that the
// stream's head is still head, and state the state entry at statePath. A put,
// a delete and an amend-mode patch pass one sealed value as both, so git
// stores one blob for the two paths.
//
// Requires: stream and state are not nil; head is the hash the writer read
// (ExpectNoStream when the stream did not exist).
// Guarantees: the result is the store's, its commit hash always, with only
// an empty tx hash or tx id filled in from stream: a store that does not
// report them still tells the caller what it wrote.
// Errors: the store's, as it is: domain.ErrHeadChanged when the stream moved
// since head was read.
// Concurrency: as the store; the conditional write is what keeps concurrent
// writers of one document from losing an update.
// Why pointers and loose arguments: the TxWrite is built once, as the
// argument of PutTx, and no transaction is copied on the way.
//
// Time: O(1) | Space: O(1), plus the store's write.
func (w *writer) commit(ctx context.Context, repoPath, streamPath, statePath, head string, stream, state *sealed) (PutResult, error) {
	result, err := w.writeStore.PutTx(ctx, TxWrite{
		RepoPath:           repoPath,
		StreamPath:         streamPath,
		TxBytes:            stream.data,
		TxHash:             stream.hash,
		Tx:                 stream.tx,
		ExpectedStreamHead: head,
		StatePath:          statePath,
		StateTxBytes:       state.data,
		StateTxHash:        state.hash,
		StateTx:            state.tx,
	})
	if err != nil {
		return PutResult{}, err
	}
	if result.TxHash == "" {
		result.TxHash = stream.hash
	}
	if result.TxID == "" {
		result.TxID = stream.tx.TxID
	}
	return result, nil
}

// PutService writes a whole document: it creates the document, or replaces
// its current version, with a PUT transaction carrying the canonical JSON of
// the payload.
//
// Concurrency: see the package comment.
type PutService struct {
	writer
	canonicalizer Canonicalizer
	schema        SchemaValidator // nil: documents are not validated
}

// NewPutService builds a PutService over its ports. layout and historyMode
// are the repository's; a value that is not valid falls back to the default
// (sharded, append).
func NewPutService(store WriteStore, canonicalizer Canonicalizer, encoder Encoder, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *PutService {
	return &PutService{writer: newWriter(store, encoder, hasher, clock, idGen, layout, historyMode), canonicalizer: canonicalizer}
}

// WithSchemaValidator enables schema enforcement for collections that opt
// in, and returns s; nil disables it.
//
// Concurrency: it changes s, so call it while building the service.
func (s *PutService) WithSchemaValidator(validator SchemaValidator) *PutService {
	s.schema = validator
	return s
}

// Put writes payload, a JSON document, as the new version of the document
// collection/docID of the repository at repoPath.
//
// Guarantees: one commit appends a PUT carrying the canonical payload to the
// stream (chained to the head it read, in append mode) and makes that same
// transaction the state entry. The write is conditional on the stream's head
// not having moved since it was read (ExpectNoStream for a new document).
// When the collection enforces a schema, its version is recorded.
// Errors, in this order: those of locate, with ErrPayloadRequired as its
// check; the store's head read; ErrInvalidJSON wrapped with the
// canonicalizer's error (a cancelled context comes back as it is); the
// validator's (ErrSchemaViolation); the id generator's; the encoder's; the
// store's write (domain.ErrHeadChanged). Nothing is written after an error.
// Concurrency: see the package comment.
// Why the head is read in amend mode too: append chains the transaction to
// it, and both modes ask PutTx to check that it did not move (no lost
// updates).
//
// Time: O(n log n) | Space: O(n), plus the store's two calls and the
// validator, where n is the size of the arguments, the payload's dominating
// (canonical JSON sorts the members of every object).
func (s *PutService) Put(ctx context.Context, repoPath, collection, docID string, payload []byte) (PutResult, error) {
	repo, ref, err := locate(s.layout, repoPath, collection, docID, required(payload))
	if err != nil {
		return PutResult{}, err
	}
	streamPath := ref.stream()
	head, err := s.writeStore.LoadStreamHead(ctx, repo, streamPath)
	if err != nil {
		return PutResult{}, err
	}
	canonical, err := s.canonicalizer.Canonicalize(ctx, payload)
	if err != nil {
		return PutResult{}, invalidInput(ErrInvalidJSON, err)
	}
	version, err := validateDocument(ctx, s.schema, repo, ref.collection, canonical)
	if err != nil {
		return PutResult{}, err
	}
	tx, err := s.newTx(ref, domain.TxOpPut, head, version)
	if err != nil {
		return PutResult{}, err
	}
	tx.Snapshot = canonical
	put, err := s.seal(&tx)
	if err != nil {
		return PutResult{}, err
	}
	expected := head
	if expected == "" {
		expected = ExpectNoStream
	}
	// The state entry is the stream tx itself (same bytes, parent included).
	return s.commit(ctx, repo, streamPath, ref.state(), expected, &put, &put)
}
