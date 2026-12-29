package doc

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// PatchService changes part of a document with a JSON Patch (RFC 6902). In
// append mode the stream records the patch itself; in amend mode it records
// the patched document. Either way the state entry gets the patched
// document, so reads never replay the patch.
//
// Concurrency: see the package comment.
type PatchService struct {
	writer
	readStore     ReadStore
	canonicalizer Canonicalizer
	decoder       Decoder
	patcher       Patcher         // nil: every patch fails with ErrPatchUnsupported
	schema        SchemaValidator // nil: documents are not validated
}

// NewPatchService builds a PatchService bound to the repository at
// repoPath, over its ports; both stores must be bound to the same
// repository. layout and historyMode as in NewPutService.
func NewPatchService(repoPath string, writeStore WriteStore, readStore ReadStore, canonicalizer Canonicalizer, encoder Encoder, decoder Decoder, patcher Patcher, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *PatchService {
	return &PatchService{
		writer:        newWriter(repoPath, writeStore, encoder, hasher, clock, idGen, layout, historyMode),
		readStore:     readStore,
		canonicalizer: canonicalizer,
		decoder:       decoder,
		patcher:       patcher,
	}
}

// WithSchemaValidator enables schema enforcement for collections that opt
// in, and returns s; nil disables it.
//
// Concurrency: it changes s, so call it while building the service.
func (s *PatchService) WithSchemaValidator(validator SchemaValidator) *PatchService {
	s.schema = validator
	return s
}

// Patch applies patch, JSON Patch operations, to the current version of the
// document collection/docID of the repository the service is bound to, and
// writes the result.
//
// Guarantees: the write is conditional on the head the patch was computed
// from, in both history modes. In append mode one commit appends a PATCH
// carrying the canonical patch, chained to that head, to the stream, and
// makes a MERGE carrying the patched document in canonical form, with no
// parent, the state entry; in amend mode that MERGE is both. When the
// collection enforces a schema, the version that accepted the patched
// document is recorded.
// Errors, in this order: those of locate, with ErrPayloadRequired as its
// check; the store's head read; ErrDocNotFound for a document without a
// stream; those of currentDoc (ErrDocDeleted among them); ErrInvalidJSON
// wrapped with the canonicalizer's error; ErrPatchUnsupported without a
// patcher; ErrInvalidPatch wrapped with the patcher's error; the
// validator's; the id generator's; then, in the order the write builds its
// transactions, the encoder's and the canonicalizer's (for the patched
// document), as they are; the store's write (domain.ErrHeadChanged). So a
// missing document is reported before anything about the patch, even a
// patch that is not JSON. A cancelled context is never wrapped. Nothing is
// written after an error.
// Concurrency: see the package comment.
//
// Time: O(r + m log m) | Space: O(r + m), plus the store's calls, the
// patcher and the validator, where m is the size of the document and the
// patch, and r the cost of rebuild when the state entry cannot answer (zero
// otherwise).
func (s *PatchService) Patch(ctx context.Context, collection, docID string, patch []byte) (PutResult, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, required(patch))
	if err != nil {
		return PutResult{}, err
	}
	streamPath := ref.stream()
	head, err := s.readStore.LoadStreamHead(ctx, streamPath)
	if err != nil {
		return PutResult{}, err
	}
	if head == "" {
		return PutResult{}, ErrDocNotFound
	}
	statePath := ref.state()
	doc, err := s.currentDoc(ctx, streamPath, statePath, head)
	if err != nil {
		return PutResult{}, err
	}
	canonicalPatch, err := s.canonicalizer.Canonicalize(ctx, patch)
	if err != nil {
		return PutResult{}, invalidInput(ErrInvalidJSON, err)
	}
	if s.patcher == nil {
		return PutResult{}, ErrPatchUnsupported
	}
	patched, err := s.patcher.Apply(ctx, doc, canonicalPatch)
	if err != nil {
		return PutResult{}, invalidInput(ErrInvalidPatch, err)
	}
	version, err := validateDocument(ctx, s.schema, ref.collection, patched)
	if err != nil {
		return PutResult{}, err
	}
	tx, err := s.newTx(ref, domain.TxOpPatch, head, version)
	if err != nil {
		return PutResult{}, err
	}
	tx.Patch = canonicalPatch
	// The write is conditional on head, the document the patch was computed
	// from: in amend mode (no ParentHash) this is what makes a concurrent
	// patch fail instead of being lost.
	if s.historyMode == domain.HistoryModeAmend {
		merge, err := s.merge(ctx, tx, patched)
		if err != nil {
			return PutResult{}, err
		}
		return s.commit(ctx, streamPath, statePath, head, &merge, &merge)
	}
	patchTx, err := s.seal(&tx)
	if err != nil {
		return PutResult{}, err
	}
	merge, err := s.merge(ctx, tx, patched)
	if err != nil {
		return PutResult{}, err
	}
	return s.commit(ctx, streamPath, statePath, head, &patchTx, &merge)
}

// currentDoc returns the document the patch applies to: the snapshot the
// state entry carries, or else the replay of the stream up to head.
//
// Requires: head is the hash of the stream's head, read just before.
// Errors: the store's when the state entry cannot be read (ErrDocNotFound
// there means no state entry); ErrDocDeleted when the state entry is a
// tombstone; otherwise those of rebuild.
// Concurrency: as the read store.
// Why a state entry that does not decode is skipped, while GetService.Get
// reports it: it is a copy of what the stream holds, so the patch falls back
// to the stream as for a missing entry. The characterization tests pin both
// behaviours.
//
// Time: O(s) | Space: O(s) when the state entry answers, where s is its
// size; rebuild's otherwise.
func (s *PatchService) currentDoc(ctx context.Context, streamPath, statePath, head string) ([]byte, error) {
	blob, err := s.readStore.LoadHeadTx(ctx, statePath)
	if err != nil && !errors.Is(err, ErrDocNotFound) {
		return nil, err
	}
	if err == nil && len(blob.Bytes) > 0 {
		tx, err := s.decoder.Decode(blob.Bytes)
		switch {
		case err != nil:
			// Skipped: the stream answers below.
		case tx.Op == domain.TxOpDelete:
			return nil, ErrDocDeleted
		case carriesDoc(tx):
			return tx.Snapshot, nil
		}
	}
	doc, _, err := rebuild(ctx, s.readStore, s.decoder, s.hasher, s.patcher, streamPath, head)
	return doc, err
}

// merge seals the MERGE snapshot of a patch from tx, the patch's
// transaction: patched in canonical form as its snapshot, no patch and no
// parent. It is the state entry of every patch and, in amend mode, the
// stream transaction too.
//
// Errors: the canonicalizer's and the encoder's, as they are (not
// ErrInvalidJSON: patched is the patcher's output, not the caller's input).
// Concurrency: as the canonicalizer, the encoder and the hasher.
//
// Time: O(m log m) | Space: O(m), where m is the size of patched.
func (s *PatchService) merge(ctx context.Context, tx domain.Transaction, patched []byte) (sealed, error) {
	snapshot, err := s.canonicalizer.Canonicalize(ctx, patched)
	if err != nil {
		return sealed{}, err
	}
	tx.Op, tx.Snapshot, tx.Patch, tx.ParentHash = domain.TxOpMerge, snapshot, nil, ""
	return s.seal(&tx)
}
