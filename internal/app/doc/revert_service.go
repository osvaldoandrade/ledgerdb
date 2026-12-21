package doc

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type RevertService struct {
	readStore   ReadStore
	writeStore  WriteStore
	canonical   Canonicalizer
	encoder     Encoder
	decoder     Decoder
	patcher     Patcher
	hasher      Hasher
	clock       Clock
	idGen       IDGenerator
	layout      domain.StreamLayout
	historyMode domain.HistoryMode
	schema      SchemaValidator
}

// WithSchemaValidator validates the reverted document for collections that
// enforce a schema.
func (s *RevertService) WithSchemaValidator(validator SchemaValidator) *RevertService {
	s.schema = validator
	return s
}

func NewRevertService(readStore ReadStore, writeStore WriteStore, canonical Canonicalizer, encoder Encoder, decoder Decoder, patcher Patcher, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *RevertService {
	layout = domain.NormalizeStreamLayout(layout)
	historyMode = domain.NormalizeHistoryMode(historyMode)
	return &RevertService{
		readStore:   readStore,
		writeStore:  writeStore,
		canonical:   canonical,
		encoder:     encoder,
		decoder:     decoder,
		patcher:     patcher,
		hasher:      hasher,
		clock:       clock,
		idGen:       idGen,
		layout:      layout,
		historyMode: historyMode,
	}
}

func (s *RevertService) Revert(ctx context.Context, repoPath, collection, docID string, opts RevertOptions) (PutResult, error) {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return PutResult{}, ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return PutResult{}, ErrInvalidCollection
	}

	docID = strings.TrimSpace(docID)
	if docID == "" {
		return PutResult{}, ErrDocIDRequired
	}

	txID := strings.TrimSpace(opts.TxID)
	txHash := strings.TrimSpace(opts.TxHash)
	if txID == "" && txHash == "" {
		return PutResult{}, ErrTxReferenceRequired
	}
	if txID != "" && txHash != "" {
		return PutResult{}, ErrTxReferenceAmbiguous
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return PutResult{}, err
	}

	streamPath := domain.StreamPath(s.layout, collection, docID)
	target, doc, err := s.resolveTarget(ctx, absRepoPath, streamPath, txID, txHash)
	if err != nil {
		return PutResult{}, err
	}

	if target.Tx.Op == domain.TxOpDelete {
		deleteSvc := NewDeleteService(s.writeStore, s.readStore, s.encoder, s.decoder, s.hasher, s.clock, s.idGen, s.layout, s.historyMode)
		return deleteSvc.Delete(ctx, absRepoPath, collection, docID)
	}

	putSvc := NewPutService(s.writeStore, s.canonical, s.encoder, s.hasher, s.clock, s.idGen, s.layout, s.historyMode).
		WithSchemaValidator(s.schema)
	return putSvc.Put(ctx, absRepoPath, collection, docID, doc)
}

// resolveTarget finds the referenced tx and the document as of that tx. The
// lazy walk handles targets on the head chain reading only from the head to
// the newest snapshot at or before the target; anything else (orphan txs, a
// walk that cannot link the chain, unknown references) goes through the full
// load, which keeps the historical semantics.
func (s *RevertService) resolveTarget(ctx context.Context, repoPath, streamPath, txID, txHash string) (chain.Entry, []byte, error) {
	if walker, ok := s.readStore.(StreamWalker); ok {
		target, doc, found, err := s.resolveLazy(ctx, walker, repoPath, streamPath, txID, txHash)
		if err != nil || found {
			return target, doc, err
		}
	}
	return s.resolveFull(ctx, repoPath, streamPath, txID, txHash)
}

func (s *RevertService) resolveLazy(ctx context.Context, walker StreamWalker, repoPath, streamPath, txID, txHash string) (chain.Entry, []byte, bool, error) {
	matches := targetMatcher(txID, txHash)
	// Stop once the target is linked and the walk reached a tx replay can
	// start from (the target itself when it is a snapshot or a tombstone).
	until := func(entries []chain.Entry) bool {
		if !chain.IsSelfContained(entries[len(entries)-1].Tx) {
			return false
		}
		for _, entry := range entries {
			if matches(entry) {
				return true
			}
		}
		return false
	}

	follow := chain.NewFollow(s.decoder, s.hasher, chain.FollowOptions{Until: until})
	err := walker.WalkStreamTxs(ctx, repoPath, streamPath, WalkOptions{}, func(blob TxBlob) (bool, error) {
		return follow.Visit(blob.Path, blob.Bytes)
	})
	if err != nil {
		return chain.Entry{}, nil, false, mapChainErr(err)
	}
	if !follow.Complete() {
		return chain.Entry{}, nil, false, nil
	}

	entries := follow.Entries()
	position := -1
	for i, entry := range entries {
		if !matches(entry) {
			continue
		}
		if position >= 0 {
			return chain.Entry{}, nil, false, ErrTxReferenceAmbiguous
		}
		position = i
	}
	if position < 0 {
		return chain.Entry{}, nil, false, nil
	}

	target := entries[position]
	if target.Tx.Op == domain.TxOpDelete {
		return target, nil, true, nil
	}
	doc, _, err := rehydrateHead(ctx, entries[position:], s.patcher)
	if err != nil {
		return chain.Entry{}, nil, false, err
	}
	return target, doc, true, nil
}

func (s *RevertService) resolveFull(ctx context.Context, repoPath, streamPath, txID, txHash string) (chain.Entry, []byte, error) {
	headHash, err := s.readStore.LoadStreamHead(ctx, repoPath, streamPath)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	if headHash == "" {
		return chain.Entry{}, nil, ErrDocNotFound
	}

	index, err := loadIndex(ctx, s.readStore, s.decoder, s.hasher, repoPath, streamPath)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	targetHash, err := selectTargetHash(index, txID, txHash)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	target, _ := index.Get(targetHash)
	if target.Tx.Op == domain.TxOpDelete {
		return target, nil, nil
	}

	entries, err := index.Chain(targetHash)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	doc, _, err := rehydrateHead(ctx, entries, s.patcher)
	if err != nil {
		return chain.Entry{}, nil, err
	}
	return target, doc, nil
}

func targetMatcher(txID, txHash string) func(chain.Entry) bool {
	if txHash != "" {
		return func(entry chain.Entry) bool { return entry.Hash == txHash }
	}
	return func(entry chain.Entry) bool { return entry.Tx.TxID == txID }
}

// selectTargetHash looks the reference up among every tx of the stream
// (including txs that are not on the head chain) and rejects a tx id that
// names more than one transaction.
func selectTargetHash(index *chain.Index, txID, txHash string) (string, error) {
	if txHash != "" {
		if _, ok := index.Get(txHash); ok {
			return txHash, nil
		}
		return "", ErrTxNotFound
	}

	var match string
	for _, entry := range index.Entries() {
		if entry.Tx.TxID != txID {
			continue
		}
		if match != "" {
			return "", ErrTxReferenceAmbiguous
		}
		match = entry.Hash
	}
	if match == "" {
		return "", ErrTxNotFound
	}
	return match, nil
}
