package doc

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type PutService struct {
	store         WriteStore
	canonicalizer Canonicalizer
	encoder       Encoder
	hasher        Hasher
	clock         Clock
	idGen         IDGenerator
	layout        domain.StreamLayout
	historyMode   domain.HistoryMode
	schema        SchemaValidator
}

// WithSchemaValidator enables schema enforcement for collections that opt in.
func (s *PutService) WithSchemaValidator(validator SchemaValidator) *PutService {
	s.schema = validator
	return s
}

func NewPutService(store WriteStore, canonicalizer Canonicalizer, encoder Encoder, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *PutService {
	layout = domain.NormalizeStreamLayout(layout)
	historyMode = domain.NormalizeHistoryMode(historyMode)
	return &PutService{
		store:         store,
		canonicalizer: canonicalizer,
		encoder:       encoder,
		hasher:        hasher,
		clock:         clock,
		idGen:         idGen,
		layout:        layout,
		historyMode:   historyMode,
	}
}

func (s *PutService) Put(ctx context.Context, repoPath, collection, docID string, payload []byte) (PutResult, error) {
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

	if len(payload) == 0 {
		return PutResult{}, ErrPayloadRequired
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return PutResult{}, err
	}

	streamPath := domain.StreamPath(s.layout, collection, docID)
	// The head is read in every history mode: append chains the tx to it and
	// both modes ask PutTx to verify it did not move (no lost updates).
	headHash, err := s.store.LoadStreamHead(ctx, absRepoPath, streamPath)
	if err != nil {
		return PutResult{}, err
	}
	parentHash := ""
	if s.historyMode != domain.HistoryModeAmend {
		parentHash = headHash
	}

	canonical, err := s.canonicalizer.Canonicalize(ctx, payload)
	if err != nil {
		return PutResult{}, invalidInput(ErrInvalidJSON, err)
	}

	schemaVersion, err := validateDocument(ctx, s.schema, absRepoPath, collection, canonical)
	if err != nil {
		return PutResult{}, err
	}

	txID, err := s.idGen.NewID()
	if err != nil {
		return PutResult{}, err
	}

	tx := domain.Transaction{
		TxID:          txID,
		Timestamp:     s.clock.Now().UnixNano(),
		Collection:    collection,
		DocID:         docID,
		Op:            domain.TxOpPut,
		Snapshot:      canonical,
		ParentHash:    parentHash,
		SchemaVersion: schemaVersion,
	}

	encoded, err := s.encoder.Encode(tx)
	if err != nil {
		return PutResult{}, err
	}

	txHash := s.hasher.SumHex(encoded)

	// The state entry is the stream tx itself (same bytes, ParentHash
	// included), so git stores one blob for both paths.
	result, err := s.store.PutTx(ctx, TxWrite{
		RepoPath:           absRepoPath,
		StreamPath:         streamPath,
		TxBytes:            encoded,
		TxHash:             txHash,
		Tx:                 tx,
		ExpectedStreamHead: expectedStreamHead(headHash),
		StatePath:          domain.StatePath(s.layout, collection, docID),
		StateTxBytes:       encoded,
		StateTxHash:        txHash,
		StateTx:            tx,
	})
	if err != nil {
		return PutResult{}, err
	}

	if result.TxHash == "" {
		result.TxHash = txHash
	}
	if result.TxID == "" {
		result.TxID = txID
	}

	return result, nil
}

// expectedStreamHead maps the head a writer read to TxWrite.ExpectedStreamHead.
func expectedStreamHead(headHash string) string {
	if headHash == "" {
		return ExpectNoStream
	}
	return headHash
}
