package doc

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type DeleteService struct {
	writeStore  WriteStore
	readStore   ReadStore
	encoder     Encoder
	decoder     Decoder
	hasher      Hasher
	clock       Clock
	idGen       IDGenerator
	layout      domain.StreamLayout
	historyMode domain.HistoryMode
}

func NewDeleteService(writeStore WriteStore, readStore ReadStore, encoder Encoder, decoder Decoder, hasher Hasher, clock Clock, idGen IDGenerator, layout domain.StreamLayout, historyMode domain.HistoryMode) *DeleteService {
	layout = domain.NormalizeStreamLayout(layout)
	historyMode = domain.NormalizeHistoryMode(historyMode)
	return &DeleteService{
		writeStore:  writeStore,
		readStore:   readStore,
		encoder:     encoder,
		decoder:     decoder,
		hasher:      hasher,
		clock:       clock,
		idGen:       idGen,
		layout:      layout,
		historyMode: historyMode,
	}
}

func (s *DeleteService) Delete(ctx context.Context, repoPath, collection, docID string) (PutResult, error) {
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

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return PutResult{}, err
	}

	streamPath := domain.StreamPath(s.layout, collection, docID)
	headBlob, err := s.readStore.LoadHeadTx(ctx, absRepoPath, streamPath)
	if err != nil {
		return PutResult{}, err
	}
	if len(headBlob.Bytes) == 0 {
		return PutResult{}, ErrDocNotFound
	}

	headTx, err := s.decoder.Decode(headBlob.Bytes)
	if err != nil {
		return PutResult{}, err
	}
	if headTx.Op == domain.TxOpDelete {
		return PutResult{}, ErrDocDeleted
	}

	headHash := s.hasher.SumHex(headBlob.Bytes)
	parentHash := ""
	if s.historyMode != domain.HistoryModeAmend {
		parentHash = headHash
	}
	txID, err := s.idGen.NewID()
	if err != nil {
		return PutResult{}, err
	}

	tx := domain.Transaction{
		TxID:       txID,
		Timestamp:  s.clock.Now().UnixNano(),
		Collection: collection,
		DocID:      docID,
		Op:         domain.TxOpDelete,
		ParentHash: parentHash,
	}

	encoded, err := s.encoder.Encode(tx)
	if err != nil {
		return PutResult{}, err
	}

	txHash := s.hasher.SumHex(encoded)
	// The tombstone is stored once: the state entry reuses the stream bytes.
	result, err := s.writeStore.PutTx(ctx, TxWrite{
		RepoPath:           absRepoPath,
		StreamPath:         streamPath,
		TxBytes:            encoded,
		TxHash:             txHash,
		Tx:                 tx,
		ExpectedStreamHead: headHash,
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
