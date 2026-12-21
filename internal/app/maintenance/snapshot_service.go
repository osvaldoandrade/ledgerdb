package maintenance

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

const (
	IssueHeadRead      = "head_read"
	IssueHeadMissing   = "head_missing"
	IssueTxRead        = "tx_read"
	IssueTxMissing     = "tx_missing"
	IssueTxDecode      = "tx_decode"
	IssueTxInvalid     = "tx_invalid"
	IssueChain         = "chain_invalid"
	IssueRehydrate     = "rehydrate_failed"
	IssueCanonicalize  = "canonicalize_failed"
	IssueWriteSnapshot = "write_failed"
)

type SnapshotService struct {
	lister        StreamLister
	readStore     ReadStore
	writeStore    WriteStore
	canonicalizer Canonicalizer
	encoder       Encoder
	decoder       Decoder
	patcher       Patcher
	hasher        Hasher
	clock         Clock
	idGen         IDGenerator
	historyMode   domain.HistoryMode
}

func NewSnapshotService(lister StreamLister, readStore ReadStore, writeStore WriteStore, canonicalizer Canonicalizer, encoder Encoder, decoder Decoder, patcher Patcher, hasher Hasher, clock Clock, idGen IDGenerator, historyMode domain.HistoryMode) *SnapshotService {
	historyMode = domain.NormalizeHistoryMode(historyMode)
	return &SnapshotService{
		lister:        lister,
		readStore:     readStore,
		writeStore:    writeStore,
		canonicalizer: canonicalizer,
		encoder:       encoder,
		decoder:       decoder,
		patcher:       patcher,
		hasher:        hasher,
		clock:         clock,
		idGen:         idGen,
		historyMode:   historyMode,
	}
}

func (s *SnapshotService) Snapshot(ctx context.Context, repoPath string, opts SnapshotOptions) (SnapshotResult, error) {
	if opts.Threshold <= 0 {
		return SnapshotResult{}, ErrInvalidThreshold
	}
	if opts.Max < 0 {
		return SnapshotResult{}, ErrInvalidMax
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return SnapshotResult{}, err
	}

	streams, err := s.lister.ListDocStreams(ctx, absRepoPath)
	if err != nil {
		return SnapshotResult{}, err
	}

	result := SnapshotResult{Streams: len(streams), DryRun: opts.DryRun}
	for _, streamPath := range streams {
		if err := ctx.Err(); err != nil {
			return SnapshotResult{}, err
		}

		if opts.Max > 0 && (result.Snapshotted+result.Planned) >= opts.Max {
			result.Truncated = true
			break
		}

		result.Processed++
		action, issues := s.snapshotStream(ctx, absRepoPath, streamPath, opts, !opts.DryRun)
		if len(issues) > 0 {
			result.Issues = append(result.Issues, issues...)
			continue
		}
		switch action {
		case snapshotCreated:
			result.Snapshotted++
		case snapshotPlanned:
			result.Planned++
		case snapshotSkipped:
			result.Skipped++
		}
	}

	return result, nil
}

type snapshotAction int

const (
	snapshotNone snapshotAction = iota
	snapshotSkipped
	snapshotPlanned
	snapshotCreated
)

// snapshotStream writes a MERGE snapshot when reading the document would
// replay more than opts.Threshold txs. Only the suffix of the chain after the
// newest self-contained tx is loaded (lazily when the store can walk): that
// suffix is exactly what a read replays, so a stream snapshotted once is
// skipped on later runs until enough new patches accumulate.
func (s *SnapshotService) snapshotStream(ctx context.Context, repoPath, streamPath string, opts SnapshotOptions, apply bool) (snapshotAction, []Issue) {
	entries, err := chain.Load(ctx, doc.NewChainSource(s.readStore, repoPath, streamPath), s.decoder, s.hasher, chain.LoadOptions{Validate: true})
	if err != nil {
		return snapshotNone, []Issue{loadIssue(streamPath, err)}
	}

	if len(entries) <= opts.Threshold {
		return snapshotSkipped, nil
	}

	state, err := chain.Rehydrate(ctx, entries, s.patcher)
	if err != nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueRehydrate, err)}
	}
	if state.Deleted {
		return snapshotSkipped, nil
	}
	if state.Doc == nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueRehydrate, doc.ErrDocNotFound)}
	}

	canonical, err := s.canonicalizer.Canonicalize(ctx, state.Doc)
	if err != nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueCanonicalize, err)}
	}

	txID, err := s.idGen.NewID()
	if err != nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueWriteSnapshot, err)}
	}

	headTx := state.Head.Tx
	newTx := domain.Transaction{
		TxID:          txID,
		Timestamp:     s.clock.Now().UnixNano(),
		Collection:    headTx.Collection,
		DocID:         headTx.DocID,
		Op:            domain.TxOpMerge,
		Snapshot:      canonical,
		SchemaVersion: headTx.SchemaVersion,
	}
	if s.historyMode != domain.HistoryModeAmend {
		newTx.ParentHash = state.Head.Hash
	}

	encoded, err := s.encoder.Encode(newTx)
	if err != nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueWriteSnapshot, err)}
	}

	txHash := s.hasher.SumHex(encoded)
	if !apply {
		return snapshotPlanned, nil
	}

	_, err = s.writeStore.PutTx(ctx, doc.TxWrite{
		RepoPath:   repoPath,
		StreamPath: streamPath,
		TxBytes:    encoded,
		TxHash:     txHash,
		Tx:         newTx,
		// Refuse to snapshot over a head that moved since it was read (also
		// in amend mode, where ParentHash is empty).
		ExpectedStreamHead: state.Head.Hash,
	})
	if err != nil {
		return snapshotNone, []Issue{newIssue(streamPath, IssueWriteSnapshot, err)}
	}

	return snapshotCreated, nil
}

// loadIssue classifies a chain load failure with the historical issue codes.
func loadIssue(streamPath string, err error) Issue {
	switch {
	case errors.Is(err, chain.ErrStreamNotFound), errors.Is(err, doc.ErrDocNotFound):
		return newIssue(streamPath, IssueHeadMissing, errors.New("HEAD not found"))
	case errors.Is(err, chain.ErrNoTxs):
		return newIssue(streamPath, IssueTxMissing, err)
	case errors.Is(err, chain.ErrDecode):
		return newIssue(streamPath, IssueTxDecode, err)
	case errors.Is(err, chain.ErrInvalidTx):
		return newIssue(streamPath, IssueTxInvalid, err)
	case chain.IsStructural(err):
		return newIssue(streamPath, IssueChain, err)
	default:
		return newIssue(streamPath, IssueTxRead, err)
	}
}

func newIssue(streamPath, code string, err error) Issue {
	return Issue{
		StreamPath: streamPath,
		Code:       code,
		Message:    err.Error(),
	}
}
