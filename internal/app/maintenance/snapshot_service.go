package maintenance

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Issue codes, one per way the snapshot of a stream can fail. They are keys
// of the JSON output of `maintenance snapshot`, so their values never change.
const (
	// IssueHeadRead belongs to the output contract but is never produced: a
	// HEAD that cannot be read is reported as IssueTxRead, like any other
	// failure to read the stream.
	IssueHeadRead = "head_read"
	// IssueHeadMissing: the stream has no HEAD.
	IssueHeadMissing = "head_missing"
	// IssueTxRead: the store could not read the stream.
	IssueTxRead = "tx_read"
	// IssueTxMissing: the HEAD exists but the stream holds no transaction.
	IssueTxMissing = "tx_missing"
	// IssueTxDecode: a transaction read for the replay does not decode.
	IssueTxDecode = "tx_decode"
	// IssueTxInvalid: a transaction decodes but fails validation.
	IssueTxInvalid = "tx_invalid"
	// IssueChain: the transactions do not link into one chain (the HEAD's
	// target or a parent is missing, a cycle, two files with one content).
	IssueChain = "chain_invalid"
	// IssueRehydrate: the chain links but the document cannot be rebuilt.
	IssueRehydrate = "rehydrate_failed"
	// IssueCanonicalize: the rebuilt document cannot be made canonical JSON.
	IssueCanonicalize = "canonicalize_failed"
	// IssueWriteSnapshot: the snapshot transaction could not be built or
	// written, also when the stream moved after it was read.
	IssueWriteSnapshot = "write_failed"
)

// loadIssueKinds names the issue of each kind of chain.Load failure, tested
// in order; message, when set, replaces the error's text. Two errors mean "no
// HEAD": chain.ErrStreamNotFound from a full load, and doc.ErrDocNotFound
// from the store (a lazy walk of a stream without HEAD returns it); both
// read "HEAD not found", as they always have. A failure of no listed kind is
// IssueChain when chain.IsStructural says so, and IssueTxRead otherwise (see
// loadIssue). Read-only.
var loadIssueKinds = [...]struct {
	kind    error
	code    string
	message string
}{
	{chain.ErrStreamNotFound, IssueHeadMissing, "HEAD not found"},
	{doc.ErrDocNotFound, IssueHeadMissing, "HEAD not found"},
	{chain.ErrNoTxs, IssueTxMissing, ""},
	{chain.ErrDecode, IssueTxDecode, ""},
	{chain.ErrInvalidTx, IssueTxInvalid, ""},
}

// SnapshotService bounds the cost of reading a document. A read replays a
// stream from its newest transaction that carries the whole document; when
// that means more transactions than a threshold, the service appends a MERGE
// transaction carrying the document at the head, and later reads start
// there.
//
// Invariants: the lister and both stores are bound to repoPath too; the
// composition root builds them from the path the driver resolved.
// Concurrency: the fields are set by NewSnapshotService and never change, so
// Snapshot may run from several goroutines at once when the ports allow it.
// Two runs that read the same HEAD never both write: each write is
// conditional on the HEAD it read, and the second fails with
// IssueWriteSnapshot.
type SnapshotService struct {
	repoPath      string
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
	// historyMode is append or amend (normalized by NewSnapshotService).
	historyMode domain.HistoryMode
}

// NewSnapshotService builds a SnapshotService bound to the repository at
// repoPath, over a lister and stores bound to the same repository. A blank
// repoPath is kept as it is and refused by Snapshot. historyMode is the
// history mode of the repository: in amend mode a snapshot names no parent,
// and any value but append and amend counts as append
// (domain.NormalizeHistoryMode).
func NewSnapshotService(repoPath string, lister StreamLister, readStore ReadStore, writeStore WriteStore, canonicalizer Canonicalizer, encoder Encoder, decoder Decoder, patcher Patcher, hasher Hasher, clock Clock, idGen IDGenerator, historyMode domain.HistoryMode) *SnapshotService {
	return &SnapshotService{
		repoPath:      repoPath,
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
		historyMode:   domain.NormalizeHistoryMode(historyMode),
	}
}

// Snapshot visits the document streams of the repository the service is
// bound to in the lister's order and snapshots each one whose read replays
// more than opts.Threshold transactions, until opts.Max snapshots are
// written (or planned, in a dry run).
//
// Requires: opts.Threshold >= 1 and opts.Max >= 0.
// Guarantees: a stream that fails is reported in Issues and the run goes on
// with the next one; snapshots written before an error stay written.
// Errors: ErrInvalidThreshold, ErrInvalidMax and domain.ErrRepoPathRequired
// for a blank bound path, tested in this order before any port is called;
// the lister's error as it is; ctx.Err() when the context ends, noticed
// between two streams. Every error comes with a zero result, even after
// snapshots were written.
// Concurrency: see SnapshotService; the streams are visited one at a time.
//
// Time: O(S + Σ(b + k·d)) | Space: O(S + b + d), where S is the number of
// streams and, for one stream, k is the number of transactions a read
// replays (those since the newest self-contained one), b the bytes of the
// transactions loaded (the k replayed ones when the store can walk, all of
// them otherwise) and d the size of the document.
func (s *SnapshotService) Snapshot(ctx context.Context, opts SnapshotOptions) (SnapshotResult, error) {
	if opts.Threshold <= 0 {
		return SnapshotResult{}, ErrInvalidThreshold
	}
	if opts.Max < 0 {
		return SnapshotResult{}, ErrInvalidMax
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return SnapshotResult{}, err
	}
	streams, err := s.lister.ListDocStreams(ctx)
	if err != nil {
		return SnapshotResult{}, err
	}

	result := SnapshotResult{Streams: len(streams), DryRun: opts.DryRun}
	for _, streamPath := range streams {
		if err := ctx.Err(); err != nil {
			return SnapshotResult{}, err
		}
		if opts.Max > 0 && result.Snapshotted+result.Planned >= opts.Max {
			result.Truncated = true
			break
		}
		result.Processed++
		switch action, issue := s.snapshotStream(ctx, streamPath, opts); action {
		case snapshotFailed:
			result.Issues = append(result.Issues, issue)
		case snapshotSkipped:
			result.Skipped++
		case snapshotPlanned:
			result.Planned++
		case snapshotCreated:
			result.Snapshotted++
		}
	}
	return result, nil
}

// snapshotAction is the outcome of one stream in a snapshot run. Each value
// but snapshotFailed names the counter of SnapshotResult it adds to.
type snapshotAction int

const (
	snapshotFailed  snapshotAction = iota // an Issue says why
	snapshotSkipped                       // no snapshot needed
	snapshotPlanned                       // a dry run would write one
	snapshotCreated                       // one was written
)

// snapshotStream snapshots the stream at streamPath when a read of it would
// replay more than opts.Threshold transactions; in a dry run it only says
// that it would.
//
// Guarantees: snapshotFailed comes with the issue that explains it, any
// other outcome with a zero Issue. The snapshot is a MERGE carrying the
// canonical JSON of the document at the head, with the head's collection,
// document id and schema version, and, in append mode, the head as parent.
// Errors: none; every failure becomes an issue with one of the Issue* codes.
// Concurrency: the write is conditional on the HEAD that was read
// (ExpectedStreamHead, also in amend mode, where the snapshot names no
// parent), so a stream that moved meanwhile fails with IssueWriteSnapshot
// instead of losing the newer transaction.
// Why only the suffix is loaded: chain.Load stops at the newest
// self-contained transaction, lazily when the store can walk. That suffix is
// exactly what a read replays, so its length is the cost being bounded, and
// a stream snapshotted once costs one transaction read on later runs until
// enough patches accumulate.
//
// Time: O(b + k·d) | Space: O(b + d), with k, b and d as in Snapshot.
func (s *SnapshotService) snapshotStream(ctx context.Context, streamPath string, opts SnapshotOptions) (snapshotAction, Issue) {
	entries, err := chain.Load(ctx, doc.NewChainSource(s.readStore, streamPath), s.decoder, s.hasher, chain.LoadOptions{Validate: true})
	if err != nil {
		return snapshotFailed, loadIssue(streamPath, err)
	}
	if len(entries) <= opts.Threshold {
		return snapshotSkipped, Issue{}
	}

	state, err := chain.Rehydrate(ctx, entries, s.patcher)
	switch {
	case err != nil:
		return snapshotFailed, newIssue(streamPath, IssueRehydrate, err)
	case state.Deleted:
		return snapshotSkipped, Issue{}
	case state.Doc == nil:
		return snapshotFailed, newIssue(streamPath, IssueRehydrate, doc.ErrDocNotFound)
	}
	canonical, err := s.canonicalizer.Canonicalize(ctx, state.Doc)
	if err != nil {
		return snapshotFailed, newIssue(streamPath, IssueCanonicalize, err)
	}
	txID, err := s.idGen.NewID()
	if err != nil {
		return snapshotFailed, newIssue(streamPath, IssueWriteSnapshot, err)
	}

	tx := domain.Transaction{
		TxID:          txID,
		Timestamp:     s.clock.Now().UnixNano(),
		Collection:    state.Head.Tx.Collection,
		DocID:         state.Head.Tx.DocID,
		Op:            domain.TxOpMerge,
		Snapshot:      canonical,
		SchemaVersion: state.Head.Tx.SchemaVersion,
	}
	if s.historyMode != domain.HistoryModeAmend {
		tx.ParentHash = state.Head.Hash
	}
	encoded, err := s.encoder.Encode(tx)
	if err != nil {
		return snapshotFailed, newIssue(streamPath, IssueWriteSnapshot, err)
	}
	if opts.DryRun {
		return snapshotPlanned, Issue{}
	}
	_, err = s.writeStore.PutTx(ctx, doc.TxWrite{
		StreamPath:         streamPath,
		TxBytes:            encoded,
		TxHash:             s.hasher.SumHex(encoded),
		Tx:                 tx,
		ExpectedStreamHead: state.Head.Hash,
	})
	if err != nil {
		return snapshotFailed, newIssue(streamPath, IssueWriteSnapshot, err)
	}
	return snapshotCreated, Issue{}
}

// loadIssue turns a failure of chain.Load into the issue of streamPath (see
// loadIssueKinds). Concurrency: it reads only its arguments and the
// read-only table, so any goroutine may call it.
//
// Time: O(K·w + m) | Space: O(m), where K is the number of kinds, w the
// length of err's chain of wrapped errors and m the length of its text.
func loadIssue(streamPath string, err error) Issue {
	for _, k := range loadIssueKinds {
		if !errors.Is(err, k.kind) {
			continue
		}
		if k.message != "" {
			return Issue{StreamPath: streamPath, Code: k.code, Message: k.message}
		}
		return newIssue(streamPath, k.code, err)
	}
	if chain.IsStructural(err) {
		return newIssue(streamPath, IssueChain, err)
	}
	return newIssue(streamPath, IssueTxRead, err)
}

// newIssue reports that the snapshot of streamPath failed with code because
// of err. Concurrency: as loadIssue.
//
// Time: O(m) | Space: O(m), where m is the length of err's text.
func newIssue(streamPath, code string, err error) Issue {
	return Issue{StreamPath: streamPath, Code: code, Message: err.Error()}
}
