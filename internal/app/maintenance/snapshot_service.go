package maintenance

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// SnapshotService bounds the cost of reading a document. A read replays a
// stream from its newest transaction that carries the whole document; when
// that means more transactions than a threshold, the service appends a MERGE
// transaction carrying the document at the head, and later reads start
// there.
//
// Invariants: the ports are bound to repoPath too; the composition root
// builds them from the path the driver resolved. mode is append or amend.
// Concurrency: the fields are set by NewSnapshotService and never change, so
// Snapshot may run from several goroutines at once when the ports allow it.
// Two runs that read the same HEAD never both write: each write is
// conditional on the HEAD it read, and the second fails with
// chain.IssueWriteSnapshot.
type SnapshotService struct {
	repoPath      string
	ports         SnapshotPorts
	canonicalizer chain.Canonicalizer
	encoder       chain.Encoder
	decoder       chain.Decoder
	patcher       chain.Patcher
	hasher        chain.Hasher
	clock         chain.Clock
	ids           chain.IDGenerator
	mode          domain.HistoryMode
}

// NewSnapshotService builds a SnapshotService bound to the repository at
// repoPath, over ports bound to the same repository and the codecs
// (canonicalizer, encoder, decoder, patcher, hasher, clock, ids). A blank
// repoPath is kept as it is and refused by Snapshot. mode is the history
// mode of the repository: in amend mode a snapshot names no parent, and any
// value but append and amend counts as append (domain.NormalizeHistoryMode).
func NewSnapshotService(repoPath string, ports SnapshotPorts, codecs chain.Codecs, mode domain.HistoryMode) *SnapshotService {
	return &SnapshotService{
		repoPath:      repoPath,
		ports:         ports,
		canonicalizer: codecs.Canonicalizer,
		encoder:       codecs.Encoder,
		decoder:       codecs.Decoder,
		patcher:       codecs.Patcher,
		hasher:        codecs.Hasher,
		clock:         codecs.Clock,
		ids:           codecs.IDs,
		mode:          domain.NormalizeHistoryMode(mode),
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
	streams, err := s.ports.Streams.ListDocStreams(ctx)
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
	snapshotFailed  snapshotAction = iota // a chain.Issue says why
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
// document id and schema version, and, in append mode, the head as parent
// (domain.NextTx).
// Errors: none; every failure becomes an issue with one of the chain.Issue*
// codes of SnapshotResult.Issues.
// Concurrency: the write is conditional on the HEAD that was read
// (ExpectedStreamHead, also in amend mode, where the snapshot names no
// parent), so a stream that moved meanwhile fails with
// chain.IssueWriteSnapshot instead of losing the newer transaction.
// Why only the suffix is loaded: chain.Load stops at the newest
// self-contained transaction, lazily when the store can walk. That suffix is
// exactly what a read replays, so its length is the cost being bounded, and
// a stream snapshotted once costs one transaction read on later runs until
// enough patches accumulate.
//
// Time: O(b + k·d) | Space: O(b + d), with k, b and d as in Snapshot.
func (s *SnapshotService) snapshotStream(ctx context.Context, streamPath string, opts SnapshotOptions) (snapshotAction, chain.Issue) {
	entries, err := chain.Load(ctx, chain.NewStreamSource(s.ports.Read, streamPath), s.decoder, s.hasher, chain.LoadOptions{Validate: true})
	if err != nil {
		return snapshotFailed, chain.IssueOf(streamPath, err)
	}
	if len(entries) <= opts.Threshold {
		return snapshotSkipped, chain.Issue{}
	}

	state, err := chain.Rehydrate(ctx, entries, s.patcher)
	switch {
	case err != nil:
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueRehydrate, err.Error())
	case state.Deleted:
		return snapshotSkipped, chain.Issue{}
	case state.Doc == nil:
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueRehydrate, domain.ErrDocNotFound.Error())
	}
	canonical, err := s.canonicalizer.Canonicalize(ctx, state.Doc)
	if err != nil {
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueCanonicalize, err.Error())
	}
	txID, err := s.ids.NewID()
	if err != nil {
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueWriteSnapshot, err.Error())
	}

	head := state.Head
	tx := domain.NextTx(domain.Transaction{
		Collection:    head.Tx.Collection,
		DocID:         head.Tx.DocID,
		Op:            domain.TxOpMerge,
		Snapshot:      canonical,
		SchemaVersion: head.Tx.SchemaVersion,
	}, txID, s.clock.Now(), head.Hash, s.mode)
	encoded, err := s.encoder.Encode(tx)
	if err != nil {
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueWriteSnapshot, err.Error())
	}
	if opts.DryRun {
		return snapshotPlanned, chain.Issue{}
	}
	_, err = s.ports.Write.PutTx(ctx, chain.TxWrite{
		StreamPath:         streamPath,
		TxBytes:            encoded,
		TxHash:             s.hasher.SumHex(encoded),
		Tx:                 tx,
		HistoryMode:        s.mode,
		ExpectedStreamHead: head.Hash,
	})
	if err != nil {
		return snapshotFailed, chain.NewIssue(streamPath, chain.IssueWriteSnapshot, err.Error())
	}
	return snapshotCreated, chain.Issue{}
}
