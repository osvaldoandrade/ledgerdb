package maintenance

import "github.com/osvaldoandrade/ledgerdb/internal/app/chain"

// GCOptions configures GCService.GC.
type GCOptions struct {
	// Prune is the expiry git gc gives unreachable objects: a git date such
	// as "now" or "2.weeks.ago". Blank keeps git's default (two weeks).
	Prune string
}

// SnapshotOptions configures SnapshotService.Snapshot.
type SnapshotOptions struct {
	// Threshold is how many transactions a read may replay before its stream
	// is snapshotted: a stream with more is compacted, one with this many or
	// fewer is skipped. It must be at least 1 (ErrInvalidThreshold).
	Threshold int
	// Max bounds the snapshots written, or planned in a dry run, by one call;
	// zero means no bound. It must not be negative (ErrInvalidMax).
	Max int
	// DryRun counts the snapshots as Planned instead of writing them.
	DryRun bool
}

// Validate checks the options a driver took from its user: the one rule of
// a snapshot run's options, which Snapshot applies first and a driver that
// has work of its own before the run (the CLI's fetch) applies before it.
//
// Errors, in this order: ErrInvalidThreshold, itself, for a Threshold below
// one; ErrInvalidMax, itself, for a negative Max.
func (o SnapshotOptions) Validate() error {
	switch {
	case o.Threshold <= 0:
		return ErrInvalidThreshold
	case o.Max < 0:
		return ErrInvalidMax
	}
	return nil
}

// SnapshotResult counts what SnapshotService.Snapshot did. Every processed
// stream counts once, in exactly one of Snapshotted, Planned, Skipped and
// Issues.
type SnapshotResult struct {
	// Streams is the number of document streams in the repository.
	Streams int
	// Processed is the number of streams examined before the run ended.
	Processed int
	// Snapshotted counts the snapshots written.
	Snapshotted int
	// Planned counts the snapshots a dry run would have written.
	Planned int
	// Skipped counts the streams that need no snapshot: at or below the
	// threshold, or deleted.
	Skipped int
	// Truncated reports that Max stopped the run with streams left
	// unexamined, whatever those streams hold. It is false when the limit is
	// reached on the last stream.
	Truncated bool
	// DryRun echoes SnapshotOptions.DryRun.
	DryRun bool
	// Issues lists the streams that could not be snapshotted, in the order
	// they were examined, each with one of the chain.Issue* codes a snapshot
	// produces: IssueHeadMissing, IssueTxRead, IssueTxMissing, IssueTxDecode,
	// IssueTxInvalid, IssueChain, IssueRehydrate, IssueCanonicalize and
	// IssueWriteSnapshot.
	Issues []chain.Issue
}
