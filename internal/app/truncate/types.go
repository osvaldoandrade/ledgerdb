package truncate

import "errors"

// The errors of the package a caller can match with errors.Is. The CLI maps
// each one to an exit code (invalid input) and prints its text, so both are
// behaviour.
var (
	// ErrTruncateThresholdRequired is returned when --before is empty.
	ErrTruncateThresholdRequired = errors.New("truncate threshold is required (--before)")

	// ErrTruncateConfirmation is returned when truncate is invoked without
	// --yes and outside of dry-run mode.
	ErrTruncateConfirmation = errors.New("truncate records a plan and safety branches (no data is removed); pass --yes to confirm or --dry-run to preview")

	// ErrInvalidThreshold is returned when --before cannot be parsed, and
	// also for an invalid collection name
	// (TestTruncatePlansOneCollectionInPathOrder pins it).
	ErrInvalidThreshold = errors.New("invalid truncate threshold")
)

// TruncateOptions controls history truncation.
type TruncateOptions struct { //nolint:revive // the name repeats the package's, and TestCharTruncateDataTypeShapes pins it
	// Before is the threshold (--before): a Unix time in seconds,
	// milliseconds, microseconds or nanoseconds, told apart by magnitude, an
	// RFC 3339 time or date, or a transaction id.
	Before string
	// Collection limits the plan to one collection; blank plans them all.
	Collection string
	// DryRun plans without recording anything.
	DryRun bool
	// Yes confirms recording the plan; required outside a dry run.
	Yes bool
}

// TruncatePlan describes what a history truncation would do. Truncate
// records its threshold, its collection and its totals (see
// TruncateExecution); no transaction is removed.
type TruncatePlan struct { //nolint:revive // the name repeats the package's, and TestCharTruncateDataTypeShapes pins it
	// ThresholdTimestamp is the threshold in Unix nanoseconds, zero when it
	// is a transaction id.
	ThresholdTimestamp int64
	// ThresholdTxID is the threshold transaction id, empty when it is a time.
	ThresholdTxID string
	// Collection is the collection the plan is limited to, or empty.
	Collection string
	// Streams lists the streams that would drop transactions, by path.
	Streams []TruncateStreamPlan
}

// TruncateStreamPlan describes the action for a single stream.
type TruncateStreamPlan struct { //nolint:revive // the name repeats the package's, and TestCharTruncateDataTypeShapes pins it
	// StreamPath is the path of the stream.
	StreamPath string
	// KeptTx counts the transactions kept: from the oldest one at or after
	// the threshold to the head, and at least the head.
	KeptTx int
	// DroppedTx counts the transactions a future history rewrite would drop.
	DroppedTx int
	// NewBaseHash is the hash of the first kept transaction when it carries
	// the whole document, the base a rewrite could start from; empty when a
	// base snapshot would have to be synthesised.
	NewBaseHash string
}

// TruncateExecution describes what truncate recorded. History is NOT
// rewritten and no data is removed: BackupBranch points at main as it was,
// and NewBranch holds a commit (PlanCommit, same tree as main) on top of
// the commit the plan was computed on, whose message records the threshold
// and the collection of the plan and the totals of its streams. The streams
// themselves are not listed there: an operator or a future compaction that
// acts on the plan computes them again from the parent of the commit and
// the threshold.
type TruncateExecution struct { //nolint:revive // the name repeats the package's, and TestCharTruncateDataTypeShapes pins it
	// BackupBranch is the full name of the safety branch, e.g.
	// refs/heads/ledgerdb-backup-pretruncate-<utc>.
	BackupBranch string
	// NewBranch is the full name of the branch of the plan, e.g.
	// refs/heads/ledgerdb-truncated-<utc>.
	NewBranch string
	// PlanCommit is the commit recording the plan; empty when the git binary
	// was unavailable and NewBranch simply points at main.
	PlanCommit string
}

// TruncateResult is what Service.Truncate returns to the CLI. No encoder
// reads its JSON tags (the CLI encodes a struct of its own):
// TestCharTruncateDataTypeShapes pins them.
type TruncateResult struct { //nolint:revive // the name repeats the package's, and TestCharTruncateDataTypeShapes pins it
	// Plan is the plan, recorded unless DryRun.
	Plan TruncatePlan `json:"plan"`
	// Execution says where the plan was recorded; nil in a dry run.
	Execution *TruncateExecution `json:"execution,omitempty"`
	// DryRun echoes TruncateOptions.DryRun.
	DryRun bool `json:"dry_run"`
}
