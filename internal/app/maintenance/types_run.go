package maintenance

import (
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Parameters of the maintenance run. They are handed to git, printed by
// `maintenance run --help` or stored in the record, so they never change.
const (
	// DefaultLockTimeout bounds how long `maintenance run` waits for
	// in-flight writers to release the repository before giving up with
	// domain.ErrRepoBusy.
	DefaultLockTimeout = 2 * time.Minute
	// ReflogExpire keeps 90 days of ref history (git's default for reachable
	// entries), enough to recover from operator mistakes.
	ReflogExpire = "90.days.ago"
	// UnreachableExpire is the grace period before unreachable objects are
	// deleted. It protects objects written by concurrent git processes that
	// are not visible from any ref yet (git's own gc default).
	UnreachableExpire = "2.weeks.ago"
	// OrphanPackExpire is the age at which the repack step deletes a pack
	// file that has no index, or an index that has no pack file. git renames
	// a new pack file into place before its index, ledgerdb and go-git the
	// index before its pack file, so a younger one may belong to a pack that
	// is still being written.
	OrphanPackExpire = time.Hour
	// RecordVersion is the format version of the maintenance record file.
	RecordVersion = 1
)

// Step names reported in RunResult.Steps, in execution order.
const (
	StepPackRefs     = "pack-refs"
	StepReflogExpire = "reflog-expire"
	StepRepack       = "repack"
	StepPrune        = "prune"
	StepFsck         = "fsck"
	StepSidecar      = "sqlite"
)

// Step statuses of StepResult.Status.
const (
	StepOK      = "ok"
	StepSkipped = "skipped"
	StepFailed  = "failed"
)

// RunOptions configures one maintenance run.
type RunOptions struct {
	// Full repacks everything into one pack (plus a cruft pack for recent
	// unreachable objects) instead of the cheap incremental repack.
	Full bool
	// Fsck runs a connectivity check after repacking.
	Fsck bool
	// DBPath, when not blank, also checkpoints and optimizes the SQLite
	// sidecar at that path.
	DBPath string
	// LockTimeout bounds the wait for the exclusive repository lock
	// (DefaultLockTimeout when zero or negative).
	LockTimeout time.Duration
}

// StepResult reports one maintenance step.
type StepResult struct {
	// Name is one of the Step* names.
	Name string
	// Status is StepOK, StepSkipped or StepFailed.
	Status string
	// Detail says what the step did, why it was skipped, or the text of its
	// error.
	Detail string
	// Duration is the time the step took; zero for a skipped step that did
	// not run, never negative.
	Duration time.Duration
}

// FsckReport is the outcome of the connectivity check.
type FsckReport struct {
	OK bool
	// Output is git's output, which names the problems when OK is false.
	Output string
}

// SidecarReport is the outcome of the SQLite sidecar maintenance.
type SidecarReport struct {
	Path string
	// Skipped reports that the sidecar was left alone, Reason why (a
	// database that does not exist).
	Skipped bool
	Reason  string
	// WAL checkpoint result: Busy is 1 when readers prevented a complete
	// checkpoint; LogFrames is -1 when the database is not in WAL mode. A
	// complete TRUNCATE checkpoint resets the log, so both counts read 0.
	Busy               int64
	LogFrames          int64
	CheckpointedFrames int64
	// Optimized reports that the query planner statistics were refreshed.
	Optimized bool
}

// RunResult is the outcome of RunService.Run.
type RunResult struct {
	// RepoPath is the repository the service is bound to, which the driver
	// resolved to an absolute path.
	RepoPath string
	// Status is domain.MaintenanceOK or domain.MaintenanceFailed; empty when
	// the lock was not taken.
	Status string
	// Strategy is the repack strategy git used (see RepoMaintainer.Repack).
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	// Before and After are the object counts before the first step and after
	// the last count that succeeded.
	Before domain.ObjectStats
	After  domain.ObjectStats
	// Steps are the steps that ran or were skipped, in order; after a
	// failure, the failed step is the last one.
	Steps []StepResult
	// Fsck is the connectivity report, nil when the check did not run.
	Fsck *FsckReport
	// Sidecar is the sidecar report, nil when the sidecar step did not run.
	Sidecar *SidecarReport
	// OrphanPacksRemoved counts the pack files and indexes left without
	// their counterpart that the repack step deleted.
	OrphanPacksRemoved int
}

// Duration is the wall time of the run: zero for a run that did not finish
// and when the clock stepped back.
func (r RunResult) Duration() time.Duration {
	return max(r.FinishedAt.Sub(r.StartedAt), 0)
}
