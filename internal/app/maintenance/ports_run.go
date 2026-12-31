package maintenance

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// RepoMaintainer is the git plumbing behind RunService, bound to the
// repository the service is bound to: the lock of a run, the count of its
// object database, its steps and its record. The git adapter shells out to
// the git CLI, since go-git can neither repack nor prune.
//
// Requires: the methods of the steps (PackRefs, ExpireReflogs, Repack,
// RemoveOrphanPacks, PruneLoose and CheckConnectivity) are called only while
// the exclusive lock is held, because repacking and pruning delete files
// that concurrent writers could otherwise still reference. LockExclusive
// takes that lock; ReadRecord and WriteRecord need none (the record is
// replaced whole); and ObjectStats only reads, so it may be called without
// the lock too.
// Why one interface: one adapter implements the run, no step has an
// implementation or a fake of its own, and the tests fake the whole.
type RepoMaintainer interface {
	// LockExclusive blocks the LedgerDB writers of the repository (and its
	// readers in this process) until Unlock is called. It fails with an
	// error that wraps domain.ErrRepoBusy when the lock is not taken before
	// timeout.
	LockExclusive(ctx context.Context, timeout time.Duration) (Unlocker, error)
	// ObjectStats counts the loose objects and pack files on disk. It only
	// reads, and passes over a file that goes away while it lists, so it is
	// safe beside any other operation on the repository, with or without
	// the exclusive lock. A run calls it under the lock, where nothing else
	// writes and the counts are exact; without the lock they are a snapshot
	// that a concurrent write or repack may have passed, never an error,
	// which is enough to decide whether maintenance is due (serve, between
	// two requests).
	ObjectStats(ctx context.Context) (domain.ObjectStats, error)
	// PackRefs moves loose refs into packed-refs.
	PackRefs(ctx context.Context) error
	// ExpireReflogs drops the reflog entries older than expire (a git date).
	ExpireReflogs(ctx context.Context, expire string) error
	// Repack packs loose objects and returns the strategy it chose, which it
	// names also when git fails to repack. full asks for a single pack of
	// everything reachable (expensive); otherwise the repack is incremental.
	// Unreachable objects younger than unreachableExpire are kept.
	Repack(ctx context.Context, full bool, unreachableExpire string) (string, error)
	// RemoveOrphanPacks deletes the pack files that have no index and the
	// indexes that have no pack file, last modified more than minAge ago,
	// with the companion files of their pack, and returns how many pack files
	// and indexes it deleted. No reader uses one without the other; a
	// deletion that removed only one of them (another process had the other
	// open) left them behind.
	RemoveOrphanPacks(ctx context.Context, minAge time.Duration) (int, error)
	// PruneLoose deletes the unreachable loose objects older than expire.
	PruneLoose(ctx context.Context, expire string) error
	// CheckConnectivity runs a connectivity-only fsck. Problems come in the
	// report (OK false); an error means the check could not run.
	CheckConnectivity(ctx context.Context) (FsckReport, error)
	// ReadRecord returns the last maintenance record, which Run writes when
	// it ends and `doctor` reads; ok is false when maintenance never ran.
	ReadRecord(ctx context.Context) (domain.MaintenanceRecord, bool, error)
	// WriteRecord replaces the maintenance record atomically.
	WriteRecord(ctx context.Context, record domain.MaintenanceRecord) error
}

// Unlocker releases a lock returned by RepoMaintainer.LockExclusive.
type Unlocker interface {
	Unlock() error
}

// SidecarMaintainer compacts the SQLite index sidecar.
type SidecarMaintainer interface {
	// Maintain checkpoints the write-ahead log of dbPath and refreshes the
	// query planner statistics. A database that does not exist is reported
	// as skipped, with a reason, and is not created.
	Maintain(ctx context.Context, dbPath string) (SidecarReport, error)
}

// RunPorts are the ports of RunService: the git plumbing of its repository,
// the sidecar maintainer and the clock that times the run.
//
// Invariants: Repo is bound to the repository the service is bound to.
type RunPorts struct {
	Repo RepoMaintainer
	// Sidecar may be nil when RunOptions.DBPath is never set; a run that
	// asks for it then fails (see RunService.Run).
	Sidecar SidecarMaintainer
	Clock   chain.Clock
}
