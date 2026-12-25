package maintenance

import (
	"context"
	"time"
)

// RepoMaintainer is the git plumbing behind RunService; the git adapter
// shells out to the git CLI, since go-git can neither repack nor prune.
//
// Requires: every method but LockExclusive, ReadRecord and WriteRecord is
// called only while the exclusive lock is held, because repacking and
// pruning delete files that concurrent writers could otherwise still
// reference.
type RepoMaintainer interface {
	// LockExclusive blocks the LedgerDB writers of repoPath (and its readers
	// in this process) until Unlock is called. It fails with an error that
	// wraps domain.ErrRepoBusy when the lock is not taken before timeout.
	LockExclusive(ctx context.Context, repoPath string, timeout time.Duration) (Unlocker, error)
	// ObjectStats counts the loose objects and pack files on disk.
	ObjectStats(ctx context.Context, repoPath string) (ObjectStats, error)
	// PackRefs moves loose refs into packed-refs.
	PackRefs(ctx context.Context, repoPath string) error
	// ExpireReflogs drops the reflog entries older than expire (a git date).
	ExpireReflogs(ctx context.Context, repoPath, expire string) error
	// Repack packs loose objects and returns the strategy it chose, which it
	// names also when git fails to repack. full asks for a single pack of
	// everything reachable (expensive); otherwise the repack is incremental.
	// Unreachable objects younger than unreachableExpire are kept.
	Repack(ctx context.Context, repoPath string, full bool, unreachableExpire string) (string, error)
	// RemoveOrphanPacks deletes the pack files that have no index and the
	// indexes that have no pack file, last modified more than minAge ago,
	// with the companion files of their pack, and returns how many pack files
	// and indexes it deleted. No reader uses one without the other; a
	// deletion that removed only one of them (another process had the other
	// open) left them behind.
	RemoveOrphanPacks(ctx context.Context, repoPath string, minAge time.Duration) (int, error)
	// PruneLoose deletes the unreachable loose objects older than expire.
	PruneLoose(ctx context.Context, repoPath, expire string) error
	// CheckConnectivity runs a connectivity-only fsck. Problems come in the
	// report (OK false); an error means the check could not run.
	CheckConnectivity(ctx context.Context, repoPath string) (FsckReport, error)
	// ReadRecord returns the last maintenance record; ok is false when
	// maintenance never ran.
	ReadRecord(ctx context.Context, repoPath string) (Record, bool, error)
	// WriteRecord replaces the maintenance record atomically.
	WriteRecord(ctx context.Context, repoPath string, record Record) error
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
