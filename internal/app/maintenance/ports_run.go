package maintenance

import (
	"context"
	"time"
)

// RepoMaintainer is the git plumbing behind RunService. Every method except
// LockExclusive and ReadRecord/WriteRecord must only be called while the
// exclusive maintenance lock is held, because repacking and pruning delete
// files that concurrent writers could otherwise still reference.
type RepoMaintainer interface {
	// LockExclusive blocks ledgerdb writers of repoPath (and readers in this
	// process) until Unlock is called. It fails with an error wrapping
	// gitrepo.ErrRepoBusy when the lock is not acquired before timeout.
	LockExclusive(ctx context.Context, repoPath string, timeout time.Duration) (Unlocker, error)
	ObjectStats(ctx context.Context, repoPath string) (ObjectStats, error)
	PackRefs(ctx context.Context, repoPath string) error
	ExpireReflogs(ctx context.Context, repoPath, expire string) error
	// Repack packs loose objects and returns the strategy it used. full asks
	// for a single pack of everything reachable (expensive); otherwise the
	// repack is incremental.
	Repack(ctx context.Context, repoPath string, full bool, unreachableExpire string) (string, error)
	// RemoveOrphanPacks deletes the pack files that have no index and the
	// indexes that have no pack file, last modified more than minAge ago,
	// with the companion files of their pack, and returns how many pack files
	// and indexes it deleted. No reader uses one without the other; a
	// deletion that removed only one of them (another process had the other
	// open) left them behind.
	RemoveOrphanPacks(ctx context.Context, repoPath string, minAge time.Duration) (int, error)
	PruneLoose(ctx context.Context, repoPath, expire string) error
	CheckConnectivity(ctx context.Context, repoPath string) (FsckReport, error)
	ReadRecord(ctx context.Context, repoPath string) (Record, bool, error)
	WriteRecord(ctx context.Context, repoPath string, record Record) error
}

// Unlocker releases a lock returned by RepoMaintainer.LockExclusive.
type Unlocker interface {
	Unlock() error
}

// SidecarMaintainer compacts the SQLite index sidecar.
type SidecarMaintainer interface {
	Maintain(ctx context.Context, dbPath string) (SidecarReport, error)
}
