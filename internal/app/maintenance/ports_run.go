package maintenance

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// RepoMaintainer is the git plumbing behind RunService, bound to the
// repository the service is bound to: the ports of every step of a run in
// one, so that one adapter fills them all (RunPorts.Repo). Each of them is
// declared next to the step that calls it, in run_service.go. The git
// adapter shells out to the git CLI, since go-git can neither repack nor
// prune.
//
// Requires: the methods of the steps (those of RefPacker, ReflogExpirer,
// Repacker, LoosePruner and ConnectivityChecker) are called only while the
// exclusive lock is held, because repacking and pruning delete files that
// concurrent writers could otherwise still reference. LockExclusive takes
// that lock; ReadRecord and WriteRecord need none (the record is replaced
// whole); and ObjectStats only reads, so it may be called without the lock
// too: a run counts under it, and its counts are exact, while a caller
// that only asks whether maintenance is due (serve, between two requests)
// counts beside the writers and gets counts that a write or a repack under
// way makes approximate, never an error (see ObjectCounter).
type RepoMaintainer interface {
	RepoLocker
	ObjectCounter
	RefPacker
	ReflogExpirer
	Repacker
	LoosePruner
	ConnectivityChecker
	RecordStore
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
// Why named fields: three ports of one constructor read better by name.
// Why one Repo for the eight ports of the steps: one adapter implements
// them, and a root that had to name it eight times could bind two steps to
// two repositories.
type RunPorts struct {
	Repo RepoMaintainer
	// Sidecar may be nil when RunOptions.DBPath is never set; a run that
	// asks for it then fails (see RunService.Run).
	Sidecar SidecarMaintainer
	Clock   chain.Clock
}
