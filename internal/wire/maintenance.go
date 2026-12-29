package wire

import (
	"context"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// RunService implements cli.Maintenance: `maintenance run` of the
// repository of cfg, as the SDK builds it (core.Process.RunService).
//
// Time: O(1) | Space: O(1).
func (p *Process) RunService(cfg cli.Config) *maintenanceapp.RunService {
	return p.shared().RunService(cfg.RepoPath)
}

// DoctorService implements cli.Maintenance: `ledgerdb doctor` of the
// repository of cfg, as the SDK builds it (core.Process.DoctorService).
//
// Time: O(1) | Space: O(1).
func (p *Process) DoctorService(cfg cli.Config) *doctorapp.Service {
	return p.shared().DoctorService(cfg.RepoPath)
}

// GCService implements cli.Maintenance: `maintenance gc` of the repository
// of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) GCService(cfg cli.Config) *maintenanceapp.GCService {
	return maintenanceapp.NewGCService(cfg.RepoPath, p.repo(cfg).Store)
}

// SnapshotService implements cli.Maintenance: `maintenance snapshot` of the
// repository of cfg, on a store of cfg, which lists the streams, reads them
// and writes the snapshots; a snapshot is a transaction like any write, so
// it is encoded, hashed, stamped and identified as a write is, and follows
// the history mode of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) SnapshotService(cfg cli.Config) *maintenanceapp.SnapshotService {
	store := p.repo(cfg).Store
	return maintenanceapp.NewSnapshotService(cfg.RepoPath, store, store, store, canonicaljson.Canonicalizer{}, txv3.Encoder{},
		txv3.Decoder{}, jsonpatch.Patcher{}, hash.SHA256{}, platform.RealClock{}, ident.NewULIDGenerator(), cfg.HistoryMode)
}

// MainHead implements cli.Resident: refs/heads/main of the repository of
// cfg, read from the ref files without a repository handle (see
// gitrepo.ReadMainHead), which has no context to consult.
//
// Errors: those of gitrepo.ReadMainHead, as they are.
// Concurrency: takes no lock and no handle; a ref being moved reads as its
// old or its new value.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
func (*Process) MainHead(_ context.Context, cfg cli.Config) (string, error) {
	return gitrepo.ReadMainHead(cfg.RepoPath)
}

// ObjectStats implements cli.Resident: the object counts of the repository
// of cfg, from a maintainer of the runtime of p bound to it.
//
// Errors: those of gitrepo.Maintainer.ObjectStats, as they are.
//
// Time: O(n) | Space: O(d), where n is the number of entries below objects/
// and d the number of entries of its largest directory.
func (p *Process) ObjectStats(ctx context.Context, cfg cli.Config) (maintenanceapp.ObjectStats, error) {
	return p.Git.NewMaintainer(cfg.RepoPath).ObjectStats(ctx)
}

// CompactInBackground implements cli.Resident: the writes of the process
// merge their packs on a goroutine of their own from now on. The runtime
// owns those goroutines; WaitCompaction and Close wait for them.
//
// Concurrency: an atomic switch; writes that finish afterwards see it.
func (p *Process) CompactInBackground() {
	p.Git.SetBackgroundCompaction(true)
}

// WaitCompaction implements cli.Resident: it returns once the background
// compactions of the process have finished.
//
// Concurrency: safe from any goroutine; a compaction scheduled while it
// waits is waited for too.
func (p *Process) WaitCompaction() {
	p.Git.WaitBackgroundCompaction()
}
