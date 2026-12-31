package wire

import (
	"context"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// RunService implements cli.Maintenance: `maintenance run` of the
// repository of cfg, as the SDK builds it (core.Process.RunService, which
// this method hides: the CLI names a repository by its Config).
func (p *Process) RunService(cfg cli.Config) cli.MaintenanceRunner {
	return p.Process.RunService(cfg.RepoPath)
}

// DoctorService implements cli.Maintenance: `ledgerdb doctor` of the
// repository of cfg, as the SDK builds it (core.Process.DoctorService, which
// this method hides, as RunService does).
func (p *Process) DoctorService(cfg cli.Config) cli.Diagnoser {
	return p.Process.DoctorService(cfg.RepoPath)
}

// GCService implements cli.Maintenance: `maintenance gc` of the repository
// of cfg, on a store of cfg.
func (p *Process) GCService(cfg cli.Config) cli.GarbageCollector {
	return maintenanceapp.NewGCService(cfg.RepoPath, p.repo(cfg).Store)
}

// SnapshotService implements cli.Maintenance: `maintenance snapshot` of the
// repository of cfg, on a store of cfg, which lists the streams, reads them
// and writes the snapshots; a snapshot is a transaction like any write, so
// it is encoded, hashed, stamped and identified with the codecs of the
// process, and follows the history mode of cfg.
func (p *Process) SnapshotService(cfg cli.Config) cli.Snapshotter {
	store := p.repo(cfg).Store
	ports := maintenanceapp.SnapshotPorts{Streams: store, Read: store, Write: store, Canonicalizer: p.Codecs.Canonicalizer, Encoder: p.Codecs.Encoder, Decoder: p.Codecs.Decoder, Patcher: p.Codecs.Patcher, Clock: p.Codecs.Clock, IDs: p.Codecs.IDs}
	return maintenanceapp.NewSnapshotService(cfg.RepoPath, ports, cfg.HistoryMode)
}

// MainHead implements cli.Resident: refs/heads/main of the repository of
// cfg, read from the ref files without a repository handle (see
// gitrepo.ReadMainHead), which has no context to consult.
//
// Errors: those of gitrepo.ReadMainHead, as they are.
// Concurrency: takes no lock and no handle; a ref being moved reads as its
// old or its new value.
//
// Time: see gitrepo.ReadMainHead.
func (*Process) MainHead(_ context.Context, cfg cli.Config) (string, error) {
	return gitrepo.ReadMainHead(cfg.RepoPath)
}

// ObjectStats implements cli.Resident: the object counts of the repository
// of cfg, from a maintainer of the runtime of p bound to it.
//
// Errors: those of gitrepo.Maintainer.ObjectStats, as they are.
// Concurrency: no lock is taken, and the count needs none (see
// gitrepo.Maintainer.ObjectStats): it is the one method of a maintainer
// serve calls outside a maintenance run.
//
// Time: see gitrepo.Maintainer.ObjectStats.
func (p *Process) ObjectStats(ctx context.Context, cfg cli.Config) (domain.ObjectStats, error) {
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
//
// Time: see gitrepo.Runtime.WaitBackgroundCompaction.
func (p *Process) WaitCompaction() {
	p.Git.WaitBackgroundCompaction()
}
