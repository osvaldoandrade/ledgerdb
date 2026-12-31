package wire

import (
	"context"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// RunService implements cli.Maintenance: `maintenance run` of the
// repository of cfg, as the SDK builds it (core.Process.RunService), as the
// interface the command and the idle maintenance of serve declare, which
// tests of the CLI fake.
func (p *Process) RunService(cfg cli.Config) cli.MaintenanceRunner {
	return p.Core.RunService(cfg.RepoPath)
}

// DoctorService implements cli.Maintenance: `ledgerdb doctor` of the
// repository of cfg, as the SDK builds it (core.Process.DoctorService), as
// the interface the command declares, which tests of the CLI fake.
func (p *Process) DoctorService(cfg cli.Config) cli.Diagnoser {
	return p.Core.DoctorService(cfg.RepoPath)
}

// GarbageCollector implements cli.Maintenance: a store of cfg itself, which
// runs git gc on the repository of cfg under its exclusive lock
// (gitrepo.Store.RunGC).
func (p *Process) GarbageCollector(cfg cli.Config) cli.GarbageCollector {
	return p.repo(cfg).Store
}

// SnapshotService implements cli.Maintenance: `maintenance snapshot` of the
// repository of cfg, on a store of cfg, which lists the streams, reads them
// and writes the snapshots; a snapshot is a transaction like any write, so
// it is encoded, hashed, stamped and identified with the codecs of the
// process, and follows the history mode of cfg.
func (p *Process) SnapshotService(cfg cli.Config) cli.Snapshotter {
	store := p.repo(cfg).Store
	ports := maintenanceapp.SnapshotPorts{Streams: store, Read: store, Write: store, Canonicalizer: p.Core.Codecs.Canonicalizer, Encoder: p.Core.Codecs.Encoder, Decoder: p.Core.Codecs.Decoder, Patcher: p.Core.Codecs.Patcher, Clock: p.Core.Codecs.Clock, IDs: p.Core.Codecs.IDs}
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
	return p.Core.Git.NewMaintainer(cfg.RepoPath).ObjectStats(ctx)
}

// DuePolicy implements cli.Resident: the policy of the idle maintenance of
// a resident process, enabled or not and due at threshold pending objects,
// which times the wait after a failed run with the clock of the process.
//
// Guarantees: in a process whose clock no option replaced, that clock is
// the monotonic one: the wall clock of the use cases stamps records, in
// UTC and without a monotonic reading, and a wait timed by it would be cut
// short or stretched whenever the wall clock is set. A clock a test gave
// the process (WithClock) is the clock of the policy too.
// Concurrency: builds a value its caller owns.
// Why the wall clock is recognised by its type, and the root keeps no
// second clock: a field for it would grow every process, and only serve
// asks.
func (p *Process) DuePolicy(enabled bool, threshold int64) maintenanceapp.DuePolicy {
	clock := p.Core.Codecs.Clock
	if _, wall := clock.(platform.RealClock); wall {
		clock = platform.MonotonicClock{}
	}
	return maintenanceapp.DuePolicy{Enabled: enabled, Threshold: threshold, Clock: clock}
}
