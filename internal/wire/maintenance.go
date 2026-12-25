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

// RunService implements cli.Maintenance: `maintenance run`, as the SDK
// builds it (core.Process.RunService).
func (p *Process) RunService() *maintenanceapp.RunService {
	return p.shared().RunService()
}

// DoctorService implements cli.Maintenance: `ledgerdb doctor`, as the SDK
// builds it (core.Process.DoctorService).
func (p *Process) DoctorService() *doctorapp.Service {
	return p.shared().DoctorService()
}

// GCService implements cli.Maintenance: `maintenance gc` on the store of
// cfg.
func (p *Process) GCService(cfg cli.Config) *maintenanceapp.GCService {
	return maintenanceapp.NewGCService(p.repo(cfg).Store)
}

// SnapshotService implements cli.Maintenance: `maintenance snapshot` on the
// store of cfg, whose snapshots follow the history mode of cfg.
func (p *Process) SnapshotService(cfg cli.Config) *maintenanceapp.SnapshotService {
	store := p.repo(cfg).Store
	return maintenanceapp.NewSnapshotService(store, store, store, canonicaljson.Canonicalizer{}, txv3.Encoder{},
		txv3.Decoder{}, jsonpatch.Patcher{}, hash.SHA256{}, platform.RealClock{}, ident.NewULIDGenerator(), cfg.HistoryMode)
}

// MainHead implements cli.Resident: refs/heads/main of the repository at
// repoPath, read from the ref files without a repository handle (see
// gitrepo.ReadMainHead), which has no context to consult.
func (*Process) MainHead(_ context.Context, repoPath string) (string, error) {
	return gitrepo.ReadMainHead(repoPath)
}

// ObjectStats implements cli.Resident: the object counts of the repository
// at repoPath, from a maintainer of the runtime of p.
func (p *Process) ObjectStats(ctx context.Context, repoPath string) (maintenanceapp.ObjectStats, error) {
	return p.Git.NewMaintainer().ObjectStats(ctx, repoPath)
}

// CompactInBackground implements cli.Resident: the writes of the process
// merge their packs on a goroutine of their own from now on.
func (p *Process) CompactInBackground() {
	p.Git.SetBackgroundCompaction(true)
}

// WaitCompaction implements cli.Resident: it returns once the background
// compactions of the process have finished.
func (p *Process) WaitCompaction() {
	p.Git.WaitBackgroundCompaction()
}
