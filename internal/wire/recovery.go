package wire

import (
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// BackupService implements cli.Recovery: `ledgerdb backup` of the store of
// cfg, with the sidecar snapshot of the sidecar adapter, archives on the
// local file system, and the version of this build recorded in backup.json.
//
// Time: O(1) | Space: O(1).
func (p *Process) BackupService(cfg cli.Config) *drapp.BackupService {
	return drapp.NewBackupService(p.repo(cfg).Store, drapp.SidecarSnapshotFunc(sqliteindex.SnapshotTo),
		backupfile.Files{}, platform.RealClock{}, buildinfo.ResolvedVersion())
}

// RestoreService implements cli.Recovery: `ledgerdb restore` and `backup
// verify` with the store of cfg, which verifies what it restored.
//
// Time: O(1) | Space: O(1).
func (p *Process) RestoreService(cfg cli.Config) *drapp.RestoreService {
	store := p.repo(cfg).Store
	return drapp.NewRestoreService(store, verifyService(store), backupfile.Files{}, platform.RealClock{})
}

// TruncateService implements cli.Recovery: `ledgerdb truncate` on the store
// of cfg, which lists and reads the streams and records the plan.
//
// Time: O(1) | Space: O(1).
func (p *Process) TruncateService(cfg cli.Config) *drapp.TruncateService {
	store := p.repo(cfg).Store
	return drapp.NewTruncateService(store, store, txv3.Decoder{}, hash.SHA256{}, store)
}
