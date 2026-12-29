package wire

import (
	"context"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// BackupService implements cli.Recovery: `ledgerdb backup` of the repository
// of cfg, bundled by a store of cfg, with the sidecar snapshot of the
// sidecar adapter, archives on the local file system, which also reads the
// files of that repository, and the version of this build recorded in
// backup.json.
//
// Time: O(1) | Space: O(1).
func (p *Process) BackupService(cfg cli.Config) *drapp.BackupService {
	return drapp.NewBackupService(cfg.RepoPath, p.repo(cfg).Store, drapp.SidecarSnapshotFunc(sqliteindex.SnapshotTo),
		backupfile.Files{RepoPath: cfg.RepoPath}, platform.RealClock{}, buildinfo.ResolvedVersion())
}

// RestoreService implements cli.Recovery: `ledgerdb restore` and `backup
// verify`, which restore into a target of their own through the git runtime
// of p, and verify what they restored with a verify bound to that target, on
// a store with the settings of cfg. cfg.RepoPath plays no part: neither
// command works on --repo.
//
// Time: O(1) | Space: O(1): the restore, and the closure of its verify.
func (p *Process) RestoreService(cfg cli.Config) *drapp.RestoreService {
	options := storeOptions(cfg)
	verify := func(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
		return verifyService(repoPath, p.Git.NewStore(repoPath, options)).Verify(ctx, opts)
	}
	return drapp.NewRestoreService(p.Git, drapp.IntegrityVerifierFunc(verify), backupfile.Files{}, platform.RealClock{})
}

// TruncateService implements cli.Recovery: `ledgerdb truncate` of the
// repository of cfg, on a store of cfg, which lists and reads the streams
// and records the plan.
//
// Time: O(1) | Space: O(1).
func (p *Process) TruncateService(cfg cli.Config) *drapp.TruncateService {
	store := p.repo(cfg).Store
	return drapp.NewTruncateService(cfg.RepoPath, store, store, txv3.Decoder{}, hash.SHA256{}, store)
}
