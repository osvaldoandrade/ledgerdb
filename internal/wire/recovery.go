package wire

import (
	"context"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// BackupService implements cli.Recovery: `ledgerdb backup` of the repository
// of cfg, bundled by a store of cfg, with the sidecar snapshot of the
// sidecar adapter, archives on the local file system, which also reads the
// files of that repository, the clock of the process and the version of this
// build recorded in backup.json.
//
// Time: see buildinfo.ResolvedVersion; the rest only fills a struct.
func (p *Process) BackupService(cfg cli.Config) *drapp.BackupService {
	return drapp.NewBackupService(cfg.RepoPath, drapp.BackupPorts{
		Bundler:     p.repo(cfg).Store,
		Snapshotter: drapp.SidecarSnapshotFunc(sqliteindex.SnapshotTo),
		Files:       backupfile.Files{RepoPath: cfg.RepoPath},
		Clock:       p.Core.Codecs.Clock,
	}, buildinfo.ResolvedVersion())
}

// RestoreService implements cli.Recovery: `ledgerdb restore` and `backup
// verify`, which build the repository of an archive in a directory of their
// own through the git runtime of p (which also forgets that directory before
// it is moved or removed, and the target of a restore), and verify what they
// built with a verify bound to that directory, on a store with the settings
// of cfg. cfg.RepoPath plays no part: neither command works on --repo.
func (p *Process) RestoreService(cfg cli.Config) *drapp.RestoreService {
	options := storeOptions(cfg)
	verify := func(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
		return integrityapp.NewVerifyService(repoPath, p.Core.Git.NewStore(repoPath, options), p.Core.Codecs.Decoder, p.Core.Codecs.Patcher).Verify(ctx, opts)
	}
	return drapp.NewRestoreService(drapp.RestorePorts{
		Restorer: p.Core.Git,
		Verifier: drapp.IntegrityVerifierFunc(verify),
		Files:    backupfile.Files{},
		Clock:    p.Core.Codecs.Clock,
	})
}

// TruncateService implements cli.Recovery: `ledgerdb truncate` of the
// repository of cfg, on a store of cfg, which lists and reads the streams
// and records the plan; the codecs of the process decode and link them.
func (p *Process) TruncateService(cfg cli.Config) cli.Truncater {
	store := p.repo(cfg).Store
	return truncateapp.NewService(cfg.RepoPath, truncateapp.Ports{Streams: store, Read: store, Executor: store}, p.Core.Codecs.Decoder)
}
