package wire

import (
	"context"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// LoadManifest implements cli.Repository: the manifest of the repository of
// cfg, read through the runtime of p (see gitrepo.Runtime.ResolveManifest),
// without where it came from. The format is detected on cfg.RepoPath, the
// path the pre-run resolved, and db.yaml is read through given, --repo as
// the user wrote it, which the advice of a damaged one quotes.
//
// Errors: those of ResolveManifest, as they are: an error wrapping
// domain.ErrFormatAmbiguous when db.yaml is missing and the documents
// disagree.
//
// Time: O(m) | Space: O(m) with db.yaml, where m is its size; without it,
// the cost of detecting the format from the documents.
func (p *Process) LoadManifest(ctx context.Context, cfg cli.Config, given string) (domain.Manifest, error) {
	manifest, _, err := p.Core.Git.ResolveManifest(ctx, cfg.RepoPath, given)
	return manifest, err
}

// InitService implements cli.Repository: `ledgerdb init` of the repository
// of cfg, on a store of cfg, which stamps db.yaml with the time of the clock
// of the process.
func (p *Process) InitService(cfg cli.Config) *repoapp.InitService {
	return repoapp.NewInitService(cfg.RepoPath, repoapp.InitPorts{Store: p.repo(cfg).Store, Clock: p.Core.Codecs.Clock})
}

// CloneService implements cli.Repository: `ledgerdb clone`, through the git
// runtime of p, which clones into the path the command is given and resolves
// it; the clone has no repository of cfg to work on.
func (p *Process) CloneService(cli.Config) *repoapp.CloneService {
	return repoapp.NewCloneService(p.Core.Git)
}

// StatusReader implements cli.Repository: a store of cfg itself, which
// `ledgerdb status` reads the repository of cfg through
// (gitrepo.Store.LoadStatus).
func (p *Process) StatusReader(cfg cli.Config) cli.StatusReader {
	return p.repo(cfg).Store
}

// RepairManifestService implements cli.Repository: `ledgerdb repair
// manifest` of the repository of cfg, on the manifest repair adapter of the
// runtime of p (gitrepo.ManifestRepair), which samples its documents and
// reads and replaces its db.yaml.
func (p *Process) RepairManifestService(cfg cli.Config) *repoapp.RepairManifestService {
	return repoapp.NewRepairManifestService(cfg.RepoPath, p.Core.Git.NewManifestRepair(cfg.RepoPath))
}
