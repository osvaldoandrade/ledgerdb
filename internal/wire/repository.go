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
	manifest, _, err := p.Git.ResolveManifest(ctx, cfg.RepoPath, given)
	return manifest, err
}

// InitService implements cli.Repository: `ledgerdb init` of the repository
// of cfg, on a store of cfg, which stamps db.yaml with the time of the clock
// of the process.
//
// Time: O(1) | Space: O(1).
func (p *Process) InitService(cfg cli.Config) cli.Initializer {
	return repoapp.NewInitService(cfg.RepoPath, repoapp.InitPorts{Store: p.repo(cfg).Store, Clock: p.Codecs.Clock})
}

// CloneService implements cli.Repository: `ledgerdb clone`, through the git
// runtime of p, which clones into the path the command is given and resolves
// it; the clone has no repository of cfg to work on.
//
// Time: O(1) | Space: O(1).
func (p *Process) CloneService(cli.Config) cli.Cloner {
	return repoapp.NewCloneService(p.Git)
}

// StatusService implements cli.Repository: `ledgerdb status` of the
// repository of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatusService(cfg cli.Config) cli.StatusReader {
	return repoapp.NewStatusService(cfg.RepoPath, p.repo(cfg).Store)
}

// RepairManifestService implements cli.Repository: `ledgerdb repair
// manifest` of the repository of cfg, on the manifest repair adapter of the
// runtime of p (gitrepo.ManifestRepair), which samples its documents and
// reads and replaces its db.yaml.
//
// Time: O(1) | Space: O(1): the repair and its store.
func (p *Process) RepairManifestService(cfg cli.Config) cli.ManifestRepairer {
	return repoapp.NewRepairManifestService(cfg.RepoPath, p.Git.NewManifestRepair(cfg.RepoPath))
}
