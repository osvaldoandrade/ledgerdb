package wire

import (
	"context"
	"errors"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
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
// of cfg, on a store of cfg, which stamps db.yaml with the time of the
// clock.
//
// Time: O(1) | Space: O(1).
func (p *Process) InitService(cfg cli.Config) *repoapp.InitService {
	return repoapp.NewInitService(cfg.RepoPath, p.repo(cfg).Store, platform.RealClock{})
}

// CloneService implements cli.Repository: `ledgerdb clone`, through the git
// runtime of p, which clones into the path the command is given and resolves
// it; the clone has no repository of cfg to work on.
//
// Time: O(1) | Space: O(1).
func (p *Process) CloneService(cli.Config) *repoapp.CloneService {
	return repoapp.NewCloneService(p.Git)
}

// StatusService implements cli.Repository: `ledgerdb status` of the
// repository of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatusService(cfg cli.Config) *repoapp.StatusService {
	return repoapp.NewStatusService(cfg.RepoPath, p.repo(cfg).Store)
}

// RepairManifestService implements cli.Repository: `ledgerdb repair
// manifest` of the repository of cfg, which samples its documents through
// the runtime of p and rewrites its db.yaml.
//
// Time: O(1) | Space: O(1): the repair and its store.
func (p *Process) RepairManifestService(cfg cli.Config) *repoapp.RepairManifestService {
	return repoapp.NewRepairManifestService(cfg.RepoPath, manifestRepair{rt: p.Git, repoPath: cfg.RepoPath})
}

// manifestRepair is the repoapp.ManifestRepairStore of the repair of one
// repository: the git runtime of the process, through which it reads the
// documents, and db.yaml on disk; it turns what the git adapter finds into
// the vocabulary of the use case.
//
// Invariants: repoPath is the repository the repair is bound to, as the
// driver resolved it.
// Concurrency: as safe as the runtime; db.yaml is replaced atomically.
// Why not a gitrepo.Store: the repair needs format detection and the raw
// db.yaml, which the runtime and the package functions of the git adapter
// offer without the options of a store. Boxing it costs one small
// allocation per repair, off every hot path.
type manifestRepair struct {
	rt       *gitrepo.Runtime
	repoPath string
}

// DetectFormat samples the documents of the repository on main. Documents
// that disagree are not an error: they come back Ambiguous, with the text of
// domain.ErrFormatAmbiguous's error as Detail.
//
// Errors: the git adapter's other errors, as they are.
// Concurrency: holds the handle of the repository while it reads (see
// gitrepo.Runtime.DetectStreamFormat).
//
// Time: O(c) | Space: O(c), where c is the number of collections sampled.
func (r manifestRepair) DetectFormat(ctx context.Context) (repoapp.DetectedFormat, error) {
	format, err := r.rt.DetectStreamFormat(ctx, r.repoPath)
	if errors.Is(err, domain.ErrFormatAmbiguous) {
		return repoapp.DetectedFormat{Ambiguous: true, Detail: err.Error()}, nil
	}
	if err != nil {
		return repoapp.DetectedFormat{}, err
	}
	return repoapp.DetectedFormat{
		Found:       format.Found,
		Layout:      format.Layout,
		HistoryMode: format.HistoryMode,
		Ref:         format.Ref,
		Collections: format.Collections,
	}, nil
}

// ReadManifestFile reads db.yaml of the repository leniently, its problems
// as their texts; a missing file is not an error. The file has no context to
// consult.
//
// Errors: the I/O errors of gitrepo.ReadManifestFile.
// Concurrency: reads without a lock; a concurrent replacement is atomic, so
// it reads the old or the new file.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (r manifestRepair) ReadManifestFile(context.Context) (repoapp.ManifestFile, error) {
	file, err := gitrepo.ReadManifestFile(r.repoPath)
	if err != nil {
		return repoapp.ManifestFile{}, err
	}
	problems := make([]string, len(file.Problems))
	for i, problem := range file.Problems {
		problems[i] = problem.Error()
	}
	return repoapp.ManifestFile{Exists: file.Exists, Manifest: file.Manifest, Problems: problems}, nil
}

// ReplaceManifest writes manifest as db.yaml of the repository, replacing
// the file atomically. Writing the file has no context to consult.
//
// Errors: those of gitrepo.WriteManifestFile.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (r manifestRepair) ReplaceManifest(_ context.Context, manifest domain.Manifest) error {
	return gitrepo.WriteManifestFile(r.repoPath, manifest, true)
}
