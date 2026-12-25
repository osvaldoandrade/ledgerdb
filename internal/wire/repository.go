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

// LoadManifest implements cli.Repository: the manifest of the repository at
// repoPath, read through the runtime of p (see
// gitrepo.Runtime.ResolveManifest), without where it came from.
//
// Errors: those of ResolveManifest, as they are: an error wrapping
// domain.ErrFormatAmbiguous when db.yaml is missing and the documents
// disagree.
//
// Time: O(m) | Space: O(m) with db.yaml, where m is its size; without it,
// the cost of detecting the format from the documents.
func (p *Process) LoadManifest(ctx context.Context, repoPath string) (domain.Manifest, error) {
	manifest, _, err := p.Git.ResolveManifest(ctx, repoPath)
	return manifest, err
}

// InitService implements cli.Repository: `ledgerdb init` on the store of
// cfg, which stamps db.yaml with the time of the clock.
//
// Time: O(1) | Space: O(1).
func (p *Process) InitService(cfg cli.Config) *repoapp.InitService {
	return repoapp.NewInitService(p.repo(cfg).Store, platform.RealClock{})
}

// CloneService implements cli.Repository: `ledgerdb clone` on the store of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) CloneService(cfg cli.Config) *repoapp.CloneService {
	return repoapp.NewCloneService(p.repo(cfg).Store)
}

// StatusService implements cli.Repository: `ledgerdb status` on the store of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatusService(cfg cli.Config) *repoapp.StatusService {
	return repoapp.NewStatusService(p.repo(cfg).Store)
}

// RepairManifestService implements cli.Repository: `ledgerdb repair
// manifest`, which samples the documents through the runtime of p and
// rewrites db.yaml.
//
// Time: O(1) | Space: O(1).
func (p *Process) RepairManifestService() *repoapp.RepairManifestService {
	return repoapp.NewRepairManifestService((*manifestRepair)(p.Git))
}

// manifestRepair is the repoapp.ManifestRepairStore of the repair: the git
// runtime of the process, through which it reads the documents, and db.yaml
// on disk; it turns what the git adapter finds into the vocabulary of the use
// case.
//
// Concurrency: as safe as the runtime; db.yaml is replaced atomically.
// Why a type over the runtime: the store is then the runtime's own pointer,
// and building the repair allocates nothing for it.
type manifestRepair gitrepo.Runtime

// DetectFormat samples the documents of the repository at path on main.
// Documents that disagree are not an error: they come back Ambiguous, with
// the text of domain.ErrFormatAmbiguous's error as Detail.
//
// Errors: the git adapter's other errors, as they are.
// Concurrency: holds the handle of path while it reads (see
// gitrepo.Runtime.DetectStreamFormat).
//
// Time: O(c) | Space: O(c), where c is the number of collections sampled.
func (r *manifestRepair) DetectFormat(ctx context.Context, path string) (repoapp.DetectedFormat, error) {
	format, err := (*gitrepo.Runtime)(r).DetectStreamFormat(ctx, path)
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

// ReadManifestFile reads db.yaml of the repository at path leniently, its
// problems as their texts; a missing file is not an error. The file has no
// context to consult.
//
// Errors: the I/O errors of gitrepo.ReadManifestFile.
// Concurrency: reads without a lock; a concurrent replacement is atomic, so
// it reads the old or the new file.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (*manifestRepair) ReadManifestFile(_ context.Context, path string) (repoapp.ManifestFile, error) {
	file, err := gitrepo.ReadManifestFile(path)
	if err != nil {
		return repoapp.ManifestFile{}, err
	}
	problems := make([]string, len(file.Problems))
	for i, problem := range file.Problems {
		problems[i] = problem.Error()
	}
	return repoapp.ManifestFile{Exists: file.Exists, Manifest: file.Manifest, Problems: problems}, nil
}

// ReplaceManifest writes manifest as db.yaml of the repository at path,
// replacing the file atomically. Writing the file has no context to consult.
//
// Errors: those of gitrepo.WriteManifestFile.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (*manifestRepair) ReplaceManifest(_ context.Context, path string, manifest domain.Manifest) error {
	return gitrepo.WriteManifestFile(path, manifest, true)
}
