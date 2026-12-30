package gitrepo

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// LoadStatus reports whether the repository of s is bare, the commit its
// HEAD resolves to and its db.yaml, for `ledgerdb status` and the stats.
//
// Guarantees: HasHead is false, without error, when neither HEAD nor
// refs/heads/main resolves (a repository without commits, or with an empty
// main); HasManifest is false when db.yaml is missing. Path is left empty:
// the status use case fills in the path it is bound to.
// Errors: ctx.Err() itself; the handle cache's (git.ErrRepositoryNotExists,
// wrapped, for a path without a repository); ReadManifestFile's; the first
// problem of a db.yaml that does not read, as parseManifestFields words it.
// Other errors name the failed step and wrap its cause.
// Concurrency: holds the handle of the repository for the whole call.
// Why HEAD falls back to main: repositories created by older releases point
// HEAD at a refs/heads/master that never exists; the ledger lives on main.
//
// Time: O(p + r + m) | Space: O(m), where p is the cost of taking the
// handle (see acquireRepo), r the size of packed-refs, which resolving a
// ref may scan, and m the size of db.yaml.
func (s *Store) LoadStatus(ctx context.Context) (domain.RepoStatus, error) {
	if err := ctx.Err(); err != nil {
		return domain.RepoStatus{}, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	defer release()

	_, err = repo.Worktree()
	status := domain.RepoStatus{IsBare: errors.Is(err, git.ErrIsBareRepository)}
	if err != nil && !status.IsBare {
		return domain.RepoStatus{}, fmt.Errorf("open worktree: %w", err)
	}

	// isMissingRef also accepts a missing remote, which resolving HEAD or a
	// branch never reports.
	ref, err := headShared(repo)
	if isMissingRef(err) {
		ref, err = referenceShared(repo, plumbing.ReferenceName(mainRefName))
	}
	switch {
	case err == nil:
		status.HasHead, status.HeadHash = true, ref.Hash().String()
	case !isMissingRef(err):
		return domain.RepoStatus{}, fmt.Errorf("read HEAD: %w", err)
	}

	file, err := ReadManifestFile(s.repoPath)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	if len(file.Problems) > 0 {
		return domain.RepoStatus{}, file.Problems[0]
	}
	status.HasManifest, status.Manifest = file.Exists, file.Manifest
	return status, nil
}
