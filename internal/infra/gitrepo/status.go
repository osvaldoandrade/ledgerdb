package gitrepo

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// LoadStatus reports whether the repository at path is bare, the commit its
// HEAD resolves to and its db.yaml, for `ledgerdb status` and the stats.
//
// Guarantees: HasHead is false, without error, when neither HEAD nor
// refs/heads/main resolves (a repository without commits, or with an empty
// main); HasManifest is false when db.yaml is missing. Path is left for the
// use case to fill.
// Errors: ctx.Err() itself; the handle cache's ("open git repo: repository
// does not exist" wraps git.ErrRepositoryNotExists); "open worktree:
// <cause>"; "read HEAD: <cause>"; ReadManifestFile's; the first problem of a
// db.yaml that does not read, as parseManifestFields words it.
// Concurrency: holds the handle of path for the whole call.
// Why HEAD falls back to main: repositories created by older releases point
// HEAD at a refs/heads/master that never exists; the ledger lives on main.
//
// Time: O(r + m) | Space: O(m), where r is the size of packed-refs, which
// resolving a ref may scan, and m the size of db.yaml.
func (s *Store) LoadStatus(ctx context.Context, path string) (domain.RepoStatus, error) {
	if err := ctx.Err(); err != nil {
		return domain.RepoStatus{}, err
	}
	repo, release, err := s.rt.acquireRepo(path)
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

	file, err := ReadManifestFile(path)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	if len(file.Problems) > 0 {
		return domain.RepoStatus{}, file.Problems[0]
	}
	status.HasManifest, status.Manifest = file.Exists, file.Manifest
	return status, nil
}
