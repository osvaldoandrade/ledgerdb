package gitrepo

import (
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// referenceShared is repo.Reference(name, true), retried while another
// process renames its lock onto the ref.
//
// Errors: go-git's, as they are (plumbing.ErrReferenceNotFound for a missing
// ref).
// Requires: the caller holds the handle of repo.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, which go-git
// reads when the loose ref is missing.
func referenceShared(repo *git.Repository, name plumbing.ReferenceName) (*plumbing.Reference, error) {
	var ref *plumbing.Reference
	err := platform.RetrySharing(func() error {
		var err error
		ref, err = repo.Reference(name, true)
		return err
	})
	return ref, err
}

// headShared is repo.Head, retried like referenceShared.
//
// Errors: go-git's, as they are (plumbing.ErrReferenceNotFound when HEAD
// names a branch that does not exist yet).
// Requires: the caller holds the handle of repo.
//
// Time: O(r) | Space: O(1), as for referenceShared.
func headShared(repo *git.Repository) (*plumbing.Reference, error) {
	var ref *plumbing.Reference
	err := platform.RetrySharing(func() error {
		var err error
		ref, err = repo.Head()
		return err
	})
	return ref, err
}
