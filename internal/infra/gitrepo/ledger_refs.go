package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage"
)

// ledgerRefPrefix is the namespace for LedgerDB bookkeeping refs (for example
// refs/ledgerdb/verified). They live outside refs/heads so they never show up
// as branches, and they keep the commits they name reachable across gc.
const ledgerRefPrefix = "refs/ledgerdb/"

// ReadLedgerRef returns the commit a refs/ledgerdb/* ref points to, or "" when
// it does not exist. It only reads files: no lock is taken.
func (s *Store) ReadLedgerRef(ctx context.Context, repoPath, name string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := checkLedgerRefName(name); err != nil {
		return "", err
	}
	gitDir, err := s.rt.gitDirForPath(repoPath)
	if err != nil {
		return "", err
	}
	value, err := readRefValue(gitDir, plumbing.ReferenceName(name))
	if err != nil {
		return "", err
	}
	if value.IsZero() {
		return "", nil
	}
	return value.String(), nil
}

// UpdateLedgerRef moves a refs/ledgerdb/* ref from expected ("" = the ref must
// not exist) to next with git's lockfile protocol (updateRefCAS). It returns
// false without error when another writer moved or locked the ref first.
func (s *Store) UpdateLedgerRef(ctx context.Context, repoPath, name, expected, next string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := checkLedgerRefName(name); err != nil {
		return false, err
	}
	if !plumbing.IsHash(next) {
		return false, fmt.Errorf("invalid commit %q for %s", next, name)
	}
	expectedHash := plumbing.ZeroHash
	if expected != "" {
		if !plumbing.IsHash(expected) {
			return false, fmt.Errorf("invalid expected commit %q for %s", expected, name)
		}
		expectedHash = plumbing.NewHash(expected)
	}

	gitDir, err := s.rt.gitDirForPath(repoPath)
	if err != nil {
		return false, err
	}
	err = s.rt.updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(name),
		Expected: expectedHash,
		Next:     plumbing.NewHash(next),
		Message:  "ledgerdb: integrity verified",
	})
	if errors.Is(err, storage.ErrReferenceHasChanged) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func checkLedgerRefName(name string) error {
	rest := strings.TrimPrefix(name, ledgerRefPrefix)
	if rest == name || rest == "" || strings.Contains(rest, "..") || strings.ContainsAny(rest, "\\\x00 ~^:?*[") ||
		strings.HasPrefix(rest, "/") || strings.HasSuffix(rest, "/") || strings.HasSuffix(rest, ".lock") {
		return fmt.Errorf("invalid ledgerdb ref %q", name)
	}
	return nil
}

// gitDirForPath returns the directory holding refs/ for the repository at
// repoPath (the repository itself when bare), through the handle of rt.
func (rt *Runtime) gitDirForPath(repoPath string) (string, error) {
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return "", err
	}
	defer release()
	return gitDirOf(repo)
}
