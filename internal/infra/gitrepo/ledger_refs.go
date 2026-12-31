package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// ledgerRefPrefix is the namespace for LedgerDB bookkeeping refs (for example
// refs/ledgerdb/verified). They live outside refs/heads so they never show up
// as branches, and they keep the commits they name reachable across gc.
const ledgerRefPrefix = "refs/ledgerdb/"

// ReadLedgerRef returns the commit a refs/ledgerdb/* ref of the repository
// of s points to, or "" when it does not exist. It only reads files: no lock
// is taken.
//
// Errors: ctx.Err() before anything is read; checkLedgerRefName's for a name
// it refuses; the errors of gitDirForPath when the path of s holds no
// repository; those of objstore.ReadRef for a ref that cannot be read.
// Concurrency: takes no lock and no handle, so it never waits for an
// operation on the repository; a ref that moves meanwhile is read before or
// after the move, whole.
//
// Time: O(l + r) | Space: O(l), where l is the length of the path, whose
// links are resolved, and r the size of packed-refs, read only when the
// loose ref is missing.
func (s *Store) ReadLedgerRef(ctx context.Context, name string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := checkLedgerRefName(name); err != nil {
		return "", err
	}
	gitDir, err := s.rt.gitDirForPath(s.repoPath)
	if err != nil {
		return "", err
	}
	value, err := objstore.ReadRef(gitDir, plumbing.ReferenceName(name))
	if err != nil {
		return "", err
	}
	if value.IsZero() {
		return "", nil
	}
	return value.String(), nil
}

// UpdateLedgerRef moves a refs/ledgerdb/* ref of the repository of s from
// expected ("" = the ref must not exist) to next with git's lockfile
// protocol (objstore.UpdateRef). It returns
// false without error when another writer moved or locked the ref first.
//
// Guarantees: the result says whether the ref holds next through this
// call, also beside an error. The move is logged in the reflog as
// "ledgerdb: integrity verified" and flushed with the full protocol of
// objstore.UpdateRef, whatever the durability of the store.
// Errors: ctx.Err() before anything is done; checkLedgerRefName's; one
// without a sentinel when next, or an expected that is not empty, is not a
// full hash; the errors of gitDirForPath; those of objstore.UpdateRef but a
// lost compare-and-swap, which is (false, nil). Each comes with false, but
// domain.ErrDurabilityUnknown, which comes with true: the ref moved, and
// only the flush of the device that makes the move durable failed.
// Concurrency: the compare-and-swap orders it with every other writer of the
// ref, in any process; it takes no repository lock and no handle.
//
// Time: O(l + r) | Space: O(l), as for ReadLedgerRef.
func (s *Store) UpdateLedgerRef(ctx context.Context, name, expected, next string) (bool, error) {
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

	gitDir, err := s.rt.gitDirForPath(s.repoPath)
	if err != nil {
		return false, err
	}
	err = objstore.UpdateRef(gitDir, objstore.RefUpdate{
		Name:     plumbing.ReferenceName(name),
		Expected: expectedHash,
		Next:     plumbing.NewHash(next),
		Message:  "ledgerdb: integrity verified",
	}, s.rt.durability)
	switch {
	case errors.Is(err, storage.ErrReferenceHasChanged):
		return false, nil
	case err != nil && !errors.Is(err, domain.ErrDurabilityUnknown):
		return false, err
	}
	return true, err
}

// checkLedgerRefName accepts the full names of refs under ledgerRefPrefix
// that stay a file below refs/ledgerdb/ and that git can lock.
//
// Guarantees: nil only for refs/ledgerdb/<rest>, where rest is not empty,
// holds no "..", none of \ NUL space ~ ^ : ? * [, does not begin or end
// with "/" and does not end with ".lock" (the suffix of git's lock files).
// Errors: one without a sentinel, which quotes name.
//
// Time: O(l) | Space: O(1), where l is len(name).
func checkLedgerRefName(name string) error {
	rest, ok := strings.CutPrefix(name, ledgerRefPrefix)
	if !ok || rest == "" || strings.Contains(rest, "..") || strings.ContainsAny(rest, "\\\x00 ~^:?*[") ||
		strings.HasPrefix(rest, "/") || strings.HasSuffix(rest, "/") || strings.HasSuffix(rest, ".lock") {
		return fmt.Errorf("invalid ledgerdb ref %q", name)
	}
	return nil
}

// gitDirForPath returns the directory holding refs/ for the repository at
// repoPath (the repository itself when bare), without taking its handle: a
// ledger ref is a file, and the handle is held by whatever operation runs
// on the repository, a whole scan of its streams included.
//
// Guarantees: the directory is spelled as the handle spells it, its links
// resolved (the storage of go-git resolves them), so the errors that name a
// file of it read the same on both ways. A path whose git directory is not
// one objstore.ResolveGitDir finds (a .git file: a linked worktree, a
// submodule) is still answered by the handle.
// Errors: repoCacheKey's for a blank path; those of acquireRepo and of
// gitDirOf for a path that requireRepository does not take for a
// repository: git.ErrRepositoryNotExists, wrapped, when there is none.
// Concurrency: takes the handle of the path only on that last way.
//
// Time: O(l) | Space: O(l), where l is the length of the path: a stat per
// component; on the last way, the cost of taking the handle as well (see
// acquireRepo).
func (rt *Runtime) gitDirForPath(repoPath string) (string, error) {
	if _, err := repoCacheKey(repoPath); err != nil {
		return "", err
	}
	if gitDir, err := requireRepository(repoPath); err == nil {
		if resolved, err := filepath.EvalSymlinks(gitDir); err == nil {
			return resolved, nil
		}
		return gitDir, nil
	}
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return "", err
	}
	defer release()
	return gitDirOf(repo)
}
