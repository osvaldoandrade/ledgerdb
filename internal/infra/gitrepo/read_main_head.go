package gitrepo

import (
	"context"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// The read of local main from the files of a git directory, without
// opening the repository, and its two fronts: ReadMainHead, which first
// asks that the path hold a repository, and Store.MainHead, which does not.
// They differ only outside a repository, and each keeps the answer it
// always gave there: the callers of the first (serve around every request,
// the due policy of maintenance) report a path that is no repository; those
// of the second (a sync, a truncate) leave that to the call that opens the
// repository next.

// readMain returns local main of the git directory gitDir, or the zero hash
// when main does not exist: the one read both fronts and the fast-forward
// of a fetch share.
//
// Guarantees: an empty loose ref reads as absent (see objstore.ReadRef): a
// torn main is the zero hash here, and Inspector.Inspect is what reports
// it.
// Errors: those of objstore.ReadRef (an unreadable, symbolic or invalid
// ref, "ref refs/heads/main holds an invalid value" among them).
// Concurrency: no lock and no handle, so it never waits for an operation: a
// ref is replaced atomically, so the value is one main had.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file.
func readMain(gitDir string) (plumbing.Hash, error) {
	return objstore.ReadRef(gitDir, plumbing.ReferenceName(mainRefName))
}

// ReadMainHead returns the commit refs/heads/main points to ("" when the
// repository has no commits). It reads the ref files directly, without the
// cached go-git handle, so it is cheap enough to call around every request
// (serve does).
//
// Guarantees: those of readMain.
// Errors: requireGitDir's, for a path that holds no repository; readMain's.
// Concurrency: as readMain.
// Why it formats the hash itself, where MainHead calls hashString: serve
// calls it around every request, and here the formatting is inlined.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
func ReadMainHead(repoPath string) (string, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return "", err
	}
	hash, err := readMain(gitDir)
	if err != nil {
		return "", err
	}
	if hash.IsZero() {
		return "", nil
	}
	return hash.String(), nil
}

// MainHead implements remoteapp.Repository and truncate.Executor: local
// main of the repository of s, "" when the branch does not exist, read from
// the files of the git directory without opening the repository. It does
// not consult ctx: the read is one small file.
//
// Guarantees: a path that holds no repository has no main, so the answer
// there is "" and no error: saying what is wrong with the path is left to
// the call that opens the repository next (the listing of the streams, for
// a truncate), which says it as it always did.
// Errors: those of readMain.
// Concurrency: as readMain.
//
// Time: O(p) | Space: O(1), as readMain.
func (s *Store) MainHead(context.Context) (string, error) {
	hash, err := readMain(objstore.ResolveGitDir(s.repoPath))
	return hashString(hash), err
}
