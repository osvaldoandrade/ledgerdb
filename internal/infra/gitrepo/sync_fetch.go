package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
)

// remoteMainRefSpec is the only refspec fetched: origin's main lands in its
// remote-tracking ref and local branches are never written by a fetch. It is
// forced, so the tracking ref follows origin even after a rewrite there;
// local main takes remote work only through a later compare-and-swap.
var remoteMainRefSpec = config.RefSpec("+" + mainRefName + ":" + remoteMainRefName)

// fetchResult is what one fetch saw of origin.
//
// Invariants: tip is zero when hasOrigin is false.
type fetchResult struct {
	// hasOrigin is false when the repository has no origin remote: nothing
	// was fetched.
	hasOrigin bool
	// tip is origin's main, or zero when the remote has no main yet.
	tip plumbing.Hash
}

// fetchAndFastForward backs Store.Fetch: it fetches origin's main into the
// remote-tracking ref of the repository of s, then fast-forwards local main
// to it when that cannot discard anything. moved reports that local main
// moved.
//
// Guarantees: local main moves only from nothing, or from an ancestor of
// origin's main, to origin's main; diverged and unpublished local commits
// stay where they are.
// Errors: those of fetchOriginMain and fastForwardMain; errStaleRepoView
// only when a freshly opened handle cannot read the fetched commit either.
// Concurrency: as Sync.
// Why a second try: the cached handle may have indexed a pack while another
// fetch was writing it; a fresh handle reads the pack as it is now.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits relateHistories walks.
func (s *Store) fetchAndFastForward(ctx context.Context) (fetchResult, bool, error) {
	fetched, err := s.rt.fetchOriginMain(ctx, s.repoPath)
	if err != nil || !fetched.hasOrigin || fetched.tip.IsZero() {
		return fetched, false, err
	}
	moved, err := s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	if errors.Is(err, errStaleRepoView) {
		s.rt.invalidateRepo(s.repoPath)
		moved, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	}
	return fetched, moved, err
}

// lockFetch takes the fetch lock of rt for the repository at repoPath and
// returns the function that releases it.
//
// Guarantees: two fetches of one repository through rt never overlap when
// they spell its path alike. The key is repoPath as given, like the key of
// the handle cache (repoCacheKey): the driver resolved the path once, so the
// stores of one repository share a lock.
// Concurrency: blocks until the lock is free. A lock lives as long as rt:
// one mutex per repository ever fetched.
// Why: concurrent fetches of the same objects write the same pack name, and
// go-git rewrites its index in place under readers; and a fetch right after
// another one is wasted work anyway.
//
// Time: O(1), plus the wait | Space: O(1).
func (rt *Runtime) lockFetch(repoPath string) func() {
	value, _ := rt.fetchLocks.LoadOrStore(repoPath, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// requireCommit checks that repo can read the commit hash, which a fetch has
// just stored.
//
// Errors: errStaleRepoView, with the read error as text, when it cannot.
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(1) | Space: O(1): one object lookup.
func requireCommit(repo *git.Repository, hash plumbing.Hash) error {
	if _, err := repo.CommitObject(hash); err != nil {
		return fmt.Errorf("%w: read fetched commit %s: %v", errStaleRepoView, hash, err)
	}
	return nil
}

// fetchOriginMain fetches origin's main into refs/remotes/origin/main, and
// nothing else: integrating it into local main is a separate step, protected
// by compare-and-swap. When go-git fails in a way the git binary may not
// (systemGitMayRecover: credentials, host keys, algorithms), the fetch runs
// again with git.
//
// Guarantees: no local branch is written. The packs the fetch wrote are
// flushed before it returns, so main can be fast-forwarded into them. The
// result has hasOrigin false, and nothing ran, when the repository has no
// origin; a zero tip when origin has no main.
// Errors: the context's error; "fetch git repo: ..." wrapping go-git's error
// (matching domain.ErrRefChanged when go-git lost a race on the tracking
// ref), with git's error appended as text when the fallback failed too;
// those of opening the repository, of originAuth, of flushing the packs and
// of reading the tracking ref.
// Concurrency: holds the fetch lock of rt for the repository (lockFetch)
// during the transfer. It uses a handle of its own, not acquireRepo, so the
// cached handle is never locked during network I/O.
//
// Time: O(t) | Space: O(t), where t is the size of what origin sends, which
// go-git writes to a pack and indexes.
func (rt *Runtime) fetchOriginMain(ctx context.Context, repoPath string) (fetchResult, error) {
	if err := ctx.Err(); err != nil {
		return fetchResult{}, err
	}
	repo, err := openStableRepo(repoPath)
	if err != nil {
		return fetchResult{}, err
	}
	auth, found, err := originAuth(repo)
	if err != nil || !found {
		return fetchResult{}, err
	}
	gitDir, err := gitDirOf(repo)
	if err != nil {
		return fetchResult{}, err
	}
	unlock := rt.lockFetch(repoPath)
	defer unlock()
	packsBefore := listPackFiles(gitDir)

	err = retryTornRefRead(ctx, func() error {
		return repo.FetchContext(ctx, &git.FetchOptions{
			RemoteName: originRemoteName,
			RefSpecs:   []config.RefSpec{remoteMainRefSpec},
			Auth:       auth,
			Tags:       git.NoTags,
		})
	})
	switch {
	case err == nil, errors.Is(err, git.NoErrAlreadyUpToDate):
	case errors.Is(err, transport.ErrEmptyRemoteRepository), errors.Is(err, git.NoMatchingRefSpecError{}):
		// The remote has no main yet: there is nothing to integrate.
		return fetchResult{hasOrigin: true}, nil
	case systemGitMayRecover(err):
		if fallbackErr := fetchWithSystemGit(ctx, repoPath); fallbackErr != nil {
			return fetchResult{}, fmt.Errorf("fetch git repo: %w (git fetch fallback: %v)", err, fallbackErr)
		}
	default:
		return fetchResult{}, fmt.Errorf("fetch git repo: %w", refChanged(err))
	}

	if err := syncNewPackFiles(gitDir, packsBefore); err != nil {
		return fetchResult{}, err
	}
	tip, err := readTrackingRef(gitDir)
	if err != nil {
		return fetchResult{}, err
	}
	return fetchResult{hasOrigin: true, tip: tip}, nil
}

// readTrackingRef reads refs/remotes/origin/main after a fetch, up to three
// times, 1 ms apart.
//
// Errors: those of the last read (see readRefValue).
// Concurrency: no lock. go-git rewrites the tracking ref in place, so a
// fetch running at the same time in another process can expose a
// half-written value for an instant; a later read sees the whole one.
//
// Time: O(p), plus at most 2 ms of waits | Space: O(1), where p is the size
// of packed-refs (see readMainValue).
func readTrackingRef(gitDir string) (plumbing.Hash, error) {
	tip, err := readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))
	for retry := 0; err != nil && retry < 2; retry++ {
		time.Sleep(time.Millisecond)
		tip, err = readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))
	}
	return tip, err
}

// fastForwardMain moves local main to tip when main is missing or an
// ancestor of tip, and reports whether it moved. Diverged or unpublished
// local commits are never touched: main stays, and the next sync integrates
// them.
//
// Requires: tip is a commit the last fetch stored.
// Guarantees: main moves by compare-and-swap from the value read under the
// repository lock (moveMain); when a local writer moves it first, main keeps
// that write and the result is false, without error.
// Errors: domain.ErrRepoBusy when maintenance holds the repository past
// syncLockTimeout; errStaleRepoView when the cached handle cannot read tip;
// those of opening the handle, of reading main, of relateHistories and of
// the ref update.
// Concurrency: holds the repository lock shared and the cached handle. The
// hook beforeMainMove runs right before the compare-and-swap.
// Why main is read before the lock: a fetch that brought nothing new leaves
// main at tip, and then needs neither the lock nor the handle.
//
// Time: O(d) | Space: O(d), where d is the commits relateHistories walks.
func (rt *Runtime) fastForwardMain(ctx context.Context, repoPath string, tip plumbing.Hash) (bool, error) {
	if current, err := readMainValue(repoPath); err == nil && current == tip {
		return false, nil
	}

	lock, err := LockRepoShared(ctx, repoPath, syncLockTimeout)
	if err != nil {
		return false, err
	}
	defer func() { _ = lock.Unlock() }()
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return false, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return false, err
	}
	local, err := readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
	if err != nil || local == tip {
		return false, err
	}
	if err := requireCommit(repo, tip); err != nil {
		return false, err
	}
	if !local.IsZero() {
		rel, err := relateHistories(ctx, repo, local, tip)
		if err != nil {
			return false, err
		}
		if rel.kind != relBehind {
			return false, nil
		}
	}

	err = rt.moveMain(gitDir, local, tip, "ledgerdb fetch: fast-forward to origin/main")
	if errors.Is(err, errLocalMainMoved) {
		// A local writer moved main first. Its commit stays; the next sync
		// integrates the remote work on top of it.
		return false, nil
	}
	return err == nil, err
}
