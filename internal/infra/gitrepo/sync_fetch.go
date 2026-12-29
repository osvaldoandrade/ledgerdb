package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// remoteMainRefSpec is the only refspec fetched: origin's main lands in its
// remote-tracking ref and local branches are never written by a fetch. It is
// forced, so the tracking ref follows origin even after a rewrite there;
// local main takes remote work only through a later compare-and-swap.
const remoteMainRefSpec = config.RefSpec("+" + mainRefName + ":" + remoteMainRefName)

// fetchResult is what one fetch saw of origin.
//
// Invariants: tip and before are zero when hasOrigin is false.
type fetchResult struct {
	// hasOrigin is false when the repository has no origin remote: nothing
	// was fetched.
	hasOrigin bool
	// tip is origin's main, or zero when the remote has no main yet.
	tip plumbing.Hash
	// before is the tracking ref as it was when the fetch took its lock;
	// zero when it did not exist, did not read, or was not asked for.
	before plumbing.Hash
}

// lockFetch takes the fetch lock of rt for the repository at repoPath and
// returns the function that releases it.
//
// Guarantees: two fetches of one repository through rt never overlap when
// they spell its path alike. The key is repoPath as given, like the key of
// the handle cache (repoCacheKey): the driver resolved the path once, so the
// stores of one repository share a lock.
// Errors: the context's error when it ends before the lock is free; nothing
// is held then.
// Concurrency: blocks until the lock is free or ctx ends. A lock lives as
// long as rt: one channel per repository ever fetched.
// Why: concurrent fetches of the same objects write the same pack name, and
// go-git rewrites its index in place under readers; and a fetch right after
// another one is wasted work anyway.
// Why a channel of one and not a mutex: a fetch waits here behind another
// one's network exchange, and a wait for a mutex cannot be cancelled.
//
// Time: O(1), plus the wait | Space: O(1).
func (rt *Runtime) lockFetch(ctx context.Context, repoPath string) (func(), error) {
	value, ok := rt.fetchLocks.Load(repoPath)
	if !ok {
		value, _ = rt.fetchLocks.LoadOrStore(repoPath, make(chan struct{}, 1))
	}
	held := value.(chan struct{})
	select {
	case held <- struct{}{}:
		return func() { <-held }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// requireCommit reads the commit hash, which a fetch has just stored,
// through repo.
//
// Errors: errStaleRepoView, with the read error as text, when it cannot.
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(1) | Space: O(1): one object read.
func requireCommit(repo *git.Repository, hash plumbing.Hash) (*object.Commit, error) {
	commit, err := repo.CommitObject(hash)
	if err != nil {
		return nil, fmt.Errorf("%w: read fetched commit %s: %v", errStaleRepoView, hash, err)
	}
	return commit, nil
}

// fetchOriginMain fetches origin's main into refs/remotes/origin/main, and
// nothing else: integrating it into local main is a separate step, protected
// by compare-and-swap. When go-git fails in a way the git binary may not
// (systemGitMayRecover: credentials, host keys, algorithms), the fetch runs
// again with git. With wantBefore the result also says where the tracking
// ref was before the fetch, for the one caller that integrates what it
// fetches (Store.FetchMain); the others spare the read.
//
// Guarantees: no local branch is written. The packs the fetch wrote are
// flushed before it returns, so main can be fast-forwarded into them. The
// result has hasOrigin false, and nothing ran, when the repository has no
// origin; a zero tip when origin has no main.
// Errors: the context's error, also when it ends while the fetch waits for
// another one; "fetch git repo: ..." wrapping go-git's error (matching
// domain.ErrRefChanged when go-git lost a race on the tracking ref), with
// git's error appended as text when the fallback failed too; those of
// opening the repository, of originAuth, of flushing the packs and of
// reading the tracking ref.
// Concurrency: holds the fetch lock of rt for the repository (lockFetch)
// during the transfer. It uses a handle of its own, not acquireRepo, so the
// cached handle is never locked during network I/O.
//
// Time: O(t) | Space: O(t), where t is the size of what origin sends, which
// go-git writes to a pack and indexes.
func (rt *Runtime) fetchOriginMain(ctx context.Context, repoPath string, wantBefore bool) (fetchResult, error) {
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
	unlock, err := rt.lockFetch(ctx, repoPath)
	if err != nil {
		return fetchResult{}, err
	}
	defer unlock()
	result := fetchResult{hasOrigin: true}
	if wantBefore {
		result.before, _ = readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))
	}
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
		if fallbackErr := rt.fetchWithSystemGit(ctx, repoPath); fallbackErr != nil {
			return fetchResult{}, fmt.Errorf("fetch git repo: %w (git fetch fallback: %v)", err, fallbackErr)
		}
	default:
		return fetchResult{}, fmt.Errorf("fetch git repo: %w", refChanged(err))
	}

	if err := rt.flushNewPacks(gitDir, packsBefore); err != nil {
		return fetchResult{}, err
	}
	if result.tip, err = readTrackingRef(gitDir); err != nil {
		return fetchResult{}, err
	}
	return result, nil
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

// readIntactMain returns local main, or the zero hash when the branch does
// not exist, after refusing a torn one: a zero-length refs/heads/main reads
// as an absent ref (readRefValue), and an integration that took it for one
// would move main to origin's tip "from nothing" and orphan every local
// commit, exactly what a write refuses to do (ensureMainRefIntact).
//
// Errors: errMainRefEmpty for a torn main; those of readRefValue.
// Concurrency: the caller holds the repository lock; the ref is read
// without a lock of its own (a ref is replaced atomically).
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file; two reads of the loose file.
func readIntactMain(gitDir string) (plumbing.Hash, error) {
	if err := ensureMainRefIntact(gitDir); err != nil {
		return plumbing.ZeroHash, err
	}
	return readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
}

// refuseGitDirCollections refuses to take the tree incoming, origin's main,
// into a local main whose tree is held (the zero hash for none) when
// incoming has, right under documents/ or state/, a collection git takes for
// its own directory (domain.IsGitDirName) that held does not have. Such a
// collection cannot be read back, breaks `integrity verify` and `stats` for
// the whole repository, and is what a put refuses to create; a sync must
// not bring one in from a remote that an older release, or another tool,
// wrote it to.
//
// Guarantees: a collection of that kind local main already holds is no
// reason to refuse: nothing would be brought in, and the repository keeps
// syncing as it did.
// Errors: "origin's main holds the collection <name>, which git takes for
// its own directory: ..." wrapping domain.ErrInvalidCollectionName; those
// of the reader.
// Concurrency: as trees, which belongs to the caller.
//
// Time: O(c) | Space: O(c), where c is the number of collections of
// incoming: its root and its documents/ and state/ directories are read.
func refuseGitDirCollections(trees *treeReader, incoming, held plumbing.Hash) error {
	for _, root := range [...]string{domain.DocumentsRoot, domain.StateRoot} {
		dir, ok, err := trees.entry(incoming, root)
		if err != nil {
			return err
		}
		if !ok || dir.Mode != filemode.Dir {
			continue
		}
		collections, err := trees.tree(dir.Hash)
		if err != nil {
			return err
		}
		for _, collection := range collections.Entries {
			if !domain.IsGitDirName(collection.Name) {
				continue
			}
			if _, has, err := trees.entry(held, root+"/"+collection.Name); err != nil || has {
				if err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("origin's main holds the collection %q, which git takes for its own directory: %w", collection.Name, domain.ErrInvalidCollectionName)
		}
	}
	return nil
}

// fastForwardMain moves local main to tip when main is missing or an
// ancestor of tip, and reports whether it moved. Diverged or unpublished
// local commits are never touched: main stays, and the next sync integrates
// them.
//
// Requires: tip is a commit the last fetch stored.
// Guarantees: main moves by compare-and-swap from the value read under the
// repository lock (moveMain); when a local writer moves it first, main keeps
// that write and the result is false, without error. A torn main is refused,
// not replaced (readIntactMain), and so is a tip that would bring in a
// collection git takes for its own directory (refuseGitDirCollections).
// Errors: domain.ErrRepoBusy when maintenance holds the repository past
// syncLockTimeout; errStaleRepoView when the cached handle cannot read tip;
// errMainRefEmpty; domain.ErrInvalidCollectionName, wrapped; those of
// opening the handle, of reading main, of relateHistories and of the ref
// update.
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
	local, err := readIntactMain(gitDir)
	if err != nil || local == tip {
		return false, err
	}
	incoming, err := requireCommit(repo, tip)
	if err != nil {
		return false, err
	}
	held := plumbing.ZeroHash
	if !local.IsZero() {
		rel, err := relateHistories(ctx, repo, local, tip)
		if err != nil {
			return false, err
		}
		if rel.kind != relBehind {
			return false, nil
		}
		if held, err = localTree(repo, rel, local); err != nil {
			return false, err
		}
	}
	if err := refuseGitDirCollections(newTreeReader(repo.Storer), incoming.TreeHash, held); err != nil {
		return false, err
	}

	err = rt.moveMain(gitDir, refUpdate{Expected: local, Next: tip, Message: "ledgerdb fetch: fast-forward to origin/main"})
	if errors.Is(err, remoteapp.ErrMainMoved) {
		// A local writer moved main first. Its commit stays; the next sync
		// integrates the remote work on top of it.
		return false, nil
	}
	return err == nil, err
}

// localTree returns the tree of local, the local main rel relates to
// origin's: from the chain the lockstep walk read when it read one, from the
// commit otherwise.
//
// Errors: "read local commit: ..." wrapping go-git's error.
// Concurrency: the caller holds repo.
//
// Time: O(1) | Space: O(1): one object read at most.
func localTree(repo *git.Repository, rel relation, local plumbing.Hash) (plumbing.Hash, error) {
	if len(rel.localChain) > 0 && rel.localChain[0].Hash == local {
		return rel.localChain[0].TreeHash, nil
	}
	commit, err := repo.CommitObject(local)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read local commit: %w", err)
	}
	return commit.TreeHash, nil
}
