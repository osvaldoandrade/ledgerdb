package gitrepo

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// requireCommit reads the commit hash, which a fetch has just stored,
// through repo.
//
// Errors: errStaleRepoView, wrapping the read error, when it cannot.
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(1) | Space: O(1): one object read.
func requireCommit(repo *git.Repository, hash plumbing.Hash) (*object.Commit, error) {
	commit, err := repo.CommitObject(hash)
	if err != nil {
		return nil, fmt.Errorf("%w: read fetched commit %s: %w", errStaleRepoView, hash, err)
	}
	return commit, nil
}

// readIntactMain returns local main, or the zero hash when the branch does
// not exist, after refusing a torn one: a zero-length refs/heads/main reads
// as an absent ref (objstore.ReadRef), and an integration that took it for one
// would move main to origin's tip "from nothing" and orphan every local
// commit, exactly what a write refuses to do (ensureMainRefIntact).
//
// Errors: errMainRefEmpty for a torn main; those of objstore.ReadRef.
// Concurrency: the caller holds the repository lock; the ref is read
// without a lock of its own (a ref is replaced atomically).
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file; two reads of the loose file.
func readIntactMain(gitDir string) (plumbing.Hash, error) {
	if err := ensureMainRefIntact(gitDir); err != nil {
		return plumbing.ZeroHash, err
	}
	return objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.MainRef))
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
// Errors: domain.ErrInvalidCollectionName, wrapped, with the name of the
// collection; those of the reader.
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
// collection git takes for its own directory (refuseGitDirCollections). A
// main that has nothing in common with tip (a commit without parent: the
// amend mode) stays, and what it was built on is kept when the reflog
// tells it (keepBuiltOn): the tracking ref, which the fetch has just moved
// past that commit, no longer says. The result is true beside
// domain.ErrDurabilityUnknown too: main moved, and only the flush that
// makes the move durable failed.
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
// Time: O(d + c) | Space: O(d + c), where d is the commits relateHistories
// walks and c the collections of tip, which refuseGitDirCollections reads;
// plus the wait for the lock and the handle (acquireRepo).
func (rt *Runtime) fastForwardMain(ctx context.Context, repoPath string, tip plumbing.Hash) (bool, error) {
	if current, err := readMain(objstore.ResolveGitDir(repoPath)); err == nil && current == tip {
		return false, nil
	}

	lock, err := objstore.LockRepoShared(ctx, repoPath, syncLockTimeout)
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
		if rel.kind == relUnrelated {
			// A commit without parent on local main, which this fetch left
			// the tracking ref ahead of: what it was built on is kept now,
			// while the reflog of main still tells.
			if found, told, _ := builtOn(ctx, repo, gitDir, rel, tip); told {
				keepBuiltOn(gitDir, found)
			}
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

	err = rt.moveMain(gitDir, objstore.RefUpdate{Expected: local, Next: tip, Message: "ledgerdb fetch: fast-forward to origin/main"})
	if errors.Is(err, remoteapp.ErrMainMoved) {
		// A local writer moved main first. Its commit stays; the next sync
		// integrates the remote work on top of it.
		return false, nil
	}
	return err == nil || errors.Is(err, domain.ErrDurabilityUnknown), err
}

// localTree returns the tree of local, the local main rel relates to
// origin's: from the chain the lockstep walk read when it read one, from the
// commit otherwise.
//
// Errors: go-git's, wrapped, when the commit has to be read and cannot be.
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
