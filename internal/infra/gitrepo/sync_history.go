package gitrepo

import (
	"context"
	"fmt"
	"slices"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

// historyRelation is how local main relates to origin's main.
type historyRelation int

// The relations relateHistories reports, and what integrate does for each.
const (
	relSame      historyRelation = iota // the same commit: nothing
	relBehind                           // local is an ancestor of remote: fast-forward
	relAhead                            // remote is an ancestor of local: push
	relDiverged                         // both sides have commits since a common ancestor: replay
	relUnrelated                        // no common ancestor (amend-mode commits have no parent): replay
)

// relation is what relateHistories found.
//
// Invariants: base is local for relSame and relBehind, remote for relAhead,
// the merge base for relDiverged and zero for relUnrelated. localChain, when
// not nil, is local's first-parent chain, newest first, from local down to
// at least base (to the root when base is zero).
type relation struct {
	kind historyRelation
	// base is the merge base; zero when the histories are unrelated.
	base plumbing.Hash
	// localChain is the local first-parent chain visited by the lockstep
	// walk (newest first). Nil when the general algorithm ran, or when local
	// and remote are the same commit.
	localChain []*object.Commit
}

// relateHistories classifies local against remote. LedgerDB history is
// linear, so both first-parent chains are walked in lockstep
// (walkToCommonAncestor): the cost is proportional to how far the sides
// diverged, not to the history length. Merge commits (made outside
// LedgerDB) fall back to go-git's exact ancestry algorithms (relateGeneral).
//
// Requires: both commits are readable through repo.
// Errors: the context's error; "read commit <hash>: ..." for a commit that
// cannot be read; those of relateGeneral, errAmbiguousMergeBase (matching
// domain.ErrSyncConflict) among them.
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(d) | Space: O(d), where d is the number of commits walked: up to
// twice the commits the longer side made since the merge base, and both
// whole histories when they are unrelated or hold a merge commit.
func relateHistories(ctx context.Context, repo *git.Repository, local, remote plumbing.Hash) (relation, error) {
	if local == remote {
		return relation{kind: relSame, base: local}, nil
	}
	sides := [2]chainWalk{newChainWalk(local), newChainWalk(remote)}
	base, linear, err := walkToCommonAncestor(ctx, repo, &sides)
	if err != nil {
		return relation{}, err
	}
	if !linear {
		return relateGeneral(repo, local, remote)
	}
	rel := relation{base: base, localChain: sides[0].chain}
	switch {
	case base == local:
		rel.kind = relBehind
	case base == remote:
		rel.kind = relAhead
	case base.IsZero():
		rel.kind = relUnrelated
	default:
		rel.kind = relDiverged
	}
	return rel, nil
}

// chainWalk is one side of the lockstep walk: the first-parent chain of a
// commit, read one commit at a time.
//
// Invariants: chain holds the commits read, newest first, and seen their
// hashes; next is the first parent of the last one read (the start before
// the first step), or zero past a root.
type chainWalk struct {
	next  plumbing.Hash
	seen  map[plumbing.Hash]struct{}
	chain []*object.Commit
}

// newChainWalk returns a walk that starts at start.
//
// Time: O(1) | Space: O(1).
func newChainWalk(start plumbing.Hash) chainWalk {
	return chainWalk{next: start, seen: make(map[plumbing.Hash]struct{})}
}

// step reads the next commit of the chain, records it and returns it.
//
// Requires: w.next is not zero.
// Errors: "read commit <hash>: ..." wrapping go-git's error.
// Concurrency: the caller holds repo.
//
// Time: O(1) | Space: O(1) amortized: one object read, one map and one
// slice entry.
func (w *chainWalk) step(repo *git.Repository) (*object.Commit, error) {
	commit, err := repo.CommitObject(w.next)
	if err != nil {
		return nil, fmt.Errorf("read commit %s: %w", w.next, err)
	}
	w.seen[commit.Hash] = struct{}{}
	w.chain = append(w.chain, commit)
	w.next = plumbing.ZeroHash
	if len(commit.ParentHashes) > 0 {
		w.next = commit.ParentHashes[0]
	}
	return commit, nil
}

// walkToCommonAncestor advances both chains one commit at a time, local
// first, and returns the first commit seen by both: on linear histories, the
// merge base. linear is false, and the walk stops, as soon as a merge commit
// shows up; base is zero when both chains end without meeting (unrelated
// histories).
//
// Errors: the context's error; those of step.
// Concurrency: the caller holds repo.
// Why lockstep: the common commit is met once the longer side has walked to
// it, not after one side walked its whole history.
//
// Time: O(d) | Space: O(d), where d is the number of commits read: up to
// twice the longer distance to the merge base, and both whole histories when
// they do not meet.
func walkToCommonAncestor(ctx context.Context, repo *git.Repository, sides *[2]chainWalk) (plumbing.Hash, bool, error) {
	for !sides[0].next.IsZero() || !sides[1].next.IsZero() {
		if err := ctx.Err(); err != nil {
			return plumbing.ZeroHash, false, err
		}
		for i := range sides {
			side, other := &sides[i], &sides[1-i]
			if side.next.IsZero() {
				continue
			}
			commit, err := side.step(repo)
			if err != nil {
				return plumbing.ZeroHash, false, err
			}
			if len(commit.ParentHashes) > 1 {
				return plumbing.ZeroHash, false, nil
			}
			if _, ok := other.seen[commit.Hash]; ok {
				return commit.Hash, true, nil
			}
		}
	}
	return plumbing.ZeroHash, true, nil
}

// relateGeneral classifies local against remote with go-git's ancestry and
// merge-base algorithms, which follow every parent: the fallback for
// histories that hold merge commits.
//
// Errors: "read local commit: ...", "read remote commit: ...", "check
// ancestry: ..." and "find merge base: ..." wrapping go-git's errors;
// errAmbiguousMergeBase (matching domain.ErrSyncConflict) when there are
// several merge bases.
// Concurrency: the caller holds repo.
//
// Time: O(h) | Space: O(h), where h is the number of commits of both
// histories, which each check may walk.
func relateGeneral(repo *git.Repository, local, remote plumbing.Hash) (relation, error) {
	localCommit, err := repo.CommitObject(local)
	if err != nil {
		return relation{}, fmt.Errorf("read local commit: %w", err)
	}
	remoteCommit, err := repo.CommitObject(remote)
	if err != nil {
		return relation{}, fmt.Errorf("read remote commit: %w", err)
	}
	if ok, err := localCommit.IsAncestor(remoteCommit); err != nil {
		return relation{}, fmt.Errorf("check ancestry: %w", err)
	} else if ok {
		return relation{kind: relBehind, base: local}, nil
	}
	if ok, err := remoteCommit.IsAncestor(localCommit); err != nil {
		return relation{}, fmt.Errorf("check ancestry: %w", err)
	} else if ok {
		return relation{kind: relAhead, base: remote}, nil
	}
	bases, err := localCommit.MergeBase(remoteCommit)
	if err != nil {
		return relation{}, fmt.Errorf("find merge base: %w", err)
	}
	switch len(bases) {
	case 0:
		return relation{kind: relUnrelated}, nil
	case 1:
		return relation{kind: relDiverged, base: bases[0].Hash}, nil
	}
	return relation{}, errAmbiguousMergeBase
}

// localOnlyCommits returns the commits to replay, oldest first: local's
// first-parent chain above rel.base. It reuses the chain the lockstep walk
// read, and walks the history again only after relateGeneral.
//
// Requires: rel relates local to the remote tip and is relDiverged or
// relUnrelated.
// Errors: errNonLinearHistory (matching domain.ErrSyncConflict) when a
// local-only commit is a merge, or rel.base is reachable only through a
// merge's second parent; those of firstParentChain.
// Concurrency: the caller holds repo.
// Why linear only: replay rewrites each commit on top of the one before it,
// a step a merge has no single answer to. Every local-only commit has
// exactly one parent, except the root of an unrelated history.
//
// Time: O(r) | Space: O(r), where r is the number of local-only commits.
func localOnlyCommits(ctx context.Context, repo *git.Repository, rel relation, local plumbing.Hash) ([]*object.Commit, error) {
	chain := rel.localChain
	if chain == nil {
		var err error
		chain, err = firstParentChain(ctx, repo, local, rel.base)
		if err != nil {
			return nil, err
		}
	}
	var commits []*object.Commit
	for _, commit := range chain {
		if commit.Hash == rel.base {
			break
		}
		if len(commit.ParentHashes) > 1 {
			return nil, errNonLinearHistory
		}
		commits = append(commits, commit)
	}
	slices.Reverse(commits)
	return commits, nil
}

// firstParentChain returns the first-parent chain from from down to stop,
// stop excluded, newest first; down to the root when stop is zero.
//
// Errors: the context's error; "read commit <hash>: ..." wrapping go-git's
// error; errNonLinearHistory when a commit of the chain is a merge, or when
// stop is not the first parent of the chain's last commit (it is reachable
// only through a merge's second parent).
// Concurrency: the caller holds repo.
//
// Time: O(r) | Space: O(r), where r is the length of the chain.
func firstParentChain(ctx context.Context, repo *git.Repository, from, stop plumbing.Hash) ([]*object.Commit, error) {
	var chain []*object.Commit
	for hash := from; !hash.IsZero() && hash != stop; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		commit, err := repo.CommitObject(hash)
		if err != nil {
			return nil, fmt.Errorf("read commit %s: %w", hash, err)
		}
		if len(commit.ParentHashes) > 1 {
			return nil, errNonLinearHistory
		}
		chain = append(chain, commit)
		hash = plumbing.ZeroHash
		if len(commit.ParentHashes) == 1 {
			hash = commit.ParentHashes[0]
		}
	}
	if len(chain) > 0 && !stop.IsZero() {
		last := chain[len(chain)-1]
		if len(last.ParentHashes) == 0 || last.ParentHashes[0] != stop {
			// The merge base is only reachable through a merge's second parent.
			return nil, errNonLinearHistory
		}
	}
	return chain, nil
}
