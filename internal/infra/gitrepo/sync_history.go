package gitrepo

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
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
// at least base (to the root when base is zero). remoteChain, when not nil,
// holds every commit of remote's first-parent chain.
type relation struct {
	kind historyRelation
	// base is the merge base; zero when the histories are unrelated.
	base plumbing.Hash
	// localChain is the local first-parent chain visited by the lockstep
	// walk (newest first). Nil when the general algorithm ran, or when local
	// and remote are the same commit.
	localChain []*object.Commit
	// remoteChain is the set of the commits of remote's first-parent chain,
	// which the lockstep walk read whole when it found the histories
	// unrelated; nil for every other relation, and after the general
	// algorithm. integratedTree asks it which commits origin holds.
	remoteChain map[plumbing.Hash]struct{}
}

// relateHistories classifies local against remote. LedgerDB history is
// linear, so both first-parent chains are walked in lockstep
// (walkToCommonAncestor): the cost is proportional to how far the sides
// diverged, not to the history length. Merge commits (made outside
// LedgerDB) fall back to go-git's exact ancestry algorithms (relateGeneral).
//
// Requires: both commits are readable through repo.
// Errors: the context's error; chainWalk.step's for a commit that cannot be
// read; those of relateGeneral, errAmbiguousMergeBase (matching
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
		rel.kind, rel.remoteChain = relUnrelated, sides[1].seen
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
func newChainWalk(start plumbing.Hash) chainWalk {
	return chainWalk{next: start, seen: make(map[plumbing.Hash]struct{})}
}

// step reads the next commit of the chain, records it and returns it.
//
// Requires: w.next is not zero.
// Errors: go-git's, wrapped with the hash of the commit.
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
// Errors: errAmbiguousMergeBase (matching domain.ErrSyncConflict) when there
// are several merge bases. Other errors name the failed step.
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
// Errors: the context's error; errNonLinearHistory when a commit of the
// chain is a merge, or when stop is not the first parent of the chain's last
// commit (it is reachable only through a merge's second parent). Other
// errors name the failed step.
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

// reflogScanLimit bounds the lines of the reflog of main that builtOn reads,
// newest first: the local writes since main last met origin. A clone with
// more unpublished writes than that reads the record instead (builtOnFile).
const reflogScanLimit = 4096

// integratedTree returns the tree of the last commit of origin that local
// main was built on, as far as the repository records it, for the replay of
// a local commit without parent, whose own history says nothing: in the
// amend mode every write is a new root that holds the whole tree, so only
// what main was before tells which documents the local side changed since.
// The zero hash means it is not known.
//
// It is the commit builtOn finds; failing that, before, origin's main as
// the tracking ref had it before the fetch of this pass, when origin's
// history still holds it. That last word is right as long as no fetch
// moved the tracking ref without main following, and it is only asked of a
// repository that records nothing else: a fetch that could not
// fast-forward, or a sync that was refused, moves the tracking ref past
// what main was built on, and a replay read against that commit takes
// every document origin changed in between for a local change. That is
// why both keep the commit when the reflog tells it (keepBuiltOn).
//
// Requires: rel relates local main to remote and is unrelated.
// Guarantees: when the commit comes from builtOn, the tree of main differs
// from the one returned by local changes only; told is true when it comes
// from the reflog, with the commit, which the caller keeps if main does
// not move.
// Errors: none: a commit that is gone (gc) or an origin whose history was
// rewritten leave the tree unknown, and the replay then reads the commit
// against the empty tree.
// Concurrency: as builtOn.
//
// Time: see builtOn | Space: as builtOn.
func integratedTree(ctx context.Context, repo *git.Repository, gitDir string, rel relation, remote, before plumbing.Hash) (tree, told plumbing.Hash) {
	found, fromReflog, onOrigin := builtOn(ctx, repo, gitDir, rel, remote)
	if fromReflog {
		told = found
	}
	if _, ok := onOrigin[before]; found.IsZero() && ok {
		found = before
	}
	if found.IsZero() {
		return plumbing.ZeroHash, told
	}
	commit, err := repo.CommitObject(found)
	if err != nil {
		return plumbing.ZeroHash, told
	}
	return commit.TreeHash, told
}

// builtOn returns the last commit of origin that local main was built on,
// as the repository records it, zero when it does not, and whether the
// reflog told it, with the commits of origin's first-parent chain. Two
// records are read, the exact one first:
//
//   - the reflog of main: the newest commit it names (a value main had, or
//     an ancestor of one by first parents: the commit a replay was made
//     onto) that origin's history holds;
//   - builtOnFile, which holds what the reflog told an earlier fetch or
//     sync that left main where it was, for a reflog that does not reach
//     back that far any more (cut by maintenance, or longer than
//     reflogScanLimit).
//
// Guarantees: every line of the reflog newer than the one that gave the
// commit is a local write on top of it. The file is believed only for a
// commit origin's history holds.
// Errors: none: a reflog that does not read, a commit that is gone (gc) or
// an origin whose history was rewritten leave the commit unknown.
// Concurrency: the caller holds repo; the reflog is read without a lock: a
// line a writer has not finished counts once it holds both hashes, and is
// skipped before.
//
// Time: O(l + h) | Space: O(l + h), where l is the lines read, at most
// reflogScanLimit, with the commits walked from them, and h the commits of
// origin's first-parent chain, walked only when rel does not hold them.
func builtOn(ctx context.Context, repo *git.Repository, gitDir string, rel relation, remote plumbing.Hash) (found plumbing.Hash, fromReflog bool, onOrigin map[plumbing.Hash]struct{}) {
	onOrigin = rel.remoteChain
	if onOrigin == nil {
		onOrigin = make(map[plumbing.Hash]struct{})
		chain, _ := firstParentChain(ctx, repo, remote, plumbing.ZeroHash)
		for _, commit := range chain {
			onOrigin[commit.Hash] = struct{}{}
		}
	}
	checked := make(map[plumbing.Hash]struct{})
	eachReflogMove(gitDir, plumbing.ReferenceName(mainRefName), reflogScanLimit, func(old, next plumbing.Hash) bool {
		for _, value := range [...]plumbing.Hash{next, old} {
			if found = nearestOn(repo, onOrigin, checked, value); !found.IsZero() {
				return false
			}
		}
		return true
	})
	if !found.IsZero() {
		return found, true, onOrigin
	}
	if kept := recordedBuiltOn(gitDir); !kept.IsZero() {
		if _, ok := onOrigin[kept]; ok {
			found = kept
		}
	}
	return found, false, onOrigin
}

// recordedBuiltOn returns the commit builtOnFile holds in gitDir, zero when
// the file is missing or does not hold a commit hash (a write that was cut
// short reads as no record).
//
// Concurrency: no lock; the file is 41 bytes, written in one call.
//
// Time: O(1) | Space: O(1): one small file read, or one failed open.
func recordedBuiltOn(gitDir string) plumbing.Hash {
	data, err := platform.ReadFileShared(filepath.Join(gitDir, builtOnFile))
	if err != nil || len(data) < 40 || !plumbing.IsHash(string(data[:40])) {
		return plumbing.ZeroHash
	}
	return plumbing.NewHash(string(data[:40]))
}

// keepBuiltOn writes commit to builtOnFile in gitDir, unless the file holds
// it already: the commit of origin a local main without parent was built
// on, as the reflog of main told a fetch or a sync that is leaving main
// where it is.
//
// Guarantees: best effort, and not flushed: a record that is lost leaves
// the next sync with the reflog, which told this one, or with what it had
// before there was a record.
// Concurrency: the last writer wins; two that write at once write what one
// reflog told both.
// Why only when main stays: a main that moves gets parents that tell, and
// moveMain removes the record. A sync of the amend mode that goes through,
// which is every write of a program that publishes its writes, so pays one
// failed open for the record, and writes nothing.
//
// Time: O(1) | Space: O(1): one small file read, and written when it
// differs.
func keepBuiltOn(gitDir string, commit plumbing.Hash) {
	if recordedBuiltOn(gitDir) != commit {
		_ = os.WriteFile(filepath.Join(gitDir, builtOnFile), []byte(commit.String()+"\n"), 0o644)
	}
}

// nearestOn returns the first commit of the first-parent chain of from that
// onOrigin holds, or the zero hash when the chain ends, or cannot be read,
// before it meets one. checked remembers the commits walked without
// meeting one, so that no commit is read twice over several calls.
//
// Concurrency: the caller holds repo.
//
// Time: O(c) | Space: O(c), where c is the commits walked.
func nearestOn(repo *git.Repository, onOrigin, checked map[plumbing.Hash]struct{}, from plumbing.Hash) plumbing.Hash {
	for hash := from; !hash.IsZero(); {
		if _, ok := onOrigin[hash]; ok {
			return hash
		}
		if _, ok := checked[hash]; ok {
			break
		}
		checked[hash] = struct{}{}
		commit, err := repo.CommitObject(hash)
		if err != nil || len(commit.ParentHashes) == 0 {
			break
		}
		hash = commit.ParentHashes[0]
	}
	return plumbing.ZeroHash
}

// eachReflogMove calls visit with the old and the new value of the moves the
// reflog of name records, newest first, until visit returns false, the log
// ends or limit lines were read. A line that is not a move (too short, or
// without two hashes) is skipped, and a reflog that is missing or does not
// read gives no move at all.
//
// Concurrency: takes no lock; writers only append to the file.
// Why from the end, in blocks: the log grows by a line with every write, and
// the moves wanted are the last ones; reading it whole would cost the whole
// history of a repository to find them.
//
// Time: O(b) | Space: O(1): one block of 32 KiB and the longest line, where
// b is the bytes of the lines read.
func eachReflogMove(gitDir string, name plumbing.ReferenceName, limit int, visit func(old, next plumbing.Hash) bool) {
	f, err := os.Open(filepath.Join(gitDir, "logs", filepath.FromSlash(name.String())))
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return
	}
	const block = 32 << 10
	var carry []byte // the start of a line whose head lies in an earlier block
	for end > 0 && limit > 0 {
		start := max(end-block, 0)
		buf := make([]byte, end-start, int(end-start)+len(carry))
		if _, err := f.ReadAt(buf, start); err != nil {
			return
		}
		buf = append(buf, carry...)
		end = start
		// The first line of the buffer is whole only at the start of the file.
		first := 0
		if start > 0 {
			first = bytes.IndexByte(buf, '\n') + 1
			if first == 0 {
				carry = buf
				continue
			}
		}
		carry = buf[:first]
		for lines := buf[first:]; len(lines) > 0 && limit > 0; limit-- {
			lines = bytes.TrimSuffix(lines, []byte{'\n'})
			at := bytes.LastIndexByte(lines, '\n') + 1
			line := lines[at:]
			lines = lines[:at]
			var old, next plumbing.Hash
			if len(line) < 81 || line[40] != ' ' {
				continue
			}
			if _, err := hex.Decode(old[:], line[:40]); err != nil {
				continue
			}
			if _, err := hex.Decode(next[:], line[41:81]); err != nil {
				continue
			}
			if !visit(old, next) {
				return
			}
		}
	}
}
