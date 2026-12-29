package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// integrateStep is what one integration did to local main, for recordStep
// and syncOnce.
//
// Invariants: localAfter is localBefore unless main moved; conflictsRef is
// set whenever conflicts is, unless saving the ref failed; resolution is
// empty under ConflictFail and when there was no conflict.
type integrateStep struct {
	localBefore   plumbing.Hash         // local main, read under the repository lock
	localAfter    plumbing.Hash         // local main when the integration ended
	fastForwarded bool                  // main moved to the remote tip as it is
	replayed      int                   // local commits rewritten on top of the remote tip
	conflicts     []domain.SyncConflict // units changed on both sides, in the order met
	conflictsRef  string                // the ref that keeps localBefore, when there were conflicts
	resolution    domain.ConflictPolicy // the policy applied to the conflicts
	needPush      bool                  // local main holds commits origin lacks
}

// integrate brings remoteTip into local main of the repository of s:
// nothing when they are equal or origin has no main, a fast-forward when
// local main is missing or behind, nothing but a push when it is ahead, and
// a replay of the local-only commits on top of remoteTip when the histories
// diverged or are unrelated.
//
// Requires: remoteTip is zero or a commit the last fetch stored;
// opts.OnConflict is a parsed policy.
// Guarantees: main moves only by compare-and-swap from localBefore
// (moveMain), and the step says whether a push is needed. The step is
// returned also on error, with what was done until then.
// Errors: domain.ErrRepoBusy when maintenance holds the repository past
// syncLockTimeout; errStaleRepoView when the cached handle cannot read
// remoteTip; errLocalMainMoved when a local writer moved main first; those
// of opening the handle, of reading main, of relateHistories and of
// replayLocal.
// Concurrency: holds the repository lock shared (maintenance holds it
// exclusively, so the objects written here cannot be pruned before main
// references them) and the cached handle, which serializes it with the
// in-process writers.
//
// Time: O(d + r·s·log s) | Space: O(d + r·s), where d is the commits
// relateHistories walks, r the local-only commits replayed and s the entries
// of the directories along the paths one of them changes.
func (s *Store) integrate(ctx context.Context, remoteTip plumbing.Hash, opts domain.SyncOptions) (integrateStep, error) {
	lock, err := LockRepoShared(ctx, s.repoPath, syncLockTimeout)
	if err != nil {
		return integrateStep{}, err
	}
	defer func() { _ = lock.Unlock() }()
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return integrateStep{}, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return integrateStep{}, err
	}
	local, err := readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
	if err != nil {
		return integrateStep{}, err
	}

	step := integrateStep{localBefore: local, localAfter: local}
	switch {
	case remoteTip.IsZero():
		step.needPush = !local.IsZero()
		return step, nil
	case local == remoteTip:
		return step, nil
	}
	if err := requireCommit(repo, remoteTip); err != nil {
		return step, err
	}
	if local.IsZero() {
		err := step.fastForward(s.rt, gitDir, remoteTip)
		return step, err
	}

	rel, err := relateHistories(ctx, repo, local, remoteTip)
	if err != nil {
		return step, err
	}
	switch rel.kind {
	case relBehind:
		err := step.fastForward(s.rt, gitDir, remoteTip)
		return step, err
	case relAhead:
		step.needPush = true
		return step, nil
	}
	return s.replayLocal(ctx, repo, gitDir, rel, remoteTip, opts, step)
}

// fastForward moves local main from st.localBefore to tip (moveMain) and
// records the move in st.
//
// Errors: those of moveMain; st is unchanged then.
// Concurrency: as moveMain; st belongs to the caller.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs (see
// moveMain).
func (st *integrateStep) fastForward(rt *Runtime, gitDir string, tip plumbing.Hash) error {
	if err := rt.moveMain(gitDir, st.localBefore, tip, "ledgerdb sync: fast-forward to origin/main"); err != nil {
		return err
	}
	st.localAfter = tip
	st.fastForwarded = true
	return nil
}

// moveMain is the only way sync and fetch move local main: a
// compare-and-swap from expected, the value read at the start of the pass,
// to next, recorded in the reflog with message.
//
// Errors: errLocalMainMoved joined to the lost compare-and-swap (so the
// error also matches domain.ErrRefChanged) when a local writer moved or
// locked main first; the other errors of updateRefCAS as they are.
// Concurrency: the ref's lockfile makes the swap atomic against any writer,
// in this process or another. The hook beforeMainMove runs right before it.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, which the
// swap reads when main is not a loose file.
func (rt *Runtime) moveMain(gitDir string, expected, next plumbing.Hash, message string) error {
	if hook := rt.hooks.beforeMainMove; hook != nil {
		hook()
	}
	err := rt.updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(mainRefName),
		Expected: expected,
		Next:     next,
		Message:  message,
	})
	if errors.Is(err, storage.ErrReferenceHasChanged) {
		return fmt.Errorf("%w: %w", errLocalMainMoved, err)
	}
	return err
}

// replayLocal rewrites the local-only commits on top of remoteTip, settles
// the conflicts the replay met under policy, flushes what it wrote and moves
// main to the result.
//
// Requires: the caller holds the repository lock shared and the cached
// handle repo; rel relates step.localBefore to remoteTip and is diverged or
// unrelated.
// Guarantees: a unit (one document stream, or one path outside the layout)
// that only the local side changed is replayed, one that both sides changed
// is a conflict (replayer.replay). Under ConflictFail main does not move.
// The objects are on disk before main references them.
// Errors: errNonLinearHistory for local merge commits; those of
// settleConflicts, the *domain.SyncConflictError of ConflictFail among
// them; errLocalMainMoved when a local writer moved main first; those of
// reading, writing and flushing objects.
// Concurrency: as integrate, its only caller.
//
// Time: O(r·s·log s + k·s) | Space: O(r·s), where r is the number of
// local-only commits, s the entries of the directories along the paths one
// of them changes and k the conflicting units ConflictOurs rewrites.
func (s *Store) replayLocal(ctx context.Context, repo *git.Repository, gitDir string, rel relation, remoteTip plumbing.Hash, opts domain.SyncOptions, step integrateStep) (integrateStep, error) {
	commits, err := localOnlyCommits(ctx, repo, rel, step.localBefore)
	if err != nil {
		return step, err
	}
	remoteCommit, err := repo.CommitObject(remoteTip)
	if err != nil {
		return step, fmt.Errorf("read remote commit: %w", err)
	}

	rp := s.newReplayer(repo, remoteCommit, opts.HistoryMode)
	for _, commit := range commits {
		if err := rp.replay(ctx, commit); err != nil {
			return step, err
		}
	}
	step.replayed = rp.replayed
	if len(rp.conflicts) > 0 {
		if err := s.settleConflicts(ctx, rp, gitDir, remoteTip, opts.OnConflict, &step); err != nil {
			return step, err
		}
	}

	if err := syncLooseObjects(gitDir, rp.written); err != nil {
		return step, err
	}
	message := fmt.Sprintf("ledgerdb sync: replay %d local commit(s) onto %s", rp.replayed, remoteTip)
	if err := s.rt.moveMain(gitDir, step.localBefore, rp.tip, message); err != nil {
		return step, err
	}
	step.localAfter = rp.tip
	step.needPush = rp.tip != remoteTip
	return step, nil
}

// settleConflicts saves the local tip of a replay that met conflicts, then
// applies policy: ConflictFail stops with a *domain.SyncConflictError,
// ConflictTheirs keeps the remote version of the conflicting units (the
// replay did not apply them), and ConflictOurs writes their local final
// state on top of the tip (keepOurs).
//
// Requires: rp met conflicts; step.localBefore is the local tip it started
// from.
// Guarantees: step records the conflicts, then their ref, then the
// resolution, in that order, so a failure leaves in it what was done. The
// ref is saved before main can move, so every local commit stays reachable
// whatever the resolution.
// Errors: under ConflictFail, the *domain.SyncConflictError (matching
// domain.ErrSyncConflict) that names the conflicts, the ref and both heads;
// those of saveConflictRef; "read local commit: ..." wrapping go-git's
// error; those of keepOurs.
// Concurrency: as replayLocal.
//
// Time: O(c + p + k·s) | Space: O(c + s), where c is the number of refs
// (saveConflictRef looks for one to reuse), p the size of packed-refs, k the
// number of conflicting units and s the entries of the directories along the
// paths of one of them.
func (s *Store) settleConflicts(ctx context.Context, rp *replayer, gitDir string, remoteTip plumbing.Hash, policy domain.ConflictPolicy, step *integrateStep) error {
	step.conflicts = rp.conflicts
	ref, err := s.rt.saveConflictRef(rp.repo, gitDir, step.localBefore)
	if err != nil {
		return err
	}
	step.conflictsRef = ref
	if policy == domain.ConflictFail {
		return &domain.SyncConflictError{
			Conflicts:  step.conflicts,
			Ref:        ref,
			LocalHead:  step.localBefore.String(),
			RemoteHead: remoteTip.String(),
			AmendMode:  rp.mode == domain.HistoryModeAmend,
		}
	}
	step.resolution = policy
	if policy != domain.ConflictOurs {
		return nil
	}
	local, err := rp.repo.CommitObject(step.localBefore)
	if err != nil {
		return fmt.Errorf("read local commit: %w", err)
	}
	return rp.keepOurs(ctx, local.TreeHash)
}

// saveConflictRef keeps tip under refs/ledgerdb/conflicts/<UTC time with
// nanoseconds> and returns the ref's name. A conflicts ref that already
// holds tip is reused, so repeated failing syncs do not pile up refs; a name
// another sync took in the same nanosecond gets a suffix, -1 to -99.
//
// Errors: "save conflicts ref: ..." wrapping the ref update's error; "save
// conflicts ref: no free ref name" when all hundred names are taken.
// Concurrency: each name is created by a create-only compare-and-swap, so
// two syncs never share one.
//
// Time: O(c + p) | Space: O(c), where c is the number of refs of the
// repository and p the size of packed-refs.
func (rt *Runtime) saveConflictRef(repo *git.Repository, gitDir string, tip plumbing.Hash) (string, error) {
	if name, ok := findConflictRef(repo, tip); ok {
		return name, nil
	}
	base := conflictRefPrefix + time.Now().UTC().Format("20060102T150405.000000000Z")
	for i := 0; i < 100; i++ {
		name := base
		if i > 0 {
			name = fmt.Sprintf("%s-%d", base, i)
		}
		err := rt.updateRefCAS(gitDir, refUpdate{
			Name:     plumbing.ReferenceName(name),
			Expected: plumbing.ZeroHash,
			Next:     tip,
			Message:  "ledgerdb sync: preserve local main before conflict resolution",
		})
		if err == nil {
			return name, nil
		}
		if !errors.Is(err, storage.ErrReferenceHasChanged) {
			return "", fmt.Errorf("save conflicts ref: %w", err)
		}
	}
	return "", errors.New("save conflicts ref: no free ref name")
}

// findConflictRef returns the name of a conflicts ref that holds tip, the
// first one the listing yields. Refs that cannot be listed count as none: a
// new conflicts ref is made instead.
//
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(c) | Space: O(c), where c is the number of refs of the repository,
// which go-git lists.
func findConflictRef(repo *git.Repository, tip plumbing.Hash) (string, bool) {
	iter, err := repo.References()
	if err != nil {
		return "", false
	}
	defer iter.Close()
	found := ""
	_ = iter.ForEach(func(ref *plumbing.Reference) error {
		if ref.Type() == plumbing.HashReference && ref.Hash() == tip &&
			strings.HasPrefix(ref.Name().String(), conflictRefPrefix) {
			found = ref.Name().String()
			return storer.ErrStop
		}
		return nil
	})
	return found, found != ""
}
