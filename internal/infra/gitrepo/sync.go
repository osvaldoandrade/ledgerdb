package gitrepo

// Synchronisation with origin. Sync, in this file, runs passes of fetch,
// integration and push until one succeeds. The steps of a pass live in files
// of their own, each read top to bottom:
//
//   - sync_fetch.go: fetch origin's main into its remote-tracking ref, and the
//     fast-forward of Store.Fetch;
//   - sync_integrate.go: bring the fetched tip into local main, by
//     fast-forward or by replay, and settle the conflicts of a replay;
//   - sync_history.go: how local and remote main relate, and which local
//     commits a replay rewrites;
//   - sync_replay.go: rewrite the local commits on top of the remote tip, one
//     document stream at a time;
//   - sync_resolve.go: the "ours" resolution of conflicting streams;
//   - sync_tree.go: the tree reads, diffs and writes of a replay;
//   - sync_durability.go: the flushes that put fetched packs and replayed
//     objects on disk before main references them.
//
// push.go publishes local main, clone.go copies a repository, and
// index_source.go reads main for the index sync.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The names and bounds of a sync.
const (
	// remoteMainRefName is the remote-tracking ref of origin's main: the only
	// ref a fetch writes, the value a push expects origin's main to still
	// have, and what stats and doctor compare local main with.
	remoteMainRefName = "refs/remotes/origin/main"
	// conflictRefPrefix is the namespace of the refs that keep the local tip
	// of a sync that met conflicts (saveConflictRef). Under refs/ledgerdb/
	// they are no branch, and gc keeps the commits they name.
	conflictRefPrefix = "refs/ledgerdb/conflicts/"
	// defaultSyncAttempts is the number of passes when SyncOptions.MaxAttempts
	// is zero or less.
	defaultSyncAttempts = 3
	// syncLockTimeout bounds how long an integration or a fast-forward waits
	// for the repository lock, which maintenance holds exclusively.
	syncLockTimeout = 30 * time.Second
	// syncBackoffBase bounds the wait before the second pass; the bound
	// doubles with every further pass (syncBackoff).
	syncBackoffBase = 100 * time.Millisecond
	// docStreamPrefix starts the name of every document stream directory,
	// DOC_<SHA-256 of collection/id>: diffDir tells a stream from the
	// directories of the layout above it by this prefix.
	docStreamPrefix = "DOC_"
)

// The errors of the steps of a pass. They are unexported: a caller matches
// the domain sentinels they wrap or are joined to, or reads their text.
var (
	// errLocalMainMoved means a local writer moved main while a sync was
	// integrating: the pass runs again and nothing is lost. moveMain returns
	// it joined to the lost compare-and-swap, so that error also matches
	// domain.ErrRefChanged; Sync wraps the last one when the passes run out.
	errLocalMainMoved = errors.New("local main moved during sync")
	// errNonLinearHistory and errAmbiguousMergeBase are histories replay
	// cannot integrate automatically (merge commits made outside LedgerDB).
	// Both wrap domain.ErrSyncConflict.
	errNonLinearHistory   = fmt.Errorf("%w: local history contains merge commits and cannot be replayed automatically", domain.ErrSyncConflict)
	errAmbiguousMergeBase = fmt.Errorf("%w: local and remote main have several merge bases", domain.ErrSyncConflict)
	// errStateUnavailable means the final state of a conflicting document
	// cannot be read without replaying patches, which the "ours" resolution
	// does not do; keepLocalDoc returns it wrapped.
	errStateUnavailable = errors.New("document state cannot be materialized without replaying patches")
	// errStaleRepoView means the cached handle cannot read a commit a fetch
	// just stored (its pack index was built while another fetch was writing
	// the pack); the operation is retried once on a freshly opened handle,
	// and the error is returned when that one cannot read it either.
	errStaleRepoView = errors.New("cached repository view is stale")
)

// Sync publishes local commits and integrates remote ones without ever
// discarding an acknowledged local commit. A pass fetches origin's main,
// integrates it into local main (a fast-forward, or a replay of the
// local-only commits on top of the remote tip with per-document conflict
// detection, under opts.OnConflict) and pushes the result as a fast-forward.
// A pass that loses a race, to a local writer that moved main or to a writer
// that moved origin before the push, runs again after a random wait, up to
// opts.MaxAttempts passes. With opts.PushFirst, a plain push is tried before
// the first fetch.
//
// Requires: repoPath is a LedgerDB repository. Without an origin remote
// nothing runs, and the result reports Remote false.
// Guarantees: local main only moves by compare-and-swap from the value the
// pass read under the repository lock, and origin's main only by
// fast-forward, so every local commit stays reachable: from main, or from
// the conflicts ref the result names. The result tells what was done also
// when an error is returned.
// Errors: the context's error; domain.ErrInvalidConflictPolicy, wrapped;
// under ConflictFail, a *domain.SyncConflictError (matching
// domain.ErrSyncConflict) when documents changed on both sides; for
// histories replay cannot handle (merge commits, several merge bases), an
// error wrapping domain.ErrSyncConflict; domain.ErrRemoteChanged, wrapped,
// when origin moved before every push; when local writers won every pass,
// "sync gave up after <n> attempts: ..." wrapping the last loss, which
// matches domain.ErrRefChanged; domain.ErrRepoBusy when maintenance holds
// the repository; and the errors of fetching, reading and writing objects
// and pushing.
// Concurrency: safe from any goroutine and any process. Fetches of one
// repository are serialized within the runtime (lockFetch); integrations
// are serialized with the other writers of the runtime by the cached handle,
// and with maintenance by the repository lock, held shared. Pushes are not
// serialized: of two racing pushes origin rejects one, whose sync runs
// another pass.
// Why passes rather than a lock: origin offers no lock to hold across fetch
// and push; compare-and-swap on both sides makes every race harmless, and a
// new pass settles it.
//
// Time: O(a·(t + d + r·s·log s)) | Space: O(t + d + r·s), where a is the
// number of passes, t the size of what one fetch and one push transfer, d
// the commits relateHistories walks, r the local commits replayed and s the
// entries of the directories along the paths one of them changes; the waits
// between passes add up to less than syncBackoffBase·2^(a−1).
func (s *Store) Sync(ctx context.Context, repoPath string, opts domain.SyncOptions) (domain.SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return domain.SyncResult{}, err
	}
	policy, err := domain.ParseConflictPolicy(string(opts.OnConflict))
	if err != nil {
		return domain.SyncResult{}, err
	}
	attempts := opts.MaxAttempts
	if attempts <= 0 {
		attempts = defaultSyncAttempts
	}

	result := domain.SyncResult{Attempts: 1}
	if local, err := readMainValue(repoPath); err == nil && !local.IsZero() {
		result.LocalHeadBefore = local.String()
		result.LocalHead = result.LocalHeadBefore
	}
	if opts.PushFirst {
		if done, err := s.rt.pushFirst(ctx, repoPath, &result); err != nil || done {
			return result, err
		}
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		result.Attempts = attempt
		if attempt > 1 {
			if err := syncBackoff(ctx, attempt); err != nil {
				return result, err
			}
		}
		err := s.syncOnce(ctx, repoPath, policy, attempt, &result)
		if err == nil {
			return result, nil
		}
		if !errors.Is(err, errLocalMainMoved) && !errors.Is(err, errPushRejected) {
			return result, err
		}
		lastErr = err
	}
	if errors.Is(lastErr, errPushRejected) {
		// The rejection stays text: the error matches ErrRemoteChanged only.
		return result, fmt.Errorf("%w (gave up after %d attempts): %v", domain.ErrRemoteChanged, attempts, lastErr)
	}
	return result, fmt.Errorf("sync gave up after %d attempts: %w", attempts, lastErr)
}

// syncOnce runs one pass of Sync, fetch, integrate and push, and records in
// result what it did. A repository without origin, or a pass that leaves
// nothing to push, ends after the integration. An integration that met a
// stale cached handle drops the handle and runs once more on a fresh one.
//
// Requires: attempt is the number of the pass, from 1; the hook beforePush
// receives it.
// Guarantees: result records the integration also when it failed
// (recordStep); after a push, RemoteHead is the pushed tip and the tracking
// ref follows it.
// Errors: those of fetchOriginMain, integrate and pushMain; among them
// errLocalMainMoved and errPushRejected, which Sync retries.
// Concurrency: as Sync; the hook beforePush runs between integration and
// push.
//
// Time: O(t + d + r·s·log s) | Space: O(t + d + r·s), with the variables of
// Sync.
func (s *Store) syncOnce(ctx context.Context, repoPath string, policy domain.ConflictPolicy, attempt int, result *domain.SyncResult) error {
	fetched, err := s.rt.fetchOriginMain(ctx, repoPath)
	if err != nil {
		return err
	}
	result.Remote = fetched.hasOrigin
	if !fetched.hasOrigin {
		return nil
	}
	result.Fetched = true
	result.RemoteHead = hashString(fetched.tip)

	step, err := s.integrate(ctx, repoPath, fetched.tip, policy)
	if errors.Is(err, errStaleRepoView) {
		s.rt.invalidateRepo(repoPath)
		step, err = s.integrate(ctx, repoPath, fetched.tip, policy)
	}
	recordStep(result, step)
	if err != nil || !step.needPush {
		return err
	}
	if hook := s.rt.hooks.beforePush; hook != nil {
		hook(attempt)
	}
	outcome, err := pushMain(ctx, repoPath, fetched.tip)
	if err != nil {
		return err
	}
	// "Already up to date" means another sync in this process published the
	// same commit first; nothing was transferred by this one.
	result.Pushed = result.Pushed || !outcome.upToDate
	result.RemoteHead = step.localAfter.String()
	s.rt.advanceTrackingRef(repoPath, fetched.tip, step.localAfter)
	return nil
}

// pushFirst tries the push of SyncOptions.PushFirst before any fetch: local
// main as a fast-forward that also requires origin's main to still be where
// the tracking ref last saw it. done reports that the sync is over (pushed,
// already up to date, or no origin); a rejected push, or a local main that
// does not exist, give done false, and the caller runs full passes.
//
// Guarantees: result is written only when done; the tracking ref follows a
// push that transferred something.
// Errors: those of resolveGitDir, of reading the two refs, and of pushMain
// except a rejection.
// Concurrency: the refs are read without a lock (a ref is replaced
// atomically); see Sync.
//
// Time: O(t + p) | Space: O(t), where t is the size of what the push
// transfers and p the size of packed-refs (see readMainValue).
func (rt *Runtime) pushFirst(ctx context.Context, repoPath string, result *domain.SyncResult) (bool, error) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return false, err
	}
	local, err := readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
	if err != nil || local.IsZero() {
		return false, err
	}
	expected, err := readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))
	if err != nil {
		return false, err
	}
	outcome, err := pushMain(ctx, repoPath, expected)
	if errors.Is(err, errPushRejected) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	result.Remote = outcome.hasOrigin
	if !outcome.hasOrigin {
		return true, nil
	}
	result.LocalHead = local.String()
	result.RemoteHead = result.LocalHead
	result.Pushed = !outcome.upToDate
	if result.Pushed {
		rt.advanceTrackingRef(repoPath, expected, local)
	}
	return true, nil
}

// recordStep copies into r what one integration did: local main after it,
// whether it fast-forwarded, how many commits it replayed, and its conflicts
// with their ref and resolution.
//
// Guarantees: LocalHead is replaced whenever main exists after the
// integration, Replayed only by a count above zero and the conflicts only by
// a non-empty list, and FastForwarded accumulates, so the result of a
// retried sync still tells what an earlier pass replayed or met.
// Concurrency: r belongs to the caller's goroutine.
//
// Time: O(1) | Space: O(1): one hash formatted.
func recordStep(r *domain.SyncResult, step integrateStep) {
	if !step.localAfter.IsZero() {
		r.LocalHead = step.localAfter.String()
	}
	r.FastForwarded = r.FastForwarded || step.fastForwarded
	if step.replayed > 0 {
		r.Replayed = step.replayed
	}
	if len(step.conflicts) > 0 {
		r.Conflicts = step.conflicts
		r.ConflictsRef = step.conflictsRef
		r.Resolution = step.resolution
	}
}

// syncBackoff waits before pass attempt for a random time of 1 ns to limit,
// where limit is syncBackoffBase doubled for each pass after the second.
//
// Requires: attempt >= 2. The limit overflows past attempt 38, which no
// caller reaches: the waits before it add up to centuries.
// Errors: the context's error when it ends first.
// Concurrency: blocks the calling goroutine only.
// Why full jitter: two writers that keep racing each other's pushes would
// otherwise retry in lockstep and race again.
//
// Time: O(1), a wait below syncBackoffBase·2^(attempt−2) | Space: O(1).
func syncBackoff(ctx context.Context, attempt int) error {
	limit := int64(syncBackoffBase) << (attempt - 2)
	timer := time.NewTimer(time.Duration(rand.Int64N(limit) + 1))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// advanceTrackingRef records a push in refs/remotes/origin/main, moving it
// from expected to next, so that ahead and behind reports stay right without
// another fetch.
//
// Guarantees: none, it is best effort: when the tracking ref is no longer at
// expected (a fetch moved it first) or the update fails, the ref stays as it
// is, and the next fetch sets it.
// Concurrency: a compare-and-swap through git's lockfile protocol, safe
// against any other writer of the ref.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, which the
// swap reads when the ref is not a loose file.
func (rt *Runtime) advanceTrackingRef(repoPath string, expected, next plumbing.Hash) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return
	}
	_ = rt.updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(remoteMainRefName),
		Expected: expected,
		Next:     next,
		Message:  "ledgerdb sync: pushed main",
	})
}

// readMainValue returns local main of the repository at repoPath, or the
// zero hash when main does not exist, from the files of the git directory,
// without opening the repository.
//
// Errors: those of resolveGitDir and readRefValue (an unreadable,
// symbolic or invalid ref).
// Concurrency: no lock: a ref is replaced atomically, so the value is one
// main had.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file.
func readMainValue(repoPath string) (plumbing.Hash, error) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	return readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
}

// hashString formats h as SyncResult holds heads: the empty string for the
// zero hash (a branch that does not exist), the full hexadecimal hash
// otherwise.
//
// Time: O(1) | Space: O(1): one 40-byte string.
func hashString(h plumbing.Hash) string {
	if h.IsZero() {
		return ""
	}
	return h.String()
}
