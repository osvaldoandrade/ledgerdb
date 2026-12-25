package gitrepo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// ConflictPolicy decides what Sync does with documents changed both locally
// and remotely since the histories diverged.
type ConflictPolicy string

const (
	// ConflictFail stops the sync with a *domain.SyncConflictError. Local
	// main is left untouched and its tip is also saved under
	// refs/ledgerdb/conflicts/.
	ConflictFail ConflictPolicy = "fail"
	// ConflictTheirs keeps the remote version of every conflicting document
	// and replays the rest of the local work; the local versions stay
	// reachable from the conflicts ref.
	ConflictTheirs ConflictPolicy = "theirs"
	// ConflictOurs replays the non-conflicting local work, then writes a new
	// transaction on top of the remote head of every conflicting document
	// with its local final state, so each stream keeps a valid hash chain.
	ConflictOurs ConflictPolicy = "ours"
)

const (
	remoteMainRefName   = "refs/remotes/origin/main"
	conflictRefPrefix   = "refs/ledgerdb/conflicts/"
	defaultSyncAttempts = 3
	syncLockTimeout     = 30 * time.Second
	syncBackoffBase     = 100 * time.Millisecond
	docStreamPrefix     = "DOC_"
)

// remoteMainRefSpec is the only refspec fetched: origin's main lands in its
// remote-tracking ref and local branches are never written by a fetch.
var remoteMainRefSpec = config.RefSpec("+" + mainRefName + ":" + remoteMainRefName)

var (
	// errLocalMainMoved means a local writer moved main while a sync was
	// integrating; the sync pass is retried and nothing is lost.
	errLocalMainMoved = errors.New("local main moved during sync")
	// errNonLinearHistory and errAmbiguousMergeBase are histories that replay
	// cannot integrate automatically (merge commits created outside LedgerDB).
	errNonLinearHistory   = fmt.Errorf("%w: local history contains merge commits and cannot be replayed automatically", domain.ErrSyncConflict)
	errAmbiguousMergeBase = fmt.Errorf("%w: local and remote main have several merge bases", domain.ErrSyncConflict)
	errStateUnavailable   = errors.New("document state cannot be materialized without replaying patches")
	// errStaleRepoView means the cached handle cannot read a commit a fetch
	// just stored (its pack index was built while another fetch was writing
	// the pack); the operation is retried once on a freshly opened handle.
	errStaleRepoView = errors.New("cached repository view is stale")
)

// fetchLocks serializes fetches of one repository within the process.
// Concurrent fetches of the same objects write the same pack name and go-git
// rewrites its index in place under readers; a fetch right after another one
// is wasted work anyway.
var fetchLocks sync.Map

// Test hooks, nil in production. syncBeforePushHook runs between integrate
// and push (tests move the remote there); beforeMainMoveHook runs after a
// fetch or sync decided how to move local main and right before the
// compare-and-swap (tests land a concurrent local write there).
var (
	syncBeforePushHook func(attempt int)
	beforeMainMoveHook func()
)

// ParseConflictPolicy validates an --on-conflict value ("" means fail).
func ParseConflictPolicy(value string) (ConflictPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", string(ConflictFail):
		return ConflictFail, nil
	case string(ConflictTheirs):
		return ConflictTheirs, nil
	case string(ConflictOurs):
		return ConflictOurs, nil
	}
	return "", fmt.Errorf("%w: %q", domain.ErrInvalidConflictPolicy, value)
}

// SyncOptions configures Store.Sync.
type SyncOptions struct {
	OnConflict ConflictPolicy
	// MaxAttempts bounds the fetch→integrate→push cycles retried when origin
	// moves between fetch and push (default 3).
	MaxAttempts int
	// PushFirst tries a plain fast-forward push before fetching. Writers that
	// fetched right before writing are usually one commit ahead of origin, so
	// this saves a round trip; a rejected push falls back to the full cycle.
	PushFirst bool
}

// SyncResult reports what a sync did.
type SyncResult struct {
	// Remote is false when the repository has no origin; nothing else ran.
	Remote          bool
	Fetched         bool
	LocalHeadBefore string
	LocalHead       string
	RemoteHead      string
	FastForwarded   bool
	// Replayed counts local commits rewritten on top of origin's main.
	Replayed int
	Pushed   bool
	Attempts int
	// Resolution is the policy applied to Conflicts (theirs or ours); empty
	// when the sync had no conflicts.
	Resolution   ConflictPolicy
	Conflicts    []domain.SyncConflict
	ConflictsRef string
}

// Sync publishes local commits and integrates remote ones without ever
// discarding an acknowledged local commit: it fetches origin's main,
// integrates it (fast-forward, or replay of the local-only commits on top of
// the remote tip with per-document conflict detection) and pushes. Local main
// only moves by compare-and-swap from the value observed under the repository
// lock. When origin moves between fetch and push, the cycle is retried up to
// MaxAttempts times.
func (s *Store) Sync(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return SyncResult{}, err
	}
	policy, err := ParseConflictPolicy(string(opts.OnConflict))
	if err != nil {
		return SyncResult{}, err
	}
	attempts := opts.MaxAttempts
	if attempts <= 0 {
		attempts = defaultSyncAttempts
	}

	var result SyncResult
	if local, err := readMainValue(repoPath); err == nil && !local.IsZero() {
		result.LocalHeadBefore = local.String()
		result.LocalHead = local.String()
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		result.Attempts = attempt
		if attempt > 1 {
			if err := syncBackoff(ctx, attempt); err != nil {
				return result, err
			}
		}
		if attempt == 1 && opts.PushFirst {
			done, err := pushFirst(ctx, repoPath, &result)
			if err != nil || done {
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
		return result, fmt.Errorf("%w (gave up after %d attempts): %v", domain.ErrRemoteChanged, attempts, lastErr)
	}
	return result, fmt.Errorf("sync gave up after %d attempts: %w", attempts, lastErr)
}

// syncOnce runs one fetch→integrate→push cycle.
func (s *Store) syncOnce(ctx context.Context, repoPath string, policy ConflictPolicy, attempt int, result *SyncResult) error {
	fetched, err := fetchOriginMain(ctx, repoPath)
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
		invalidateRepo(repoPath)
		step, err = s.integrate(ctx, repoPath, fetched.tip, policy)
	}
	result.record(step)
	if err != nil || !step.needPush {
		return err
	}
	if hook := syncBeforePushHook; hook != nil {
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
	advanceTrackingRef(repoPath, fetched.tip, step.localAfter)
	return nil
}

// pushFirst pushes local main before fetching (SyncOptions.PushFirst). done is
// true when nothing else is needed; a rejected push returns done=false so the
// caller runs the full cycle.
func pushFirst(ctx context.Context, repoPath string, result *SyncResult) (bool, error) {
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
	result.RemoteHead = local.String()
	result.Pushed = !outcome.upToDate
	if result.Pushed {
		advanceTrackingRef(repoPath, expected, local)
	}
	return true, nil
}

func (r *SyncResult) record(step integrateStep) {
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

func syncBackoff(ctx context.Context, attempt int) error {
	// Full jitter keeps two writers that keep racing each other's pushes from
	// retrying in lockstep.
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

// advanceTrackingRef records a successful push in refs/remotes/origin/main so
// ahead/behind reports stay accurate without another fetch. Best effort: a
// fetch that already moved the tracking ref wins.
func advanceTrackingRef(repoPath string, expected, next plumbing.Hash) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return
	}
	_ = updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(remoteMainRefName),
		Expected: expected,
		Next:     next,
		Message:  "ledgerdb sync: pushed main",
	})
}

func readMainValue(repoPath string) (plumbing.Hash, error) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	return readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
}

func hashString(h plumbing.Hash) string {
	if h.IsZero() {
		return ""
	}
	return h.String()
}

// ---------------------------------------------------------------------------
// Fetch

// fetchResult is the remote side observed by one fetch.
type fetchResult struct {
	hasOrigin bool
	// tip is origin's main, or zero when the remote has no main yet.
	tip plumbing.Hash
}

// fetchAndFastForward backs Store.Fetch: fetch origin's main into its
// remote-tracking ref, then fast-forward local main only when that cannot
// discard anything.
func (s *Store) fetchAndFastForward(ctx context.Context, repoPath string) (fetchResult, bool, error) {
	fetched, err := fetchOriginMain(ctx, repoPath)
	if err != nil || !fetched.hasOrigin || fetched.tip.IsZero() {
		return fetched, false, err
	}
	moved, err := fastForwardMain(ctx, repoPath, fetched.tip)
	if errors.Is(err, errStaleRepoView) {
		invalidateRepo(repoPath)
		moved, err = fastForwardMain(ctx, repoPath, fetched.tip)
	}
	return fetched, moved, err
}

// lockFetch holds the per-repository fetch lock until the returned function
// is called.
func lockFetch(repoPath string) func() {
	key, err := repoCacheKey(repoPath)
	if err != nil {
		key = repoPath
	}
	value, _ := fetchLocks.LoadOrStore(key, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// requireCommit fails with errStaleRepoView when the cached handle cannot
// read a commit that a fetch has just stored.
func requireCommit(repo *git.Repository, hash plumbing.Hash) error {
	if _, err := repo.CommitObject(hash); err != nil {
		return fmt.Errorf("%w: read fetched commit %s: %v", errStaleRepoView, hash, err)
	}
	return nil
}

// fetchOriginMain fetches origin's main into refs/remotes/origin/main only.
// Integrating remote work into local main is a separate, compare-and-swap
// protected step.
func fetchOriginMain(ctx context.Context, repoPath string) (fetchResult, error) {
	if err := ctx.Err(); err != nil {
		return fetchResult{}, err
	}

	// Network operations use their own handle (not acquireRepo) so the cached
	// repository is never locked during network I/O.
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
	unlock := lockFetch(repoPath)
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
		return fetchResult{}, fmt.Errorf("fetch git repo: %w", err)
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

// readTrackingRef reads refs/remotes/origin/main. go-git rewrites that file
// in place, so a fetch running concurrently in another process can expose a
// half-written value for an instant; re-read before giving up.
func readTrackingRef(gitDir string) (plumbing.Hash, error) {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		var tip plumbing.Hash
		tip, err = readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))
		if err == nil {
			return tip, nil
		}
		time.Sleep(time.Millisecond)
	}
	return plumbing.ZeroHash, err
}

// fastForwardMain moves local main to tip when main is missing or an
// ancestor of tip. Diverged or unpublished local commits are never touched.
func fastForwardMain(ctx context.Context, repoPath string, tip plumbing.Hash) (bool, error) {
	if current, err := readMainValue(repoPath); err == nil && current == tip {
		return false, nil
	}

	lock, err := LockRepoShared(ctx, repoPath, syncLockTimeout)
	if err != nil {
		return false, err
	}
	defer func() { _ = lock.Unlock() }()

	repo, release, err := acquireRepo(repoPath)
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

	if hook := beforeMainMoveHook; hook != nil {
		hook()
	}
	err = updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(mainRefName),
		Expected: local,
		Next:     tip,
		Message:  "ledgerdb fetch: fast-forward to origin/main",
	})
	if errors.Is(err, storage.ErrReferenceHasChanged) {
		// A local writer moved main first. Its commit stays; the next sync
		// integrates the remote work on top of it.
		return false, nil
	}
	return err == nil, err
}

// ---------------------------------------------------------------------------
// Integrate

// integrateStep is what one integration pass did to local main.
type integrateStep struct {
	localBefore   plumbing.Hash
	localAfter    plumbing.Hash
	fastForwarded bool
	replayed      int
	conflicts     []domain.SyncConflict
	conflictsRef  string
	resolution    ConflictPolicy
	needPush      bool
}

// integrate brings remoteTip into local main. It holds the repository lock
// shared (maintenance holds it exclusively, so objects written here cannot be
// pruned before main references them) and the cached handle, which
// serializes it with in-process writers.
func (s *Store) integrate(ctx context.Context, repoPath string, remoteTip plumbing.Hash, policy ConflictPolicy) (integrateStep, error) {
	lock, err := LockRepoShared(ctx, repoPath, syncLockTimeout)
	if err != nil {
		return integrateStep{}, err
	}
	defer func() { _ = lock.Unlock() }()

	repo, release, err := acquireRepo(repoPath)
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
		return step, step.fastForward(gitDir, remoteTip)
	}

	rel, err := relateHistories(ctx, repo, local, remoteTip)
	if err != nil {
		return step, err
	}
	switch rel.kind {
	case relBehind:
		return step, step.fastForward(gitDir, remoteTip)
	case relAhead:
		step.needPush = true
		return step, nil
	}
	return s.replayLocal(ctx, repo, repoPath, gitDir, rel, remoteTip, policy, step)
}

func (st *integrateStep) fastForward(gitDir string, tip plumbing.Hash) error {
	if err := moveMain(gitDir, st.localBefore, tip, "ledgerdb sync: fast-forward to origin/main"); err != nil {
		return err
	}
	st.localAfter = tip
	st.fastForwarded = true
	return nil
}

// moveMain is the only way sync moves local main: compare-and-swap from the
// value observed at the start of the pass.
func moveMain(gitDir string, expected, next plumbing.Hash, message string) error {
	if hook := beforeMainMoveHook; hook != nil {
		hook()
	}
	err := updateRefCAS(gitDir, refUpdate{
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

// replayLocal rewrites the local-only commits on top of remoteTip and moves
// main to the result.
func (s *Store) replayLocal(ctx context.Context, repo *git.Repository, repoPath, gitDir string, rel relation, remoteTip plumbing.Hash, policy ConflictPolicy, step integrateStep) (integrateStep, error) {
	commits, err := localOnlyCommits(ctx, repo, rel, step.localBefore)
	if err != nil {
		return step, err
	}
	remoteCommit, err := repo.CommitObject(remoteTip)
	if err != nil {
		return step, fmt.Errorf("read remote commit: %w", err)
	}

	rp := s.newReplayer(repo, repoPath, remoteCommit)
	for _, commit := range commits {
		if err := rp.replay(ctx, commit); err != nil {
			return step, err
		}
	}
	step.replayed = rp.replayed

	if len(rp.conflicts) > 0 {
		step.conflicts = rp.conflicts
		// The local tip is saved before main can move, so every local commit
		// stays reachable whatever the resolution.
		ref, err := saveConflictRef(repo, gitDir, step.localBefore)
		if err != nil {
			return step, err
		}
		step.conflictsRef = ref
		if policy == ConflictFail {
			return step, &domain.SyncConflictError{
				Conflicts:  step.conflicts,
				Ref:        ref,
				LocalHead:  step.localBefore.String(),
				RemoteHead: remoteTip.String(),
				AmendMode:  s.historyMode() == domain.HistoryModeAmend,
			}
		}
		step.resolution = policy
		if policy == ConflictOurs {
			localCommit, err := repo.CommitObject(step.localBefore)
			if err != nil {
				return step, fmt.Errorf("read local commit: %w", err)
			}
			if err := rp.keepOurs(ctx, localCommit.TreeHash); err != nil {
				return step, err
			}
		}
	}

	if err := syncLooseObjects(gitDir, rp.written); err != nil {
		return step, err
	}
	message := fmt.Sprintf("ledgerdb sync: replay %d local commit(s) onto %s", rp.replayed, remoteTip)
	if err := moveMain(gitDir, step.localBefore, rp.tip, message); err != nil {
		return step, err
	}
	step.localAfter = rp.tip
	step.needPush = rp.tip != remoteTip
	return step, nil
}

// saveConflictRef preserves tip under refs/ledgerdb/conflicts/<UTC time>.
// An existing conflicts ref already holding tip is reused, so repeated
// failing syncs do not pile up refs.
func saveConflictRef(repo *git.Repository, gitDir string, tip plumbing.Hash) (string, error) {
	if name, ok := findConflictRef(repo, tip); ok {
		return name, nil
	}
	base := conflictRefPrefix + time.Now().UTC().Format("20060102T150405.000000000Z")
	for i := 0; i < 100; i++ {
		name := base
		if i > 0 {
			name = fmt.Sprintf("%s-%d", base, i)
		}
		err := updateRefCAS(gitDir, refUpdate{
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

// ---------------------------------------------------------------------------
// History relation

type historyRelation int

const (
	relSame      historyRelation = iota
	relBehind                    // local is an ancestor of remote: fast-forward
	relAhead                     // remote is an ancestor of local: push
	relDiverged                  // both sides have commits since a common ancestor
	relUnrelated                 // no common ancestor (amend-mode commits have no parent)
)

type relation struct {
	kind historyRelation
	// base is the merge base; zero when the histories are unrelated.
	base plumbing.Hash
	// localChain is the local first-parent chain visited by the lockstep
	// walk (newest first). Nil when the general algorithm ran.
	localChain []*object.Commit
}

// relateHistories classifies local against remote. LedgerDB history is
// linear, so both first-parent chains are walked in lockstep: the cost is
// proportional to how far the sides diverged, not to the history length.
// Merge commits (made outside LedgerDB) fall back to go-git's exact ancestry
// algorithms.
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

type chainWalk struct {
	next  plumbing.Hash
	seen  map[plumbing.Hash]struct{}
	chain []*object.Commit
}

func newChainWalk(start plumbing.Hash) chainWalk {
	return chainWalk{next: start, seen: make(map[plumbing.Hash]struct{})}
}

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

// walkToCommonAncestor advances both chains one commit at a time and returns
// the first commit seen by both. linear is false as soon as a merge commit
// shows up.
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

// localOnlyCommits returns the commits to replay, oldest first. Replay needs
// linear history: every local-only commit has exactly one parent, except the
// root of an unrelated history.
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
	for i, j := 0, len(commits)-1; i < j; i, j = i+1, j-1 {
		commits[i], commits[j] = commits[j], commits[i]
	}
	return commits, nil
}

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

// ---------------------------------------------------------------------------
// Replay

// syncUnit is the granularity of conflict detection: one document stream
// (its documents/ and state/ directories together), or one tree path outside
// the document layout.
type syncUnit struct {
	// key is the stream directory relative to the documents/ and state/
	// roots, or the full path of a foreign entry.
	key     string
	foreign bool
}

func (u syncUnit) paths() []string {
	if u.foreign {
		return []string{u.key}
	}
	return []string{domain.DocumentsRoot + "/" + u.key, domain.StateRoot + "/" + u.key}
}

// unitVersion is the tree entries a unit consists of in one tree.
type unitVersion []versionEntry

type versionEntry struct {
	present bool
	mode    filemode.FileMode
	hash    plumbing.Hash
}

func (v unitVersion) equal(other unitVersion) bool {
	if len(v) != len(other) {
		return false
	}
	for i := range v {
		if v[i] != other[i] {
			return false
		}
	}
	return true
}

// replayer rewrites local-only commits on top of the remote tip. Each commit
// keeps its tree edits (tx blobs and stream subtrees are reused by hash, so
// tx bytes and per-document hash chains are unchanged), author and message.
type replayer struct {
	store      *Store
	repo       *git.Repository
	repoPath   string
	trees      *treeReader
	tip        plumbing.Hash
	tipTree    plumbing.Hash
	replayed   int
	written    []plumbing.Hash
	conflicts  []domain.SyncConflict
	conflicted []syncUnit
	seen       map[string]struct{}
}

func (s *Store) newReplayer(repo *git.Repository, repoPath string, remote *object.Commit) *replayer {
	return &replayer{
		store:    s,
		repo:     repo,
		repoPath: repoPath,
		trees:    newTreeReader(repo.Storer),
		tip:      remote.Hash,
		tipTree:  remote.TreeHash,
		seen:     make(map[string]struct{}),
	}
}

// replay applies one local commit. A unit is clean when the new base still
// has the version the commit started from (the remote did not touch it since
// the histories diverged); a unit whose new base already equals the commit's
// result is a no-op; anything else is a conflict and is not applied.
func (rp *replayer) replay(ctx context.Context, commit *object.Commit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parentTree, err := rp.parentTree(commit)
	if err != nil {
		return err
	}
	units, err := rp.trees.changedUnits(parentTree, commit.TreeHash)
	if err != nil {
		return err
	}

	var edits []pathEdit
	for _, unit := range units {
		parent, err := rp.trees.version(parentTree, unit)
		if err != nil {
			return err
		}
		child, err := rp.trees.version(commit.TreeHash, unit)
		if err != nil {
			return err
		}
		base, err := rp.trees.version(rp.tipTree, unit)
		if err != nil {
			return err
		}
		switch {
		case base.equal(child):
		case base.equal(parent):
			edits = append(edits, editsTo(unit, child)...)
		default:
			rp.addConflict(unit, commit.TreeHash, parentTree)
		}
	}
	if len(edits) == 0 {
		return nil
	}

	tree, err := rp.applyEdits(edits)
	if err != nil || tree == rp.tipTree {
		return err
	}
	hash, err := rp.commitReplayed(ctx, commit, tree)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	rp.replayed++
	return nil
}

func (rp *replayer) parentTree(commit *object.Commit) (plumbing.Hash, error) {
	if len(commit.ParentHashes) == 0 {
		return plumbing.ZeroHash, nil
	}
	parent, err := rp.repo.CommitObject(commit.ParentHashes[0])
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read commit %s: %w", commit.ParentHashes[0], err)
	}
	return parent.TreeHash, nil
}

func editsTo(unit syncUnit, version unitVersion) []pathEdit {
	paths := unit.paths()
	edits := make([]pathEdit, 0, len(paths))
	for i, p := range paths {
		edit := pathEdit{path: p}
		if version[i].present {
			edit.entry = &object.TreeEntry{Mode: version[i].mode, Hash: version[i].hash}
		}
		edits = append(edits, edit)
	}
	return edits
}

func (rp *replayer) addConflict(unit syncUnit, trees ...plumbing.Hash) {
	if _, ok := rp.seen[unit.key]; ok {
		return
	}
	rp.seen[unit.key] = struct{}{}
	conflict := domain.SyncConflict{Stream: unit.key}
	if !unit.foreign {
		trees = append(trees, rp.tipTree)
		for _, tree := range trees {
			if tx, ok := rp.trees.anyHeadTx(tree, unit.key); ok {
				conflict.Collection, conflict.DocID = tx.Collection, tx.DocID
				break
			}
		}
	}
	rp.conflicts = append(rp.conflicts, conflict)
	rp.conflicted = append(rp.conflicted, unit)
}

func (rp *replayer) applyEdits(edits []pathEdit) (plumbing.Hash, error) {
	w := treeWriter{trees: rp.trees, storer: rp.repo.Storer, written: &rp.written}
	return w.apply(rp.tipTree, edits)
}

// commitReplayed rewrites original on top of the integrated tip. The rewrite
// is a new commit, so the original signature cannot carry over: a signed
// original is signed again (with --sign-key when given, otherwise git's
// default signing key) even when this sync was not asked to sign, so that
// publishing never strips signatures from local work.
func (rp *replayer) commitReplayed(ctx context.Context, original *object.Commit, tree plumbing.Hash) (plumbing.Hash, error) {
	if rp.store.options.SignCommits || original.PGPSignature != "" {
		return rp.signedCommit(ctx, tree, txIDFromMessage(original.Message))
	}
	return rp.storeCommit(&object.Commit{
		Author: original.Author,
		Committer: object.Signature{
			Name:  original.Committer.Name,
			Email: original.Committer.Email,
			When:  time.Now().UTC(),
		},
		Message:      original.Message,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{rp.tip},
		Encoding:     original.Encoding,
	})
}

func (rp *replayer) commitResolution(ctx context.Context, tree plumbing.Hash, txID string) (plumbing.Hash, error) {
	if rp.store.options.SignCommits {
		return rp.signedCommit(ctx, tree, txID)
	}
	sig := object.Signature{Name: "ledgerdb", Email: "ledgerdb@local", When: time.Now().UTC()}
	return rp.storeCommit(&object.Commit{
		Author:       sig,
		Committer:    sig,
		Message:      "ledgerdb tx " + txID,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{rp.tip},
	})
}

func (rp *replayer) signedCommit(ctx context.Context, tree plumbing.Hash, txID string) (plumbing.Hash, error) {
	parent := plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), rp.tip)
	hash, err := rp.store.writeSignedCommit(ctx, rp.repoPath, tree, parent, txID)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	rp.written = append(rp.written, hash)
	return hash, nil
}

func (rp *replayer) storeCommit(commit *object.Commit) (plumbing.Hash, error) {
	obj := rp.repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode commit: %w", err)
	}
	hash, err := rp.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write commit: %w", err)
	}
	rp.written = append(rp.written, hash)
	return hash, nil
}

// txIDFromMessage recovers the tx id of a LedgerDB commit ("ledgerdb tx <id>")
// so a signed replay keeps the same message.
func txIDFromMessage(message string) string {
	message = strings.TrimSpace(message)
	return strings.TrimSpace(strings.TrimPrefix(message, "ledgerdb tx "))
}

// keepOurs re-applies the local final state of every conflicting document as
// a new transaction on top of the remote head. The local intermediate
// transactions are not on main but stay reachable from the conflicts ref.
func (rp *replayer) keepOurs(ctx context.Context, localTree plumbing.Hash) error {
	ids := ident.NewULIDGenerator()
	for _, unit := range rp.conflicted {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if unit.foreign {
			err = rp.keepLocalPath(ctx, unit, localTree)
		} else {
			err = rp.keepLocalDoc(ctx, unit, localTree, ids)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (rp *replayer) keepLocalDoc(ctx context.Context, unit syncUnit, localTree plumbing.Hash, ids *ident.ULIDGenerator) error {
	local, err := rp.trees.finalDocState(localTree, unit.key)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", unit.key, err)
	}
	if !local.present {
		return fmt.Errorf("keep local version of %s: local stream is missing", unit.key)
	}
	remoteHead, remoteFound, err := rp.trees.headTx(rp.tipTree, domain.DocumentsRoot+"/"+unit.key)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", unit.key, err)
	}
	if remote, err := rp.trees.finalDocState(rp.tipTree, unit.key); err == nil && local.sameContent(remote) {
		return nil
	}

	txID, err := ids.NewID()
	if err != nil {
		return err
	}
	tx := domain.Transaction{
		TxID:       txID,
		Timestamp:  nextTxTimestamp(local.tx.Timestamp, remoteHead.tx.Timestamp),
		Collection: local.tx.Collection,
		DocID:      local.tx.DocID,
		Op:         domain.TxOpPut,
		Snapshot:   local.snapshot,
	}
	if local.deleted {
		tx.Op, tx.Snapshot = domain.TxOpDelete, nil
	}
	if remoteFound && rp.store.historyMode() != domain.HistoryModeAmend {
		tx.ParentHash = remoteHead.hash
	}
	edits, err := rp.docTxEdits(unit.key, tx)
	if err != nil {
		return err
	}
	tree, err := rp.applyEdits(edits)
	if err != nil {
		return err
	}
	hash, err := rp.commitResolution(ctx, tree, txID)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	return nil
}

// docTxEdits writes tx as the new head of a stream and as its state entry,
// with the same layout PutTx uses.
func (rp *replayer) docTxEdits(key string, tx domain.Transaction) ([]pathEdit, error) {
	data, err := txv3.Encode(tx)
	if err != nil {
		return nil, err
	}
	w := treeWriter{trees: rp.trees, storer: rp.repo.Storer, written: &rp.written}
	txBlob, err := w.storeBlob(data)
	if err != nil {
		return nil, err
	}
	fileName := domain.TxCompactFile
	if rp.store.historyMode() != domain.HistoryModeAmend {
		fileName = fmt.Sprintf("%d_%s%s", tx.Timestamp, tx.Op.String(), domain.TxFileExt)
	}
	streamHead, err := w.storeBlob([]byte(path.Join(domain.TxDirName, fileName) + "\n"))
	if err != nil {
		return nil, err
	}
	stateHead, err := w.storeBlob([]byte(path.Join(domain.TxDirName, domain.TxCompactFile) + "\n"))
	if err != nil {
		return nil, err
	}
	stream := domain.DocumentsRoot + "/" + key
	state := domain.StateRoot + "/" + key
	regular := func(hash plumbing.Hash) *object.TreeEntry {
		return &object.TreeEntry{Mode: filemode.Regular, Hash: hash}
	}
	// The state entry reuses the stream tx bytes: readers ignore ParentHash
	// in state/ and git stores a single blob.
	return []pathEdit{
		{path: stream + "/" + domain.TxDirName + "/" + fileName, entry: regular(txBlob)},
		{path: stream + "/" + domain.StreamHeadFile, entry: regular(streamHead)},
		{path: state + "/" + domain.TxDirName + "/" + domain.TxCompactFile, entry: regular(txBlob)},
		{path: state + "/" + domain.StreamHeadFile, entry: regular(stateHead)},
	}, nil
}

func (rp *replayer) keepLocalPath(ctx context.Context, unit syncUnit, localTree plumbing.Hash) error {
	local, err := rp.trees.version(localTree, unit)
	if err != nil {
		return err
	}
	tree, err := rp.applyEdits(editsTo(unit, local))
	if err != nil || tree == rp.tipTree {
		return err
	}
	hash, err := rp.commitResolution(ctx, tree, "sync keep-local "+unit.key)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	return nil
}

// nextTxTimestamp keeps tx file names (<unixnano>_<op>.txpb) ordered after
// both sides' heads even when clocks disagree.
func nextTxTimestamp(previous ...int64) int64 {
	ts := time.Now().UnixNano()
	for _, p := range previous {
		if ts <= p {
			ts = p + 1
		}
	}
	return ts
}

// ---------------------------------------------------------------------------
// Tree reading

// treeReader loads each tree once per sync; replay reads the same
// directories for every commit and conflict check.
type treeReader struct {
	storer storer.EncodedObjectStorer
	trees  map[plumbing.Hash]*object.Tree
}

func newTreeReader(s storer.EncodedObjectStorer) *treeReader {
	return &treeReader{storer: s, trees: make(map[plumbing.Hash]*object.Tree)}
}

func (r *treeReader) tree(hash plumbing.Hash) (*object.Tree, error) {
	if hash.IsZero() {
		return &object.Tree{}, nil
	}
	if tree, ok := r.trees[hash]; ok {
		return tree, nil
	}
	tree, err := object.GetTree(r.storer, hash)
	if err != nil {
		return nil, fmt.Errorf("read tree %s: %w", hash, err)
	}
	r.trees[hash] = tree
	return tree, nil
}

func findEntry(tree *object.Tree, name string) (object.TreeEntry, bool) {
	for _, entry := range tree.Entries {
		if entry.Name == name {
			return entry, true
		}
	}
	return object.TreeEntry{}, false
}

// entry returns the entry at a slash-separated path below root.
func (r *treeReader) entry(root plumbing.Hash, p string) (object.TreeEntry, bool, error) {
	current := root
	parts := strings.Split(p, "/")
	for i, name := range parts {
		tree, err := r.tree(current)
		if err != nil {
			return object.TreeEntry{}, false, err
		}
		entry, ok := findEntry(tree, name)
		if !ok {
			return object.TreeEntry{}, false, nil
		}
		if i == len(parts)-1 {
			return entry, true, nil
		}
		if entry.Mode != filemode.Dir {
			return object.TreeEntry{}, false, nil
		}
		current = entry.Hash
	}
	return object.TreeEntry{}, false, nil
}

func (r *treeReader) version(root plumbing.Hash, unit syncUnit) (unitVersion, error) {
	paths := unit.paths()
	version := make(unitVersion, len(paths))
	for i, p := range paths {
		entry, ok, err := r.entry(root, p)
		if err != nil {
			return nil, err
		}
		if ok {
			version[i] = versionEntry{present: true, mode: entry.Mode, hash: entry.Hash}
		}
	}
	return version, nil
}

func (r *treeReader) file(root plumbing.Hash, p string) ([]byte, bool, error) {
	entry, ok, err := r.entry(root, p)
	if err != nil || !ok || entry.Mode == filemode.Dir {
		return nil, false, err
	}
	blob, err := object.GetBlob(r.storer, entry.Hash)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	reader, err := blob.Reader()
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	return data, true, nil
}

// streamTx is a decoded stream head transaction.
type streamTx struct {
	hash string
	tx   domain.Transaction
}

// headTx reads the transaction HEAD points to in a stream directory.
func (r *treeReader) headTx(root plumbing.Hash, streamDir string) (streamTx, bool, error) {
	head, ok, err := r.file(root, streamDir+"/"+domain.StreamHeadFile)
	if err != nil || !ok {
		return streamTx{}, false, err
	}
	rel := strings.TrimSpace(string(head))
	if rel == "" {
		return streamTx{}, false, nil
	}
	txPath := path.Join(streamDir, rel)
	data, ok, err := r.file(root, txPath)
	if err != nil {
		return streamTx{}, false, err
	}
	if !ok {
		return streamTx{}, false, fmt.Errorf("stream tx missing at %s", txPath)
	}
	tx, err := txv3.Decode(data)
	if err != nil {
		return streamTx{}, false, fmt.Errorf("decode %s: %w", txPath, err)
	}
	sum := sha256.Sum256(data)
	return streamTx{hash: hex.EncodeToString(sum[:]), tx: tx}, true, nil
}

// anyHeadTx decodes the state or stream head of a document, for naming it.
func (r *treeReader) anyHeadTx(root plumbing.Hash, key string) (domain.Transaction, bool) {
	for _, dir := range []string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		if head, ok, err := r.headTx(root, dir); err == nil && ok {
			return head.tx, true
		}
	}
	return domain.Transaction{}, false
}

// docState is the final state of a document.
type docState struct {
	present  bool
	deleted  bool
	snapshot []byte
	tx       domain.Transaction
}

func (d docState) sameContent(other docState) bool {
	if !d.present || !other.present || d.deleted != other.deleted {
		return false
	}
	return d.deleted || bytes.Equal(d.snapshot, other.snapshot)
}

// finalDocState reads the latest state of a document: the state/ entry (it
// always holds a materialized snapshot), or else the stream head when that
// transaction is self-contained.
func (r *treeReader) finalDocState(root plumbing.Hash, key string) (docState, error) {
	for _, dir := range []string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		head, ok, err := r.headTx(root, dir)
		if err != nil {
			return docState{}, err
		}
		if ok {
			return newDocState(head.tx)
		}
	}
	return docState{}, nil
}

func newDocState(tx domain.Transaction) (docState, error) {
	switch tx.Op {
	case domain.TxOpDelete:
		return docState{present: true, deleted: true, tx: tx}, nil
	case domain.TxOpPut, domain.TxOpMerge:
		if len(tx.Snapshot) > 0 {
			return docState{present: true, snapshot: tx.Snapshot, tx: tx}, nil
		}
	}
	return docState{}, fmt.Errorf("%w: %s/%s", errStateUnavailable, tx.Collection, tx.DocID)
}

// changedUnits lists the units that differ between two trees, descending only
// into subtrees whose hashes differ.
func (r *treeReader) changedUnits(from, to plumbing.Hash) ([]syncUnit, error) {
	c := unitCollector{seen: make(map[string]struct{})}
	if err := r.diffDir(&c, "", "", from, to); err != nil {
		return nil, err
	}
	return c.units, nil
}

type unitCollector struct {
	units []syncUnit
	seen  map[string]struct{}
}

func (c *unitCollector) add(unit syncUnit) {
	if _, ok := c.seen[unit.key]; ok {
		return
	}
	c.seen[unit.key] = struct{}{}
	c.units = append(c.units, unit)
}

// diffDir compares two directories. root is "" at the top of the tree and
// documents or state below it; dir is the directory's full path.
func (r *treeReader) diffDir(c *unitCollector, root, dir string, from, to plumbing.Hash) error {
	if from == to {
		return nil
	}
	fromTree, err := r.tree(from)
	if err != nil {
		return err
	}
	toTree, err := r.tree(to)
	if err != nil {
		return err
	}
	for _, name := range entryNames(fromTree, toTree) {
		a, aok := findEntry(fromTree, name)
		b, bok := findEntry(toTree, name)
		if aok && bok && a.Hash == b.Hash && a.Mode == b.Mode {
			continue
		}
		full := path.Join(dir, name)
		recurse := dirOrAbsent(a, aok) && dirOrAbsent(b, bok)
		switch {
		case root == "" && recurse && (name == domain.DocumentsRoot || name == domain.StateRoot):
			err = r.diffDir(c, name, full, dirHash(a, aok), dirHash(b, bok))
		case root == "":
			c.add(syncUnit{key: full, foreign: true})
		case strings.HasPrefix(name, docStreamPrefix):
			c.add(syncUnit{key: strings.TrimPrefix(full, root+"/")})
		case recurse:
			err = r.diffDir(c, root, full, dirHash(a, aok), dirHash(b, bok))
		default:
			c.add(syncUnit{key: full, foreign: true})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func entryNames(trees ...*object.Tree) []string {
	seen := make(map[string]struct{})
	var names []string
	for _, tree := range trees {
		for _, entry := range tree.Entries {
			if _, ok := seen[entry.Name]; !ok {
				seen[entry.Name] = struct{}{}
				names = append(names, entry.Name)
			}
		}
	}
	sort.Strings(names)
	return names
}

func dirOrAbsent(entry object.TreeEntry, ok bool) bool {
	return !ok || entry.Mode == filemode.Dir
}

func dirHash(entry object.TreeEntry, ok bool) plumbing.Hash {
	if !ok {
		return plumbing.ZeroHash
	}
	return entry.Hash
}

// ---------------------------------------------------------------------------
// Tree writing

// pathEdit sets (entry != nil) or removes (entry == nil) one tree path. Only
// the entry's Mode and Hash are used.
type pathEdit struct {
	path  string
	entry *object.TreeEntry
}

type pathEditNode struct {
	children map[string]*pathEditNode
	edit     *pathEdit
}

// treeWriter applies path edits, rewriting every touched tree exactly once.
type treeWriter struct {
	trees   *treeReader
	storer  storer.EncodedObjectStorer
	written *[]plumbing.Hash
}

func (w treeWriter) apply(base plumbing.Hash, edits []pathEdit) (plumbing.Hash, error) {
	root := &pathEditNode{children: make(map[string]*pathEditNode)}
	for i := range edits {
		node := root
		for _, part := range strings.Split(strings.Trim(edits[i].path, "/"), "/") {
			if part == "" || part == "." || part == ".." {
				return plumbing.ZeroHash, fmt.Errorf("invalid tree path %q", edits[i].path)
			}
			child := node.children[part]
			if child == nil {
				child = &pathEditNode{children: make(map[string]*pathEditNode)}
				node.children[part] = child
			}
			node = child
		}
		node.edit = &edits[i]
	}
	hash, empty, err := w.rewrite(base, root)
	if err != nil || !empty {
		return hash, err
	}
	return w.storeTree(nil)
}

func (w treeWriter) rewrite(base plumbing.Hash, node *pathEditNode) (plumbing.Hash, bool, error) {
	tree, err := w.trees.tree(base)
	if err != nil {
		return plumbing.ZeroHash, false, err
	}
	entries := make(map[string]object.TreeEntry, len(tree.Entries)+len(node.children))
	for _, entry := range tree.Entries {
		entries[entry.Name] = entry
	}
	for name, child := range node.children {
		if child.edit != nil {
			if len(child.children) > 0 {
				return plumbing.ZeroHash, false, fmt.Errorf("conflicting edits below %q", child.edit.path)
			}
			if child.edit.entry == nil {
				delete(entries, name)
			} else {
				entries[name] = object.TreeEntry{Name: name, Mode: child.edit.entry.Mode, Hash: child.edit.entry.Hash}
			}
			continue
		}
		var sub plumbing.Hash
		if existing, ok := entries[name]; ok {
			if existing.Mode != filemode.Dir {
				return plumbing.ZeroHash, false, fmt.Errorf("tree path %q is a file", name)
			}
			sub = existing.Hash
		}
		hash, empty, err := w.rewrite(sub, child)
		if err != nil {
			return plumbing.ZeroHash, false, err
		}
		if empty {
			delete(entries, name)
		} else {
			entries[name] = object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: hash}
		}
	}
	if len(entries) == 0 {
		return plumbing.ZeroHash, true, nil
	}
	list := make([]object.TreeEntry, 0, len(entries))
	for _, entry := range entries {
		list = append(list, entry)
	}
	hash, err := w.storeTree(list)
	return hash, false, err
}

func (w treeWriter) storeTree(entries []object.TreeEntry) (plumbing.Hash, error) {
	sort.Sort(object.TreeEntrySorter(entries))
	obj := w.storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode tree: %w", err)
	}
	return w.store(obj)
}

func (w treeWriter) storeBlob(data []byte) (plumbing.Hash, error) {
	obj := w.storer.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if _, err := writer.Write(data); err != nil {
		_ = writer.Close()
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if err := writer.Close(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	return w.store(obj)
}

func (w treeWriter) store(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	hash, err := w.storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write object: %w", err)
	}
	*w.written = append(*w.written, hash)
	return hash, nil
}

// ---------------------------------------------------------------------------
// Durability

// syncLooseObjects flushes the loose objects a sync wrote before main is
// moved to reference them, so a crash cannot leave main pointing at objects
// that never reached the disk.
func syncLooseObjects(gitDir string, hashes []plumbing.Hash) error {
	if runtime.GOOS == "windows" {
		// Objects are read-only files and Windows cannot flush a read-only
		// handle; NTFS journals the metadata.
		return nil
	}
	dirs := make(map[string]struct{})
	for _, hash := range hashes {
		name := hash.String()
		objectPath := filepath.Join(gitDir, "objects", name[:2], name[2:])
		if err := syncFile(objectPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		dirs[filepath.Dir(objectPath)] = struct{}{}
	}
	for dir := range dirs {
		syncDir(dir)
	}
	if len(dirs) > 0 {
		syncDir(filepath.Join(gitDir, "objects"))
	}
	return nil
}

// listPackFiles and syncNewPackFiles flush the packs a fetch wrote before
// main can be fast-forwarded into them.
func listPackFiles(gitDir string) map[string]struct{} {
	files := make(map[string]struct{})
	entries, err := os.ReadDir(filepath.Join(gitDir, "objects", "pack"))
	if err != nil {
		return files
	}
	for _, entry := range entries {
		files[entry.Name()] = struct{}{}
	}
	return files
}

func syncNewPackFiles(gitDir string, before map[string]struct{}) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	packDir := filepath.Join(gitDir, "objects", "pack")
	synced := false
	for name := range listPackFiles(gitDir) {
		if _, ok := before[name]; ok {
			continue
		}
		if !strings.HasSuffix(name, ".pack") && !strings.HasSuffix(name, ".idx") && !strings.HasSuffix(name, ".rev") {
			continue
		}
		if err := syncFile(filepath.Join(packDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		synced = true
	}
	if synced {
		syncDir(packDir)
	}
	return nil
}

func syncFile(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("sync %s: %w", name, syncErr)
	}
	return closeErr
}
