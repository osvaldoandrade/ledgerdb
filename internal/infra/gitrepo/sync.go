package gitrepo

// Synchronisation with origin. The sync itself, its passes, its conflict
// policy and its resolutions, is a use case (internal/app/remote); this
// package is its repository: Store implements remoteapp.Repository (here,
// and in fetch.go and push.go), and an integration implements
// remoteapp.Integration. The git mechanics live in files of their own, each
// read top to bottom:
//
//   - sync_fetch.go: fetch origin's main into its remote-tracking ref, and
//     the fast-forward of Store.Fetch (fetch.go);
//   - sync_integrate.go: local main held for one integration: how it
//     relates to origin's main, the conflicts ref, and the moves of main;
//   - sync_history.go: how two histories relate, which local commits a
//     replay rewrites, and what a commit without parent was built on;
//   - sync_replay.go: rewrite the local commits on top of the remote tip,
//     one unit at a time, asking the use case what to do with each;
//   - sync_resolve.go: what a resolution writes on the tip;
//   - sync_tree.go: the tree reads and diffs of a replay (the writes go
//     through the tree editor of tree_edit.go);
//   - sync_durability.go: the flushes that put fetched packs and replayed
//     objects on disk before main references them.
//
// push.go publishes a commit, clone.go copies a repository, and
// index_source.go reads main for the index sync.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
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
	// syncLockTimeout bounds how long an integration or a fast-forward waits
	// for the repository lock, which maintenance holds exclusively.
	syncLockTimeout = 30 * time.Second
)

// The errors of the mechanics of a sync. They are unexported: a caller
// matches the sentinels they wrap or are joined to (those of the domain,
// and of the use case for the two a new pass settles: remoteapp.ErrMainMoved
// and remoteapp.ErrPushRejected), or reads their text.
var (
	// errNonLinearHistory and errAmbiguousMergeBase are histories replay
	// cannot integrate automatically (merge commits made outside LedgerDB).
	// Both wrap domain.ErrSyncConflict.
	errNonLinearHistory   = fmt.Errorf("%w: local history contains merge commits and cannot be replayed automatically", domain.ErrSyncConflict)
	errAmbiguousMergeBase = fmt.Errorf("%w: local and remote main have several merge bases", domain.ErrSyncConflict)
	// errStaleRepoView means the cached handle cannot read a commit a fetch
	// just stored (its pack index was built while another fetch was writing
	// the pack); the operation is retried once on a freshly opened handle,
	// and the error is returned when that one cannot read it either.
	errStaleRepoView = errors.New("cached repository view is stale")
)

// MainHead implements remoteapp.Repository and truncate.Executor: local
// main of the repository of s, "" when the branch does not exist, read from
// the files of the git directory without opening the repository. It does
// not consult ctx: the read is one small file.
//
// Guarantees: a path that holds no repository has no main, so the answer
// there is "" and no error: saying what is wrong with the path is left to
// the call that opens the repository next (the listing of the streams, for
// a truncate), which says it as it always did.
// Errors: those of readRefValue (an unreadable, symbolic or invalid ref).
// Concurrency: no lock: a ref is replaced atomically, so the value is one
// main had.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file.
func (s *Store) MainHead(context.Context) (string, error) {
	hash, err := readMainValue(s.repoPath)
	return hashString(hash), err
}

// TrackedMain implements remoteapp.Repository: origin's main as the last
// fetch or push of the repository of s recorded it in
// refs/remotes/origin/main, "" when the ref does not exist. It does not
// consult ctx, as MainHead.
//
// Errors and concurrency: as MainHead.
//
// Time: O(p) | Space: O(1), as MainHead.
func (s *Store) TrackedMain(context.Context) (string, error) {
	hash, err := readRefValue(resolveGitDir(s.repoPath), plumbing.ReferenceName(remoteMainRefName))
	return hashString(hash), err
}

// FetchMain implements remoteapp.Repository: origin's main fetched into its
// tracking ref (fetchOriginMain), with the value the ref had before.
//
// Errors and concurrency: those of fetchOriginMain.
//
// Time: O(t) | Space: O(t), where t is the size of what origin sends.
func (s *Store) FetchMain(ctx context.Context) (remoteapp.Fetched, error) {
	fetched, err := s.rt.fetchOriginMain(ctx, s.repoPath, true)
	if err != nil {
		return remoteapp.Fetched{}, err
	}
	return remoteapp.Fetched{Origin: fetched.hasOrigin, Tip: hashString(fetched.tip), Before: hashString(fetched.before)}, nil
}

// Integrate implements remoteapp.Repository: it holds local main of the
// repository of s for one integration of fetched and runs fn on it.
//
// Requires: fetched.Tip is "" or a commit the last fetch stored.
// Guarantees: fn runs with the repository lock held shared (maintenance
// holds it exclusively, so the objects the integration writes cannot be
// pruned before main references them) and with the cached handle, which
// serializes it with the in-process writers; both are released when
// Integrate returns. Local main is read under them, and a torn one is
// refused (readIntactMain). A handle that cannot read the fetched commit is
// dropped and opened again, once, before fn runs.
// Errors: domain.ErrRepoBusy when maintenance holds the repository past
// syncLockTimeout; errMainRefEmpty; errStaleRepoView when a fresh handle
// cannot read fetched.Tip either; those of opening the handle and of
// reading main; fn's, as it is.
// Concurrency: see Guarantees; safe from any goroutine and any process.
// Why a second handle: the cached one may have indexed a pack while a fetch
// was writing it; a fresh handle reads the pack as it is now.
//
// Time: O(f) | Space: O(f), where f is the cost of fn, plus the handle
// (acquireRepo).
func (s *Store) Integrate(ctx context.Context, fetched remoteapp.Fetched, fn func(remoteapp.Integration) error) error {
	lock, err := LockRepoShared(ctx, s.repoPath, syncLockTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Unlock() }()
	remote := plumbing.NewHash(fetched.Tip)
	for fresh := false; ; fresh = true {
		err := s.integrateOn(remote, plumbing.NewHash(fetched.Before), fn)
		if fresh || !errors.Is(err, errStaleRepoView) {
			return err
		}
		s.rt.invalidateRepo(s.repoPath)
	}
}

// integrateOn is Integrate once the repository lock is held: it takes the
// cached handle, reads local main, checks that the handle reads remote, and
// runs fn on the integration.
//
// Errors: errStaleRepoView, before fn runs, when the handle cannot read
// remote; the others of Integrate.
// Concurrency: holds the handle until it returns.
//
// Time: O(f) | Space: O(f), as Integrate.
func (s *Store) integrateOn(remote, before plumbing.Hash, fn func(remoteapp.Integration) error) error {
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return err
	}
	defer release()
	gitDir, err := gitDirOf(repo)
	if err != nil {
		return err
	}
	local, err := readIntactMain(gitDir)
	if err != nil {
		return err
	}
	in := &integration{
		store:  s,
		repo:   repo,
		gitDir: gitDir,
		local:  local,
		remote: remote,
		before: before,
		tip:    remote,
		trees:  newTreeReader(repo.Storer),
		wrote:  recorder{EncodedObjectStorer: repo.Storer},
	}
	if !remote.IsZero() && local != remote {
		commit, err := requireCommit(repo, remote)
		if err != nil {
			return err
		}
		in.tipTree = commit.TreeHash
	}
	return fn(in)
}

// readMainValue returns local main of the repository at repoPath, or the
// zero hash when main does not exist, from the files of the git directory,
// without opening the repository.
//
// Errors: those of readRefValue (an unreadable, symbolic or invalid ref).
// Concurrency: no lock: a ref is replaced atomically, so the value is one
// main had.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// main is not a loose file.
func readMainValue(repoPath string) (plumbing.Hash, error) {
	return readRefValue(resolveGitDir(repoPath), plumbing.ReferenceName(mainRefName))
}

// hashString formats h as the use cases name commits: the empty string for
// the zero hash (a branch that does not exist), the full hexadecimal hash
// otherwise.
//
// Time: O(1) | Space: O(1): one 40-byte string.
func hashString(h plumbing.Hash) string {
	if h.IsZero() {
		return ""
	}
	return h.String()
}
