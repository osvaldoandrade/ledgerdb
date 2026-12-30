package gitrepo

// Synchronisation with origin. The sync itself, its passes, its conflict
// policy and its resolutions, is a use case (internal/app/remote); this
// package is its repository: Store implements remoteapp.Repository (here,
// in fetch.go and in read_main_head.go), and an integration implements
// remoteapp.Integration. What crosses the network (the fetch into the
// remote-tracking ref, the push, the clone through git) is package
// remote's; the git mechanics of what a repository does with it live in
// files of their own here, each read top to bottom:
//
//   - sync_fetch.go: the fast-forward of Store.Fetch (fetch.go), and what
//     keeps a fetched main out when it would bring a collection git takes
//     for its own directory;
//   - sync_integrate.go: local main held for one integration: how it
//     relates to origin's main, the conflicts ref, and the moves of main;
//   - sync_history.go: how two histories relate, which local commits a
//     replay rewrites, and what a commit without parent was built on;
//   - sync_replay.go: rewrite the local commits on top of the remote tip,
//     one unit at a time, asking the use case what to do with each;
//   - sync_resolve.go: what a resolution writes on the tip;
//   - sync_tree.go: the tree reads and diffs of a replay (the writes go
//     through the tree editor of tree_edit.go);
//   - sync_durability.go: the flushes that put replayed objects on disk
//     before main references them.
//
// clone.go copies a repository, and index_source.go reads main for the
// index sync.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// The names and bounds of a sync.
const (
	// conflictRefPrefix is the namespace of the refs that keep the local tip
	// of a sync that met conflicts (integration.SaveLocal). Under
	// refs/ledgerdb/ they are no branch, and gc keeps the commits they name.
	conflictRefPrefix = "refs/ledgerdb/conflicts/"
	// builtOnFile is the name, in the git directory, of the file that keeps
	// the commit of origin local main was built on, while local main holds a
	// commit without parent (the amend mode) that a fetch or a sync could not
	// integrate: the tracking ref has moved past that commit by then, and the
	// reflog of main, the only other record of it, is cut after 90 days (30
	// by a gc of git's own). keepBuiltOn writes it, builtOn reads it, and
	// moveMain removes it with the next move of main by a fetch or a sync. A
	// repository whose commits all have a parent never gets one. Like the
	// other files of LedgerDB in the git directory it is outside git
	// history: no clone and no backup carries it.
	builtOnFile = "ledgerdb-built-on"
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

// TrackedMain implements remoteapp.Repository: origin's main as the last
// fetch or push of the repository of s recorded it in
// refs/remotes/origin/main, "" when the ref does not exist. It does not
// consult ctx, as MainHead (read_main_head.go).
//
// Errors and concurrency: as MainHead.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, read when
// the tracking ref is not a loose file.
func (s *Store) TrackedMain(context.Context) (string, error) {
	hash, err := objstore.ReadRef(objstore.ResolveGitDir(s.repoPath), plumbing.ReferenceName(domain.RemoteMainRef))
	return hashString(hash), err
}

// FetchMain implements remoteapp.Repository: origin's main fetched into its
// tracking ref (remote.Origin.FetchMain), with the value the ref had before.
//
// Errors and concurrency: those of remote.Origin.FetchMain.
//
// Time: O(t) | Space: O(t), where t is the size of what origin sends.
func (s *Store) FetchMain(ctx context.Context) (remoteapp.Fetched, error) {
	fetched, err := s.rt.origin.FetchMain(ctx, s.repoPath, true, s.rt.flushFile)
	if err != nil {
		return remoteapp.Fetched{}, err
	}
	return remoteapp.Fetched{Origin: fetched.HasOrigin, Tip: hashString(fetched.Tip), Before: hashString(fetched.Before)}, nil
}

// PushMain implements remoteapp.Repository: commit pushed to origin as its
// main, as a fast-forward that, with expected, also requires origin's main
// to still be that commit (remote.Origin.PushMain). "" stands for local
// main as it is when the push starts; a repository without origin is a
// no-op. When go-git fails in a way the git binary may not
// (remote.SystemGitMayRecover), the push runs again with git, which is
// asked to require expected too when commit descends from it.
//
// Errors: remoteapp.ErrPushRejected, wrapped, when origin's main moved or
// is not an ancestor of commit; the other errors of remote.Origin.PushMain.
// Concurrency: safe from any goroutine and any process. It takes no lock:
// origin moves its main under its own ref lock, and of two racing pushes it
// refuses one.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (s *Store) PushMain(ctx context.Context, commit, expected string) (remoteapp.Pushed, error) {
	outcome, err := s.rt.origin.PushMain(ctx, s.repoPath, plumbing.NewHash(commit), plumbing.NewHash(expected))
	return remoteapp.Pushed{Origin: outcome.HasOrigin, UpToDate: outcome.UpToDate}, err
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
	lock, err := objstore.LockRepoShared(ctx, s.repoPath, syncLockTimeout)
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
// Guarantees: when fn fails and main stays, an integration that read from
// the reflog what a local commit without parent was built on keeps that
// commit for the next one (keepBuiltOn).
// Errors: errStaleRepoView, before fn runs, when the handle cannot read
// remote; the others of Integrate.
// Concurrency: holds the handle until it returns.
//
// Time: see Integrate.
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
		wrote:  recorder{EncodedObjectStorer: repo.Storer},
	}
	in.trees = newTreeReader(&in.wrote)
	if !remote.IsZero() && local != remote {
		commit, err := requireCommit(repo, remote)
		if err != nil {
			return err
		}
		in.tipTree = commit.TreeHash
	}
	err = fn(in)
	if err == nil || in.builtOn.IsZero() {
		return err
	}
	// Main stays, on a commit without parent, while the fetch of this pass
	// moved the tracking ref past what it was built on. Main is read again:
	// a sync of another process may have moved it meanwhile, and then its
	// parents tell.
	if now, readErr := readMain(gitDir); readErr == nil && now == local {
		keepBuiltOn(gitDir, in.builtOn)
	}
	return err
}

// hashString formats h as the use cases name commits: the empty string for
// the zero hash (a branch that does not exist), the full hexadecimal hash
// otherwise.
func hashString(h plumbing.Hash) string {
	if h.IsZero() {
		return ""
	}
	return h.String()
}
