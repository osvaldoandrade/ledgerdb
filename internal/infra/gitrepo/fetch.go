package gitrepo

import (
	"context"
	"errors"
)

// Fetch updates refs/remotes/origin/main of the repository of s and
// fast-forwards local main to it only when that cannot discard anything:
// local main is missing or is an ancestor of origin's main. Unpublished or
// diverged local commits are left untouched (a sync integrates them). A
// repository without origin, and an origin without main, are no-ops. It is
// the indexapp.Fetcher of the index sync and the fetch of
// remoteapp.Repository, which runs before every write that publishes
// itself.
//
// A fetch never names a local branch in its refspec: one that fetched
// "+refs/heads/*:refs/heads/*" would force-overwrite local main and
// silently drop the commits not pushed yet.
//
// Guarantees: local main moves only from nothing, or from an ancestor of
// origin's main, to origin's main; diverged and unpublished local commits
// stay where they are. A torn local main is refused, not replaced
// (fastForwardMain).
// Errors: those of remote.Origin.FetchMain and fastForwardMain;
// errStaleRepoView only when a freshly opened handle cannot read the fetched
// commit either.
// Concurrency: safe from any goroutine and any process: the fetches of one
// repository are serialized within the runtime (the fetch lock of its
// remote.Origin) and, where the platform locks a directory, between
// processes (remote.Origin.FetchMain), and main moves only by
// compare-and-swap, under the repository lock held shared.
// Why a second try: the cached handle may have indexed a pack while another
// fetch was writing it; a fresh handle reads the pack as it is now.
//
// Time: O(t) | Space: O(t), where t is the size of what the fetch transfers;
// plus fastForwardMain's, twice when the first handle is stale.
func (s *Store) Fetch(ctx context.Context) error {
	fetched, err := s.rt.origin.FetchMain(ctx, s.repoPath, false, s.rt.flushFile)
	if err != nil || !fetched.HasOrigin || fetched.Tip.IsZero() {
		return err
	}
	_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.Tip)
	if errors.Is(err, errStaleRepoView) {
		s.rt.invalidateRepo(s.repoPath)
		_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.Tip)
	}
	return err
}
