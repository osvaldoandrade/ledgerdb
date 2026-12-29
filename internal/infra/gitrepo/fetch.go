package gitrepo

import (
	"context"
	"errors"
)

// Fetch updates refs/remotes/origin/main of the repository of s and
// fast-forwards local main to it only when that cannot discard anything:
// local main is missing or is an ancestor of origin's main. Unpublished or
// diverged local commits are left untouched (Sync integrates them). A
// repository without origin, and an origin without main, are no-ops. It is
// the indexapp.Fetcher of the index sync, and backs `ledgerdb fetch`.
//
// It used to fetch "+refs/heads/*:refs/heads/*", which force-overwrote local
// main and silently dropped commits that had not been pushed yet.
//
// Guarantees: local main moves only from nothing, or from an ancestor of
// origin's main, to origin's main; diverged and unpublished local commits
// stay where they are.
// Errors: those of fetchOriginMain and fastForwardMain; errStaleRepoView
// only when a freshly opened handle cannot read the fetched commit either.
// Concurrency: as Sync.
// Why a second try: the cached handle may have indexed a pack while another
// fetch was writing it; a fresh handle reads the pack as it is now.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits relateHistories walks.
func (s *Store) Fetch(ctx context.Context) error {
	fetched, err := s.rt.fetchOriginMain(ctx, s.repoPath)
	if err != nil || !fetched.hasOrigin || fetched.tip.IsZero() {
		return err
	}
	_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	if errors.Is(err, errStaleRepoView) {
		s.rt.invalidateRepo(s.repoPath)
		_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	}
	return err
}
