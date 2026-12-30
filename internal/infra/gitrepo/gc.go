package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// checkPruneExpiry asks git whether it reads prune as an expiry date ("now",
// "never", "2.weeks.ago", a date), with the parser `git gc --prune` uses. A
// mistyped value then fails as the caller's mistake and before gc waits for
// the repository lock, not as a failure of git gc after it.
//
// Errors: one wrapping domain.ErrInvalidPrune, which quotes prune and says
// what to write instead, when git rejects it; ctx.Err() itself when ctx
// ended. When git does not run at all the answer is nil: gc then reports
// that.
// Concurrency: no shared state; git has exited when it returns.
// Why no repository: the value is checked before anything looks at the
// path, so git reads it from its command line alone (-c).
//
// Time: O(1) | Space: O(1), plus one run of git config.
func (rt *Runtime) checkPruneExpiry(ctx context.Context, prune string) error {
	_, err := rt.git.Run(ctx, gitexec.Call{Label: "git config"}, "-c", "ledgerdb.prune="+prune,
		"config", "--type=expiry-date", "--get", "ledgerdb.prune")
	var exit *exec.ExitError
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.As(err, &exit):
		return fmt.Errorf("%w %q: git does not read it as a date (use \"now\", \"never\" or a date such as \"2.weeks.ago\")", domain.ErrInvalidPrune, prune)
	default:
		// git itself did not run: gc below reports that.
		return nil
	}
}

// RunGC runs `git gc` on the repository of s under the exclusive repository
// lock, so it never runs
// while a write holds objects that are not reachable from refs/heads/main yet
// (writers hold the lock shared). It returns ErrRepoBusy when writers keep the
// lock past the gc lock timeout of the runtime (two minutes by default).
//
// An empty prune keeps git's default expiry (gc.pruneExpire, "2.weeks.ago"):
// unreachable objects younger than that survive, which also protects writers
// in other tools that do not take the LedgerDB lock. "now" prunes everything
// unreachable immediately.
//
// Requires: prune, once trimmed, is blank or an expiry git reads; it is
// checked before anything else (checkPruneExpiry).
// Errors: ctx.Err() itself; checkPruneExpiry's (domain.ErrInvalidPrune);
// requireRepository's, before any lock file is created;
// objstore.LockRepoExclusive's, domain.ErrRepoBusy itself among them; the
// handle cache's; gitexec.Program.RunIn's, which wrap the error of running
// git, or ctx.Err() when ctx ended while git ran.
// Concurrency: while git gc runs, blocks every LedgerDB writer of the
// repository, in every process, and every operation of the runtime on it.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects it
// repacks; plus the wait for the lock and the cost of taking the handle
// (see acquireRepo).
func (s *Store) RunGC(ctx context.Context, prune string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	prune = strings.TrimSpace(prune)
	if prune != "" {
		if err := s.rt.checkPruneExpiry(ctx, prune); err != nil {
			return err
		}
	}
	if _, err := requireRepository(s.repoPath); err != nil {
		return err
	}
	lock, err := objstore.LockRepoExclusive(ctx, s.repoPath, s.rt.gcLockTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Unlock() }()

	// Hold the cached handle (file lock first, like writers) so in-process
	// readers wait for gc, and close its pack descriptors so gc can delete
	// replaced packs on Windows.
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return err
	}
	defer release()
	closePackDescriptors(repo)

	args := []string{"gc", "--quiet"}
	if prune != "" {
		args = append(args, "--prune="+prune)
	}
	_, err = s.rt.git.RunIn(ctx, s.repoPath, gitexec.Call{Label: "git gc"}, args...)
	return err
}
