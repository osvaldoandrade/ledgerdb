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
// Guarantees: git gc inherits the descriptor of the repository lock
// (gitexec.Call.Lock), so that the lock is held for as long as git, or a
// process it started, runs, also when this process is killed meanwhile:
// writers stay out until the gc is over, not until ledgerdb is gone. On
// Windows nothing is inherited, and the lock ends with this process.
// Errors: ctx.Err() itself, also while it waits for the handle;
// checkPruneExpiry's (domain.ErrInvalidPrune);
// requireRepository's, before any lock file is created;
// objstore.LockRepoExclusive's, domain.ErrRepoBusy itself among them; the
// handle cache's; gitexec.Program.RunIn's, which wrap the error of running
// git, or ctx.Err() when ctx ended while git ran.
// Concurrency: while git gc runs, blocks every LedgerDB writer of the
// repository, in every process. The operations of the runtime that only
// read go on beside it, as those of another process do (closeForGit); on
// Windows they wait, for the handle is kept while git runs.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects it
// repacks; plus the wait for the lock and the cost of taking the handle
// (see take).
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

	// The file lock first, like writers, then the handle, whose pack files
	// are closed so that gc can delete the packs it replaces on Windows.
	resume, err := s.rt.closeForGit(ctx, s.repoPath)
	if err != nil {
		return err
	}
	defer resume()

	args := []string{"gc", "--quiet"}
	if prune != "" {
		args = append(args, "--prune="+prune)
	}
	_, err = s.rt.git.RunIn(ctx, s.repoPath, gitexec.Call{Label: "git gc", Lock: lock.File()}, args...)
	return err
}
