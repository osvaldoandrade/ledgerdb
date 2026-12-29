package gitrepo

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
)

// truncateLockTimeout bounds how long truncate waits for in-flight writes.
const truncateLockTimeout = 2 * time.Minute

// Truncate records a truncate plan in the repository of s. It does NOT
// rewrite history and removes no data:
//
//   - refs/heads/ledgerdb-backup-pretruncate-<utc> is created at main's tip as
//     a safety branch;
//   - refs/heads/ledgerdb-truncated-<utc> is created on a new commit whose
//     parent is main and whose tree is main's tree, with the plan in its
//     message, so the intent is durable and auditable.
//
// main itself is never moved. Reclaiming space requires a real history
// compaction, which is a separate design (see ADR-History-Compaction).
//
// What is recorded: the message of the plan commit holds the threshold and
// the collection of the plan and the totals of its streams
// (buildTruncateMessage), not the streams one by one; the parent of the
// plan commit is the commit the plan was computed on, which is what binds
// the two: whoever acts on the plan computes the streams again from that
// commit and the threshold, and gets the plan that was counted.
//
// Requires: base is the commit main pointed to before the plan was computed
// (MainHead), or "" for a plan bound to no commit, which is recorded on
// main as it is.
// Guarantees: a plan computed on another commit than main's is not
// recorded: nothing is written. <utc> is the time of the call to the
// second, shared by both branches; both are created, never moved, so a
// second truncate within the same second fails instead of moving the first
// one's. Without the git program there is no plan commit: the plan branch
// points at main and PlanCommit is empty. The plan commit is on stable
// storage before its branch points at it (syncLooseObject), as the objects
// of a write are before main moves, so a crash never leaves the branch
// naming an object that was lost; the two branches are flushed to the
// device whatever the durability of the store (their ref updates do not
// read it).
// Errors: ctx.Err() itself; for a directory that holds no repository, the
// handle cache's ("open git repo: ..."), before any lock file is created;
// LockRepoExclusive's (domain.ErrRepoBusy after truncateLockTimeout, "open
// repository lock: <cause>", which a path that is no directory gets); "read
// main ref: <cause>",
// plumbing.ErrReferenceNotFound in a repository without commits; one
// matching domain.ErrRefChanged, "reference has changed concurrently:
// refs/heads/main is at <commit>, expected <base>", when main is not at
// base; "write backup ref: <cause>" and "write truncated ref: <cause>",
// whose cause matches domain.ErrRefChanged when the branch exists;
// writeTruncatePlanCommit's; "sync plan commit: <cause>" when the commit
// cannot be flushed.
// Concurrency: holds the repository lock exclusively, and the runtime's
// handle, for the whole call: it waits for the writes in flight and keeps
// new writes and gc out, so main cannot move between the comparison with
// base and the two branches.
//
// Time: O(s) | Space: O(1), plus one run of git and the wait for the lock,
// where s is the number of streams in the plan, which the message totals.
func (s *Store) Truncate(ctx context.Context, plan truncateapp.TruncatePlan, base string) (truncateapp.TruncateExecution, error) {
	if err := ctx.Err(); err != nil {
		return truncateapp.TruncateExecution{}, err
	}
	// The handle cache says whether the path holds a repository, as it
	// does for every read, and says so before the lock is taken: a directory
	// that is not a repository gets no ledgerdb.lock. A path that is no
	// directory at all goes on to the lock, which has nowhere to create its
	// file and answers as it always did.
	if _, release, err := s.rt.acquireRepo(s.repoPath); err == nil {
		release()
	} else if info, statErr := os.Stat(filepath.Clean(s.repoPath)); statErr == nil && info.IsDir() {
		return truncateapp.TruncateExecution{}, err
	}

	// Maintenance lock: the plan commit is an unreferenced loose object until
	// its branch exists, so gc/prune must not run in between. The lock is
	// taken before the in-process handle, like every writer, to keep lock
	// ordering consistent.
	lock, err := LockRepoExclusive(ctx, s.repoPath, truncateLockTimeout)
	if err != nil {
		return truncateapp.TruncateExecution{}, err
	}
	defer func() { _ = lock.Unlock() }()

	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return truncateapp.TruncateExecution{}, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return truncateapp.TruncateExecution{}, err
	}
	mainRef, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		return truncateapp.TruncateExecution{}, fmt.Errorf("read main ref: %w", err)
	}
	if base != "" && mainRef.Hash().String() != base {
		return truncateapp.TruncateExecution{}, fmt.Errorf("%w: %s is at %s, expected %s", errRefChanged, mainRefName, mainRef.Hash(), base)
	}

	now := time.Now().UTC().Format("20060102T150405Z")
	backupName := plumbing.ReferenceName("refs/heads/ledgerdb-backup-pretruncate-" + now)
	truncatedName := plumbing.ReferenceName("refs/heads/ledgerdb-truncated-" + now)

	// Create-only updates: a second truncate within the same second fails
	// instead of silently moving the first run's branches.
	if err := s.rt.updateRefCAS(gitDir, refUpdate{
		Name:     backupName,
		Expected: plumbing.ZeroHash,
		Next:     mainRef.Hash(),
		Message:  "ledgerdb truncate: safety branch",
	}); err != nil {
		return truncateapp.TruncateExecution{}, fmt.Errorf("write backup ref: %w", err)
	}

	planCommit := mainRef.Hash()
	if s.rt.git.look() == nil {
		planCommit, err = s.rt.writeTruncatePlanCommit(ctx, repo, s.repoPath, buildTruncateMessage(plan), mainRef.Hash())
		if err != nil {
			return truncateapp.TruncateExecution{}, err
		}
		if err := syncLooseObject(s.rt.durability, gitDir, planCommit); err != nil {
			return truncateapp.TruncateExecution{}, fmt.Errorf("sync plan commit: %w", err)
		}
	}
	// Without git the plan branch simply points at main (no plan commit).
	if err := s.rt.updateRefCAS(gitDir, refUpdate{
		Name:     truncatedName,
		Expected: plumbing.ZeroHash,
		Next:     planCommit,
		Message:  "ledgerdb truncate: plan recorded (no data removed)",
	}); err != nil {
		return truncateapp.TruncateExecution{}, fmt.Errorf("write truncated ref: %w", err)
	}

	execution := truncateapp.TruncateExecution{
		BackupBranch: backupName.String(),
		NewBranch:    truncatedName.String(),
	}
	if planCommit != mainRef.Hash() {
		execution.PlanCommit = planCommit.String()
	}
	return execution, nil
}

// writeTruncatePlanCommit writes a commit on top of parent that keeps the
// parent's tree unchanged and carries the plan in its message, with git
// commit-tree, and returns its hash.
//
// Requires: the caller holds the repository lock: the commit is a loose
// object nothing references until a ref points at it, which gc could prune.
// Guarantees: author and committer are "ledgerdb <ledgerdb@local>", dated
// now in the zone of the machine (gitAsLedger); git never prompts, works on
// repoPath whatever GIT_DIR the environment exports (runGitIn), and is
// asked to flush the object it writes (gitFsyncObject), which is what makes
// it durable where syncLooseObject cannot (Windows).
// Errors: "read parent commit: <cause>"; runGitIn's "git commit-tree:
// <cause>: <stderr>"; "git commit-tree: unexpected output <output, quoted>"
// when git prints no hash.
//
// Time: O(m) | Space: O(m), plus one run of git, where m is len(message).
func (rt *Runtime) writeTruncatePlanCommit(ctx context.Context, repo *git.Repository, repoPath, message string, parent plumbing.Hash) (plumbing.Hash, error) {
	parentCommit, err := repo.CommitObject(parent)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read parent commit: %w", err)
	}
	written, err := rt.runGitIn(ctx, repoPath, gitCall{extras: gitFsyncObject | gitAsLedger},
		"commit-tree", parentCommit.TreeHash.String(), "-p", parent.String(), "-m", message)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	out := strings.TrimSpace(written.stdout)
	if !plumbing.IsHash(out) {
		return plumbing.ZeroHash, fmt.Errorf("git commit-tree: unexpected output %q", out)
	}
	return plumbing.NewHash(out), nil
}

// syncLooseObject writes out the loose object hash, which git created in
// gitDir, and the two directories that name it, so that a ref may point at
// it: the flush a write gives a signed commit (objectBatch.publish), for
// the one object of a truncate.
//
// Requires: the ref update that follows orders these writeouts before the
// ref moves and flushes the device (updateRefCAS does both).
// Errors: the error of the flush primitive that failed, as it is.
//
// Time: O(1) | Space: O(1): three flushes.
func syncLooseObject(ops durabilityOps, gitDir string, hash plumbing.Hash) error {
	name := hash.String()
	dir := filepath.Join(gitDir, "objects", name[:2])
	if err := ops.external(filepath.Join(dir, name[2:])); err != nil {
		return err
	}
	if err := ops.dir(dir); err != nil {
		return err
	}
	return ops.dir(filepath.Join(gitDir, "objects"))
}

// buildTruncateMessage writes the message of the plan commit: a title, a
// note that no data was removed, the threshold and the collection when the
// plan has them, and the totals of its streams.
//
// Guarantees: the bytes TestCharacterizationTruncateMessage pins; every line
// ends with a newline.
//
// Time: O(s) | Space: O(1), where s is len(plan.Streams).
func buildTruncateMessage(plan truncateapp.TruncatePlan) string {
	var b strings.Builder
	b.WriteString("ledgerdb truncate plan (no data removed)\n\n" +
		"This commit only records the plan below. History on main is unchanged\n" +
		"and every transaction is still present.\n\n")
	if plan.ThresholdTxID != "" {
		fmt.Fprintf(&b, "before tx_id: %s\n", plan.ThresholdTxID)
	}
	if plan.ThresholdTimestamp != 0 {
		fmt.Fprintf(&b, "before timestamp: %d\n", plan.ThresholdTimestamp)
	}
	if plan.Collection != "" {
		fmt.Fprintf(&b, "collection: %s\n", plan.Collection)
	}
	kept, dropped := 0, 0
	for _, stream := range plan.Streams {
		kept += stream.KeptTx
		dropped += stream.DroppedTx
	}
	fmt.Fprintf(&b, "streams affected: %d\n", len(plan.Streams))
	fmt.Fprintf(&b, "kept tx: %d, tx a future compaction would drop: %d\n", kept, dropped)
	return b.String()
}
