package gitrepo

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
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
// Guarantees: <utc> is the time of the call to the second, shared by both
// branches; both are created, never moved, so a second truncate within the
// same second fails instead of moving the first one's. Without the git
// program there is no plan commit: the plan branch points at main and
// PlanCommit is empty. The options are not read: the plan says everything.
// Errors: ctx.Err() itself; LockRepoExclusive's (domain.ErrRepoBusy after
// truncateLockTimeout, "open repository lock: <cause>"); the handle cache's;
// "read main ref: <cause>", plumbing.ErrReferenceNotFound in a repository
// without commits; "write backup ref: <cause>" and "write truncated ref:
// <cause>", whose cause matches domain.ErrRefChanged when the branch exists;
// writeTruncatePlanCommit's. The lock is taken before anything checks that
// the path of s is a repository, so a directory that is not one is left with
// a ledgerdb.lock, and the empty path leaves one in the working directory
// (pinned by TestCharacterizationTruncateOutsideRepository).
// Concurrency: holds the repository lock exclusively, and the runtime's
// handle, for the whole call: it waits for the writes in flight and keeps
// new writes and gc out.
//
// Time: O(s) | Space: O(1), plus one run of git and the wait for the lock,
// where s is the number of streams in the plan, which the message totals.
func (s *Store) Truncate(ctx context.Context, plan truncateapp.TruncatePlan, _ truncateapp.TruncateOptions) (truncateapp.TruncateExecution, error) {
	if err := ctx.Err(); err != nil {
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
	if _, err := exec.LookPath("git"); err == nil {
		planCommit, err = writeTruncatePlanCommit(ctx, repo, s.repoPath, buildTruncateMessage(plan), mainRef.Hash())
		if err != nil {
			return truncateapp.TruncateExecution{}, err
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
// now in the zone of the machine; git never prompts.
// Errors: "read parent commit: <cause>"; gitFailure's "git commit-tree:
// <cause>: <stderr>"; "git commit-tree: unexpected output <output, quoted>"
// when git prints no hash.
//
// Time: O(m) | Space: O(m), plus one run of git, where m is len(message).
func writeTruncatePlanCommit(ctx context.Context, repo *git.Repository, repoPath, message string, parent plumbing.Hash) (plumbing.Hash, error) {
	parentCommit, err := repo.CommitObject(parent)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read parent commit: %w", err)
	}

	cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "commit-tree", parentCommit.TreeHash.String(), "-p", parent.String(), "-m", message)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.Env = append(cmd.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=ledgerdb",
		"GIT_AUTHOR_EMAIL=ledgerdb@local",
		"GIT_COMMITTER_NAME=ledgerdb",
		"GIT_COMMITTER_EMAIL=ledgerdb@local",
	)
	if err := cmd.Run(); err != nil {
		return plumbing.ZeroHash, gitFailure("git commit-tree", err, stderr.String())
	}
	out := strings.TrimSpace(stdout.String())
	if !plumbing.IsHash(out) {
		return plumbing.ZeroHash, fmt.Errorf("git commit-tree: unexpected output %q", out)
	}
	return plumbing.NewHash(out), nil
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
