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
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// truncateLockTimeout bounds how long truncate waits for in-flight writes.
const truncateLockTimeout = 2 * time.Minute

// Truncate records a truncate plan. It does NOT rewrite history and removes
// no data:
//
//   - refs/heads/ledgerdb-backup-pretruncate-<utc> is created at main's tip as
//     a safety branch;
//   - refs/heads/ledgerdb-truncated-<utc> is created on a new commit whose
//     parent is main and whose tree is main's tree, with the plan in its
//     message, so the intent is durable and auditable.
//
// main itself is never moved. Reclaiming space requires a real history
// compaction, which is a separate design (see ADR-History-Compaction).
func (s *Store) Truncate(ctx context.Context, repoPath string, plan dr.TruncatePlan, _ dr.TruncateOptions) (dr.TruncateExecution, error) {
	if err := ctx.Err(); err != nil {
		return dr.TruncateExecution{}, err
	}

	// Maintenance lock: the plan commit is an unreferenced loose object until
	// its branch exists, so gc/prune must not run in between. The lock is
	// taken before the in-process handle, like every writer, to keep lock
	// ordering consistent.
	lock, err := LockRepoExclusive(ctx, repoPath, truncateLockTimeout)
	if err != nil {
		return dr.TruncateExecution{}, err
	}
	defer func() {
		_ = lock.Unlock()
	}()

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return dr.TruncateExecution{}, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return dr.TruncateExecution{}, err
	}
	mainRef, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		return dr.TruncateExecution{}, fmt.Errorf("read main ref: %w", err)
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
		return dr.TruncateExecution{}, fmt.Errorf("write backup ref: %w", err)
	}

	planCommit := mainRef.Hash()
	if _, err := exec.LookPath("git"); err == nil {
		planCommit, err = writeTruncatePlanCommit(ctx, repo, repoPath, buildTruncateMessage(plan), mainRef.Hash())
		if err != nil {
			return dr.TruncateExecution{}, err
		}
	}
	// Without git the plan branch simply points at main (no plan commit).
	if err := s.rt.updateRefCAS(gitDir, refUpdate{
		Name:     truncatedName,
		Expected: plumbing.ZeroHash,
		Next:     planCommit,
		Message:  "ledgerdb truncate: plan recorded (no data removed)",
	}); err != nil {
		return dr.TruncateExecution{}, fmt.Errorf("write truncated ref: %w", err)
	}

	execution := dr.TruncateExecution{
		BackupBranch: backupName.String(),
		NewBranch:    truncatedName.String(),
	}
	if planCommit != mainRef.Hash() {
		execution.PlanCommit = planCommit.String()
	}
	return execution, nil
}

// writeTruncatePlanCommit writes a commit on top of parent that keeps the
// parent's tree unchanged and carries the plan in its message.
func writeTruncatePlanCommit(ctx context.Context, repo *git.Repository, repoPath, message string, parent plumbing.Hash) (plumbing.Hash, error) {
	parentCommit, err := repo.CommitObject(parent)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read parent commit: %w", err)
	}
	treeHash := parentCommit.TreeHash

	args := []string{"-C", repoPath, "commit-tree", treeHash.String(), "-p", parent.String(), "-m", message}
	cmd := exec.CommandContext(ctx, "git", args...)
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
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return plumbing.ZeroHash, fmt.Errorf("git commit-tree: %w: %s", err, msg)
		}
		return plumbing.ZeroHash, fmt.Errorf("git commit-tree: %w", err)
	}
	out := strings.TrimSpace(stdout.String())
	if !plumbing.IsHash(out) {
		return plumbing.ZeroHash, fmt.Errorf("git commit-tree: unexpected output %q", out)
	}
	return plumbing.NewHash(out), nil
}

func buildTruncateMessage(plan dr.TruncatePlan) string {
	var b strings.Builder
	b.WriteString("ledgerdb truncate plan (no data removed)\n\n")
	b.WriteString("This commit only records the plan below. History on main is unchanged\n")
	b.WriteString("and every transaction is still present.\n\n")
	if plan.ThresholdTxID != "" {
		fmt.Fprintf(&b, "before tx_id: %s\n", plan.ThresholdTxID)
	}
	if plan.ThresholdTimestamp != 0 {
		fmt.Fprintf(&b, "before timestamp: %d\n", plan.ThresholdTimestamp)
	}
	if plan.Collection != "" {
		fmt.Fprintf(&b, "collection: %s\n", plan.Collection)
	}
	fmt.Fprintf(&b, "streams affected: %d\n", len(plan.Streams))
	totalKept := 0
	totalDropped := 0
	for _, s := range plan.Streams {
		totalKept += s.KeptTx
		totalDropped += s.DroppedTx
	}
	fmt.Fprintf(&b, "kept tx: %d, tx a future compaction would drop: %d\n", totalKept, totalDropped)
	return b.String()
}
