package gitrepo

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// gcLockTimeout bounds how long gc waits for in-flight writes to finish.
var gcLockTimeout = 2 * time.Minute

// RunGC runs `git gc` under the exclusive repository lock, so it never runs
// while a write holds objects that are not reachable from refs/heads/main yet
// (writers hold the lock shared). It returns ErrRepoBusy when writers keep the
// lock past gcLockTimeout.
//
// An empty prune keeps git's default expiry (gc.pruneExpire, "2.weeks.ago"):
// unreachable objects younger than that survive, which also protects writers
// in other tools that do not take the LedgerDB lock. "now" prunes everything
// unreachable immediately.
func (s *Store) RunGC(ctx context.Context, repoPath, prune string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := requireRepository(repoPath); err != nil {
		return err
	}
	lock, err := LockRepoExclusive(ctx, repoPath, gcLockTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Unlock() }()

	// Hold the cached handle (file lock first, like writers) so in-process
	// readers wait for gc, and close its pack descriptors so gc can delete
	// replaced packs on Windows.
	repo, release, err := acquireRepo(repoPath)
	if err != nil {
		return err
	}
	defer release()
	closePackDescriptors(repo)

	args := []string{"-C", repoPath, "gc", "--quiet"}
	if prune = strings.TrimSpace(prune); prune != "" {
		args = append(args, "--prune="+prune)
	}

	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	cmd.Stdout = io.Discard

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("git gc: %w: %s", err, msg)
		}
		return fmt.Errorf("git gc: %w", err)
	}

	return nil
}
