package gitrepo

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// RepoLock is a held repository lock.
type RepoLock struct {
	file *os.File
}

// LockRepoShared acquires the repository lock in shared mode (writers).
func LockRepoShared(ctx context.Context, repoPath string, timeout time.Duration) (*RepoLock, error) {
	return lockRepo(ctx, repoPath, false, timeout)
}

// LockRepoExclusive acquires the repository lock in exclusive mode
// (maintenance).
func LockRepoExclusive(ctx context.Context, repoPath string, timeout time.Duration) (*RepoLock, error) {
	return lockRepo(ctx, repoPath, true, timeout)
}

// Unlock releases the lock. It is safe to call on a nil lock.
func (l *RepoLock) Unlock() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := unlockFile(l.file)
	closeErr := l.file.Close()
	l.file = nil
	if err != nil {
		return err
	}
	return closeErr
}

func lockRepo(ctx context.Context, repoPath string, exclusive bool, timeout time.Duration) (*RepoLock, error) {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(gitDir, domain.RepoLockFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open repository lock: %w", err)
	}

	deadline := time.Now().Add(timeout)
	delay := 5 * time.Millisecond
	for {
		acquired, err := tryLockFile(f, exclusive)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("lock repository: %w", err)
		}
		if acquired {
			return &RepoLock{file: f}, nil
		}
		if timeout <= 0 || time.Now().After(deadline) {
			_ = f.Close()
			return nil, domain.ErrRepoBusy
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		if delay < 200*time.Millisecond {
			delay *= 2
		}
	}
}

// resolveGitDir returns the git directory for a bare repository path or a
// checkout containing .git.
func resolveGitDir(repoPath string) (string, error) {
	abs, err := filepath.Abs(repoPath)
	if err != nil {
		return "", fmt.Errorf("resolve repository path: %w", err)
	}
	dotGit := filepath.Join(abs, ".git")
	if info, err := os.Stat(dotGit); err == nil && info.IsDir() {
		return dotGit, nil
	}
	return abs, nil
}
