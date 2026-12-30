package objstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// LockFile is the open file of an advisory lock (flock on Unix, LockFileEx
// on Windows): the repository lock, the compaction lock and the lock that
// serializes the takeovers of stale ref locks are each one. tryLockFile
// takes the lock and Release gives it back.
//
// Invariants: file is open. The file is the target of the lock, not a
// marker: it is created on first use and never removed, so its presence
// says nothing about a lock being held, and processes of other releases
// lock the same file.
// Concurrency: one goroutine owns a LockFile. The lock belongs to the open
// file, not to the process, so two locks one process takes exclude each
// other exactly as the locks of two processes do.
type LockFile struct {
	file *os.File
}

// openLockFile opens the lock file at path for reading and writing, and
// creates it, empty, when it is missing. Nothing is locked yet.
//
// Errors: the error of the open, as it is (os.ErrNotExist when the
// directory does not exist).
//
// Time: O(1) | Space: O(1): one system call.
func openLockFile(path string) (LockFile, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	return LockFile{file: f}, err
}

// Release unlocks the file and closes it.
//
// Guarantees: the file is closed, which releases the lock even when the
// unlock call failed.
// Errors: the error of the unlock call, as it is, or else the error of
// closing the file.
//
// Time: O(1) | Space: O(1): two system calls.
func (l LockFile) Release() error {
	err := unlockFile(l.file)
	closeErr := l.file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// RepoLock is a held repository lock: the advisory lock on ledgerdb.lock in
// the git directory. Writers hold it shared and maintenance exclusively, so
// that maintenance never deletes the objects of a write that has not
// published its ref.
//
// Invariants: lock is the open lock file while the lock is held, and the
// zero value once Unlock ran.
// Concurrency: one goroutine owns a RepoLock; see LockFile.
type RepoLock struct {
	lock LockFile
}

// LockRepoShared acquires the repository lock in shared mode (writers),
// waiting up to timeout while maintenance holds it exclusively.
//
// Errors: those of lockGitDir; domain.ErrRepoBusy, bare, when the lock is
// still taken at the deadline.
// Concurrency: shared holders, in this process and in others, coexist; none
// coexists with an exclusive holder.
//
// Time: see lockGitDir, plus the stat of ResolveGitDir.
func LockRepoShared(ctx context.Context, repoPath string, timeout time.Duration) (*RepoLock, error) {
	lock, err := lockGitDir(ctx, ResolveGitDir(repoPath), false, timeout)
	if err != nil {
		return nil, err
	}
	return &lock, nil
}

// LockGitDirShared is LockRepoShared for a caller that already knows the
// git directory of its repository: a write, which resolved it to refuse a
// path that holds no repository, and the compaction after it, which has it
// from the handle.
//
// Guarantees: the lock is the one LockRepoShared takes for a path that
// resolves to gitDir, whatever the spelling of either: it belongs to the
// lock file, not to its path.
// Errors and concurrency: as LockRepoShared.
// Why a second entry, and a value: a write paid a stat to resolve the
// directory it had just resolved, and an allocation for a lock it holds in
// its own frame; with both gone, taking the lock is the open and the lock
// call alone.
//
// Time: see lockGitDir.
func LockGitDirShared(ctx context.Context, gitDir string, timeout time.Duration) (RepoLock, error) {
	return lockGitDir(ctx, gitDir, false, timeout)
}

// LockRepoExclusive acquires the repository lock in exclusive mode
// (maintenance), waiting up to timeout for every other holder to release it.
//
// Errors: those of lockGitDir; domain.ErrRepoBusy, bare, when the lock is
// still taken at the deadline.
// Concurrency: an exclusive holder excludes every other holder, shared or
// exclusive, in this process and in others.
//
// Time: see lockGitDir, plus the stat of ResolveGitDir.
func LockRepoExclusive(ctx context.Context, repoPath string, timeout time.Duration) (*RepoLock, error) {
	lock, err := lockGitDir(ctx, ResolveGitDir(repoPath), true, timeout)
	if err != nil {
		return nil, err
	}
	return &lock, nil
}

// Unlock releases the lock. It is safe to call on a nil lock.
//
// Guarantees: the file is closed, which releases the lock even when the
// unlock call failed; a second call does nothing and returns nil.
// Errors: the error of the unlock call, as it is, or else the error of
// closing the file.
// Concurrency: must not run at the same time as another call on l.
//
// Time: O(1) | Space: O(1): two system calls.
func (l *RepoLock) Unlock() error {
	if l == nil || l.lock.file == nil {
		return nil
	}
	err := l.lock.Release()
	l.lock = LockFile{}
	return err
}

// lockGitDir opens ledgerdb.lock in gitDir, the git directory of a
// repository, and takes its lock, exclusive or shared, trying again after a
// wait that doubles from 5 ms to 320 ms until timeout has passed.
//
// Guarantees: the lock file is created empty when missing and never
// truncated; on error it is closed and no lock is held. The lock belongs to
// the file, not to the spelling of its path: two spellings of one
// repository exclude each other.
// Errors: domain.ErrRepoBusy, bare, when the lock is still taken once
// timeout has passed, at the first attempt when timeout <= 0; ctx.Err() when
// ctx ends during a wait. Other errors name the failed step and wrap its
// cause: the open (os.ErrNotExist for a path that does not exist) or the
// lock call itself.
// Concurrency: blocks the calling goroutine while it waits; safe from any
// goroutine.
// Why it polls: flock and LockFileEx cannot wait with a deadline or a
// context, and an attempt that does not wait can be repeated until either
// ends.
//
// Time: O(a) | Space: O(1), where a ≤ 8 + timeout/320ms is the number of
// attempts, each one system call.
func lockGitDir(ctx context.Context, gitDir string, exclusive bool, timeout time.Duration) (RepoLock, error) {
	lock, err := openLockFile(filepath.Join(gitDir, domain.RepoLockFile))
	if err != nil {
		return RepoLock{}, fmt.Errorf("open repository lock: %w", err)
	}

	deadline := time.Now().Add(timeout)
	delay := 5 * time.Millisecond
	for {
		acquired, err := tryLockFile(lock.file, exclusive)
		if err != nil {
			_ = lock.file.Close()
			return RepoLock{}, fmt.Errorf("lock repository: %w", err)
		}
		if acquired {
			return RepoLock{lock: lock}, nil
		}
		if timeout <= 0 || time.Now().After(deadline) {
			_ = lock.file.Close()
			return RepoLock{}, domain.ErrRepoBusy
		}
		select {
		case <-ctx.Done():
			_ = lock.file.Close()
			return RepoLock{}, ctx.Err()
		case <-time.After(delay):
		}
		if delay < 200*time.Millisecond {
			delay *= 2
		}
	}
}

// ResolveGitDir returns the git directory for a bare repository path or a
// checkout containing .git.
//
// Guarantees: <repoPath>/.git when that is a directory, otherwise repoPath
// as given, whether or not it holds a repository; a .git file (linked
// worktree, submodule) is not followed. Nothing is resolved: a relative
// repoPath gives a git directory relative to the working directory, and the
// empty path the working directory itself, which is how every file
// operation then reads them.
//
// Time: O(l) | Space: O(l), where l is len(repoPath); one stat call.
func ResolveGitDir(repoPath string) string {
	dotGit := filepath.Join(repoPath, ".git")
	if info, err := os.Stat(dotGit); err == nil && info.IsDir() {
		return dotGit
	}
	return repoPath
}
