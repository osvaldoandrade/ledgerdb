//go:build !windows

package objstore

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// keepsRefLockOpen says that a ref update holds its lock file open until the
// ref moves (RefTxn.lock): here an open file can still be removed, so another
// writer can take a stale lock over, and the open file is the identity the
// update later compares, at no cost to a write that is not old.
const keepsRefLockOpen = true

// tryLockFile takes the advisory lock of f, shared or exclusive, without
// waiting: flock(2) with LOCK_NB.
//
// Guarantees: false and nil when another open file description holds a
// conflicting lock; nothing is taken then.
// Errors: any other error of flock(2), as it is.
// Concurrency: the lock belongs to f's open file description, so two opens
// of one file conflict even within one process.
//
// Time: O(1) | Space: O(1): one system call.
func tryLockFile(f *os.File, exclusive bool) (bool, error) {
	how := unix.LOCK_SH
	if exclusive {
		how = unix.LOCK_EX
	}
	err := unix.Flock(int(f.Fd()), how|unix.LOCK_NB)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return false, nil
	}
	return false, err
}

// unlockFile releases the lock tryLockFile took on f.
//
// Errors: the error of flock(2), as it is.
//
// Time: O(1) | Space: O(1): one system call.
func unlockFile(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_UN)
}
