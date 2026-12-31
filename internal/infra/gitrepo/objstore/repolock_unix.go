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
// update asks, right before it moves the ref, whether it is still the lock
// (RefTxn.closeLock).
const keepsRefLockOpen = true

// lockIsLinked reports whether the file lock has open still has a name:
// fstat(2) counts its links. A ref lock is created under one name and
// leaves it only when a writer removes it as stale (takeOverRefLock) or its
// own update renames it over the ref, so a lock without a link was taken
// over.
//
// Guarantees: false when the count cannot be read. True says less: the file
// has a name, and RefTxn.ownsLock is what says that the name is the lock's.
// Why fstat and not that comparison for every update: it is one system call
// where the comparison is two, it allocates nothing, and every ref update
// makes it.
//
// Time: O(1) | Space: O(1): one system call, more if interrupted.
func lockIsLinked(lock *os.File) bool {
	var st unix.Stat_t
	for {
		err := unix.Fstat(int(lock.Fd()), &st)
		if !errors.Is(err, unix.EINTR) {
			return err == nil && st.Nlink > 0
		}
	}
}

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
