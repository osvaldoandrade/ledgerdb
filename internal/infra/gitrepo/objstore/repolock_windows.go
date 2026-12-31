//go:build windows

package objstore

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// lockAllBytes is each half of the 64-bit length of the locked range: with
// both halves at their maximum the lock covers the whole file, whatever size
// it grows to.
const lockAllBytes = ^uint32(0)

// keepsRefLockOpen is false on Windows, which refuses to remove a file that
// is open (Go opens files without FILE_SHARE_DELETE): a lock held open could
// not be taken over, however stale, while its writer lived, and a writer that
// hung would block every other one. So a ref update closes its lock file once
// it is written, and later knows the lock by what it wrote into it
// (RefTxn.ownsLock).
const keepsRefLockOpen = false

// lockIsLinked reports whether the file lock has open still has a name.
// Here it always has: Windows removes no file that is open, which is why a
// ref update holds no lock open (keepsRefLockOpen) and never asks.
func lockIsLinked(*os.File) bool { return true }

// tryLockFile takes the lock of f, shared or exclusive, without waiting:
// LockFileEx with LOCKFILE_FAIL_IMMEDIATELY over the whole file.
//
// Guarantees: false and nil when another handle holds a conflicting lock
// (ERROR_LOCK_VIOLATION, or ERROR_IO_PENDING, which counts as not taken
// too); nothing is taken then.
// Errors: any other error of LockFileEx, as it is.
// Concurrency: the lock belongs to f's handle, so two opens of one file
// conflict even within one process.
//
// Time: O(1) | Space: O(1): one system call.
func tryLockFile(f *os.File, exclusive bool) (bool, error) {
	flags := uint32(windows.LOCKFILE_FAIL_IMMEDIATELY)
	if exclusive {
		flags |= windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	overlapped := new(windows.Overlapped)
	err := windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, lockAllBytes, lockAllBytes, overlapped)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
		return false, nil
	}
	return false, err
}

// unlockFile releases the lock tryLockFile took on f, over the same range.
//
// Errors: the error of UnlockFileEx, as it is.
//
// Time: O(1) | Space: O(1): one system call.
func unlockFile(f *os.File) error {
	overlapped := new(windows.Overlapped)
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, lockAllBytes, lockAllBytes, overlapped)
}
