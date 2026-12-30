package platform

import (
	"errors"
	"os"
	"syscall"
	"time"
)

// The retry of a Windows sharing violation, for every package that renames,
// removes or reads a file another process may hold open. Go opens files
// without FILE_SHARE_DELETE, so on Windows a file that is open, even for
// reading, can be neither renamed nor replaced nor removed, and the
// operation fails at once where POSIX lets it through: two processes of
// LedgerDB on one repository meet there (a reader of a ref and the writer
// that renames its lock over it), and so do LedgerDB and a virus scanner.
// The holder lets go within milliseconds, so the operation is tried again
// for a bounded time (RetrySharing) and fails as it would have when the
// file stays held. Elsewhere IsSharingViolation is always false, and every
// helper here runs its operation once, at the cost of a call.
//
// Concurrency: the helpers keep nothing; each runs its operation on the
// goroutine of its caller, which sleeps between attempts. The sleep takes
// no context: it is bounded (see the package comment).

// sharingRetryDelays are the waits before each new attempt of a file
// operation Windows refused because another handle has the file open: another
// process reading the ref this writer renames its lock onto, a writer renaming
// the lock another one tries to create, an antivirus scanner opening a file
// that was just written. git for Windows retries renames and unlinks the same
// way (compat/mingw.c), with shorter waits.
//
// Invariants: never assigned; eight attempts after the first, 631 ms of
// waits in all.
var sharingRetryDelays = []time.Duration{
	0, time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond,
	40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 320 * time.Millisecond,
}

// RetrySharing runs op, and again after each delay while it fails with a
// sharing violation. IsSharingViolation is false except on Windows, so
// elsewhere op runs once.
//
// Errors: op's last error, as it is.
// Concurrency: op runs on the caller's goroutine, which sleeps between
// attempts.
//
// Time: O(1) | Space: O(1): at most nine runs of op and 631 ms of waits, on
// Windows only.
func RetrySharing(op func() error) error {
	return retryWhile(op, IsSharingViolation, sharingRetryDelays)
}

// heldOpen reports whether err is how the operating system goos refuses an
// operation on a file that another handle keeps open (opened without
// FILE_SHARE_DELETE, being renamed, or pending deletion): on Windows,
// ERROR_ACCESS_DENIED (5), ERROR_SHARING_VIOLATION (32) and
// ERROR_LOCK_VIOLATION (33), also wrapped as os.Rename wraps them; never
// elsewhere, where these numbers mean something else and an open file
// blocks no rename. It is the one statement of what RetrySharing tries
// again: IsSharingViolation is heldOpen for Windows there, and false
// everywhere else.
//
// Why access denied counts: Windows reports that way a file pending
// deletion, a rename onto a file another handle has open, and the rename of
// a directory with an open file below it; an operation that is really not
// permitted fails the same way after the last attempt.
// Why goos is an argument and the errors are numbers: the rule is then
// compiled, and tested (TestHeldOpen), on every system, not only on the one
// it is for.
//
// Time: O(d) | Space: O(1), where d is the depth of err's chain.
func heldOpen(goos string, err error) bool {
	var errno syscall.Errno
	return goos == "windows" && errors.As(err, &errno) && (errno == 5 || errno == 32 || errno == 33)
}

// retryWhile runs op, and again after each of delays, in order, while op
// fails with an error retryable accepts.
//
// Guarantees: op runs at most len(delays)+1 times, and never again once it
// succeeds or fails for another reason.
// Errors: op's last error, as it is.
// Why apart from RetrySharing: tests drive it with a predicate and delays of
// their own, on every platform.
//
// Time: O(n) | Space: O(1), where n is len(delays), plus the sum of the
// delays slept.
func retryWhile(op func() error, retryable func(error) bool, delays []time.Duration) error {
	err := op()
	for _, delay := range delays {
		if err == nil || !retryable(err) {
			return err
		}
		time.Sleep(delay)
		err = op()
	}
	return err
}

// RenameShared is os.Rename, retried while another handle holds either file.
//
// Errors: the error of os.Rename, as it is.
//
// Time: O(1) | Space: O(1), as for RetrySharing.
func RenameShared(oldPath, newPath string) error {
	return RetrySharing(func() error { return os.Rename(oldPath, newPath) })
}

// RemoveShared is os.Remove, retried while another handle holds the file; a
// file that is already gone is not an error.
//
// Errors: any other error of os.Remove, as it is.
//
// Time: O(1) | Space: O(1), as for RetrySharing.
func RemoveShared(path string) error {
	err := RetrySharing(func() error { return os.Remove(path) })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// ReadFileShared is os.ReadFile, retried while the file is being replaced.
//
// Errors: the error of os.ReadFile, as it is (os.ErrNotExist included).
//
// Time: O(n) | Space: O(n), where n is the size of the file.
func ReadFileShared(path string) ([]byte, error) {
	var data []byte
	err := RetrySharing(func() error {
		var err error
		data, err = os.ReadFile(path)
		return err
	})
	return data, err
}
