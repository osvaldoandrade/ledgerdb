package gitrepo

import (
	"errors"
	"os"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
)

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

// retrySharing runs op, and again after each delay while it fails with a
// sharing violation. isSharingViolation is false except on Windows, so
// elsewhere op runs once.
//
// Errors: op's last error, as it is.
// Concurrency: op runs on the caller's goroutine, which sleeps between
// attempts.
//
// Time: O(1) | Space: O(1): at most nine runs of op and 631 ms of waits, on
// Windows only.
func retrySharing(op func() error) error {
	return retryWhile(op, isSharingViolation, sharingRetryDelays)
}

// retryWhile runs op, and again after each of delays, in order, while op
// fails with an error retryable accepts.
//
// Guarantees: op runs at most len(delays)+1 times, and never again once it
// succeeds or fails for another reason.
// Errors: op's last error, as it is.
// Why apart from retrySharing: tests drive it with a predicate and delays of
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

// renameShared is os.Rename, retried while another handle holds either file.
//
// Errors: the error of os.Rename, as it is.
//
// Time: O(1) | Space: O(1), as for retrySharing.
func renameShared(oldPath, newPath string) error {
	return retrySharing(func() error { return os.Rename(oldPath, newPath) })
}

// removeShared is os.Remove, retried while another handle holds the file; a
// file that is already gone is not an error.
//
// Errors: any other error of os.Remove, as it is.
//
// Time: O(1) | Space: O(1), as for retrySharing.
func removeShared(path string) error {
	err := retrySharing(func() error { return os.Remove(path) })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// readFileShared is os.ReadFile, retried while the file is being replaced.
//
// Errors: the error of os.ReadFile, as it is (os.ErrNotExist included).
//
// Time: O(n) | Space: O(n), where n is the size of the file.
func readFileShared(path string) ([]byte, error) {
	var data []byte
	err := retrySharing(func() error {
		var err error
		data, err = os.ReadFile(path)
		return err
	})
	return data, err
}

// referenceShared is repo.Reference(name, true), retried while another
// process renames its lock onto the ref.
//
// Errors: go-git's, as they are (plumbing.ErrReferenceNotFound for a missing
// ref).
// Requires: the caller holds the handle of repo.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, which go-git
// reads when the loose ref is missing.
func referenceShared(repo *git.Repository, name plumbing.ReferenceName) (*plumbing.Reference, error) {
	var ref *plumbing.Reference
	err := retrySharing(func() error {
		var err error
		ref, err = repo.Reference(name, true)
		return err
	})
	return ref, err
}

// headShared is repo.Head, retried like referenceShared.
//
// Errors: go-git's, as they are (plumbing.ErrReferenceNotFound when HEAD
// names a branch that does not exist yet).
// Requires: the caller holds the handle of repo.
//
// Time: O(r) | Space: O(1), as for referenceShared.
func headShared(repo *git.Repository) (*plumbing.Reference, error) {
	var ref *plumbing.Reference
	err := retrySharing(func() error {
		var err error
		ref, err = repo.Head()
		return err
	})
	return ref, err
}
