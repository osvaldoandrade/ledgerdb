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
var sharingRetryDelays = []time.Duration{
	0, time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond,
	40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 320 * time.Millisecond,
}

// retrySharing runs op, and again after each delay while it fails with a
// sharing violation. isSharingViolation is false except on Windows, so
// elsewhere op runs once.
func retrySharing(op func() error) error {
	return retryWhile(op, isSharingViolation, sharingRetryDelays)
}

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
func renameShared(oldPath, newPath string) error {
	return retrySharing(func() error { return os.Rename(oldPath, newPath) })
}

// removeShared is os.Remove, retried while another handle holds the file; a
// file that is already gone is not an error.
func removeShared(path string) error {
	err := retrySharing(func() error { return os.Remove(path) })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// readFileShared is os.ReadFile, retried while the file is being replaced.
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
func headShared(repo *git.Repository) (*plumbing.Reference, error) {
	var ref *plumbing.Reference
	err := retrySharing(func() error {
		var err error
		ref, err = repo.Head()
		return err
	})
	return ref, err
}
