//go:build windows

package gitrepo

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

// isSharingViolation reports whether err is how Windows refuses an operation
// on a file that another handle keeps open (opened without FILE_SHARE_DELETE,
// being renamed, or pending deletion).
func isSharingViolation(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case windows.ERROR_SHARING_VIOLATION, windows.ERROR_LOCK_VIOLATION, windows.ERROR_ACCESS_DENIED:
		return true
	}
	return false
}
