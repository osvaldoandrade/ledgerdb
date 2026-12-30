//go:build windows

package platform

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

// IsSharingViolation reports whether err is how Windows refuses an operation
// on a file that another handle keeps open (opened without FILE_SHARE_DELETE,
// being renamed, or pending deletion).
//
// Why ERROR_ACCESS_DENIED counts: Windows reports a file pending deletion,
// and a rename onto a file another handle has open, as access denied; a
// real permission error fails the same way after the last retry.
//
// Time: O(d) | Space: O(1), where d is the depth of err's wrapping chain.
func IsSharingViolation(err error) bool {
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
