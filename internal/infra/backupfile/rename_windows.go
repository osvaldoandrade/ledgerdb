//go:build windows

package backupfile

import (
	"os"
	"syscall"
)

// renameNew renames oldPath to newPath when nothing is at newPath, and fails
// when something is, whatever it is: what the publish of a restore to a
// target that did not exist needs. os.Rename is not that on Windows: it
// moves with MOVEFILE_REPLACE_EXISTING, which replaces a file that exists at
// the destination, also when what moves is a directory, so a file that
// appeared at the target while the restore ran was deleted. MoveFile is the
// same move without that flag. It is tried again like rename while another
// handle keeps a file of the tree open (retryHeld).
//
// Errors: an *os.LinkError like that of os.Rename ("rename <old> <new>:
// <cause>"), so the text of a failed publish reads as it does elsewhere; the
// cause is ERROR_ALREADY_EXISTS when newPath exists, and matches
// fs.ErrNotExist when a directory above newPath is missing.
// Concurrency: the calling goroutine sleeps between attempts.
// Why no long-path prefix: the Go runtime turns long paths on for the
// process on every Windows it supports, which os.Rename relies on as well.
//
// Time: O(n) | Space: O(n), where n is the length of the two paths: one
// system call, at most nine, and 631 ms of waits.
func renameNew(oldPath, newPath string) error {
	from, err := syscall.UTF16PtrFromString(oldPath)
	if err == nil {
		var to *uint16
		if to, err = syscall.UTF16PtrFromString(newPath); err == nil {
			err = retryHeld(func() error { return syscall.MoveFile(from, to) })
		}
	}
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	return nil
}
