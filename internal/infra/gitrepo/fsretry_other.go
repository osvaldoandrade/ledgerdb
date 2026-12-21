//go:build !windows

package gitrepo

// isSharingViolation is always false: POSIX systems let a file be renamed,
// replaced or deleted while other descriptors keep it open.
func isSharingViolation(error) bool { return false }
