//go:build !windows

package gitrepo

// isSharingViolation is always false: POSIX systems let a file be renamed,
// replaced or deleted while other descriptors keep it open.
//
// Time: O(1) | Space: O(1).
func isSharingViolation(error) bool { return false }
