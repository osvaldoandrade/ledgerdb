//go:build !windows

package platform

// IsSharingViolation is always false: POSIX systems let a file be renamed,
// replaced or deleted while other descriptors keep it open.
func IsSharingViolation(error) bool { return false }
