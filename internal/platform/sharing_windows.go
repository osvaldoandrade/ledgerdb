//go:build windows

package platform

// IsSharingViolation reports whether err is how Windows refuses an operation
// on a file that another handle keeps open: heldOpen, which says which
// errors those are and why, asked for Windows.
//
// Time: see heldOpen.
func IsSharingViolation(err error) bool { return heldOpen("windows", err) }
