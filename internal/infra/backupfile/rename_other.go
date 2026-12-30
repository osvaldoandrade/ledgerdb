//go:build !windows

package backupfile

// renameNew renames oldPath to newPath for the publish of a restore to a
// target that did not exist. Outside Windows it is rename: the operating
// system itself refuses to put a directory where a file is, or a directory
// with entries, and replaces only an empty directory (see Files.Publish).
//
// Errors: those of rename.
//
// Time: O(1) | Space: O(1): one system call.
func renameNew(oldPath, newPath string) error {
	return rename(oldPath, newPath)
}
