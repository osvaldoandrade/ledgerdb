package gitrepo

import "path/filepath"

// gitCeiling returns the variable that keeps the discovery of a git started
// in dir from leaving it: GIT_CEILING_DIRECTORIES with the parent of dir,
// the directory git may not climb into. Git then looks for a repository in
// dir and nowhere else.
//
// Requires: dir is absolute.
// Guarantees: the parent is that of dir as the kernel names it
// (physicalDir), because git compares the ceiling, as text, with its own
// working directory, which the kernel names: the parent of a symbolic link
// is not the parent of the directory the link leads to, and on a volume
// that ignores letter case a path typed in another case is not the text
// git sees. A ceiling the kernel named is marked as needing no resolution
// of its own (physicalCeiling). For the root of a file system the ceiling
// is the root itself, above which there is nothing to find. When dir
// cannot be asked about (it does not exist, and git fails there too, or it
// may not be opened), the parent is that of dir as given, whose links git
// resolves itself.
// A ceiling is one entry of a list and git has no way to quote the
// separator: a parent whose path contains it (":" on POSIX) gives no
// ceiling, and git then climbs from a directory that is not a repository,
// as it did before there was one.
//
// Time: O(d) | Space: O(d), where d is the length of dir: a few system
// calls (see physicalDir).
func gitCeiling(dir string) string {
	physical, err := physicalDir(dir)
	if err != nil {
		return "GIT_CEILING_DIRECTORIES=" + filepath.Dir(dir)
	}
	return "GIT_CEILING_DIRECTORIES=" + physicalCeiling + filepath.Dir(physical)
}
