//go:build !darwin

package gitrepo

import "path/filepath"

// physicalCeiling goes before a ceiling that physicalDir named. Nothing
// here: git resolves the entry itself, as it does any ceiling, which costs
// it one walk of the path and asks nothing of how this package spells one.
const physicalCeiling = ""

// physicalDir returns dir with its symbolic links resolved, the directory a
// process started in dir works in: its parent is the ceiling of a git
// started there (gitCeiling). On Windows the names also come back in the
// letter case the volume stores.
//
// Errors: those of filepath.EvalSymlinks, as they are: dir does not exist,
// or a link in it leads nowhere.
//
// Time: O(d) | Space: O(d), where d is the depth of dir: one lstat for each
// element, and one readlink for each link.
func physicalDir(dir string) (string, error) {
	return filepath.EvalSymlinks(dir)
}
