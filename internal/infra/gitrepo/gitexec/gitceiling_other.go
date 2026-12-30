//go:build !darwin

package gitexec

import "path/filepath"

// PhysicalCeiling goes before a ceiling that physicalDir named. Nothing
// here: git resolves the entry itself, as it does any ceiling, which costs
// it one walk of the path and asks nothing of how this package spells one.
// Exported for the tests of package gitrepo that run git through a store
// and say which ceiling they expect; Ceiling is its one user in production.
const PhysicalCeiling = ""

// physicalDir returns dir with its symbolic links resolved, the directory a
// process started in dir works in: its parent is the ceiling of a git
// started there (Ceiling). On Windows the names also come back in the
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
