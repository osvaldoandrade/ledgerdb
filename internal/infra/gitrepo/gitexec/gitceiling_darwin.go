//go:build darwin

package gitexec

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/unix"
)

// PhysicalCeiling goes before a ceiling that physicalDir named: an empty
// entry in GIT_CEILING_DIRECTORIES tells git that the entries after it hold
// no symbolic link, so git compares them as they are instead of resolving
// each one again. What the kernel itself named may be passed that way.
// Ceiling is its one user in production; it is exported for a test of
// package gitrepo, TestGitLooksForItsRepositoryNoFurtherUp, which pins the
// ceiling of the root of a file system.
const PhysicalCeiling = ":"

// physicalDir returns the path the kernel gives the directory at dir: every
// symbolic link resolved and every name in the letter case the volume
// stores (F_GETPATH). It is the working directory a process started in dir
// reads, since getcwd asks the kernel the same question, so a prefix of it
// is a prefix of what git compares its ceilings with.
//
// Errors: the error of opening dir (it does not exist, is not a directory,
// may not be read) or of the query, as they are.
// Why not filepath.EvalSymlinks: it resolves the links and keeps the names
// as they were typed, and the default volume of macOS ignores their case:
// git, started through /Repo, works in /repo, and a ceiling that says /Repo
// is no prefix of that.
// Why through FcntlFstore: F_GETPATH is fcntl(fd, F_GETPATH, buffer), and
// the fcntl of x/sys that takes a pointer exists only under the names of
// the commands it was written for (FcntlFstore, FcntlFlock). It passes the
// pointer to fcntl(2) as it is, which is all F_GETPATH needs. The system
// call made directly, past the C library, is not an interface macOS keeps.
//
// Time: O(d) | Space: O(1), where d is the depth of dir: three system
// calls.
func physicalDir(dir string) (string, error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	for errors.Is(err, unix.EINTR) {
		fd, err = unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	}
	if err != nil {
		return "", err
	}
	// F_GETPATH fills MAXPATHLEN bytes at most, the path and a zero byte.
	// The empty array before the bytes aligns them as the type the pointer
	// is passed under requires.
	var buf struct {
		_    [0]int64
		path [unix.PathMax]byte
	}
	err = unix.FcntlFstore(uintptr(fd), unix.F_GETPATH, (*unix.Fstore_t)(unsafe.Pointer(&buf)))
	_ = unix.Close(fd)
	if err != nil {
		return "", err
	}
	return unix.ByteSliceToString(buf.path[:]), nil
}
