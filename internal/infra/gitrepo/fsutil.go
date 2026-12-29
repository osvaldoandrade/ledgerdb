package gitrepo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// requireGitDir finds the git directory of repoPath (repoPath itself, or
// its .git) and checks that it is a repository. Maintenance must never fall
// back to git's discovery, which would silently operate on an enclosing
// repository.
//
// Guarantees: the result holds a HEAD file and an objects directory; it is
// resolveGitDir's, spelled as repoPath is.
// Errors: "repository path is required" for a blank path (white space only,
// as strings.TrimSpace defines it); "<repoPath> is not a git repository"
// otherwise. Neither wraps a sentinel: unlike the handle cache's error, the
// last one matches nothing (TestCharacterizationMissingRepositoryErrors).
//
// Time: O(l) | Space: O(l), where l is len(repoPath): three stats.
func requireGitDir(repoPath string) (string, error) {
	if strings.TrimSpace(repoPath) == "" {
		return "", errors.New("repository path is required")
	}
	gitDir := resolveGitDir(repoPath)
	headInfo, headErr := os.Stat(filepath.Join(gitDir, "HEAD"))
	objectsInfo, objectsErr := os.Stat(filepath.Join(gitDir, "objects"))
	if headErr != nil || objectsErr != nil || headInfo.IsDir() || !objectsInfo.IsDir() {
		return "", fmt.Errorf("%s is not a git repository", repoPath)
	}
	return gitDir, nil
}

// isHexString reports whether value is a non-empty run of lower-case hex
// digits, the alphabet git names objects with on disk.
//
// Time: O(n) | Space: O(1), where n is len(value).
func isHexString(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return value != ""
}

// syncDirFull makes the entries of dir durable, device cache included. It is
// platform.SyncDir, the one directory flush of the module (and the fullDir
// of the flush table), under the name the files of the sync call, which
// flush what a fetch and a replay wrote; it goes when they name
// platform.SyncDir themselves.
//
// Errors: the error of opening dir, of the flush (but EINVAL) or of closing
// it, as they are.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func syncDirFull(dir string) error {
	return platform.SyncDir(dir)
}
