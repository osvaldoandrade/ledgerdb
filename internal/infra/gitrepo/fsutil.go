package gitrepo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// requireGitDir finds the git directory of repoPath (repoPath itself, or
// its .git) and checks that it is a repository. Maintenance must never fall
// back to git's discovery, which would silently operate on an enclosing
// repository.
//
// Guarantees: the result holds a HEAD file and an objects directory; it is
// objstore.ResolveGitDir's, spelled as repoPath is.
// Errors: one for a blank path (white space only, as strings.TrimSpace
// defines it) and one, which names repoPath, for a path that holds no
// repository. Neither wraps a sentinel: unlike the handle cache's error, the
// last one matches nothing (TestCharacterizationMissingRepositoryErrors
// pins both texts).
//
// Time: O(l) | Space: O(l), where l is len(repoPath): three stats.
func requireGitDir(repoPath string) (string, error) {
	if strings.TrimSpace(repoPath) == "" {
		return "", errors.New("repository path is required")
	}
	gitDir := objstore.ResolveGitDir(repoPath)
	headInfo, headErr := os.Stat(filepath.Join(gitDir, "HEAD"))
	objectsInfo, objectsErr := os.Stat(filepath.Join(gitDir, "objects"))
	if headErr != nil || objectsErr != nil || headInfo.IsDir() || !objectsInfo.IsDir() {
		return "", fmt.Errorf("%s is not a git repository", repoPath)
	}
	return gitDir, nil
}
