package paths

import (
	"fmt"
	"path/filepath"
	"strings"
)

// NormalizeRepoPath turns the repository path a caller gave into the
// absolute, cleaned path the adapters use: surrounding white space (Unicode
// spaces included) is trimmed, a relative path is resolved against the
// working directory of the process, and "." and "..", doubled and trailing
// separators are resolved as text.
//
// Guarantees: an absolute path, or "" with an error. Nothing is expanded
// ("~" and "$HOME" are plain names), the path need not exist, and a symbolic
// link is kept, not resolved: the result is used as text further on (the git
// adapter keys its cache of open repositories on it, the SDK puts the
// default sidecar next to it).
// Errors: ErrRepoPathRequired itself for a blank path; otherwise
// "resolve repo path: <cause>", wrapping the failure to name the working
// directory, which only a relative path needs.
// Concurrency: safe from any goroutine, as long as the process does not
// change its working directory meanwhile.
// Why no context: the only I/O is naming the working directory for a
// relative path, a short local system call that a context could not
// interrupt.
//
// Time: O(n) | Space: O(n), where n is len(path) plus the length of the
// working directory.
func NormalizeRepoPath(path string) (string, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", ErrRepoPathRequired
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve repo path: %w", err)
	}
	return absPath, nil
}
