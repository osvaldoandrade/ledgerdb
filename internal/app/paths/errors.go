package paths

import "errors"

// ErrRepoPathRequired reports a blank repository path. NormalizeRepoPath
// returns it unwrapped, every use case passes it on, and the CLI matches it
// with errors.Is to report invalid input ("repo path is required").
var ErrRepoPathRequired = errors.New("repo path is required")
