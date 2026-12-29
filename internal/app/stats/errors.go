package stats

import "errors"

// The errors DiffService.Diff returns itself, unwrapped and before the store
// is reached. The CLI matches them with errors.Is to report invalid input
// (exit 2) and prints their texts, which never change.
var (
	// ErrRefRequired reports a ref that is empty once trimmed. Diff checks
	// both refs first, before the limit and the repository path.
	ErrRefRequired = errors.New("ref is required")
	// ErrInvalidLimit reports a negative DiffOptions.Limit; zero is valid
	// and means no limit, as the text says.
	ErrInvalidLimit = errors.New("limit must be >= 0")
)
