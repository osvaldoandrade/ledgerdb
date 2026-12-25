package maintenance

import "errors"

// Errors a caller can match with errors.Is. The CLI prints their texts and
// maps them to exit codes, so the texts never change.
var (
	// ErrInvalidThreshold rejects a snapshot threshold below one. Every read
	// replays at least the head, so a threshold of zero would snapshot every
	// stream again on every run.
	ErrInvalidThreshold = errors.New("threshold must be greater than zero")
	// ErrInvalidMax rejects a negative snapshot limit; zero means no limit.
	ErrInvalidMax = errors.New("max must be zero or greater")
	// ErrFsckFailed reports that the connectivity check of a maintenance run
	// found problems. RunService.Run returns it followed by git's output when
	// there is any, and the run result still carries the whole report.
	ErrFsckFailed = errors.New("git fsck reported problems")
)
