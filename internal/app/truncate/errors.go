package truncate

import "errors"

// The errors of the package a caller can match with errors.Is. The CLI maps
// each one to an exit code (invalid input) and prints its text, so both are
// behaviour.
var (
	// ErrTruncateThresholdRequired is returned when --before is empty.
	ErrTruncateThresholdRequired = errors.New("truncate threshold is required (--before)")

	// ErrTruncateConfirmation is returned when truncate is invoked without
	// --yes and outside of dry-run mode.
	ErrTruncateConfirmation = errors.New("truncate records a plan and safety branches (no data is removed); pass --yes to confirm or --dry-run to preview")

	// ErrInvalidThreshold is returned when --before cannot be parsed, and
	// also for an invalid collection name
	// (TestTruncatePlansOneCollectionInPathOrder pins it).
	ErrInvalidThreshold = errors.New("invalid truncate threshold")
)
