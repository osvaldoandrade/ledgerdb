package migrate

import "errors"

// Errors a caller can match with errors.Is; each comes wrapped with the
// name or number it is about ("<sentinel>: <name>").
var (
	// ErrInvalidMigrationName is returned when a migration filename does
	// not match NNNN_slug.json.
	ErrInvalidMigrationName = errors.New("invalid migration filename (expected NNNN_slug.json)")
	// ErrTargetNotFound is returned when --target references an unknown
	// migration number.
	ErrTargetNotFound = errors.New("target migration not found")
	// ErrAppliedMissing is returned when a previously-applied migration is
	// missing on disk.
	ErrAppliedMissing = errors.New("applied migration missing from migrations directory")
)
