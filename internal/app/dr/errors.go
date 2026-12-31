package dr

import "errors"

// The errors of the package a caller can match with errors.Is. The CLI maps
// each one to an exit code and prints its text, so both are behaviour.
var (
	// ErrInvalidBackup is returned when a backup tarball fails structural or
	// checksum validation, or when restore is given no input path. The reason
	// follows the sentinel's text; nothing has been written to the target.
	ErrInvalidBackup = errors.New("invalid backup archive")

	// ErrIntegrityFailed is returned when the post-restore integrity verify
	// reports any issues; the result returned beside it lists them.
	ErrIntegrityFailed = errors.New("restored repository failed integrity verification")

	// ErrSidecarPathRequired is returned when a sidecar is requested without
	// the path of the SQLite database to snapshot. Its text names the CLI
	// flag although the use case knows no flag: the text is what scripts
	// read, so it stays as the first release worded it.
	ErrSidecarPathRequired = errors.New("including the sidecar requires its path (--sidecar-path)")
)
