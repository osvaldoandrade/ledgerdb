package inspect

import "errors"

// The errors of `ledgerdb inspect blob`, returned unwrapped; the CLI matches
// them by identity to choose its exit code.
var (
	// ErrHashRequired reports a blank object id. InspectBlob returns it
	// before reading anything; the CLI reports invalid input.
	ErrHashRequired = errors.New("hash is required")
	// ErrInvalidHash reports an object id that is not 40 hexadecimal digits.
	// InspectBlob and the git adapter return it; the CLI reports invalid
	// input.
	ErrInvalidHash = errors.New("invalid git object hash")
	// ErrBlobNotFound reports a well-formed object id that names no blob of
	// the repository. The git adapter returns it through BlobReader; the CLI
	// reports it as not found.
	ErrBlobNotFound = errors.New("blob not found")
)
