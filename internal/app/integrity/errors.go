package integrity

import "errors"

// The errors of Verify a caller can match with errors.Is.
var (
	// ErrBaseCommitNotFound reports a Since commit that cannot be resolved.
	// The CLI reports it as a usage error; an incremental verify recovers
	// from it by verifying everything.
	ErrBaseCommitNotFound = errors.New("base commit not found")
	// ErrIncrementalUnsupported reports a store that cannot select the
	// streams changed since a commit, or keep the verified refs, returned as
	// it is or wrapped by Verify. No production store returns it: the git
	// store scans and keeps refs. It stays because the tests' adapter of a
	// plain store returns it, and TestVerifyOptionValidation pins it.
	ErrIncrementalUnsupported = errors.New("store does not support incremental verification")
	// ErrConflictingOptions reports Incremental combined with Since.
	ErrConflictingOptions = errors.New("incremental and since cannot be combined")
	// ErrWorkerPanic reports that verifying a stream panicked: a defect of
	// this program or of a codec, never the state of the repository. Verify
	// returns it wrapped, followed by the stream, the value of the panic
	// (which errors.Is and errors.As reach when it is an error) and the
	// stack of the worker, instead of letting the panic end the process.
	ErrWorkerPanic = errors.New("verify worker panicked")
)
