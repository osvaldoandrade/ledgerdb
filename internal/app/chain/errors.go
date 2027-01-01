package chain

import "errors"

// Structural errors: the stored transactions cannot be linked into a chain.
// Each is returned wrapped with what it is about: "decode tx <path>: <cause>",
// "invalid tx <path>: <cause>" (the path is left out when unknown),
// "duplicate tx hash <hash>", "cycle detected at <hash>" and
// "missing tx <hash>". Real SHA-256 links cannot form a cycle; only damaged
// or forged data can.
var (
	ErrDecode        = errors.New("decode tx")
	ErrInvalidTx     = errors.New("invalid tx")
	ErrDuplicateHash = errors.New("duplicate tx hash")
	ErrCycle         = errors.New("cycle detected")
	ErrMissingTx     = errors.New("missing tx")
)

// Damaged returns err, the failure to read a stored transaction outside a
// chain, so that it also matches as (ErrDecode or ErrInvalidTx), with the
// text of err unchanged: a driver then reports the damage and not the
// mistake of a caller that a domain error inside err would name.
//
// Concurrency: pure; safe from any goroutine.
func Damaged(as, err error) error { return damagedError{as: as, err: err} }

// damagedError is the error of Damaged.
type damagedError struct{ as, err error }

// Error returns the text of the cause alone.
func (e damagedError) Error() string { return e.err.Error() }

// Unwrap returns the class of the damage and its cause.
func (e damagedError) Unwrap() []error { return []error{e.as, e.err} }

// Lookup errors: what Load reports about a stream, unwrapped.
var (
	// ErrStreamNotFound reports a stream without HEAD.
	ErrStreamNotFound = errors.New("stream not found")
	// ErrNoTxs reports a stream whose HEAD exists but holds no tx file, and
	// an empty chain given to Rehydrate or Replay.
	ErrNoTxs = errors.New("no tx blobs found")
	// ErrWalkUnsupported is the answer of a StreamWalker that cannot walk
	// lazily: it delivered nothing, and every reader that walks then reads
	// the whole stream instead, by the one rule of Follow.Linked. No
	// production store returns it: every store walks (StreamStore). It
	// stays because the tests' stores return it, and the full read they pin
	// is the one a walk that cannot link the chain takes.
	ErrWalkUnsupported = errors.New("lazy stream walk not supported")
)

// Replay errors: the chain links but cannot be turned into a document.
// ErrPatcherRequired is returned unwrapped; the others name the transaction
// at fault when its hash is known (see replayErr). No composition root
// replays without a patcher, so only the tests reach ErrPatcherRequired; it
// stays because they pin it and the texts the document use cases build on
// it.
var (
	ErrPatcherRequired  = errors.New("patcher not configured")
	ErrPatchWithoutBase = errors.New("patch without base document")
	ErrMergeWithoutBase = errors.New("merge patch without base document")
	ErrPatchAfterDelete = errors.New("patch applied to a deleted document")
)

// IsStructural reports whether err means the chain itself is malformed: a
// duplicate, a cycle or a dangling parent, bare or wrapped. IssueOf uses it
// to tell a "chain_invalid" issue from a "tx_read" one.
//
// Concurrency: pure; safe from any goroutine.
func IsStructural(err error) bool {
	return errors.Is(err, ErrDuplicateHash) || errors.Is(err, ErrCycle) || errors.Is(err, ErrMissingTx)
}
