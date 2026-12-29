package doc

import (
	"context"
	"errors"
	"fmt"
)

// Errors a caller can match with errors.Is. The CLI prints their texts and
// maps them to exit codes (validation, not found), and the SDK re-exports
// some of them, so the texts never change. The use cases return each one
// itself, unwrapped, unless its comment says otherwise.
//
// The use cases also return sentinels of the domain, each one itself: for
// the caller's arguments domain.ErrCollectionRequired,
// domain.ErrInvalidCollectionName (also the answer of a put into a
// collection named as git names its own directory), domain.ErrDocIDRequired
// and domain.ErrMissingPayload (a put without a document, a patch without
// operations); domain.ErrDocNotFound for a document without a stream, or
// whose stream has no HEAD.
var (
	// ErrDocDeleted: the newest transaction of the document is a tombstone.
	ErrDocDeleted = errors.New("document deleted")
	// ErrPatchUnsupported: a patch service built without a patcher, or a
	// chain that links but cannot be replayed (a patch or a merge with no
	// document before it, a merge without payload, an unknown operation, no
	// patcher to apply the patches). In the second case it is wrapped, with
	// the cause in the text only (see mapChainErr).
	// Why not the index's sentinel of the same text: the CLI reports the
	// index's as invalid input (exit 2) and this one as an internal error
	// (exit 1), a stored chain that cannot be replayed being no mistake of
	// the caller; one sentinel would change an exit code.
	ErrPatchUnsupported = errors.New("patch operations not supported")
	// ErrTxReferenceRequired: a revert names neither a tx id nor a tx hash.
	ErrTxReferenceRequired = errors.New("tx id or tx hash is required")
	// ErrTxReferenceAmbiguous: a revert names both a tx id and a tx hash, or
	// a tx id that two of the transactions the revert read carry (see
	// RevertService.Revert for those it does not read).
	// Why the second case has no sentinel of its own, although the text
	// speaks only of the first: the text cannot change (the CLI prints it),
	// and the use cases return each sentinel itself, which
	// TestCharRevertErrors pins by identity for a repeated tx id; a second
	// value with the same text would tell a caller nothing it can see.
	ErrTxReferenceAmbiguous = errors.New("tx id and tx hash cannot be used together")
	// ErrTxNotFound: no transaction of the stream has the id or the hash a
	// revert names.
	ErrTxNotFound = errors.New("transaction not found")
	// ErrSchemaViolation: the collection enforces a JSON schema and the
	// document violates it. The schema validator returns it wrapped, with
	// the violations in the text.
	ErrSchemaViolation = errors.New("document violates collection schema")
	// ErrInvalidJSON: a document or a patch that is not valid JSON (a syntax
	// error, invalid UTF-8, a duplicate member name). Returned wrapped
	// together with the cause (see invalidInput).
	ErrInvalidJSON = errors.New("invalid JSON")
	// ErrInvalidPatch: a JSON Patch that is malformed or does not apply to
	// the current document, for example a path that does not exist or a
	// failed test operation (RFC 6902). Returned wrapped together with the
	// cause (see invalidInput).
	ErrInvalidPatch = errors.New("invalid patch")
)

// invalidInput marks err, a failure caused by the caller's input, with the
// sentinel kind: "<kind>: <err>", with both kind and err in the chain of
// wrapped errors. A cancelled or expired context is not the caller's
// mistake, so such an err is returned as it is.
//
// Concurrency: pure; safe from any goroutine.
func invalidInput(kind, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", kind, err)
}
