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
var (
	// ErrCollectionRequired: the collection name is empty after trimming.
	ErrCollectionRequired = errors.New("collection is required")
	// ErrInvalidCollection: the collection name is not one portable path
	// component (domain.IsValidCollectionName).
	ErrInvalidCollection = errors.New("invalid collection name")
	// ErrDocIDRequired: the document id is empty after trimming.
	ErrDocIDRequired = errors.New("doc id is required")
	// ErrPayloadRequired: a put without a document, or a patch without
	// operations.
	ErrPayloadRequired = errors.New("payload is required")
	// ErrDocNotFound: the document has no stream, or its stream has no HEAD.
	// The stores return it too, for a stream or a file that does not exist.
	ErrDocNotFound = errors.New("document not found")
	// ErrDocDeleted: the newest transaction of the document is a tombstone.
	ErrDocDeleted = errors.New("document deleted")
	// ErrPatchUnsupported: a patch service built without a patcher, or a
	// chain that links but cannot be replayed (a patch or a merge with no
	// document before it, a merge without payload, an unknown operation, no
	// patcher to apply the patches). In the second case it is wrapped, with
	// the cause in the text only (see mapChainErr).
	ErrPatchUnsupported = errors.New("patch operations not supported")
	// ErrTxReferenceRequired: a revert names neither a tx id nor a tx hash.
	ErrTxReferenceRequired = errors.New("tx id or tx hash is required")
	// ErrTxReferenceAmbiguous: a revert names both a tx id and a tx hash, or
	// a tx id that two transactions of the stream carry.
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
