package doc

import (
	"context"
	"errors"
	"fmt"
)

var ErrCollectionRequired = errors.New("collection is required")
var ErrInvalidCollection = errors.New("invalid collection name")
var ErrDocIDRequired = errors.New("doc id is required")
var ErrPayloadRequired = errors.New("payload is required")
var ErrDocNotFound = errors.New("document not found")
var ErrDocDeleted = errors.New("document deleted")
var ErrPatchUnsupported = errors.New("patch operations not supported")
var ErrTxReferenceRequired = errors.New("tx id or tx hash is required")
var ErrTxReferenceAmbiguous = errors.New("tx id and tx hash cannot be used together")
var ErrTxNotFound = errors.New("transaction not found")

// ErrSchemaViolation reports a document rejected by its collection schema
// (only for collections that enforce one).
var ErrSchemaViolation = errors.New("document violates collection schema")

// ErrInvalidJSON reports a document payload or a patch that is not valid
// JSON (a syntax error, invalid UTF-8, a duplicate member name).
var ErrInvalidJSON = errors.New("invalid JSON")

// ErrInvalidPatch reports a JSON Patch that is malformed or does not apply to
// the current document, for example a path that does not exist or a failed
// test operation (RFC 6902).
var ErrInvalidPatch = errors.New("invalid patch")

// invalidInput marks err, caused by the caller's input, with the sentinel
// kind. A cancelled or expired context is returned as it is.
func invalidInput(kind, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", kind, err)
}
