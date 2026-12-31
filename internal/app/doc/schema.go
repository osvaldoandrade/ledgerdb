package doc

import "context"

// DocumentValidator checks a document against its collection's JSON schema
// when the collection enforces one (opt-in per collection, see `collection
// apply --enforce-schema`). It returns the schema version to record in the
// transaction ("" when the collection does not enforce a schema). Violations
// are returned wrapped in ErrSchemaViolation. It reads the collections of
// the repository it is bound to, the one the write services are bound to.
// It is not collection.SchemaValidator, which checks that a schema itself
// compiles.
type DocumentValidator interface {
	ValidateDocument(ctx context.Context, collection string, document []byte) (string, error)
}

// validateDocument runs the optional validator on the document a write is
// about to store: without one, every document passes and no schema version
// is recorded.
//
// Errors: the validator's, as it is (ErrSchemaViolation, wrapped, for a
// document the schema rejects).
// Concurrency: as the validator.
//
// Time: O(1) | Space: O(1), plus the validator's, which reads the
// collection's schema and walks the document.
func validateDocument(ctx context.Context, validator DocumentValidator, collection string, document []byte) (string, error) {
	if validator == nil {
		return "", nil
	}
	return validator.ValidateDocument(ctx, collection, document)
}
