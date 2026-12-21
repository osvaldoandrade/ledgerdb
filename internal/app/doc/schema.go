package doc

import "context"

// SchemaValidator checks a document against its collection's JSON schema when
// the collection enforces one (opt-in per collection, see `collection apply
// --enforce-schema`). It returns the schema version to record in the
// transaction ("" when the collection does not enforce a schema). Violations
// are returned wrapped in ErrSchemaViolation.
type SchemaValidator interface {
	ValidateDocument(ctx context.Context, repoPath, collection string, document []byte) (string, error)
}

// validateDocument runs the optional validator.
func validateDocument(ctx context.Context, validator SchemaValidator, repoPath, collection string, document []byte) (string, error) {
	if validator == nil {
		return "", nil
	}
	return validator.ValidateDocument(ctx, repoPath, collection, document)
}
