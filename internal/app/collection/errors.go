package collection

import "errors"

// Errors a caller can match with errors.Is. The CLI prints their texts and
// reports them as invalid input, so the texts never change. The use cases
// return each one itself, unwrapped, and all but ErrSchemaInvalidJSON, which
// needs the schema, before any port is called.
var (
	// ErrCollectionRequired: the collection name is empty after trimming.
	ErrCollectionRequired = errors.New("collection name is required")
	// ErrSchemaPathRequired: the schema path is empty after trimming.
	ErrSchemaPathRequired = errors.New("schema path is required")
	// ErrInvalidCollectionName: the collection name is not one portable
	// path component (domain.IsValidCollectionName).
	ErrInvalidCollectionName = errors.New("invalid collection name")
	// ErrSchemaInvalidJSON: the schema, trimmed, is not one valid JSON value
	// (an empty or blank file included).
	ErrSchemaInvalidJSON = errors.New("schema is not valid JSON")
)
