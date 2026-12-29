package collection

import "errors"

// Errors a caller can match with errors.Is. The CLI prints their texts and
// reports them as invalid input, so the texts never change. The use cases
// return each one itself, unwrapped, and all but ErrSchemaInvalidJSON, which
// needs the schema, before any port is called. The use cases also return
// domain.ErrInvalidCollectionName, itself, for a name that is not one
// portable path component.
var (
	// ErrCollectionRequired: the collection name is empty after trimming.
	ErrCollectionRequired = errors.New("collection name is required")
	// ErrSchemaPathRequired: the schema path is empty after trimming. The
	// drivers that read the schema from a path (the CLI's `collection
	// apply`) return it, after CheckName and before they read anything;
	// Service.Apply takes the schema itself.
	ErrSchemaPathRequired = errors.New("schema path is required")
	// ErrSchemaInvalidJSON: the schema, trimmed, is not one valid JSON value
	// (an empty or blank file included).
	ErrSchemaInvalidJSON = errors.New("schema is not valid JSON")
)
