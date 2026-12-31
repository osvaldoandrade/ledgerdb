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

// The errors of `schema scaffold` a caller can match with errors.Is. Both
// are validation errors to the CLI, returned wrapped with what was refused;
// their texts never change.
var (
	// ErrScaffoldFileExists: the target file exists and --force was not
	// given. The driver that writes the schema to a file returns it;
	// ScaffoldSchema writes nothing.
	ErrScaffoldFileExists = errors.New("scaffold file already exists")
	// ErrInvalidScaffoldName: the collection name is blank or not one a
	// collection may have (domain.IsValidCollectionName).
	ErrInvalidScaffoldName = errors.New("invalid scaffold collection name")
)
