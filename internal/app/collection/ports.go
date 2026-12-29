package collection

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of Service. internal/infra/filesystem reads the schema file,
// internal/infra/schema validates it, and the git adapter
// (internal/infra/gitrepo) stores the definition and the policy, in the
// repository its store is bound to (the service's). Their errors reach the
// caller as they are.

// SchemaSource reads the JSON Schema file a caller names.
type SchemaSource interface {
	// ReadSchema returns the bytes of the file at path exactly as they are:
	// the service trims and checks them. path is the trimmed, non-empty path
	// the caller gave, relative to the working directory or absolute; the
	// source resolves it (the file system adapter fails with "resolve schema
	// path: <cause>" when it cannot), since that is I/O.
	ReadSchema(ctx context.Context, path string) ([]byte, error)
}

// SchemaValidator checks that a schema is a JSON Schema the document
// validation can compile.
type SchemaValidator interface {
	Validate(ctx context.Context, schema []byte) error
}

// Store writes the definition of a collection of the repository it is bound
// to.
type Store interface {
	// WriteSchema stores schema, byte for byte, as the collection's schema,
	// and indexes as its index specs (none removes them).
	WriteSchema(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// PolicyStore persists the per-collection write policies of the repository
// it is bound to.
type PolicyStore interface {
	// ReadCollectionPolicy returns the collection's policy; the zero policy
	// when it has none.
	ReadCollectionPolicy(ctx context.Context, collection string) (domain.CollectionPolicy, error)
	WriteCollectionPolicy(ctx context.Context, collection string, policy domain.CollectionPolicy) error
}
