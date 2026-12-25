package collection

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of Service. internal/infra/filesystem reads the schema file,
// internal/infra/schema validates it, and the git adapter
// (internal/infra/gitrepo) stores the definition and the policy. Their
// errors reach the caller as they are.

// SchemaSource reads the JSON Schema file a caller names.
type SchemaSource interface {
	// ReadSchema returns the bytes of the file at path, an absolute path,
	// exactly as they are: the service trims and checks them.
	ReadSchema(ctx context.Context, path string) ([]byte, error)
}

// SchemaValidator checks that a schema is a JSON Schema the document
// validation can compile.
type SchemaValidator interface {
	Validate(ctx context.Context, schema []byte) error
}

// Store writes the definition of a collection.
type Store interface {
	// WriteSchema stores schema, byte for byte, as the collection's schema,
	// and indexes as its index specs (none removes them), in the repository
	// at repoPath, an absolute path.
	WriteSchema(ctx context.Context, repoPath, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// PolicyStore persists per-collection write policies.
type PolicyStore interface {
	// ReadCollectionPolicy returns the collection's policy; the zero policy
	// when it has none.
	ReadCollectionPolicy(ctx context.Context, repoPath, collection string) (domain.CollectionPolicy, error)
	WriteCollectionPolicy(ctx context.Context, repoPath, collection string, policy domain.CollectionPolicy) error
}
