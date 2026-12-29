package collection

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of Service and PolicyService. internal/infra/schema validates a
// schema, and the git adapter (internal/infra/gitrepo) stores the definition
// and the policy, in the repository its store is bound to (the service's).
// Their errors reach the caller as they are.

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

// Options are the optional ports of Service.
type Options struct {
	// Validator checks that a schema compiles before it is stored; nil
	// skips the check, and any JSON value is stored as it is. Every
	// composition root sets it; the characterization tests pin what a
	// service without one does.
	Validator SchemaValidator
}
