package collection

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type SchemaSource interface {
	ReadSchema(ctx context.Context, path string) ([]byte, error)
}

type SchemaValidator interface {
	Validate(ctx context.Context, schema []byte) error
}

type Store interface {
	WriteSchema(ctx context.Context, repoPath, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// PolicyStore persists per-collection write policies.
type PolicyStore interface {
	ReadCollectionPolicy(ctx context.Context, repoPath, collection string) (domain.CollectionPolicy, error)
	WriteCollectionPolicy(ctx context.Context, repoPath, collection string, policy domain.CollectionPolicy) error
}
