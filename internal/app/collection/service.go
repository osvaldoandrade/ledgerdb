package collection

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type Service struct {
	store     Store
	source    SchemaSource
	validator SchemaValidator
}

func NewService(store Store, source SchemaSource, validator SchemaValidator) *Service {
	return &Service{
		store:     store,
		source:    source,
		validator: validator,
	}
}

func (s *Service) Apply(ctx context.Context, repoPath, collection, schemaPath string, indexes []domain.IndexSpec) error {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return ErrInvalidCollectionName
	}

	schemaPath = strings.TrimSpace(schemaPath)
	if schemaPath == "" {
		return ErrSchemaPathRequired
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return err
	}

	absSchemaPath, err := filepath.Abs(schemaPath)
	if err != nil {
		return fmt.Errorf("resolve schema path: %w", err)
	}

	schema, err := s.source.ReadSchema(ctx, absSchemaPath)
	if err != nil {
		return err
	}

	schema = bytes.TrimSpace(schema)
	if len(schema) == 0 || !json.Valid(schema) {
		return ErrSchemaInvalidJSON
	}

	if s.validator != nil {
		if err := s.validator.Validate(ctx, schema); err != nil {
			return err
		}
	}

	normalized, err := NormalizeIndexSpecs(indexes)
	if err != nil {
		return err
	}

	return s.store.WriteSchema(ctx, absRepoPath, collection, schema, normalized)
}

// SetSchemaEnforcement turns schema validation of written documents on or off
// for a collection. The collection must already have a schema.
func (s *Service) SetSchemaEnforcement(ctx context.Context, store PolicyStore, repoPath, collection string, enforce bool) error {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return ErrInvalidCollectionName
	}
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return err
	}
	policy, err := store.ReadCollectionPolicy(ctx, absRepoPath, collection)
	if err != nil {
		return err
	}
	policy.EnforceSchema = enforce
	return store.WriteCollectionPolicy(ctx, absRepoPath, collection, policy)
}
