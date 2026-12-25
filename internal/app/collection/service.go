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

// Service runs the collection use cases over its ports.
//
// Invariants: the store and the schema source are required by Apply; the
// validator is optional (nil skips the check that a schema compiles).
// Concurrency: the fields are set by NewService and never change, so the
// methods may run from several goroutines at once when the ports allow it.
type Service struct {
	store     Store
	source    SchemaSource
	validator SchemaValidator
}

// NewService builds a Service over its ports; validator may be nil.
func NewService(store Store, source SchemaSource, validator SchemaValidator) *Service {
	return &Service{
		store:     store,
		source:    source,
		validator: validator,
	}
}

// Apply is `collection apply`: it reads the JSON Schema at schemaPath and
// writes it, with indexes, as the definition of collection in the
// repository at repoPath. The checks run in this order, the first failure
// winning: the collection (trimmed; required, then a valid name), the
// schema path (trimmed; required), the repository path; then the schema is
// read from the absolute schema path, trimmed and checked to be JSON, the
// validator checks it, and the index specs are normalized.
//
// Guarantees: the store gets the absolute repository path, the trimmed
// collection, the schema with only the surrounding whitespace removed (the
// key order and inner spacing are the author's, and end up in the
// repository), and the index specs normalized, an empty list when there are
// none. Nothing is written unless every check passed.
// Errors: ErrCollectionRequired, ErrInvalidCollectionName,
// ErrSchemaPathRequired, then paths.ErrRepoPathRequired or the error
// resolving a relative path; the schema source's error as it is;
// ErrSchemaInvalidJSON; the validator's error as it is; "index[<i>]:
// <cause>" from NormalizeIndexSpecs; the store's error as it is.
// Concurrency: see Service.
//
// Time: O(s + x·log x) | Space: O(s + x), plus the ports' costs, where s is
// the size of the schema and of the paths, and x that of the index specs.
func (s *Service) Apply(ctx context.Context, repoPath, collection, schemaPath string, indexes []domain.IndexSpec) error {
	collection, err := checkCollection(collection)
	if err != nil {
		return err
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
	// json.Valid also refuses an empty schema.
	if schema = bytes.TrimSpace(schema); !json.Valid(schema) {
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
// for a collection: after the argument checks of Apply (without a schema
// path), it reads the collection's policy from store, sets EnforceSchema
// and writes the policy back, also when the flag already had that value.
//
// Requires: the collection has a schema. The CLI calls this right after
// Apply wrote one; neither this method nor the store checks it.
// Errors: ErrCollectionRequired, ErrInvalidCollectionName, then
// paths.ErrRepoPathRequired or the error resolving a relative path; the
// store's errors as they are.
// Concurrency: see Service. The read and the write are not atomic: two
// concurrent calls on one collection may lose one of the updates.
// Why the store is an argument: only `collection apply --enforce-schema`
// needs a policy store; the other users of NewService, the migrations, do
// not have to provide one.
//
// Time: O(n) | Space: O(n), plus the store's costs, where n is the length of
// the paths and the name.
func (s *Service) SetSchemaEnforcement(ctx context.Context, store PolicyStore, repoPath, collection string, enforce bool) error {
	collection, err := checkCollection(collection)
	if err != nil {
		return err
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

// checkCollection returns the collection name trimmed, once it is a valid
// name (domain.IsValidCollectionName).
//
// Errors: ErrCollectionRequired for a blank name; ErrInvalidCollectionName.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is len(collection).
func checkCollection(collection string) (string, error) {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return "", ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return "", ErrInvalidCollectionName
	}
	return collection, nil
}
