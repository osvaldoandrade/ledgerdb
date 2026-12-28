package collection

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Service runs the collection use cases of one repository over its ports.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the stores are bound to the same repository, so the
// service only checks that it is not blank. The store and the schema source
// are required by Apply; the validator is optional (nil skips the check that
// a schema compiles).
// Concurrency: the fields are set by NewService and never change, so the
// methods may run from several goroutines at once when the ports allow it.
type Service struct {
	repoPath  string
	store     Store
	source    SchemaSource
	validator SchemaValidator
}

// NewService builds a Service bound to the repository at repoPath, over its
// ports; store must be bound to the same repository, and validator may be
// nil.
func NewService(repoPath string, store Store, source SchemaSource, validator SchemaValidator) *Service {
	return &Service{
		repoPath:  repoPath,
		store:     store,
		source:    source,
		validator: validator,
	}
}

// Apply is `collection apply`: it reads the JSON Schema at schemaPath and
// writes it, with indexes, as the definition of collection in the
// repository the service is bound to. The checks run in this order, the
// first failure winning: the collection (trimmed; required, then a valid
// name), the schema path (trimmed; required), the repository path; then the
// schema is read from the trimmed schema path (the source resolves it),
// trimmed and checked to be JSON, the validator checks it, and the index
// specs are normalized.
//
// Guarantees: the store gets the trimmed collection, the schema with only
// the surrounding whitespace removed (the key order and inner spacing are
// the author's, and end up in the repository), and the index specs
// normalized, an empty list when there are none. Nothing is written unless
// every check passed.
// Errors: ErrCollectionRequired, ErrInvalidCollectionName,
// ErrSchemaPathRequired, then domain.ErrRepoPathRequired for a blank bound
// path; the schema source's error as it is ("resolve schema path: <cause>"
// from the file system adapter among them); ErrSchemaInvalidJSON; the
// validator's error as it is; "index[<i>]: <cause>" from
// NormalizeIndexSpecs; the store's error as it is.
// Concurrency: see Service.
//
// Time: O(s + x·log x) | Space: O(s + x), plus the ports' costs, where s is
// the size of the schema and of the paths, and x that of the index specs.
func (s *Service) Apply(ctx context.Context, collection, schemaPath string, indexes []domain.IndexSpec) error {
	collection, err := checkCollection(collection)
	if err != nil {
		return err
	}
	schemaPath = strings.TrimSpace(schemaPath)
	if schemaPath == "" {
		return ErrSchemaPathRequired
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return err
	}

	schema, err := s.source.ReadSchema(ctx, schemaPath)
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
	return s.store.WriteSchema(ctx, collection, schema, normalized)
}

// SetSchemaEnforcement turns schema validation of written documents on or off
// for a collection: after the argument checks of Apply (without a schema
// path), it reads the collection's policy from store, sets EnforceSchema
// and writes the policy back, also when the flag already had that value.
//
// Requires: the collection has a schema. The CLI calls this right after
// Apply wrote one; neither this method nor the store checks it. store is
// bound to the repository the service is bound to.
// Errors: ErrCollectionRequired, ErrInvalidCollectionName, then
// domain.ErrRepoPathRequired for a blank bound path; the store's errors as
// they are.
// Concurrency: see Service. The read and the write are not atomic: two
// concurrent calls on one collection may lose one of the updates.
// Why the store is an argument: only `collection apply --enforce-schema`
// needs a policy store; the other users of NewService, the migrations, do
// not have to provide one.
//
// Time: O(n) | Space: O(1), plus the store's costs, where n is the length of
// the bound path and the name.
func (s *Service) SetSchemaEnforcement(ctx context.Context, store PolicyStore, collection string, enforce bool) error {
	collection, err := checkCollection(collection)
	if err != nil {
		return err
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return err
	}
	policy, err := store.ReadCollectionPolicy(ctx, collection)
	if err != nil {
		return err
	}
	policy.EnforceSchema = enforce
	return store.WriteCollectionPolicy(ctx, collection, policy)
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
