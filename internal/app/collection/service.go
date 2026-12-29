package collection

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Service runs `collection apply` on one repository over its ports.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the store is bound to the same repository, so the
// service only checks that the path is not blank. The validator is optional
// (nil skips the check that a schema compiles).
// Concurrency: the fields are set by NewService and never change, so Apply
// may run from several goroutines at once when the ports allow it.
type Service struct {
	repoPath  string
	store     Store
	validator SchemaValidator
}

// NewService builds a Service bound to the repository at repoPath, over
// store, which must be bound to the same repository, and the optional
// validator of opts.
func NewService(repoPath string, store Store, opts Options) *Service {
	return &Service{repoPath: repoPath, store: store, validator: opts.Validator}
}

// Apply is `collection apply` and every step of a migration: it writes
// schema, a JSON Schema, with indexes, as the definition of collection in
// the repository the service is bound to. The checks run in this order, the
// first failure winning: the collection (trimmed; required, then a valid
// name), the repository path; then the schema, trimmed, is checked to be
// JSON, the validator checks it, and the index specs are normalized.
//
// Guarantees: the store gets the trimmed collection, the schema with only
// the surrounding whitespace removed (the key order and inner spacing are
// the author's, and end up in the repository), and the index specs
// normalized, an empty list when there are none. Nothing is written unless
// every check passed.
// Errors: ErrCollectionRequired, domain.ErrInvalidCollectionName, then
// domain.ErrRepoPathRequired for a blank bound path; ErrSchemaInvalidJSON;
// the validator's error as it is; "index[<i>]: <cause>" from
// NormalizeIndexSpecs; the store's error as it is.
// Concurrency: see Service.
// Why the schema comes as bytes: the CLI reads it from the file --schema
// names, and a migration carries it inline; neither is the use case's I/O.
//
// Time: O(s + x·log x) | Space: O(s + x), plus the ports' costs, where s is
// the size of the schema and x that of the index specs.
func (s *Service) Apply(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	collection, err := CheckName(collection)
	if err != nil {
		return err
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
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

// PolicyService turns the schema enforcement of the collections of one
// repository on or off: `collection apply --enforce-schema`.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the store is bound to the same repository.
// Concurrency: the fields are set by NewPolicyService and never change, so
// SetSchemaEnforcement may run from several goroutines at once when the
// store allows it.
// Why a service of its own: only `collection apply --enforce-schema` needs a
// policy store, so the composition root builds it with one, and the
// migrations, which apply collections, do not have to provide one.
type PolicyService struct {
	repoPath string
	store    PolicyStore
}

// NewPolicyService builds a PolicyService bound to the repository at
// repoPath, over store, which must be bound to the same repository.
func NewPolicyService(repoPath string, store PolicyStore) *PolicyService {
	return &PolicyService{repoPath: repoPath, store: store}
}

// SetSchemaEnforcement turns schema validation of written documents on or off
// for a collection: after the argument checks of Service.Apply, it reads the
// collection's policy from the store, sets EnforceSchema and writes the
// policy back, also when the flag already had that value.
//
// Requires: the collection has a schema. The CLI calls this right after
// Apply wrote one; neither this method nor the store checks it.
// Errors: ErrCollectionRequired, domain.ErrInvalidCollectionName, then
// domain.ErrRepoPathRequired for a blank bound path; the store's errors as
// they are.
// Concurrency: see PolicyService. The read and the write are not atomic: two
// concurrent calls on one collection may lose one of the updates.
//
// Time: O(n) | Space: O(1), plus the store's costs, where n is the length of
// the bound path and the name.
func (s *PolicyService) SetSchemaEnforcement(ctx context.Context, collection string, enforce bool) error {
	collection, err := CheckName(collection)
	if err != nil {
		return err
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return err
	}
	policy, err := s.store.ReadCollectionPolicy(ctx, collection)
	if err != nil {
		return err
	}
	policy.EnforceSchema = enforce
	return s.store.WriteCollectionPolicy(ctx, collection, policy)
}

// CheckName returns the collection name trimmed, once it is a valid name:
// the name rule the document use cases apply too
// (domain.CheckCollectionName), with this package's sentinel for a blank
// name. It is the first check of every use case of the package, which a
// driver that reads input of its own before it calls one (the CLI reads the
// schema file of `collection apply`) makes first too, so that a caller with
// several mistakes sees the one it always saw.
//
// Errors: ErrCollectionRequired for a blank name;
// domain.ErrInvalidCollectionName.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is len(collection).
func CheckName(collection string) (string, error) {
	collection = strings.TrimSpace(collection)
	if err := domain.CheckCollectionName(collection, ErrCollectionRequired); err != nil {
		return "", err
	}
	return collection, nil
}
