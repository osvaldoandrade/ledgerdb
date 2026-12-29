package collection

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Unit tests of Service.Apply, which takes the schema as bytes. The check of
// the schema path went to the CLI with the reading of the file, and
// TestServiceRequiresSchemaPath with it, to internal/cli/cmd_collection_test.go.

// fakeCollectionStore is a Store that keeps the collection, the schema and
// the index specs of the last write and returns the scripted error;
// charStore of characterization_test.go records every write instead.
type fakeCollectionStore struct {
	collection string
	schema     []byte
	indexes    []domain.IndexSpec
	err        error
}

// WriteSchema keeps the call's collection, schema and indexes, and returns
// err.
func (f *fakeCollectionStore) WriteSchema(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	f.collection = collection
	f.schema = schema
	f.indexes = indexes
	return f.err
}

// fakeSchemaValidator is a SchemaValidator that answers every schema with
// the scripted error.
type fakeSchemaValidator struct {
	err error
}

// Validate returns err.
func (f fakeSchemaValidator) Validate(ctx context.Context, schema []byte) error {
	return f.err
}

// TestServiceRequiresName checks that a blank collection name is
// ErrCollectionRequired, before the schema is looked at: it is empty here,
// which the JSON check would refuse.
func TestServiceRequiresName(t *testing.T) {
	service := NewService("repo", &fakeCollectionStore{}, Options{Validator: fakeSchemaValidator{}})
	err := service.Apply(context.Background(), " ", nil, nil)
	if !errors.Is(err, ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestServiceRejectsInvalidName checks that a name that is not one path
// component, users/../etc here, is domain.ErrInvalidCollectionName: the
// name becomes a directory under collections/, which it must not escape.
// The schema is empty, as in TestServiceRequiresName.
func TestServiceRejectsInvalidName(t *testing.T) {
	service := NewService("repo", &fakeCollectionStore{}, Options{Validator: fakeSchemaValidator{}})
	err := service.Apply(context.Background(), "users/../etc", nil, nil)
	if !errors.Is(err, domain.ErrInvalidCollectionName) {
		t.Fatalf("expected ErrInvalidCollectionName, got %v", err)
	}
}

// TestServiceValidatesJSON checks that a schema that is not JSON is
// ErrSchemaInvalidJSON.
func TestServiceValidatesJSON(t *testing.T) {
	service := NewService("repo", &fakeCollectionStore{}, Options{Validator: fakeSchemaValidator{}})
	err := service.Apply(context.Background(), "users", []byte("{"), nil)
	if !errors.Is(err, ErrSchemaInvalidJSON) {
		t.Fatalf("expected ErrSchemaInvalidJSON, got %v", err)
	}
}

// TestServiceNormalizesIndexes checks that Apply stores the specs
// normalized: a blank name derived from the field, the second spec of a
// name dropped, and the list sorted by name.
func TestServiceNormalizesIndexes(t *testing.T) {
	store := &fakeCollectionStore{}
	service := NewService("repo", store, Options{Validator: fakeSchemaValidator{}})
	err := service.Apply(context.Background(), "users", []byte(`{"type":"object"}`), []domain.IndexSpec{
		{Name: " ", Fields: []string{"email"}},
		{Name: "role", Fields: []string{"role"}},
		{Name: "email", Fields: []string{"email"}},
	})
	if err != nil {
		t.Fatalf("Apply returned error: %v", err)
	}

	expected := []domain.IndexSpec{
		{Name: "email", Fields: []string{"email"}},
		{Name: "role", Fields: []string{"role"}},
	}
	if !reflect.DeepEqual(store.indexes, expected) {
		t.Fatalf("expected %v, got %v", expected, store.indexes)
	}
}

// TestServiceAcceptsCompositeUnique checks that a unique spec and a
// composite spec reach the store as given.
func TestServiceAcceptsCompositeUnique(t *testing.T) {
	store := &fakeCollectionStore{}
	service := NewService("repo", store, Options{Validator: fakeSchemaValidator{}})
	err := service.Apply(context.Background(), "users", []byte(`{"type":"object"}`), []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org_status", Fields: []string{"org_id", "status"}},
	})
	if err != nil {
		t.Fatalf("Apply returned error: %v", err)
	}
	expected := []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org_status", Fields: []string{"org_id", "status"}},
	}
	if !reflect.DeepEqual(store.indexes, expected) {
		t.Fatalf("expected %v, got %v", expected, store.indexes)
	}
}

// TestServiceRunsSchemaValidator checks that the validator's error is
// returned, so a schema the document validation cannot compile is refused.
func TestServiceRunsSchemaValidator(t *testing.T) {
	validatorErr := errors.New("invalid schema")
	service := NewService("repo", &fakeCollectionStore{}, Options{Validator: fakeSchemaValidator{err: validatorErr}})

	err := service.Apply(context.Background(), "users", []byte(`{"type":"object"}`), nil)
	if !errors.Is(err, validatorErr) {
		t.Fatalf("expected validator error, got %v", err)
	}
}
