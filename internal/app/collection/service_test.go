package collection

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeSchemaSource is a SchemaSource that answers every path with the
// scripted schema bytes and error. Unlike charSource of
// characterization_test.go, it does not record the path.
type fakeSchemaSource struct {
	data []byte
	err  error
}

// ReadSchema returns data and err.
func (f *fakeSchemaSource) ReadSchema(ctx context.Context, path string) ([]byte, error) {
	return f.data, f.err
}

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
func (f *fakeCollectionStore) WriteSchema(ctx context.Context, repoPath, collection string, schema []byte, indexes []domain.IndexSpec) error {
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
// ErrCollectionRequired.
func TestServiceRequiresName(t *testing.T) {
	service := NewService(&fakeCollectionStore{}, &fakeSchemaSource{}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", " ", "schema.json", nil)
	if !errors.Is(err, ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestServiceRejectsInvalidName checks that a name that is not one path
// component, users/../etc here, is ErrInvalidCollectionName: the name
// becomes a directory under collections/, which it must not escape.
func TestServiceRejectsInvalidName(t *testing.T) {
	service := NewService(&fakeCollectionStore{}, &fakeSchemaSource{}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", "users/../etc", "schema.json", nil)
	if !errors.Is(err, ErrInvalidCollectionName) {
		t.Fatalf("expected ErrInvalidCollectionName, got %v", err)
	}
}

// TestServiceRequiresSchemaPath checks that a blank schema path is
// ErrSchemaPathRequired.
func TestServiceRequiresSchemaPath(t *testing.T) {
	service := NewService(&fakeCollectionStore{}, &fakeSchemaSource{}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", "users", " ", nil)
	if !errors.Is(err, ErrSchemaPathRequired) {
		t.Fatalf("expected ErrSchemaPathRequired, got %v", err)
	}
}

// TestServiceValidatesJSON checks that a schema file that is not JSON is
// ErrSchemaInvalidJSON.
func TestServiceValidatesJSON(t *testing.T) {
	service := NewService(&fakeCollectionStore{}, &fakeSchemaSource{data: []byte("{")}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", "users", "schema.json", nil)
	if !errors.Is(err, ErrSchemaInvalidJSON) {
		t.Fatalf("expected ErrSchemaInvalidJSON, got %v", err)
	}
}

// TestServiceNormalizesIndexes checks that Apply stores the specs
// normalized: a blank name derived from the field, the second spec of a
// name dropped, and the list sorted by name.
func TestServiceNormalizesIndexes(t *testing.T) {
	store := &fakeCollectionStore{}
	service := NewService(store, &fakeSchemaSource{data: []byte(`{"type":"object"}`)}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", "users", "schema.json", []domain.IndexSpec{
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
	service := NewService(store, &fakeSchemaSource{data: []byte(`{"type":"object"}`)}, fakeSchemaValidator{})
	err := service.Apply(context.Background(), "repo", "users", "schema.json", []domain.IndexSpec{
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
	service := NewService(&fakeCollectionStore{}, &fakeSchemaSource{data: []byte(`{"type":"object"}`)}, fakeSchemaValidator{err: validatorErr})

	err := service.Apply(context.Background(), "repo", "users", "schema.json", nil)
	if !errors.Is(err, validatorErr) {
		t.Fatalf("expected validator error, got %v", err)
	}
}
