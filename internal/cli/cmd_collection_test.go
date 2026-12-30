package cli

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of applySchema, the apply of `collection apply`: the checks of the
// collection and of the schema path, and the reading of the schema file,
// which the collection use case made itself until it took the schema as
// bytes. The assertions about them moved here from the tests of
// internal/app/collection, and each test names the ones it replaces. They
// run applySchema on a real collectionapp.Service over recording fakes, so
// they pin what reaches the validator and the store, and the order of the
// checks of the CLI and of the use case. None changes the working directory
// or the environment, and every file is named by an absolute path, so they
// run in parallel.

// applySchema is the apply of `collection apply` without the fetch and the
// sync the command runs around the use case: the checks and the read of
// the command (loadSchema), then service.Apply on the bytes read, with
// indexes. Its error is the first of the two.
func applySchema(ctx context.Context, service CollectionApplier, collection, schemaPath string, indexes []domain.IndexSpec) error {
	schema, err := loadSchema(ctx, collection, schemaPath)
	if err != nil {
		return err
	}
	return service.Apply(ctx, collection, schema, indexes)
}

// applyWrite is one WriteSchema call as applyStore records it: the
// collection, the schema as text and the index specs.
type applyWrite struct {
	collection string
	schema     string
	indexes    []domain.IndexSpec
}

// applyStore is a collectionapp.Store that records every write, a failed
// one too, and returns err.
type applyStore struct {
	err    error
	writes []applyWrite
}

// WriteSchema records the call and returns err.
func (s *applyStore) WriteSchema(_ context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	s.writes = append(s.writes, applyWrite{collection: collection, schema: string(schema), indexes: indexes})
	return s.err
}

// applyValidator is a collectionapp.SchemaValidator that records the
// schemas it is given and returns err.
type applyValidator struct {
	err     error
	schemas []string
}

// Validate records schema and returns err.
func (v *applyValidator) Validate(_ context.Context, schema []byte) error {
	v.schemas = append(v.schemas, string(schema))
	return v.err
}

// TestApplySchemaArgumentChecks pins the checks applySchema runs before it
// reads the schema file, their order and their errors: the collection
// (trimmed; required, then a valid name), then the schema path (trimmed;
// required), whatever the repository path the service is bound to. Neither
// the file, nor the validator, nor the store is reached: the rows of a bad
// collection name a schema file that does not exist, whose read would fail
// with "read schema: ...", and a blank path that was read would fail the
// same way.
//
// It replaces, with the expectations they had, the rows of
// TestCharApplyArgumentChecks (internal/app/collection) about the schema
// path: ("repo", "users", "") and ("repo", "users", "  ") are
// ErrSchemaPathRequired; ("", "", "") and ("", "a/b", "") show that a blank
// or invalid collection beats a blank schema path; ("", "users", "") that
// the schema path is checked whatever the repository path, which the use
// case checks only after the read. The rows of a bad collection with a
// schema path replace the part of that test that said the schema source is
// not reached.
//
// Time: O(r) | Space: O(1), where r is the number of rows.
func TestApplySchemaArgumentChecks(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "missing.json")
	for _, tc := range []struct {
		repo, collection, schemaPath string
		want                         error
	}{
		{"repo", "", missing, collectionapp.ErrCollectionRequired},
		{"repo", " \t", missing, collectionapp.ErrCollectionRequired},
		{"repo", "a/b", missing, domain.ErrInvalidCollectionName},
		{"repo", "..", missing, domain.ErrInvalidCollectionName},
		{"repo", "users", "", collectionapp.ErrSchemaPathRequired},
		{"repo", "users", "  ", collectionapp.ErrSchemaPathRequired},
		{"", "", "", collectionapp.ErrCollectionRequired},
		{"", "a/b", "", domain.ErrInvalidCollectionName},
		{"", "users", "", collectionapp.ErrSchemaPathRequired},
		{"", "users", "  ", collectionapp.ErrSchemaPathRequired},
	} {
		validator, store := &applyValidator{}, &applyStore{}
		service := collectionapp.NewService(tc.repo, store, collectionapp.Options{Validator: validator})
		err := applySchema(context.Background(), service, tc.collection, tc.schemaPath, nil)
		if err != tc.want {
			t.Errorf("applySchema(repo %q, collection %q, schema %q) = %v, want %v", tc.repo, tc.collection, tc.schemaPath, err, tc.want)
		}
		if len(validator.schemas)+len(store.writes) != 0 {
			t.Errorf("applySchema(repo %q, collection %q, schema %q) reached a port", tc.repo, tc.collection, tc.schemaPath)
		}
	}
}

// TestApplySchemaRequiresSchemaPath checks that a blank schema path is
// collectionapp.ErrSchemaPathRequired.
func TestApplySchemaRequiresSchemaPath(t *testing.T) {
	t.Parallel()
	service := collectionapp.NewService("repo", &applyStore{}, collectionapp.Options{Validator: &applyValidator{}})
	err := applySchema(context.Background(), service, "users", " ", nil)
	if !errors.Is(err, collectionapp.ErrSchemaPathRequired) {
		t.Fatalf("expected ErrSchemaPathRequired, got %v", err)
	}
}

// TestApplySchemaReadsTheTrimmedPath pins that the schema path is trimmed
// before the file is read, an absolute path being kept as it is, and that a
// valid file then reaches the store the way the use case stores a schema:
// the validator and the store get its content with the surrounding
// whitespace removed and nothing else changed, the store the trimmed
// collection and the index specs normalised. The error of a missing file
// shows which path was read: the one given, trimmed and nothing else. The
// service is bound to the absolute path a driver gives.
//
// It replaces two assertions of TestCharApplyWritesTheSchemaAsRead
// (internal/app/collection): the schema source got the trimmed path
// ("schemas/users.json" for " schemas/users.json "), and an absolute schema
// path was kept. How a relative path is resolved against the working
// directory is readSchema's, pinned by TestReadSchemaResolvesThePath; an
// absolute path keeps this test parallel.
func TestApplySchemaReadsTheTrimmedPath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const written = "{ \"type\": \"object\",\n  \"required\": [\"z\", \"a\"] }"
	dir := t.TempDir()
	path := filepath.Join(dir, "users.json")
	if err := os.WriteFile(path, []byte("\n\t"+written+" \r\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	validator, store := &applyValidator{}, &applyStore{}
	service := collectionapp.NewService(filepath.Join(dir, "repo"), store, collectionapp.Options{Validator: validator})
	err := applySchema(ctx, service, " users ", " "+path+" ", []domain.IndexSpec{
		{Name: "by_org", Fields: []string{"org", "status"}},
		{Fields: []string{" email "}, Unique: true},
	})
	if err != nil {
		t.Fatalf("applySchema: %v", err)
	}
	if want := []string{written}; !reflect.DeepEqual(validator.schemas, want) {
		t.Fatalf("validator saw %q, want %q", validator.schemas, want)
	}
	want := []applyWrite{{collection: "users", schema: written, indexes: []domain.IndexSpec{
		{Name: "by_org", Fields: []string{"org", "status"}},
		{Name: "email", Fields: []string{"email"}, Unique: true},
	}}}
	if !reflect.DeepEqual(store.writes, want) {
		t.Fatalf("store writes:\n got %+v\nwant %+v", store.writes, want)
	}

	missing := filepath.Join(dir, "missing.json")
	err = applySchema(ctx, service, "users", " "+missing+" ", nil)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || pathErr.Path != missing || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("applySchema of %q = %v; want a missing file named %q", " "+missing+" ", err, missing)
	}
}

// TestApplySchemaReadErrorComesFirst pins that a schema file that cannot be
// read stops the apply with the error of readSchema as it is, "read schema:
// <cause>", before any check of the content and before any port is called:
// the JSON check, the validator, the index specs and the store would all
// fail here too, and none is reached.
//
// It replaces the row "everything" of TestCharApplyErrorPrecedence
// (internal/app/collection): the error of the schema source came back as it
// was, before all of them, and nothing was written.
func TestApplySchemaReadErrorComesFirst(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	missing := filepath.Join(t.TempDir(), "missing.json")
	_, wantErr := readSchema(ctx, missing)
	if wantErr == nil {
		t.Fatalf("readSchema(%q) read a file that does not exist", missing)
	}
	validator, store := &applyValidator{err: errors.New("not a schema")}, &applyStore{err: errors.New("write failed")}
	badIndexes := []domain.IndexSpec{{Name: "ok", Fields: []string{"a"}}, {Name: "empty", Fields: []string{" "}}}
	service := collectionapp.NewService("repo", store, collectionapp.Options{Validator: validator})
	err := applySchema(ctx, service, "users", missing, badIndexes)
	if err == nil || err.Error() != wantErr.Error() || !strings.HasPrefix(err.Error(), "read schema: ") || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("applySchema = %v, want %v", err, wantErr)
	}
	if len(validator.schemas)+len(store.writes) != 0 {
		t.Fatalf("a schema file that cannot be read reached a port: validator saw %q, store writes %+v", validator.schemas, store.writes)
	}
}
