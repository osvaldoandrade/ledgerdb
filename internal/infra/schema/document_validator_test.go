package schema

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// testCache is the schema cache of the test process: the validators of
// these tests share it, as the validators of a CLI or SDK process share the
// one its composition root creates.
//
// Shared on purpose: one cache per test binary, as one per process in
// production, so these tests validate against a cache that already holds
// what earlier tests compiled; the tests that count compilations use
// schemas new to the process (charSchemaSeq). Nothing reassigns it, and a
// Cache is safe for concurrent use.
var testCache = NewCache()

// fakeSource is a CollectionSource with a scripted policy and schema; an
// empty schema reads as a missing file. Unlike charSource it never fails
// otherwise and records nothing, which is all the tests of this file need.
//
// Concurrency: safe to share while nothing changes its fields; the tests
// change them between validations, from the test's goroutine.
type fakeSource struct {
	policy domain.CollectionPolicy
	schema string
}

// ReadCollectionPolicy returns the scripted policy.
func (f *fakeSource) ReadCollectionPolicy(context.Context, string, string) (domain.CollectionPolicy, error) {
	return f.policy, nil
}

// ReadCollectionSchema returns the scripted schema, as a new slice, or
// os.ErrNotExist when there is none.
//
// Time: O(n) | Space: O(n), where n is len(f.schema).
func (f *fakeSource) ReadCollectionSchema(context.Context, string, string) ([]byte, error) {
	if f.schema == "" {
		return nil, os.ErrNotExist
	}
	return []byte(f.schema), nil
}

// taskSchema requires a string title and bounds an integer above 2^53.
const taskSchema = `{"type":"object","required":["title"],"properties":{"title":{"type":"string"},"n":{"type":"integer","maximum":9007199254740993}}}`

// TestDocumentValidatorRespectsPolicy checks that only an enforcing
// collection is validated, the version recorded, integers compared without
// rounding, and that an edited schema takes effect.
func TestDocumentValidatorRespectsPolicy(t *testing.T) {
	ctx := context.Background()
	src := &fakeSource{schema: taskSchema}
	v := NewDocumentValidator(src, testCache)

	// Not enforcing: anything goes and no version is recorded.
	version, err := v.ValidateDocument(ctx, "/repo", "tasks", []byte(`{"other":1}`))
	if err != nil || version != "" {
		t.Fatalf("non-enforcing collection: version=%q err=%v", version, err)
	}

	src.policy.EnforceSchema = true
	version, err = v.ValidateDocument(ctx, "/repo", "tasks", []byte(`{"title":"ok","n":9007199254740993}`))
	if err != nil {
		t.Fatalf("valid document rejected: %v", err)
	}
	if !strings.HasPrefix(version, "sha256:") || len(version) != len("sha256:")+16 {
		t.Fatalf("unexpected schema version %q", version)
	}

	_, err = v.ValidateDocument(ctx, "/repo", "tasks", []byte(`{"n":1}`))
	if !errors.Is(err, docapp.ErrSchemaViolation) || !strings.Contains(err.Error(), "title") {
		t.Fatalf("expected violation mentioning title, got %v", err)
	}
	// Integer bound checked without float64 rounding: 2^53+2 exceeds the maximum.
	_, err = v.ValidateDocument(ctx, "/repo", "tasks", []byte(`{"title":"x","n":9007199254740994}`))
	if !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("expected maximum violation for 2^53+2, got %v", err)
	}

	// A changed schema gets a new version (recompiled, not served from cache).
	src.schema = `{"type":"object"}`
	version2, err := v.ValidateDocument(ctx, "/repo", "tasks", []byte(`{"n":1}`))
	if err != nil || version2 == version {
		t.Fatalf("schema change not picked up: %q vs %q (%v)", version2, version, err)
	}
}

// TestDocumentValidatorEnforcedWithoutSchemaFails checks that an enforcing
// collection without a schema refuses the write, so a missing schema file
// cannot turn enforcement into accepting anything.
func TestDocumentValidatorEnforcedWithoutSchemaFails(t *testing.T) {
	v := NewDocumentValidator(&fakeSource{policy: domain.CollectionPolicy{EnforceSchema: true}}, testCache)
	if _, err := v.ValidateDocument(context.Background(), "/repo", "tasks", []byte(`{}`)); err == nil {
		t.Fatal("expected an error when enforcement is on and the schema is missing")
	}
}
