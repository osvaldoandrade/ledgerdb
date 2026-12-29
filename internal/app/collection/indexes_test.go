package collection

import (
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestParseIndexSpecsEmpty checks that blank `--indexes` text declares no
// index (nil), without an error.
func TestParseIndexSpecsEmpty(t *testing.T) {
	specs, err := ParseIndexSpecs("  ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if specs != nil {
		t.Fatalf("expected nil, got %v", specs)
	}
}

// TestParseIndexSpecsCSV checks the legacy comma-separated form: one
// single-field spec per field, named after it, the fields trimmed and the
// blank ones dropped.
func TestParseIndexSpecsCSV(t *testing.T) {
	specs, err := ParseIndexSpecs("email, role ,")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := []domain.IndexSpec{
		{Name: "email", Fields: []string{"email"}},
		{Name: "role", Fields: []string{"role"}},
	}
	if !reflect.DeepEqual(specs, expected) {
		t.Fatalf("expected %v, got %v", expected, specs)
	}
}

// TestParseIndexSpecsJSONStrings checks that a JSON array of field names
// gives one single-field spec per name, as the legacy form does.
func TestParseIndexSpecsJSONStrings(t *testing.T) {
	specs, err := ParseIndexSpecs(`["email","role"]`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := []domain.IndexSpec{
		{Name: "email", Fields: []string{"email"}},
		{Name: "role", Fields: []string{"role"}},
	}
	if !reflect.DeepEqual(specs, expected) {
		t.Fatalf("expected %v, got %v", expected, specs)
	}
}

// TestParseIndexSpecsJSONObjects checks that a JSON array of {name, fields,
// unique} objects, the only way to declare a composite or a unique index,
// is decoded as written.
func TestParseIndexSpecsJSONObjects(t *testing.T) {
	specs, err := ParseIndexSpecs(`[
		{"name":"by_email","fields":["email"],"unique":true},
		{"name":"by_org_status","fields":["org_id","status"]}
	]`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "by_org_status", Fields: []string{"org_id", "status"}},
	}
	if !reflect.DeepEqual(specs, expected) {
		t.Fatalf("expected %v, got %v", expected, specs)
	}
}

// TestParseIndexSpecsInvalidJSON checks that text starting with "[" that is
// not valid JSON is refused instead of being read as field names.
func TestParseIndexSpecsInvalidJSON(t *testing.T) {
	if _, err := ParseIndexSpecs(`[`); err == nil {
		t.Fatalf("expected error for malformed JSON")
	}
}

// TestNormalizeIndexSpecsDerivesNameAndDedups checks the form in which specs
// are stored: a missing name is the fields joined by "_", fields are
// trimmed, of two specs with one name the first wins, and the list is
// sorted by name.
func TestNormalizeIndexSpecsDerivesNameAndDedups(t *testing.T) {
	specs, err := NormalizeIndexSpecs([]domain.IndexSpec{
		{Fields: []string{"org_id", "status"}},
		{Name: "by_email", Fields: []string{" email "}, Unique: true},
		{Name: "by_email", Fields: []string{"email"}},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := []domain.IndexSpec{
		{Name: "by_email", Fields: []string{"email"}, Unique: true},
		{Name: "org_id_status", Fields: []string{"org_id", "status"}},
	}
	if !reflect.DeepEqual(specs, expected) {
		t.Fatalf("expected %v, got %v", expected, specs)
	}
}

// TestNormalizeIndexSpecsRejectsEmptyFields checks that a spec whose only
// field is blank is refused: it would index nothing.
func TestNormalizeIndexSpecsRejectsEmptyFields(t *testing.T) {
	if _, err := NormalizeIndexSpecs([]domain.IndexSpec{{Name: "bad", Fields: []string{" "}}}); err == nil {
		t.Fatalf("expected error")
	}
}
