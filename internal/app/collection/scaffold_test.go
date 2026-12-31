package collection

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// TestScaffoldSchemaNameRule checks the rule of `schema scaffold` for the
// name of its collection: the name is trimmed, a blank one and one a
// collection may not have are ErrInvalidScaffoldName, wrapped with what was
// refused, in the texts the CLI prints.
func TestScaffoldSchemaNameRule(t *testing.T) {
	for _, tc := range []struct {
		in, name, text string
	}{
		{"tasks", "tasks", ""},
		{"  tasks\t\n", "tasks", ""},
		{"user.events-2", "user.events-2", ""},
		{"", "", "invalid scaffold collection name: name is empty"},
		{" \t", "", "invalid scaffold collection name: name is empty"},
		{"bad/name", "", `invalid scaffold collection name: "bad/name"`},
		{"..", "", `invalid scaffold collection name: ".."`},
		{" tab\tinside ", "", `invalid scaffold collection name: "tab\tinside"`},
	} {
		name, schema, err := ScaffoldSchema(tc.in, true)
		if tc.text == "" {
			if err != nil || name != tc.name || schema == "" {
				t.Errorf("ScaffoldSchema(%q) = %q, %d bytes, %v; want the schema of %q", tc.in, name, len(schema), err, tc.name)
			}
			continue
		}
		if err == nil || err.Error() != tc.text || !errors.Is(err, ErrInvalidScaffoldName) || name != "" || schema != "" {
			t.Errorf("ScaffoldSchema(%q) = %q, %q, %v; want nothing and the error %q", tc.in, name, schema, err, tc.text)
		}
	}
}

// TestScaffoldSchemaBytes checks the two schemas: the minimal one byte for
// byte, and the default one as the JSON document it is: draft 2020-12, an id
// and a title made of the name, the three required properties, and no
// property beyond the four it lists. Both end with one line feed. The CLI's
// characterization pins the default one byte for byte.
func TestScaffoldSchemaBytes(t *testing.T) {
	_, minimal, err := ScaffoldSchema("notes", true)
	want := `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://ledgerdb.local/schemas/notes.json",
  "title": "notes",
  "type": "object"
}
`
	if err != nil || minimal != want {
		t.Fatalf("the minimal schema = %q, %v; want %q", minimal, err, want)
	}

	_, full, err := ScaffoldSchema("tasks", false)
	if err != nil || !strings.HasSuffix(full, "}\n") || strings.HasSuffix(full, "\n\n") {
		t.Fatalf("the default schema ends %q, %v", full[max(len(full)-4, 0):], err)
	}
	var doc struct {
		Schema     string                     `json:"$schema"`
		ID         string                     `json:"$id"`
		Title      string                     `json:"title"`
		Type       string                     `json:"type"`
		Additional *bool                      `json:"additionalProperties"`
		Required   []string                   `json:"required"`
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal([]byte(full), &doc); err != nil {
		t.Fatalf("the default schema is not JSON: %v", err)
	}
	if doc.Schema != "https://json-schema.org/draft/2020-12/schema" || doc.ID != "https://ledgerdb.local/schemas/tasks.json" || doc.Title != "tasks" || doc.Type != "object" {
		t.Fatalf("the default schema is headed %+v", doc)
	}
	if doc.Additional == nil || *doc.Additional || !reflect.DeepEqual(doc.Required, []string{"id", "created_at", "updated_at"}) || len(doc.Properties) != 4 {
		t.Fatalf("the default schema requires %v of %d properties, additional %v", doc.Required, len(doc.Properties), doc.Additional)
	}
}

// TestScaffoldSentinelTexts pins the texts of the two errors of the
// scaffold, which the CLI prints and classes as invalid input.
func TestScaffoldSentinelTexts(t *testing.T) {
	if ErrScaffoldFileExists.Error() != "scaffold file already exists" || ErrInvalidScaffoldName.Error() != "invalid scaffold collection name" {
		t.Fatalf("texts: %q, %q", ErrScaffoldFileExists, ErrInvalidScaffoldName)
	}
}
