package collection

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ScaffoldSchema is `schema scaffold`: it returns the starter JSON Schema of
// the collection name and the name, trimmed, the schema is of. The driver
// decides where the schema goes (a file, the standard output); nothing is
// read or written here.
//
// Errors: ErrInvalidScaffoldName, wrapped with what was refused, for a name
// that is blank ("name is empty") or not one a collection may have
// (domain.IsValidCollectionName; the name, quoted).
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func ScaffoldSchema(name string, minimal bool) (trimmed, schema string, err error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", "", fmt.Errorf("%w: name is empty", ErrInvalidScaffoldName)
	}
	if !domain.IsValidCollectionName(name) {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidScaffoldName, name)
	}
	return name, scaffoldSchema(name, minimal), nil
}

// scaffoldSchema returns the starter JSON Schema (draft 2020-12) of the
// collection name, indented by two spaces and ending with a newline: with
// minimal only "type": "object", else an object that requires id,
// created_at and updated_at and allows no other properties than the ones it
// lists.
//
// Requires: name is a valid collection name.
// Concurrency: pure; safe from any goroutine.
// Why the name goes through json.Marshal: it lands inside JSON strings, so
// a character JSON reserves would break the document; Marshal of a string
// cannot fail.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func scaffoldSchema(name string, minimal bool) string {
	titleJSON, _ := json.Marshal(name)
	idJSON, _ := json.Marshal("https://ledgerdb.local/schemas/" + name + ".json")

	if minimal {
		return fmt.Sprintf(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": %s,
  "title": %s,
  "type": "object"
}
`, idJSON, titleJSON)
	}
	return fmt.Sprintf(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": %s,
  "title": %s,
  "type": "object",
  "additionalProperties": false,
  "required": ["id", "created_at", "updated_at"],
  "properties": {
    "id": {
      "type": "string",
      "description": "ULID identifier",
      "pattern": "^[0-9A-HJKMNP-TV-Z]{26}$"
    },
    "created_at": {
      "type": "string",
      "format": "date-time",
      "description": "RFC 3339 creation timestamp"
    },
    "updated_at": {
      "type": "string",
      "format": "date-time",
      "description": "RFC 3339 last-update timestamp"
    },
    "name": {
      "type": "string",
      "description": "Example optional field; replace with your domain fields (string, integer, number, boolean, object, array)."
    }
  }
}
`, idJSON, titleJSON)
}
