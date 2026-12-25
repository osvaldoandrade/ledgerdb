package schema

import (
	"bytes"
	"context"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema"
)

// resourceName is the name every schema is compiled under. The library
// resolves it against the working directory of the process into a file URL,
// file://<working directory>/schema.json, which is the base of a relative
// "$ref" and the location a compile error names, though no such file
// exists. Kept for compatibility (see the package comment).
const resourceName = "schema.json"

// JSONSchemaValidator implements collection.SchemaValidator: it checks that
// the schema `collection apply` (or a migration) is given compiles, so a
// collection never stores a schema its documents cannot be validated
// against.
//
// Invariants: the zero value is ready and holds nothing. It keeps nothing
// between calls, so every call compiles, and it does not fill the Cache of
// the document validators: applying a schema is rare, and the first write
// that enforces the stored schema compiles it again and keeps it.
// Concurrency: safe for concurrent use.
type JSONSchemaValidator struct{}

// Validate reports whether schema is a JSON Schema that document validation
// can compile.
//
// Errors: ctx.Err() as it is when ctx has already ended, before anything is
// compiled; otherwise compile's errors, "load schema: ..." or "compile
// schema: ...".
// Concurrency: safe from any goroutine.
//
// Time: O(n) | Space: O(n), as compile.
func (JSONSchemaValidator) Validate(ctx context.Context, schema []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := compile(schema)
	return err
}

// compile compiles raw as a JSON Schema, of draft 2020-12 unless its
// "$schema" names another, loading the documents its references name. Both
// validators compile through it, so a schema `collection apply` accepts is
// one document validation can use.
//
// Errors: "load schema: <cause>" when raw is not exactly one JSON value;
// "compile schema: <cause>" when it is not a schema the library accepts or
// a reference cannot be loaded. The library's error is wrapped (a
// *jsonschema.SchemaError for a compile error, with the cause of a failed
// load, fs.ErrNotExist or a jsonschema.LoaderNotFoundError, in its chain).
// Concurrency: safe from any goroutine; every call has a compiler of its
// own.
// Why no context: the library's compiler takes none and cannot be
// interrupted, so a context could only be checked before the call, which
// Validate does; ValidateDocument reaches a compile right after reads that
// take its context.
//
// Time: O(n) | Space: O(n), where n is the size of raw and of the documents
// its references load; the first compile of the process also compiles the
// draft metaschemas, once.
func compile(raw []byte) (*jsonschema.Schema, error) {
	c := jsonschema.NewCompiler()
	if err := c.AddResource(resourceName, bytes.NewReader(raw)); err != nil {
		return nil, fmt.Errorf("load schema: %w", err)
	}
	s, err := c.Compile(resourceName)
	if err != nil {
		return nil, fmt.Errorf("compile schema: %w", err)
	}
	return s, nil
}
