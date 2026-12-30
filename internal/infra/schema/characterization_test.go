package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// Characterization tests of JSON Schema validation: the validator behind
// `collection apply` and the document validator behind enforce_schema. They
// pin which documents pass, the exact text of every refusal (the CLI prints
// it), the schema version recorded in a transaction, and how often a schema
// is compiled.

// charSource is a CollectionSource that records each call ("policy" or
// "schema", with the collection, in calls; a source is bound to its
// repository, so no path is given) and returns scripted values and errors. Unlike fakeSource it can fail either
// read, and an empty schema comes back as it is, without an error: these
// tests pin the order of the reads and the errors of each.
//
// Concurrency: not safe for concurrent use (calls is appended without a
// lock); TestCharConcurrentValidationsAgree gives every goroutine its own.
type charSource struct {
	policy    domain.CollectionPolicy
	policyErr error
	schema    string
	schemaErr error

	calls []string
}

// ReadCollectionPolicy logs the call and returns the scripted policy and
// error.
func (s *charSource) ReadCollectionPolicy(_ context.Context, collection string) (domain.CollectionPolicy, error) {
	s.calls = append(s.calls, "policy "+collection)
	return s.policy, s.policyErr
}

// ReadCollectionSchema logs the call and returns the scripted schema, as a
// new slice, and error.
//
// Time: O(n) | Space: O(n), where n is len(s.schema).
func (s *charSource) ReadCollectionSchema(_ context.Context, collection string) ([]byte, error) {
	s.calls = append(s.calls, "schema "+collection)
	return []byte(s.schema), s.schemaErr
}

// charEnforcing returns a source whose collection enforces schema.
func charEnforcing(schema string) *charSource {
	return &charSource{policy: domain.CollectionPolicy{EnforceSchema: true}, schema: schema}
}

// charLoads counts how often the schema library loads the document behind a
// "$ref" with the scheme chartest. A compile resolves each reference once,
// so the count is the number of compilations of a schema that has one such
// reference.
//
// Concurrency: count is guarded by mu, because concurrent validations
// compile from several goroutines; fail is set by the test between
// validations, never while one runs.
type charLoads struct {
	mu    sync.Mutex
	count int
	fail  error
}

// total returns the number of loads so far, under mu.
func (l *charLoads) total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}

// charCountLoads registers, for the calling test, a loader for the scheme
// chartest that counts every load into the charLoads it returns and serves
// the schema {"type":"string"}, or fails with charLoads.fail once that is
// set. The loader is removed when the test ends.
//
// Requires: no other loader for chartest (the test fails with t.Fatalf),
// and no parallel test: jsonschema.Loaders is a plain map of the process,
// written here and read by every compile.
//
// Time: O(1) | Space: O(1), and O(1) for each load served.
func charCountLoads(t *testing.T) *charLoads {
	t.Helper()
	const scheme = "chartest"
	if _, taken := jsonschema.Loaders[scheme]; taken {
		t.Fatalf("a loader for %s is already registered", scheme)
	}
	loads := &charLoads{}
	jsonschema.Loaders[scheme] = func(string) (io.ReadCloser, error) {
		loads.mu.Lock()
		defer loads.mu.Unlock()
		loads.count++
		if loads.fail != nil {
			return nil, loads.fail
		}
		return io.NopCloser(strings.NewReader(`{"type":"string"}`)), nil
	}
	t.Cleanup(func() { delete(jsonschema.Loaders, scheme) })
	return loads
}

// charSchemaSeq makes every counted schema unique. Compiled schemas are
// kept as long as their cache lives, and these tests share one (testCache),
// so a schema text seen by an earlier test, or by an earlier run of the same
// test under -count, would not be compiled again.
//
// Shared on purpose: the numbers must be unique in the whole process,
// because testCache is. It is an atomic counter, so tests that ran at the
// same time would still each get numbers of their own.
var charSchemaSeq atomic.Int64

// charCountedSchema returns a schema, new to this process, whose compilation
// charCountLoads can count.
func charCountedSchema() string {
	return fmt.Sprintf(`{"$comment":"characterization %d","type":"object","properties":{"title":{"$ref":"chartest://defs/title.json"}}}`, charSchemaSeq.Add(1))
}

// charRichSchema exercises the keywords the document table needs.
const charRichSchema = `{"type":"object","required":["title","tags"],"additionalProperties":false,"properties":{` +
	`"title":{"type":"string","minLength":2},` +
	`"n":{"type":"integer","maximum":9007199254740993},` +
	`"price":{"type":"number","multipleOf":0.01},` +
	`"big":{"enum":[9007199254740993]},` +
	`"tags":{"type":"array","items":{"type":"string"},"maxItems":8},` +
	`"nested":{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}}}`

// charRichVersion is the schema version of charRichSchema, the one
// TestCharSchemaVersion derives, which every document the schema accepts
// comes back with.
const charRichVersion = "sha256:78ff2d6347fe043e"

// TestCharDocumentValidationResults pins, for one schema, which documents
// an enforcing collection accepts and the exact error for each one it
// refuses: ErrSchemaViolation, the collection in parentheses, and the
// failing locations with their messages, joined by "; " and cut after five
// with a count of the rest. Numbers are checked as written, without going
// through float64: 2^53+1 and 2^53+2 are told apart, 0.1 is a multiple of
// 0.01, and an integer may be spelled 1.0. (The bound in the "maximum"
// message is the library's own rendering, which does round.) The CLI shows
// these texts to whoever wrote the document.
func TestCharDocumentValidationResults(t *testing.T) {
	validator := NewDocumentValidator(charEnforcing(charRichSchema), testCache)
	for _, tc := range []struct {
		doc     string
		wantErr string
	}{
		{`{"title":"ok","tags":[]}`, ""},
		{`{"title":"ok","tags":["a","b"],"n":9007199254740993,"price":0.1,"big":9007199254740993,"nested":{"ok":true}}`, ""},
		{`{"title":"ok","tags":[],"n":1.0}`, ""},
		{`{"title":"ok","tags":[],"n":-123456789012345678901234567890}`, ""},
		{`{"title":"ok","tags":[],"price":1e-2}`, ""},
		{`{"title":"ok","tags":[],"price":123456789012345678.99}`, ""},
		{`{"title":"ok","tags":[],"big":9007199254740993.0}`, ""},

		{`{"tags":[]}`, "/: missing properties: 'title'"},
		{`{}`, "/: missing properties: 'title', 'tags'"},
		{`{"title":7,"tags":[]}`, "/title: expected string, but got number"},
		{`{"title":"x","tags":[]}`, "/title: length must be >= 2, but got 1"},
		{`{"title":"ok","tags":[],"extra":1}`, "/: additionalProperties 'extra' not allowed"},
		{`{"title":"ok","tags":[],"nested":{}}`, "/nested: missing properties: 'ok'"},
		{`{"title":"ok","tags":[],"nested":{"ok":"yes"}}`, "/nested/ok: expected boolean, but got string"},
		{`{"title":"ok","tags":[1,"a",2]}`, "/tags/0: expected string, but got number; /tags/2: expected string, but got number"},
		{`{"title":"ok","tags":[1,2,3,4,5,6,7]}`, "/tags/0: expected string, but got number; /tags/1: expected string, but got number; /tags/2: expected string, but got number; " +
			"/tags/3: expected string, but got number; /tags/4: expected string, but got number; and 2 more"},
		{`[]`, "/: expected object, but got array"},
		{`"text"`, "/: expected object, but got string"},
		{`null`, "/: expected object, but got null"},
		{`7`, "/: expected object, but got number"},

		{`{"title":"ok","tags":[],"n":9007199254740994}`, "/n: must be <= 9.007199254740992e+15 but found 9007199254740994"},
		{`{"title":"ok","tags":[],"n":123456789012345678901234567890}`, "/n: must be <= 9.007199254740992e+15 but found 123456789012345678901234567890"},
		{`{"title":"ok","tags":[],"n":1e400}`, "/n: must be <= 9.007199254740992e+15 but found 1e400"},
		{`{"title":"ok","tags":[],"n":1.5}`, "/n: expected integer, but got number"},
		{`{"title":"ok","tags":[],"price":0.105}`, "/price: 0.105 not multipleOf 0.01"},
		{`{"title":"ok","tags":[],"big":9007199254740992}`, `/big: value must be "9007199254740993"`},
	} {
		version, err := validator.ValidateDocument(context.Background(), "tasks", []byte(tc.doc))
		if tc.wantErr == "" {
			if err != nil || version != charRichVersion {
				t.Errorf("document %s: version %q, %v; want it accepted as %s", tc.doc, version, err, charRichVersion)
			}
			continue
		}
		want := "document violates collection schema (tasks): " + tc.wantErr
		if err == nil || err.Error() != want || !errors.Is(err, docapp.ErrSchemaViolation) || version != "" {
			t.Errorf("document %s: version %q, error %v; want %q", tc.doc, version, err, want)
		}
	}
}

// TestCharDocumentsThatAreNotOneJSONValue pins what the validator does with
// input that is not exactly one JSON value. Input that does not parse is a
// schema violation without the collection in its text, "decode document:"
// and the parser's message. But only the first value is read: anything
// after it, even a second document that breaks the schema, is ignored and
// the input is accepted. The document services only pass canonical JSON,
// so this is not reachable through them; it is pinned because the validator
// is exported and other callers could rely on it either way.
func TestCharDocumentsThatAreNotOneJSONValue(t *testing.T) {
	validator := NewDocumentValidator(charEnforcing(charRichSchema), testCache)
	for _, tc := range []struct {
		doc   string
		want  string
		exact bool
	}{
		{"", "document violates collection schema: decode document: EOF", true},
		{"   ", "document violates collection schema: decode document: EOF", true},
		{`{"title":"ok"`, "document violates collection schema: decode document: unexpected EOF", true},
		{`not json`, "document violates collection schema: decode document: ", false},
		{`{'title':'ok'}`, "document violates collection schema: decode document: ", false},
	} {
		version, err := validator.ValidateDocument(context.Background(), "tasks", []byte(tc.doc))
		if err == nil || !errors.Is(err, docapp.ErrSchemaViolation) || version != "" ||
			!strings.HasPrefix(err.Error(), tc.want) || (tc.exact && err.Error() != tc.want) {
			t.Errorf("input %q: version %q, error %v; want %q", tc.doc, version, err, tc.want)
		}
	}
	for _, doc := range []string{
		`{"title":"ok","tags":[]} trailing text`,
		`{"title":"ok","tags":[]}{"neither":"title nor tags"}`,
		` {"title":"ok","tags":[]} `,
	} {
		if version, err := validator.ValidateDocument(context.Background(), "tasks", []byte(doc)); err != nil || version != charRichVersion {
			t.Errorf("input %q: version %q, %v; want it accepted", doc, version, err)
		}
	}
}

// TestCharSchemaVersion pins the version recorded in a transaction of an
// enforcing collection: "sha256:" and the first sixteen hex digits of the
// SHA-256 of the schema bytes exactly as stored. It depends on nothing
// else, neither on the collection nor on the document, and any change of a
// byte of the schema, even of its spacing, gives another version. Stored
// transactions carry these values, so the derivation must not change.
func TestCharSchemaVersion(t *testing.T) {
	for schema, want := range map[string]string{
		taskSchema:          "sha256:c30b21d03f2b8b65",
		charRichSchema:      "sha256:78ff2d6347fe043e",
		`true`:              "sha256:b5bea41b6c623f7c",
		`{}`:                "sha256:44136fa355b3678a",
		`{ }`:               "sha256:257c1be96ae69f4b",
		"{}\n":              "sha256:ca3d163bab055381",
		`{"type":"object"}`: "sha256:a2c799262a3ce3c1",
	} {
		for _, collection := range []string{"tasks", "other"} {
			version, err := NewDocumentValidator(charEnforcing(schema), testCache).ValidateDocument(context.Background(), collection, []byte(`{"title":"ok","tags":[]}`))
			if err != nil || version != want {
				t.Errorf("schema %q, collection %s: version %q, %v; want %s", schema, collection, version, err, want)
			}
		}
	}
}

// TestCharPolicyDecidesWhetherTheSchemaIsRead pins the order of the two
// reads behind every validation. The policy is read first, with the
// collection given (the source is bound to the repository). A collection that does not enforce
// its schema is done there: no version, no error, whatever the document is,
// and the schema is not read at all, so such a collection needs none. An
// enforcing collection has its schema read once per call (that is how an
// edited schema takes effect at once). A policy that cannot be read is the
// source's error as it is; a schema that cannot be read is an error that
// names the collection and keeps the cause.
func TestCharPolicyDecidesWhetherTheSchemaIsRead(t *testing.T) {
	ctx := context.Background()

	relaxed := &charSource{schemaErr: errors.New("must not be read")}
	for _, doc := range []string{`{"anything":1}`, `not even JSON`, ``} {
		if version, err := NewDocumentValidator(relaxed, testCache).ValidateDocument(ctx, "tasks", []byte(doc)); err != nil || version != "" {
			t.Errorf("non-enforcing collection, document %q: version %q, %v", doc, version, err)
		}
	}
	if want := []string{"policy tasks", "policy tasks", "policy tasks"}; strings.Join(relaxed.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("calls of a non-enforcing collection = %q, want %q", relaxed.calls, want)
	}

	enforcing := charEnforcing(`{"type":"object"}`)
	validator := NewDocumentValidator(enforcing, testCache)
	for range 2 {
		if _, err := validator.ValidateDocument(ctx, "tasks", []byte(`{}`)); err != nil {
			t.Fatalf("ValidateDocument: %v", err)
		}
	}
	if want := []string{"policy tasks", "schema tasks", "policy tasks", "schema tasks"}; strings.Join(enforcing.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("calls of an enforcing collection = %q, want %q", enforcing.calls, want)
	}

	policyErr := errors.New("policy unreadable")
	broken := &charSource{policyErr: policyErr, policy: domain.CollectionPolicy{EnforceSchema: true}}
	if version, err := NewDocumentValidator(broken, testCache).ValidateDocument(ctx, "tasks", []byte(`{}`)); err != policyErr || version != "" || len(broken.calls) != 1 {
		t.Fatalf("unreadable policy: version %q, %v, calls %q", version, err, broken.calls)
	}

	for _, cause := range []error{os.ErrNotExist, errors.New("permission denied")} {
		missing := &charSource{policy: domain.CollectionPolicy{EnforceSchema: true}, schemaErr: cause}
		version, err := NewDocumentValidator(missing, testCache).ValidateDocument(ctx, "tasks", []byte(`{}`))
		want := "collection tasks enforces its schema but it cannot be read: " + cause.Error()
		if err == nil || err.Error() != want || !errors.Is(err, cause) || errors.Is(err, docapp.ErrSchemaViolation) || version != "" {
			t.Errorf("unreadable schema: version %q, %v; want %q", version, err, want)
		}
	}
}

// charWorkDir moves the test to an empty working directory and returns the
// URL the schema library gives a schema there: it names every schema
// "schema.json" and resolves that name against the working directory.
//
// Requires: a test that is not parallel. t.Chdir changes the working
// directory of the whole process (and panics in a parallel test); the
// directory is restored, and the temporary one removed, when the test ends.
// It fails the test with t.Fatalf when the directory or its URL cannot be
// read.
//
// Time: O(p) | Space: O(p), where p is the length of the directory's path,
// plus the creation of the directory and the change into it.
func charWorkDir(t *testing.T) (dir, schemaURL string) {
	t.Helper()
	dir = t.TempDir()
	t.Chdir(dir)
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	location := "file://" + filepath.Join(wd, "schema.json")
	if runtime.GOOS == "windows" {
		location = "file:///" + filepath.ToSlash(filepath.Join(wd, "schema.json"))
	}
	parsed, err := url.Parse(location)
	if err != nil {
		t.Fatalf("parse %s: %v", location, err)
	}
	return dir, parsed.String()
}

// TestCharSchemasThatDoNotCompile pins the errors for a stored schema that
// is not a usable JSON Schema, from both validators: `collection apply`
// returns "load schema: ..." or "compile schema: ..."; a document write
// returns the same behind "collection <name> schema: ". Neither is a schema
// violation. One detail is surprising and is pinned as it is: the library
// calls the schema "schema.json" in the process's working directory, so the
// message of a compile error shows a file URL of a file that does not
// exist. A schema that failed is tried again on the next call.
func TestCharSchemasThatDoNotCompile(t *testing.T) {
	_, schemaURL := charWorkDir(t)
	ctx := context.Background()
	compile := "compile schema: jsonschema " + schemaURL + " compilation failed: "
	const anyType = `value must be one of "array", "boolean", "integer", "null", "number", "object", "string"`
	for _, tc := range []struct {
		schema string
		want   string
	}{
		{`{`, "load schema: jsonschema: invalid json schema.json: unexpected EOF"},
		{` `, "load schema: jsonschema: invalid json schema.json: EOF"},
		{`{"type":"nope"}`, compile + "'/type' does not validate with https://json-schema.org/draft/2020-12/schema#/allOf/3/$ref/properties/type/anyOf/0/$ref/enum: " + anyType},
		{`{"type":"object","properties":{"a":{"type":12}}}`, compile + "'/properties/a/type' does not validate with " +
			"https://json-schema.org/draft/2020-12/schema#/allOf/1/$ref/properties/properties/additionalProperties/$dynamicRef/allOf/3/$ref/properties/type/anyOf/0/$ref/enum: " + anyType},
		{`42`, compile + "'' does not validate with https://json-schema.org/draft/2020-12/schema#/type: expected object or boolean, but got number"},
		{`[]`, compile + "'' does not validate with https://json-schema.org/draft/2020-12/schema#/type: expected object or boolean, but got array"},
		{`null`, compile + "'' does not validate with https://json-schema.org/draft/2020-12/schema#/type: expected object or boolean, but got null"},
		{`{"pattern":"("}`, compile + "'/pattern' does not validate with https://json-schema.org/draft/2020-12/schema#/allOf/3/$ref/properties/pattern/format: '(' is not valid 'regex'"},
		{`{"$ref":"#/definitions/missing"}`, compile + schemaURL + "#/definitions/missing not found"},
	} {
		err := JSONSchemaValidator{}.Validate(ctx, []byte(tc.schema))
		if err == nil || err.Error() != tc.want {
			t.Errorf("schema %q: Validate = %v\nwant %s", tc.schema, err, tc.want)
		}
		validator := NewDocumentValidator(charEnforcing(tc.schema), testCache)
		for attempt := 1; attempt <= 2; attempt++ {
			version, err := validator.ValidateDocument(ctx, "tasks", []byte(`{}`))
			if err == nil || err.Error() != "collection tasks schema: "+tc.want || errors.Is(err, docapp.ErrSchemaViolation) || version != "" {
				t.Errorf("schema %q, attempt %d: ValidateDocument = %q, %v\nwant collection tasks schema: %s", tc.schema, attempt, version, err, tc.want)
			}
		}
	}

	// The library's error stays in the chain of a compile error.
	err := JSONSchemaValidator{}.Validate(ctx, []byte(`{"type":"nope"}`))
	var schemaErr *jsonschema.SchemaError
	if !errors.As(err, &schemaErr) || schemaErr.SchemaURL != schemaURL {
		t.Fatalf("expected a wrapped *jsonschema.SchemaError for %s, got %#v", schemaURL, err)
	}

	// Boolean schemas compile: true accepts every document, false none.
	for schema, wantErr := range map[string]string{`true`: "", `false`: "document violates collection schema (tasks): /: not allowed"} {
		if err := (JSONSchemaValidator{}).Validate(ctx, []byte(schema)); err != nil {
			t.Errorf("schema %s: Validate = %v", schema, err)
		}
		_, err := NewDocumentValidator(charEnforcing(schema), testCache).ValidateDocument(ctx, "tasks", []byte(`{"any":"thing"}`))
		if (err == nil) != (wantErr == "") || (err != nil && err.Error() != wantErr) {
			t.Errorf("schema %s: ValidateDocument = %v, want %q", schema, err, wantErr)
		}
	}
}

// TestCharReferencesToOtherDocuments pins how a "$ref" that leaves the
// schema is resolved, which is the library's default and looks like an
// oversight: a relative reference is a file path relative to the working
// directory of the process, and the file is read from disk when the schema
// compiles; nothing ties it to the repository. A reference with a scheme
// that has no loader, http included, fails the compilation, so nothing is
// ever fetched over the network. Both hold for `collection apply` and for
// document writes.
func TestCharReferencesToOtherDocuments(t *testing.T) {
	dir, schemaURL := charWorkDir(t)
	ctx := context.Background()
	// The text is new on every run: a compiled schema is remembered by its
	// content alone, so one compiled in an earlier run of this test, in
	// another working directory, would be used again.
	byFile := fmt.Sprintf(`{"$comment":"characterization %d","$ref":"shared/base.json"}`, charSchemaSeq.Add(1))

	// The referenced file is missing: the schema does not compile.
	err := JSONSchemaValidator{}.Validate(ctx, []byte(byFile))
	if err == nil || !errors.Is(err, fs.ErrNotExist) || !strings.HasPrefix(err.Error(), "compile schema: jsonschema "+schemaURL+" compilation failed: open ") ||
		!strings.Contains(err.Error(), "base.json") {
		t.Fatalf("Validate with a missing referenced file = %v", err)
	}
	if _, err := NewDocumentValidator(charEnforcing(byFile), testCache).ValidateDocument(ctx, "tasks", []byte(`{}`)); err == nil || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ValidateDocument with a missing referenced file = %v", err)
	}

	// With the file in the working directory, its content is the schema.
	if err := os.Mkdir(filepath.Join(dir, "shared"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "shared", "base.json"), []byte(`{"type":"object","required":["id"]}`), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := (JSONSchemaValidator{}).Validate(ctx, []byte(byFile)); err != nil {
		t.Fatalf("Validate with the referenced file in the working directory = %v", err)
	}
	validator := NewDocumentValidator(charEnforcing(byFile), testCache)
	if _, err := validator.ValidateDocument(ctx, "tasks", []byte(`{"id":1}`)); err != nil {
		t.Fatalf("a document that fits the referenced file: %v", err)
	}
	if _, err := validator.ValidateDocument(ctx, "tasks", []byte(`{}`)); err == nil ||
		err.Error() != "document violates collection schema (tasks): /: missing properties: 'id'" {
		t.Fatalf("a document that does not fit the referenced file: %v", err)
	}

	for _, remote := range []string{
		`{"$ref":"http://example.com/schema.json"}`,
		`{"$ref":"https://example.com/schema.json"}`,
		`{"$schema":"http://example.com/dialect","type":"object"}`,
	} {
		err := JSONSchemaValidator{}.Validate(ctx, []byte(remote))
		var noLoader jsonschema.LoaderNotFoundError
		if err == nil || !errors.As(err, &noLoader) || !strings.HasPrefix(err.Error(), "compile schema: jsonschema "+schemaURL+" compilation failed: no Loader found for http") {
			t.Errorf("schema %s: Validate = %v, want no loader for the remote reference", remote, err)
		}
		if _, err := NewDocumentValidator(charEnforcing(remote), testCache).ValidateDocument(ctx, "tasks", []byte(`{}`)); err == nil || !errors.As(err, &noLoader) {
			t.Errorf("schema %s: ValidateDocument = %v, want no loader for the remote reference", remote, err)
		}
	}
}

// TestCharSchemaIsCompiledOncePerContent pins the cost model of schema
// enforcement as far as it shows from outside: a schema is compiled the
// first time its content is seen and never again, whichever collection or
// repository it is read for; changing the content compiles the new one, and
// going back to the old content compiles nothing. Compiling is by far the
// expensive part of a validation, so a refactor that compiles per call, or
// forgets a schema it has seen, would slow every write to an enforcing
// collection.
func TestCharSchemaIsCompiledOncePerContent(t *testing.T) {
	loads := charCountLoads(t)
	ctx := context.Background()
	first, second := charCountedSchema(), charCountedSchema()
	source := charEnforcing(first)
	validator := NewDocumentValidator(source, testCache)
	// A validator reads the repository its source is bound to; one for
	// another repository has a source of its own and shares the cache, as
	// every validator of a process does.
	otherRepo := NewDocumentValidator(charEnforcing(first), testCache)
	validate := func(validator *DocumentValidator, collection string) {
		t.Helper()
		if _, err := validator.ValidateDocument(ctx, collection, []byte(`{"title":"ok"}`)); err != nil {
			t.Fatalf("ValidateDocument: %v", err)
		}
		if _, err := validator.ValidateDocument(ctx, collection, []byte(`{"title":7}`)); err == nil ||
			err.Error() != "document violates collection schema ("+collection+"): /title: expected string, but got number" {
			t.Fatalf("the referenced schema was not applied: %v", err)
		}
	}

	if loads.total() != 0 {
		t.Fatalf("%d compilation(s) before the first validation", loads.total())
	}
	validate(validator, "tasks")
	if loads.total() != 1 {
		t.Fatalf("%d compilation(s) after the first validations, want 1", loads.total())
	}
	for range 5 {
		validate(validator, "tasks")
	}
	validate(validator, "other-collection")
	validate(otherRepo, "tasks")
	if loads.total() != 1 {
		t.Fatalf("%d compilation(s) of one schema content, want 1", loads.total())
	}

	source.schema = second
	validate(validator, "tasks")
	validate(validator, "tasks")
	if loads.total() != 2 {
		t.Fatalf("%d compilation(s) after the schema changed, want 2", loads.total())
	}
	source.schema = first
	validate(validator, "tasks")
	if loads.total() != 2 {
		t.Fatalf("%d compilation(s) after going back to a schema seen before, want 2", loads.total())
	}

	// A schema that does not compile is not remembered: every call tries.
	loads.fail = errors.New("reference unavailable")
	source.schema = charCountedSchema()
	for range 3 {
		if _, err := validator.ValidateDocument(ctx, "tasks", []byte(`{}`)); err == nil || !errors.Is(err, loads.fail) {
			t.Fatalf("a schema whose reference cannot be loaded: %v", err)
		}
	}
	if loads.total() != 5 {
		t.Fatalf("%d load(s) after three failed compilations, want 5", loads.total())
	}
}

// TestCharCompiledSchemasAreSharedByAllValidators pins that the "once" of
// the previous test is once per cache, not once per validator: a second
// validator, built on another source and given the same cache, validates
// with a schema content the first one compiled without compiling it again.
// This is what makes the rule hold in practice, because the CLI and the SDK
// build a new validator for every put, patch and revert, all with the one
// cache of their process: what has to survive is the assertion below, that a
// second validator does not compile a schema the first already compiled.
func TestCharCompiledSchemasAreSharedByAllValidators(t *testing.T) {
	loads := charCountLoads(t)
	ctx := context.Background()
	schema := charCountedSchema()
	cache := NewCache()
	for i := range 4 {
		validator := NewDocumentValidator(charEnforcing(schema), cache)
		if _, err := validator.ValidateDocument(ctx, "tasks", []byte(`{"title":"ok"}`)); err != nil {
			t.Fatalf("validator %d: %v", i+1, err)
		}
		if loads.total() != 1 {
			t.Fatalf("%d compilation(s) after %d validator(s), want 1", loads.total(), i+1)
		}
	}
}

// TestCharApplyValidatorCompilesEveryTime pins the validator of `collection
// apply`: it checks the context first (a cancelled one is returned as it
// is), keeps nothing between calls, and so compiles the schema on every
// call. It also does not feed the cache of the document validator.
func TestCharApplyValidatorCompilesEveryTime(t *testing.T) {
	loads := charCountLoads(t)
	schema := charCountedSchema()
	for range 3 {
		if err := (JSONSchemaValidator{}).Validate(context.Background(), []byte(schema)); err != nil {
			t.Fatalf("Validate: %v", err)
		}
	}
	if loads.total() != 3 {
		t.Fatalf("%d compilation(s) after three Validate calls, want 3", loads.total())
	}
	if _, err := NewDocumentValidator(charEnforcing(schema), testCache).ValidateDocument(context.Background(), "tasks", []byte(`{}`)); err != nil || loads.total() != 4 {
		t.Fatalf("the document validator after Validate: %v, %d compilation(s), want 4", err, loads.total())
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (JSONSchemaValidator{}).Validate(cancelled, []byte(`this is not looked at`)); err != context.Canceled {
		t.Fatalf("Validate with a cancelled context = %v", err)
	}
	if loads.total() != 4 {
		t.Fatalf("a cancelled Validate compiled the schema")
	}
}

// TestCharConcurrentValidationsAgree pins that validators can be used from
// many goroutines at once, also for a schema nobody has compiled yet: every
// call gets the right answer. Run with -race this guards the shared cache,
// which `serve` and the SDK hit from concurrent requests.
func TestCharConcurrentValidationsAgree(t *testing.T) {
	loads := charCountLoads(t)
	schema := charCountedSchema()
	const goroutines, rounds = 8, 20
	errs := make(chan error, goroutines*rounds*2)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			validator := NewDocumentValidator(charEnforcing(schema), testCache)
			for range rounds {
				if _, err := validator.ValidateDocument(context.Background(), "tasks", []byte(`{"title":"ok"}`)); err != nil {
					errs <- fmt.Errorf("a valid document was refused: %w", err)
				}
				if _, err := validator.ValidateDocument(context.Background(), "tasks", []byte(`{"title":7}`)); !errors.Is(err, docapp.ErrSchemaViolation) {
					errs <- fmt.Errorf("an invalid document was accepted: %v", err)
				}
			}
		}()
	}
	testutil.WaitGroup(t, "the validating goroutines", &wg)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	// Goroutines that meet a new schema together may each compile it; after
	// that nobody does.
	if n := loads.total(); n < 1 || n > goroutines {
		t.Fatalf("%d compilation(s) for %d goroutines", n, goroutines)
	}
}
