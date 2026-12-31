package collection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of the collection use cases: `collection apply`,
// the schema enforcement switch, and the parsing of index specs. They pin
// what reaches the store, the order of the checks and the exact errors.
// The use case takes the schema as bytes: the schema path and the reading of
// the file it names belong to the CLI (internal/cli/cmd_collection.go
// applySchema, schema_file.go readSchema), and the assertions about them
// moved there with that code, to internal/cli/cmd_collection_test.go; each
// test below says which of its assertions went.

// charValidator is a SchemaValidator that records the schemas it is given.
// The fakes of this file record every call, unlike those of service_test.go,
// because these tests pin what reaches each port.
type charValidator struct {
	err     error
	schemas []string
}

// Validate records schema and returns err.
func (v *charValidator) Validate(_ context.Context, schema []byte) error {
	v.schemas = append(v.schemas, string(schema))
	return v.err
}

// charWrite is one WriteSchema call as charStore records it: the
// collection, the schema as text and the index specs (the store is bound to
// its repository, so no path is given).
type charWrite struct {
	collection string
	schema     string
	indexes    []domain.IndexSpec
}

// charStore is a Store that records every write.
type charStore struct {
	err    error
	writes []charWrite
}

// WriteSchema records the call, also when it fails, and returns err.
func (s *charStore) WriteSchema(_ context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	s.writes = append(s.writes, charWrite{collection: collection, schema: string(schema), indexes: indexes})
	return s.err
}

// charPolicies is a PolicyStore that logs its calls.
type charPolicies struct {
	policy   domain.CollectionPolicy
	readErr  error
	writeErr error
	log      []string
}

// ReadCollectionPolicy logs "read <collection>" and returns the scripted
// policy and readErr.
func (p *charPolicies) ReadCollectionPolicy(_ context.Context, collection string) (domain.CollectionPolicy, error) {
	p.log = append(p.log, fmt.Sprintf("read %s", collection))
	return p.policy, p.readErr
}

// WriteCollectionPolicy logs "write <collection> <policy>" and returns
// writeErr.
func (p *charPolicies) WriteCollectionPolicy(_ context.Context, collection string, policy domain.CollectionPolicy) error {
	p.log = append(p.log, fmt.Sprintf("write %s %+v", collection, policy))
	return p.writeErr
}

// charAbs returns path made absolute the way a driver resolves the --repo
// flag before it binds the service, and fails the test when the working
// directory cannot be read.
//
// Time: O(n) | Space: O(n), where n is the length of path; a relative path
// adds a system call for the working directory.
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	return abs
}

// TestCharCollectionErrorTexts pins the text of the exported errors, and of
// domain.ErrInvalidCollectionName, which the use cases return for an
// invalid name, as the CLI prints them and maps them to exit codes.
func TestCharCollectionErrorTexts(t *testing.T) {
	for err, want := range map[error]string{
		ErrCollectionRequired:           "collection name is required",
		ErrSchemaPathRequired:           "schema path is required",
		domain.ErrInvalidCollectionName: "invalid collection name",
		ErrSchemaInvalidJSON:            "schema is not valid JSON",
	} {
		if err.Error() != want {
			t.Errorf("error text %q, want %q", err.Error(), want)
		}
	}
}

// TestCharApplyArgumentChecks pins the checks `collection apply` runs
// before it looks at the schema, their order and their errors: the
// collection (trimmed; required, then a valid name), then the repository
// path the service is bound to (a driver binds a blank path as it is).
// Neither the validator nor the store is reached. The rows with a blank
// schema, which the JSON check would refuse, pin that both checks come
// before that one too.
//
// The schema path, which the use case checked between the collection and
// the repository path while it read the file itself, is the CLI's now. The
// rows that expected ErrSchemaPathRequired, ("repo", "users", ""),
// ("repo", "users", "  ") and ("", "users", ""), moved to
// TestApplySchemaArgumentChecks in internal/cli/cmd_collection_test.go, and
// so did the claim that the schema source is not reached. The rows of a
// blank or invalid collection with a blank path are there too, and here,
// where a blank schema stands for the blank path.
func TestCharApplyArgumentChecks(t *testing.T) {
	for _, tc := range []struct {
		repo, collection, schema string
		want                     error
	}{
		{"repo", "", `{}`, ErrCollectionRequired},
		{"repo", " \t", `{}`, ErrCollectionRequired},
		{"repo", "a/b", `{}`, domain.ErrInvalidCollectionName},
		{"repo", "..", `{}`, domain.ErrInvalidCollectionName},
		{"", "users", `{}`, domain.ErrRepoPathRequired},
		{"  ", "users", `{}`, domain.ErrRepoPathRequired},
		{"", "", "", ErrCollectionRequired},
		{"", "a/b", "", domain.ErrInvalidCollectionName},
		// The repository path comes before the JSON check.
		{"", "users", "", domain.ErrRepoPathRequired},
	} {
		validator, store := &charValidator{}, &charStore{}
		err := NewService(tc.repo, store, Options{Validator: validator}).Apply(context.Background(), tc.collection, []byte(tc.schema), nil)
		if err != tc.want {
			t.Errorf("Apply(repo %q, collection %q, schema %q) = %v, want %v", tc.repo, tc.collection, tc.schema, err, tc.want)
		}
		if len(validator.schemas)+len(store.writes) != 0 {
			t.Errorf("Apply(repo %q, collection %q, schema %q) reached a port", tc.repo, tc.collection, tc.schema)
		}
	}
}

// TestCharApplyWritesTheSchemaAsRead pins what a successful apply hands to
// its ports: the validator and the store get the schema with the
// surrounding whitespace removed and nothing else changed (the order of
// keys and the inner spacing are the author's); the store, bound to the
// repository, gets the trimmed collection, and the index specs normalised
// and sorted by name, as an empty list rather than nil when there are none.
// The schema bytes end up in the repository, so a refactor that re-encodes
// them changes what is committed. The service is bound to the absolute path
// a driver gives.
//
// What the schema source was given, the trimmed schema path (an absolute
// one kept as it is), is the CLI's to pin now that it reads the file:
// TestApplySchemaReadsTheTrimmedPath in internal/cli/cmd_collection_test.go
// replaces those two assertions, and readSchema's tests pin how a path is
// resolved.
func TestCharApplyWritesTheSchemaAsRead(t *testing.T) {
	const written = "{ \"type\": \"object\",\n  \"required\": [\"z\", \"a\"] }"
	validator, store := &charValidator{}, &charStore{}
	err := NewService(charAbs(t, "the/repo"), store, Options{Validator: validator}).Apply(context.Background(), " users ", []byte("\n\t"+written+" \r\n"), []domain.IndexSpec{
		{Name: "by_org", Fields: []string{"org", "status"}},
		{Fields: []string{" email "}, Unique: true},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if want := []string{written}; !reflect.DeepEqual(validator.schemas, want) {
		t.Fatalf("validator saw %q, want %q", validator.schemas, want)
	}
	want := []charWrite{{collection: "users", schema: written, indexes: []domain.IndexSpec{
		{Name: "by_org", Fields: []string{"org", "status"}},
		{Name: "email", Fields: []string{"email"}, Unique: true},
	}}}
	if !reflect.DeepEqual(store.writes, want) {
		t.Fatalf("store writes:\n got %+v\nwant %+v", store.writes, want)
	}

	// No indexes: an empty list, not nil.
	store = &charStore{}
	if err := NewService("repo", store, Options{}).Apply(context.Background(), "users", []byte(`{}`), nil); err != nil {
		t.Fatalf("Apply without validator: %v", err)
	}
	if len(store.writes) != 1 || store.writes[0].indexes == nil || len(store.writes[0].indexes) != 0 {
		t.Fatalf("store writes %+v", store.writes)
	}
}

// TestCharApplySchemaMustBeJSON pins the service's own check of the schema,
// the content of the file --schema names or the schema a migration holds:
// empty, blank or syntactically invalid content is ErrSchemaInvalidJSON,
// before the validator is asked. Any valid JSON value passes this check;
// whether it is a JSON Schema is the validator's business, and without a
// validator it is stored as it is.
func TestCharApplySchemaMustBeJSON(t *testing.T) {
	for _, content := range []string{"", " \n\t", "{", `{'type':'object'}`, `{} {}`, `{"type":"object"},`, "\ufeff{}"} {
		validator, store := &charValidator{}, &charStore{}
		err := NewService("repo", store, Options{Validator: validator}).Apply(context.Background(), "users", []byte(content), nil)
		if err != ErrSchemaInvalidJSON || len(validator.schemas) != 0 || len(store.writes) != 0 {
			t.Errorf("schema %q: Apply = %v (validator calls %d, writes %d)", content, err, len(validator.schemas), len(store.writes))
		}
	}
	for _, content := range []string{`{}`, `true`, `null`, `42`, `"text"`, `[]`} {
		store := &charStore{}
		if err := NewService("repo", store, Options{}).Apply(context.Background(), "users", []byte(content), nil); err != nil {
			t.Errorf("schema %q without a validator: %v", content, err)
		}
		if len(store.writes) != 1 || store.writes[0].schema != content {
			t.Errorf("schema %q: store writes %+v", content, store.writes)
		}
	}
}

// TestCharApplyErrorPrecedence pins the error of an apply for every check
// and port that can fail and which is reported first: the JSON check, the
// validator, the index specs ("index[N]: ..." with the position in the list
// given), the store. Every port's error comes back as it is, and nothing is
// written unless all of them passed.
//
// The schema source, which failed before all of them in the row
// "everything", went to the CLI with the reading of the file:
// TestApplySchemaReadErrorComesFirst in internal/cli/cmd_collection_test.go
// replaces that row, a read error before the JSON check and nothing
// written. Here the JSON check is the first, so the row "from the JSON
// check on" is the one where everything fails.
func TestCharApplyErrorPrecedence(t *testing.T) {
	errSchema, errWrite := errors.New("not a schema"), errors.New("write failed")
	badIndexes := []domain.IndexSpec{{Name: "ok", Fields: []string{"a"}}, {Name: "empty", Fields: []string{" "}}}
	for _, tc := range []struct {
		name      string
		schema    string
		validator charValidator
		indexes   []domain.IndexSpec
		storeErr  error
		want      error
		wantText  string
		wantWrite bool
	}{
		{"from the JSON check on", "{", charValidator{err: errSchema}, badIndexes, errWrite, ErrSchemaInvalidJSON, "schema is not valid JSON", false},
		{"from the validator on", "{}", charValidator{err: errSchema}, badIndexes, errWrite, errSchema, "not a schema", false},
		{"from the indexes on", "{}", charValidator{}, badIndexes, errWrite, nil, "index[1]: at least one field is required", false},
		{"the store", "{}", charValidator{}, nil, errWrite, errWrite, "write failed", true},
	} {
		validator, store := tc.validator, &charStore{err: tc.storeErr}
		err := NewService("repo", store, Options{Validator: &validator}).Apply(context.Background(), "users", []byte(tc.schema), tc.indexes)
		if err == nil || err.Error() != tc.wantText || (tc.want != nil && err != tc.want) {
			t.Errorf("%s: Apply = %v, want %q", tc.name, err, tc.wantText)
		}
		if (len(store.writes) == 1) != tc.wantWrite {
			t.Errorf("%s: store writes = %d", tc.name, len(store.writes))
		}
	}
}

// TestCharSetSchemaEnforcement pins the switch behind `collection apply
// --enforce-schema`, PolicyService: after the same argument checks as apply
// it reads the collection's policy from its store, sets the one flag and
// writes the policy back, also when the flag already had that value. It
// does not look for a schema: its comment requires one, but neither it nor
// the git store checks, since the CLI calls it right after the apply that
// wrote one. The errors of the store come back as they are. The service is
// bound to the absolute path a driver gives, and the policy store to the
// same repository; the store is the service's port, so each store gets a
// service of its own.
func TestCharSetSchemaEnforcement(t *testing.T) {
	ctx := context.Background()
	repo := charAbs(t, "the/repo")

	for _, tc := range []struct {
		start   bool
		enforce bool
		wantLog []string
	}{
		{false, true, []string{"read users", "write users {EnforceSchema:true}"}},
		{true, true, []string{"read users", "write users {EnforceSchema:true}"}},
		{true, false, []string{"read users", "write users {EnforceSchema:false}"}},
		{false, false, []string{"read users", "write users {EnforceSchema:false}"}},
	} {
		policies := &charPolicies{policy: domain.CollectionPolicy{EnforceSchema: tc.start}}
		if err := NewPolicyService(repo, policies).SetSchemaEnforcement(ctx, " users ", tc.enforce); err != nil {
			t.Fatalf("SetSchemaEnforcement(%v -> %v): %v", tc.start, tc.enforce, err)
		}
		if !reflect.DeepEqual(policies.log, tc.wantLog) {
			t.Errorf("%v -> %v: calls %q, want %q", tc.start, tc.enforce, policies.log, tc.wantLog)
		}
	}

	for _, tc := range []struct {
		repo, collection string
		want             error
	}{
		{"repo", "", ErrCollectionRequired},
		{"repo", "  ", ErrCollectionRequired},
		{"repo", "a/b", domain.ErrInvalidCollectionName},
		{"", "users", domain.ErrRepoPathRequired},
		{"", "", ErrCollectionRequired},
	} {
		policies := &charPolicies{}
		if err := NewPolicyService(tc.repo, policies).SetSchemaEnforcement(ctx, tc.collection, true); err != tc.want || len(policies.log) != 0 {
			t.Errorf("SetSchemaEnforcement(repo %q, collection %q) = %v (calls %q), want %v", tc.repo, tc.collection, err, policies.log, tc.want)
		}
	}

	errRead, errWrite := errors.New("collection has no schema"), errors.New("write failed")
	policies := &charPolicies{readErr: errRead, writeErr: errWrite}
	if err := NewPolicyService(repo, policies).SetSchemaEnforcement(ctx, "users", true); err != errRead || len(policies.log) != 1 {
		t.Fatalf("a failed read = %v (calls %q)", err, policies.log)
	}
	policies = &charPolicies{writeErr: errWrite}
	if err := NewPolicyService(repo, policies).SetSchemaEnforcement(ctx, "users", true); err != errWrite || len(policies.log) != 2 {
		t.Fatalf("a failed write = %v (calls %q)", err, policies.log)
	}
}

// TestCharParseIndexSpecs pins the two input forms of `--indexes`. Text
// that starts with "[" (after trimming) is a JSON array of field names and
// of {name, fields, unique} objects; anything else is a comma-separated
// list of field names, blanks dropped. Nothing is normalised here beyond
// trimming plain field names. A JSON object that is not wrapped in an array
// is refused: it does not start with "[", and the comma-separated form
// would cut it at its commas into field names nobody meant.
func TestCharParseIndexSpecs(t *testing.T) {
	single := func(fields ...string) []domain.IndexSpec {
		specs := make([]domain.IndexSpec, 0, len(fields))
		for _, field := range fields {
			specs = append(specs, domain.IndexSpec{Name: field, Fields: []string{field}})
		}
		return specs
	}
	for _, tc := range []struct {
		in   string
		want []domain.IndexSpec
	}{
		{"", nil},
		{" \n", nil},
		{",,", []domain.IndexSpec{}},
		{" , email ,, org.id ", single("email", "org.id")},
		{"first name", single("first name")},
		{"[]", []domain.IndexSpec{}},
		{" [ \"email\" ] ", single("email")},
		{`[" email ", "role"]`, single("email", "role")},
		{`["a","a"]`, single("a", "a")},
		{`[{"name":"n","fields":[" a "],"unique":true,"later":1}, "b"]`, []domain.IndexSpec{{Name: "n", Fields: []string{" a "}, Unique: true}, {Name: "b", Fields: []string{"b"}}}},
		{`[{"fields":["a","b"]}]`, []domain.IndexSpec{{Fields: []string{"a", "b"}}}},
		// Accepted here; NormalizeIndexSpecs refuses them for having no field.
		{`[{}]`, []domain.IndexSpec{{}}},
		{`[null]`, []domain.IndexSpec{{}}},
	} {
		got, err := ParseIndexSpecs(tc.in)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ParseIndexSpecs(%q) = %#v, %v; want %#v", tc.in, got, err, tc.want)
		}
	}

	// Errors of the JSON form. The decoder's own wording differs between Go
	// releases, so only what this package adds is pinned in full.
	for _, tc := range []struct {
		in    string
		want  string
		exact bool
	}{
		{`[""]`, "index[0]: empty field", true},
		{`["a", "  "]`, "index[1]: empty field", true},
		{`[`, "decode indexes: ", false},
		{`["a",]`, "decode indexes: ", false},
		{`[1]`, "index[0]: ", false},
		{`["a", true]`, "index[1]: ", false},
		{`[["a"]]`, "index[0]: ", false},
		{`[{"name":"x","fields":"email"}]`, "index[0]: ", false},
		// An index spec outside an array is no list of field names.
		{`{"name":"x","fields":["a","b"]}`, "decode indexes: expected a JSON array, got an object", true},
		{` {} `, "decode indexes: expected a JSON array, got an object", true},
	} {
		got, err := ParseIndexSpecs(tc.in)
		if err == nil || got != nil || !strings.HasPrefix(err.Error(), tc.want) || (tc.exact && err.Error() != tc.want) {
			t.Errorf("ParseIndexSpecs(%q) = %#v, %v; want the error %q", tc.in, got, err, tc.want)
		}
	}

	// DecodeIndexesJSON is the JSON form alone: it wants an array.
	if got, err := DecodeIndexesJSON([]byte(`null`)); err != nil || got == nil || len(got) != 0 {
		t.Errorf("DecodeIndexesJSON(null) = %#v, %v", got, err)
	}
	for _, in := range []string{`{"a":1}`, `"a"`, ``, `a,b`} {
		if got, err := DecodeIndexesJSON([]byte(in)); err == nil || got != nil || !strings.HasPrefix(err.Error(), "decode indexes: ") {
			t.Errorf("DecodeIndexesJSON(%q) = %#v, %v", in, got, err)
		}
	}
	// An entry without content cannot come out of a JSON array, but the
	// function that decodes one entry has an error for it.
	if _, err := decodeIndexItem(json.RawMessage("  ")); err == nil || err.Error() != "empty entry" {
		t.Errorf("decodeIndexItem of a blank entry = %v", err)
	}
	if spec, err := decodeIndexItem(json.RawMessage(`"unterminated`)); err == nil || !reflect.DeepEqual(spec, domain.IndexSpec{}) {
		t.Errorf("decodeIndexItem of a broken string = %#v, %v", spec, err)
	}
}

// TestCharNormalizeIndexSpecs pins the form in which index specs are
// stored: fields trimmed and blank ones dropped (repeats stay), a spec
// without any field refused with its position, the name trimmed or, when
// empty, derived by joining the fields with "_", and the list sorted by
// name in byte order. Two specs with the same name are not an error: the
// first one wins and the other is dropped without a word, also when the
// names only meet after one was derived and when the dropped one is the
// unique one. That silent drop is pinned as it is today.
func TestCharNormalizeIndexSpecs(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   []domain.IndexSpec
		want []domain.IndexSpec
	}{
		{"nil", nil, []domain.IndexSpec{}},
		{"empty", []domain.IndexSpec{}, []domain.IndexSpec{}},
		{"trimmed", []domain.IndexSpec{{Name: " n ", Fields: []string{" a ", "", "  ", "a"}, Unique: true}},
			[]domain.IndexSpec{{Name: "n", Fields: []string{"a", "a"}, Unique: true}}},
		{"derived name and byte order", []domain.IndexSpec{{Fields: []string{"b", "a"}}, {Name: "a", Fields: []string{"y"}}, {Name: "B", Fields: []string{"x"}}, {Name: "  ", Fields: []string{"_"}}},
			[]domain.IndexSpec{{Name: "B", Fields: []string{"x"}}, {Name: "_", Fields: []string{"_"}}, {Name: "a", Fields: []string{"y"}}, {Name: "b_a", Fields: []string{"b", "a"}}}},
		{"names are not checked", []domain.IndexSpec{{Name: `by "x"`, Fields: []string{"first name", "address.city", "a'b"}}},
			[]domain.IndexSpec{{Name: `by "x"`, Fields: []string{"first name", "address.city", "a'b"}}}},
		{"same name: first wins", []domain.IndexSpec{{Name: "x", Fields: []string{"a"}}, {Name: "x", Fields: []string{"b"}, Unique: true}},
			[]domain.IndexSpec{{Name: "x", Fields: []string{"a"}}}},
		{"derived name meets a given one", []domain.IndexSpec{{Fields: []string{"a"}}, {Name: " a ", Fields: []string{"z"}, Unique: true}},
			[]domain.IndexSpec{{Name: "a", Fields: []string{"a"}}}},
	} {
		before := fmt.Sprintf("%#v", tc.in)
		got, err := NormalizeIndexSpecs(tc.in)
		if err != nil || got == nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: NormalizeIndexSpecs = %#v, %v; want %#v", tc.name, got, err, tc.want)
		}
		if after := fmt.Sprintf("%#v", tc.in); after != before {
			t.Errorf("%s: the input was changed from %s to %s", tc.name, before, after)
		}
	}

	for _, tc := range []struct {
		in   []domain.IndexSpec
		want string
	}{
		{[]domain.IndexSpec{{Name: "bad"}}, "index[0]: at least one field is required"},
		{[]domain.IndexSpec{{Name: "ok", Fields: []string{"a"}}, {Name: "ok", Fields: []string{"b"}}, {Name: "bad", Fields: []string{"", " "}}}, "index[2]: at least one field is required"},
		// Checked before the duplicate is dropped.
		{[]domain.IndexSpec{{Name: "x", Fields: []string{"a"}}, {Name: "x"}}, "index[1]: at least one field is required"},
	} {
		got, err := NormalizeIndexSpecs(tc.in)
		if err == nil || err.Error() != tc.want || got != nil {
			t.Errorf("NormalizeIndexSpecs(%+v) = %#v, %v; want %q", tc.in, got, err, tc.want)
		}
	}
}
