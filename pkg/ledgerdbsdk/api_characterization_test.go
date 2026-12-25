package ledgerdbsdk

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// updateAPIGolden rewrites testdata/exported_api.golden from the sources:
//
//	go test ./pkg/ledgerdbsdk -run TestExportedAPIMatchesGolden -update
var updateAPIGolden = flag.Bool("update", false, "rewrite testdata/exported_api.golden from the package sources")

const charAPIGoldenPath = "testdata/exported_api.golden"

// charAPIVariables lists every exported variable of the package by address.
// It gives the API text the static type of variables declared without one
// (reflection on the pointer keeps the interface type, which a value would
// lose), and a variable that is removed or renamed stops this file compiling.
var charAPIVariables = map[string]any{
	"ErrFormatAmbiguous":       &ErrFormatAmbiguous,
	"ErrFsckFailed":            &ErrFsckFailed,
	"ErrHeadChanged":           &ErrHeadChanged,
	"ErrIndexNotOpen":          &ErrIndexNotOpen,
	"ErrInvalidConflictPolicy": &ErrInvalidConflictPolicy,
	"ErrInvalidCursor":         &ErrInvalidCursor,
	"ErrInvalidJSON":           &ErrInvalidJSON,
	"ErrInvalidPatch":          &ErrInvalidPatch,
	"ErrManifestMismatch":      &ErrManifestMismatch,
	"ErrMissingOrderBy":        &ErrMissingOrderBy,
	"ErrNotFound":              &ErrNotFound,
	"ErrRemoteChanged":         &ErrRemoteChanged,
	"ErrRepoPathRequired":      &ErrRepoPathRequired,
	"ErrSchemaViolation":       &ErrSchemaViolation,
	"ErrSyncConflict":          &ErrSyncConflict,
	"ErrWatchRunning":          &ErrWatchRunning,
}

func charAPIVariableType(name string) (string, bool) {
	pointer, ok := charAPIVariables[name]
	if !ok {
		return "", false
	}
	return reflect.TypeOf(pointer).Elem().String(), true
}

// TestExportedAPIMatchesGolden pins the exported API of pkg/ledgerdbsdk as
// text: every exported constant with its value, variable with its static
// type, function and method signature, and type with its exported fields in
// declaration order and their tags (testdata/exported_api.golden).
//
// Programs that embed LedgerDB compile against this surface, and the result
// structs are marshalled to JSON by their field names. The refactor rebuilds
// how the client is constructed and rewrites this package, so a signature, a
// field, a constant value or a method set can change without any behaviour
// test noticing. Any difference fails here; run the test with -update only
// when the API change is intended.
func TestExportedAPIMatchesGolden(t *testing.T) {
	got, err := charRenderAPI(".", charAPIVariableType)
	if err != nil {
		t.Fatalf("render the exported API: %v", err)
	}
	if *updateAPIGolden {
		if err := os.MkdirAll(filepath.Dir(charAPIGoldenPath), 0o755); err != nil {
			t.Fatalf("create testdata: %v", err)
		}
		if err := os.WriteFile(charAPIGoldenPath, []byte(got), 0o644); err != nil {
			t.Fatalf("write %s: %v", charAPIGoldenPath, err)
		}
		return
	}
	raw, err := os.ReadFile(charAPIGoldenPath)
	if err != nil {
		t.Fatalf("read the golden file (create it with -update): %v", err)
	}
	// A Windows checkout may convert the golden file to CRLF line endings.
	want := strings.ReplaceAll(string(raw), "\r\n", "\n")
	if got != want {
		t.Fatalf("the exported API of pkg/ledgerdbsdk changed (%s):\n%s", charAPIGoldenPath, charDiffAPI(want, got))
	}
}

// TestExportedAPIRendererSeesEveryDeclarationKind pins that the renderer
// behind the golden file reports each kind of declaration, so the golden test
// cannot pass because the renderer went blind: constants keep their value,
// variables their static type, structs their fields, tags and field order,
// methods their receiver kind, and unexported names stay out.
func TestExportedAPIRendererSeesEveryDeclarationKind(t *testing.T) {
	dir := t.TempDir()
	source := "package sample\n\n" +
		"import (\n\t\"context\"\n\tstdsql \"database/sql\"\n\t\"errors\"\n)\n\n" +
		"const (\n\tA Kind = iota\n\tB\n\thidden\n)\n\n" +
		"const Limit = 2 * 5\n\n" +
		"type Kind int\n\n" +
		"var ErrTyped error = errors.New(\"typed\")\n\n" +
		"var ErrPlain = errors.New(\"plain\")\n\n" +
		"var internal = 1\n\n" +
		"type Record struct {\n\tID string `json:\"id\"`\n\tRows, Cols int\n\tsecret bool\n\t*stdsql.DB\n}\n\n" +
		"type Opener interface {\n\tOpen(ctx context.Context, name string) (*Record, error)\n\tClose() error\n}\n\n" +
		"type Alias = Record\n\n" +
		"type hiddenType struct{ Field int }\n\n" +
		"func New(ctx context.Context, names ...string) (*Record, error) { return nil, nil }\n\n" +
		"func helper() {}\n\n" +
		"func (r *Record) Save(ctx context.Context) error { return nil }\n\n" +
		"func (r Record) Size() (rows, cols int) { return r.Rows, r.Cols }\n\n" +
		"func (r Record) reset() {}\n\n" +
		"func (h hiddenType) Exported() {}\n"
	if err := os.WriteFile(filepath.Join(dir, "sample.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sample_test.go"), []byte("package sample\n\nfunc OnlyInTests() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	varType := func(name string) (string, bool) {
		if name == "ErrPlain" {
			return "error", true
		}
		return "", false
	}
	got, err := charRenderAPI(dir, varType)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	want := "package sample\n" +
		"\n" +
		"const A Kind = iota // iota == 0\n" +
		"const B Kind = iota // iota == 1\n" +
		"const Limit = 2 * 5\n" +
		"\n" +
		"var ErrPlain error\n" +
		"var ErrTyped error\n" +
		"\n" +
		"func New(context.Context, ...string) (*Record, error)\n" +
		"\n" +
		"type Alias = Record\n" +
		"\n" +
		"type Kind int\n" +
		"\n" +
		"type Opener interface {\n" +
		"\tClose() error\n" +
		"\tOpen(context.Context, string) (*Record, error)\n" +
		"}\n" +
		"\n" +
		"type Record struct {\n" +
		"\tID string `json:\"id\"`\n" +
		"\tRows int\n" +
		"\tCols int\n" +
		"\t*database/sql.DB\n" +
		"\t// has unexported fields\n" +
		"}\n" +
		"func (*Record) Save(context.Context) error\n" +
		"func (Record) Size() (int, int)\n"
	if got != want {
		t.Fatalf("rendered API differs:\n%s\ngot:\n%s", charDiffAPI(want, got), got)
	}

	// A variable without a declared type and without an entry in the table
	// is an error, not a silent gap in the golden file.
	if _, err := charRenderAPI(dir, func(string) (string, bool) { return "", false }); err == nil || !strings.Contains(err.Error(), "ErrPlain") {
		t.Fatalf("expected an error naming ErrPlain, got %v", err)
	}
}
