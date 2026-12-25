package apirender

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestExportedAPIRendererSeesEveryDeclarationKind pins that the renderer
// behind the golden files of pkg/ledgerdb and pkg/ledgerdbsdk reports each
// kind of declaration, so neither golden test can pass because the renderer
// went blind: constants keep their value, variables their static type,
// structs their fields, tags and field order, methods their receiver kind,
// and unexported names stay out.
//
// It moved here from pkg/ledgerdbsdk with the renderer it tests; what it
// asserts is unchanged.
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
	got, err := Render(dir, varType)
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
		t.Fatalf("rendered API differs:\n%s\ngot:\n%s", Diff(want, got), got)
	}

	// A variable without a declared type and without an entry in the table
	// is an error, not a silent gap in the golden file.
	if _, err := Render(dir, func(string) (string, bool) { return "", false }); err == nil || !strings.Contains(err.Error(), "ErrPlain") {
		t.Fatalf("expected an error naming ErrPlain, got %v", err)
	}
}
