package apirender

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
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
		t.Fatalf("rendered API differs:\n%s\ngot:\n%s", testutil.Diff(want, got, nil), got)
	}

	// A variable without a declared type and without an entry in the table
	// is an error, not a silent gap in the golden file.
	if _, err := Render(dir, func(string) (string, bool) { return "", false }); err == nil || !strings.Contains(err.Error(), "ErrPlain") {
		t.Fatalf("expected an error naming ErrPlain, got %v", err)
	}
}

// recordedTB stands in for the testing.TB of a golden test, so that a test
// of Check can see it fail: Fatalf keeps the message and ends the goroutine
// of the call, as a failing test does. Every other method is that of the
// test it embeds.
//
// Concurrency: one goroutine calls it; the test reads failure once that
// goroutine has ended.
type recordedTB struct {
	testing.TB
	failure string
}

// Helper marks nothing: the lines recordedTB reports are read by a test, not
// by a person.
func (r *recordedTB) Helper() {}

// Fatalf keeps the message and ends the calling goroutine.
func (r *recordedTB) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// TestCheckComparesWithItsGoldenFile runs Check, the golden test both public
// packages call, on a package made up for it: without a golden file it
// fails and names -update; with update it writes the file and passes; the
// file then passes as it is and with the CRLF line endings of a Windows
// checkout; and once the package exports one more function it fails with
// the package, the path of the file and the line that is new.
//
// The two golden tests only ever take the path where nothing changed, so
// without this test a Check that stopped comparing would pass both.
func TestCheckComparesWithItsGoldenFile(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "sample.go")
	if err := os.WriteFile(source, []byte("package sample\n\nfunc Kept() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	golden := filepath.Join("testdata", "api.golden")
	noVars := func(string) (string, bool) { return "", false }
	// check returns the failure of one run of Check, "" when it passed. Check
	// runs on a goroutine of its own because a failure ends its goroutine.
	check := func(update bool) string {
		tb := &recordedTB{TB: t}
		done := make(chan struct{})
		go func() {
			defer close(done)
			Check(tb, "pkg/sample", golden, update, noVars)
		}()
		<-done
		return tb.failure
	}

	if failure := check(false); !strings.Contains(failure, "-update") {
		t.Fatalf("without a golden file Check must fail and name -update, got %q", failure)
	}
	if failure := check(true); failure != "" {
		t.Fatalf("Check with update failed: %s", failure)
	}
	want := "package sample\n\nfunc Kept()\n"
	if written, err := os.ReadFile(golden); err != nil || string(written) != want {
		t.Fatalf("golden file after update = %q, %v; want %q", written, err, want)
	}
	if failure := check(false); failure != "" {
		t.Fatalf("Check against the file it wrote failed: %s", failure)
	}
	if err := os.WriteFile(golden, []byte(strings.ReplaceAll(want, "\n", "\r\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	if failure := check(false); failure != "" {
		t.Fatalf("Check against a golden file with CRLF line endings failed: %s", failure)
	}

	if err := os.WriteFile(source, []byte("package sample\n\nfunc Kept() {}\n\nfunc Added() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	failure := check(false)
	for _, part := range []string{"the exported API of pkg/sample changed", golden, "+ func Added()"} {
		if !strings.Contains(failure, part) {
			t.Errorf("the failure of a changed API lacks %q:\n%s", part, failure)
		}
	}
	if written, err := os.ReadFile(golden); err != nil || strings.Contains(string(written), "Added") {
		t.Errorf("Check without update must leave the golden file alone, got %q, %v", written, err)
	}
}
