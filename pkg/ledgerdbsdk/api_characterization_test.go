package ledgerdbsdk

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/apirender"
)

// updateAPIGolden rewrites testdata/exported_api.golden from the sources:
//
//	go test ./pkg/ledgerdbsdk -run TestExportedAPIMatchesGolden -update
//
// It is a package variable because the flag package registers flags before
// the tests run; nothing but the flag package writes it.
var updateAPIGolden = flag.Bool("update", false, "rewrite testdata/exported_api.golden from the package sources")

// charAPIGoldenPath is the golden copy of this package's exported API,
// relative to the package directory the test runs in.
const charAPIGoldenPath = "testdata/exported_api.golden"

// charAPIVariables returns every exported variable of the package by name
// and address. charAPIVariableType reads the static type of a variable
// declared without one from it (reflection on the pointer keeps the
// interface type, which a value would lose), and
// TestExportedErrorsHaveTheseTexts reads every error's text through it. A
// variable that is removed or renamed stops this file compiling; one that is
// added and missing here fails both tests.
//
// Why a function: each caller gets its own table, so no test can change
// what another one reads.
//
// Time: O(v) | Space: O(v), where v is the number of exported variables.
func charAPIVariables() map[string]any {
	return map[string]any{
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
}

// charAPIVariableType gives the API text the static type of an exported
// variable declared without one, from charAPIVariables; a variable missing
// from that table makes the golden test fail with its name.
//
// Time: O(v) | Space: O(v), where v is the number of exported variables:
// the table is built on each call, once per variable declared without a
// type.
func charAPIVariableType(name string) (string, bool) {
	pointer, ok := charAPIVariables()[name]
	if !ok {
		return "", false
	}
	return reflect.TypeOf(pointer).Elem().String(), true
}

// TestExportedAPIMatchesGolden pins the exported API of pkg/ledgerdbsdk as
// text: every exported constant with its value, variable with its static
// type, function and method signature, and type with its exported fields in
// declaration order and their tags (testdata/exported_api.golden). The text
// comes from the renderer shared with pkg/ledgerdb
// (internal/testutil/apirender), whose own test checks that it sees every
// kind of declaration.
//
// Programs that embed LedgerDB compile against this surface, and the result
// structs are marshalled to JSON by their field names. The refactor rebuilds
// how the client is constructed and rewrites this package, so a signature, a
// field, a constant value or a method set can change without any behaviour
// test noticing. Any difference fails here; run the test with -update only
// when the API change is intended.
func TestExportedAPIMatchesGolden(t *testing.T) {
	got, err := apirender.Render(".", charAPIVariableType)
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
		t.Fatalf("the exported API of pkg/ledgerdbsdk changed (%s):\n%s", charAPIGoldenPath, apirender.Diff(want, got))
	}
}
