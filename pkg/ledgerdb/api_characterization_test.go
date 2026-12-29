package ledgerdb

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/apirender"
)

// updateAPIGolden rewrites testdata/exported_api.golden from the sources:
//
//	go test ./pkg/ledgerdb -run TestExportedAPIMatchesGolden -update
//
// It is a package variable because the flag package registers flags before
// the tests run; nothing but the flag package writes it.
var updateAPIGolden = flag.Bool("update", false, "rewrite testdata/exported_api.golden from the package sources")

// charAPIGoldenPath is the golden copy of this package's exported API,
// relative to the package directory the test runs in.
const charAPIGoldenPath = "testdata/exported_api.golden"

// charAPIVariableType gives the API text the static type of exported
// variables declared without one. The package exports no variable today; one
// added later makes the golden test fail until it is listed here.
func charAPIVariableType(string) (string, bool) {
	return "", false
}

// TestExportedAPIMatchesGolden pins the exported API of pkg/ledgerdb as text
// (testdata/exported_api.golden): today a single function, Execute, which
// returns the process exit code. The text comes from the renderer shared
// with pkg/ledgerdbsdk (internal/testutil/apirender), whose own test checks
// that it sees every kind of declaration.
//
// cmd/ledgerdb and any program that embeds the CLI compile against it. The
// refactor makes this package the composition root that hands internal/wire
// to the CLI, so Execute is rewritten: its signature must stay, and nothing
// that belongs to the wiring may become exported by accident. Any difference
// fails here; run the test with -update only when the API change is intended.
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
		t.Fatalf("the exported API of pkg/ledgerdb changed (%s):\n%s", charAPIGoldenPath, apirender.Diff(want, got))
	}
}
