package ledgerdb

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// updateAPIGolden rewrites testdata/exported_api.golden from the sources:
//
//	go test ./pkg/ledgerdb -run TestExportedAPIMatchesGolden -update
var updateAPIGolden = flag.Bool("update", false, "rewrite testdata/exported_api.golden from the package sources")

const charAPIGoldenPath = "testdata/exported_api.golden"

// charAPIVariableType gives the API text the static type of exported
// variables declared without one. The package exports no variable today; one
// added later makes the golden test fail until it is listed here.
func charAPIVariableType(string) (string, bool) {
	return "", false
}

// TestExportedAPIMatchesGolden pins the exported API of pkg/ledgerdb as text
// (testdata/exported_api.golden): today a single function, Execute, which
// returns the process exit code.
//
// cmd/ledgerdb and any program that embeds the CLI compile against it. The
// refactor makes this package the composition root that hands internal/wire
// to the CLI, so Execute is rewritten: its signature must stay, and nothing
// that belongs to the wiring may become exported by accident. Any difference
// fails here; run the test with -update only when the API change is intended.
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
		t.Fatalf("the exported API of pkg/ledgerdb changed (%s):\n%s", charAPIGoldenPath, charDiffAPI(want, got))
	}
}
