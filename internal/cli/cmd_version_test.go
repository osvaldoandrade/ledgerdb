package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/spf13/cobra"
)

// setBuildInfo stands in for the -X linker flags release builds pass: it
// sets the version, commit and date of buildinfo for the rest of the test
// and restores the previous values when the test ends.
//
// Requires: a test that does not run in parallel with others, since the
// values are package variables every command reads.
func setBuildInfo(t *testing.T, version, commit, date string) {
	t.Helper()
	savedVersion, savedCommit, savedDate := buildinfo.Version, buildinfo.Commit, buildinfo.Date
	t.Cleanup(func() {
		buildinfo.Version, buildinfo.Commit, buildinfo.Date = savedVersion, savedCommit, savedDate
	})
	buildinfo.Version, buildinfo.Commit, buildinfo.Date = version, commit, date
}

// TestVersionCommandReportsLinkerValues checks that version prints the
// values stamped at link time, as a JSON object with exactly the keys
// version, commit and date, and as three "Key: value" lines: the build that
// a bug report names.
func TestVersionCommandReportsLinkerValues(t *testing.T) {
	isolateCLIEnv(t)
	const commit = "0123456789abcdef0123456789abcdef01234567"
	setBuildInfo(t, "v1.2.3", commit, "2026-12-20T10:00:00Z")

	out := invokeCLI(t, "version", "--json")
	if out.ExitCode != 0 || out.Stderr != "" {
		t.Fatalf("version --json: exit %d, stderr %q", out.ExitCode, out.Stderr)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out.Stdout), &got); err != nil {
		t.Fatalf("version --json is not JSON: %v (%s)", err, out.Stdout)
	}
	want := map[string]any{"version": "v1.2.3", "commit": commit, "date": "2026-12-20T10:00:00Z"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("version --json = %v, want %v", got, want)
	}

	out = invokeCLI(t, "version")
	wantText := "Version: v1.2.3\nCommit: " + commit + "\nDate: 2026-12-20T10:00:00Z\n"
	if out.ExitCode != 0 || out.Stdout != wantText {
		t.Fatalf("version: exit %d, stdout %q, want %q", out.ExitCode, out.Stdout, wantText)
	}
}

// TestVersionFlagMatchesVersionCommand checks that --version prints the
// version alone, the same value the version command reports.
func TestVersionFlagMatchesVersionCommand(t *testing.T) {
	isolateCLIEnv(t)
	setBuildInfo(t, "v1.2.3", "abc", "2026-12-20T10:00:00Z")

	out := invokeCLI(t, "--version")
	if out.ExitCode != 0 || out.Stdout != "v1.2.3\n" {
		t.Fatalf("--version: exit %d, stdout %q", out.ExitCode, out.Stdout)
	}
}

// TestWriteVersionKeepsUnknownFields checks the output of a build whose
// commit and date are unknown: the JSON keeps both keys with empty values,
// so callers never probe for them, and the text says "(unknown)".
func TestWriteVersionKeepsUnknownFields(t *testing.T) {
	info := buildinfo.Info{Version: "dev"}

	jsonOut := runWriteVersion(t, info, true)
	var got map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &got); err != nil {
		t.Fatalf("not JSON: %v (%s)", err, jsonOut)
	}
	// Keys stay present when unknown so callers never probe for them.
	want := map[string]any{"version": "dev", "commit": "", "date": ""}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("JSON = %v, want %v", got, want)
	}

	textOut := runWriteVersion(t, info, false)
	if wantText := "Version: dev\nCommit: (unknown)\nDate: (unknown)\n"; textOut != wantText {
		t.Fatalf("text = %q, want %q", textOut, wantText)
	}
}

// TestVersionCommandIgnoresRepository checks that version runs where the
// manifest of --repo cannot be read, where status fails: it reads no
// repository, so it answers wherever it is run.
func TestVersionCommandIgnoresRepository(t *testing.T) {
	isolateCLIEnv(t)
	setBuildInfo(t, "v1.2.3", "abc", "2026-12-20T10:00:00Z")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "db.yaml"), []byte("version: not-a-number\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Control: commands that load the manifest fail on this repository.
	if out := invokeCLI(t, "--repo", dir, "status"); out.ExitCode == 0 {
		t.Fatalf("status on a broken manifest unexpectedly succeeded: %q", out.Stdout)
	}

	out := invokeCLI(t, "--repo", dir, "--json", "version")
	if out.ExitCode != 0 || out.Stderr != "" {
		t.Fatalf("version must not depend on --repo: exit %d, stderr %q", out.ExitCode, out.Stderr)
	}
}

// runWriteVersion returns what writeVersion prints for info, as JSON or as
// text, and fails the test when it returns an error.
func runWriteVersion(t *testing.T, info buildinfo.Info, asJSON bool) string {
	t.Helper()
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := writeVersion(cmd, info, asJSON); err != nil {
		t.Fatalf("writeVersion: %v", err)
	}
	return out.String()
}
