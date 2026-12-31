package cli

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestIntegrityVerifyFailOnIssues checks --fail-on-issues on the error a
// command returns: a clean repository passes, and once a stream is broken
// (its HEAD names a transaction that does not exist) verify still succeeds
// without the flag but fails with it, with an ExitError of exit code 4
// (conflict). Scripts gate on that code; TestCharacterizationIntegrityIssues
// pins the text and the streams.
func TestIntegrityVerifyFailOnIssues(t *testing.T) {
	testutil.RequireGitOnPath(t)
	repo := filepath.Join(t.TempDir(), "repo")
	if _, err := runCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "t"); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "put", "c", "d1", "--payload", `{"a":1}`); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := runCLI(t, "--repo", repo, "--json", "integrity", "verify", "--fail-on-issues"); err != nil {
		t.Fatalf("clean repository must pass: %v", err)
	}

	// Add a stream whose HEAD points to a transaction that does not exist.
	charCorruptStream(t, repo, "documents/c/ab/cd/DOC_"+strings.Repeat("ab", 32))

	// Without the flag issues are reported and the command succeeds.
	if _, err := runCLI(t, "--repo", repo, "--json", "integrity", "verify"); err != nil {
		t.Fatalf("verify without --fail-on-issues must exit 0: %v", err)
	}
	_, err := runCLI(t, "--repo", repo, "--json", "integrity", "verify", "--fail-on-issues")
	var exitErr ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != ExitConflict {
		t.Fatalf("expected conflict exit with --fail-on-issues, got %v", err)
	}
}
