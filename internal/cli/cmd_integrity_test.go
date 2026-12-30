package cli

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestIntegrityVerifyCLI checks the JSON of integrity verify in each mode:
// the default and --deep keep their historical shape (streams and valid
// only), --incremental records what it verified in refs/ledgerdb/verified
// and verifies nothing again on a second run, --since prints its text
// header, and flags that cannot go together, a negative worker count and a
// commit that does not exist are validation errors (exit 2).
func TestIntegrityVerifyCLI(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	if _, err := runCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "t", "--layout", "sharded", "--history-mode", "append"); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "put", "items", "a", "--payload", `{"v":1.50}`); err != nil {
		t.Fatalf("put: %v", err)
	}

	// The default verify keeps its historical JSON shape.
	out, err := runCLI(t, "--repo", repo, "--json", "integrity", "verify")
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if got := decodeJSON[map[string]any](t, out); strings.Join(sortedKeys(got), ",") != "streams,valid" || got["streams"] != float64(1) {
		t.Fatalf("unexpected default output %s", out)
	}
	if out, err := runCLI(t, "--repo", repo, "--json", "integrity", "verify", "--deep", "--workers", "2"); err != nil || strings.Join(sortedKeys(decodeJSON[map[string]any](t, out)), ",") != "streams,valid" {
		t.Fatalf("deep verify: %s %v", out, err)
	}

	out, err = runCLI(t, "--repo", repo, "--json", "integrity", "verify", "--incremental")
	if err != nil {
		t.Fatalf("incremental: %v", err)
	}
	first := decodeJSON[map[string]any](t, out)
	if first["mode"] != "incremental" || first["streams"] != float64(1) || first["ref_updated"] != true ||
		first["verified_ref"] != "refs/ledgerdb/verified" || first["commit"] == nil {
		t.Fatalf("unexpected incremental output %s", out)
	}

	out, err = runCLI(t, "--repo", repo, "--json", "integrity", "verify", "--incremental")
	if err != nil {
		t.Fatalf("incremental again: %v", err)
	}
	second := decodeJSON[map[string]any](t, out)
	if second["streams"] != float64(0) || second["ref_updated"] != false || second["base_commit"] != first["commit"] {
		t.Fatalf("unexpected second incremental output %s", out)
	}

	out, err = runCLI(t, "--repo", repo, "integrity", "verify", "--since", first["commit"].(string))
	if err != nil || !strings.Contains(out, "Mode: since, streams changed since") {
		t.Fatalf("since (text): %q %v", out, err)
	}

	for _, args := range [][]string{
		{"--incremental", "--since", "main"},
		{"--workers", "-1"},
		{"--since", strings.Repeat("0", 40)},
	} {
		_, err := runCLI(t, append([]string{"--repo", repo, "--json", "integrity", "verify"}, args...)...)
		if exit := NormalizeError(err); exit.Code != ExitInvalid || exit.Kind != KindValidation {
			t.Fatalf("%v: expected a validation error (exit %d), got %+v", args, ExitInvalid, exit)
		}
	}
}
