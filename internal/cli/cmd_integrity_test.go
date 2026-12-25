package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// execIntegrityTestCLI runs one CLI invocation in-process.
func execIntegrityTestCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	cmd := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return stdout.String(), err
}

func decodeJSONObject(t *testing.T, raw string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("invalid JSON %q: %v", raw, err)
	}
	return out
}

func objectKeys(m map[string]any) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

func TestIntegrityVerifyCLI(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	if _, err := execIntegrityTestCLI(t, "--repo", repo, "init", "--name", "t", "--layout", "sharded", "--history-mode", "append"); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := execIntegrityTestCLI(t, "--repo", repo, "--sync=false", "doc", "put", "items", "a", "--payload", `{"v":1.50}`); err != nil {
		t.Fatalf("put: %v", err)
	}

	// The default verify keeps its historical JSON shape.
	out, err := execIntegrityTestCLI(t, "--repo", repo, "--json", "integrity", "verify")
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if got := decodeJSONObject(t, out); objectKeys(got) != "streams,valid" || got["streams"] != float64(1) {
		t.Fatalf("unexpected default output %s", out)
	}
	if out, err := execIntegrityTestCLI(t, "--repo", repo, "--json", "integrity", "verify", "--deep", "--workers", "2"); err != nil || objectKeys(decodeJSONObject(t, out)) != "streams,valid" {
		t.Fatalf("deep verify: %s %v", out, err)
	}

	out, err = execIntegrityTestCLI(t, "--repo", repo, "--json", "integrity", "verify", "--incremental")
	if err != nil {
		t.Fatalf("incremental: %v", err)
	}
	first := decodeJSONObject(t, out)
	if first["mode"] != "incremental" || first["streams"] != float64(1) || first["ref_updated"] != true ||
		first["verified_ref"] != "refs/ledgerdb/verified" || first["commit"] == nil {
		t.Fatalf("unexpected incremental output %s", out)
	}

	out, err = execIntegrityTestCLI(t, "--repo", repo, "--json", "integrity", "verify", "--incremental")
	if err != nil {
		t.Fatalf("incremental again: %v", err)
	}
	second := decodeJSONObject(t, out)
	if second["streams"] != float64(0) || second["ref_updated"] != false || second["base_commit"] != first["commit"] {
		t.Fatalf("unexpected second incremental output %s", out)
	}

	out, err = execIntegrityTestCLI(t, "--repo", repo, "integrity", "verify", "--since", first["commit"].(string))
	if err != nil || !strings.Contains(out, "Mode: since, streams changed since") {
		t.Fatalf("since (text): %q %v", out, err)
	}

	for _, args := range [][]string{
		{"--incremental", "--since", "main"},
		{"--workers", "-1"},
		{"--since", strings.Repeat("0", 40)},
	} {
		_, err := execIntegrityTestCLI(t, append([]string{"--repo", repo, "--json", "integrity", "verify"}, args...)...)
		if exit := NormalizeError(err); exit.Code != ExitInvalid || exit.Kind != KindValidation {
			t.Fatalf("%v: expected a validation error (exit %d), got %+v", args, ExitInvalid, exit)
		}
	}
}
