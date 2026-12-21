package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
)

// healthyRepoForDoctor returns a repository with a manifest, one document,
// gc.auto=0 and a synced sidecar.
func healthyRepoForDoctor(t *testing.T) (string, string) {
	t.Helper()
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "users", "u1", `{"name":"ada"}`)
	config := filepath.Join(repo, "config")
	data, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, append(data, []byte("[gc]\n\tauto = 0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(t.TempDir(), "index.db")
	cliSyncIndexForTest(t, repo, db)
	return repo, db
}

func runDoctorForTest(t *testing.T, repo string, extra ...string) (int, doctorOutput, string) {
	t.Helper()
	code, stdout, stderr := cliInvokeForTest(t, append([]string{"--repo", repo, "--json", "doctor"}, extra...)...)
	var out doctorOutput
	if stdout != "" {
		if err := json.Unmarshal([]byte(stdout), &out); err != nil {
			t.Fatalf("doctor output is not JSON: %v: %q", err, stdout)
		}
	}
	return code, out, stderr
}

func doctorCheckForTest(t *testing.T, out doctorOutput, name string) doctorCheckOutput {
	t.Helper()
	for _, check := range out.Checks {
		if check.Name == name {
			return check
		}
	}
	t.Fatalf("check %s missing: %+v", name, out.Checks)
	return doctorCheckOutput{}
}

func TestDoctorHealthyRepositoryExitsZero(t *testing.T) {
	repo, db := healthyRepoForDoctor(t)
	code, out, stderr := runDoctorForTest(t, repo, "--db", db)
	if code != 0 || stderr != "" || out.Status != "ok" {
		t.Fatalf("expected a healthy report, got %d %q %+v", code, stderr, out.Checks)
	}
	if out.Sidecar == nil || out.Sidecar.BehindCommits != 0 || out.Sidecar.LastCommit != out.Main.Hash || !out.Main.Exists {
		t.Fatalf("unexpected sidecar/main %+v %+v", out.Sidecar, out.Main)
	}
	if out.StaleLocks == nil || len(out.StaleLocks) != 0 || !out.Manifest.Present || !out.GCAuto.Set {
		t.Fatalf("unexpected details %+v", out)
	}

	// Stable JSON keys (arrays never null).
	_, raw, _ := cliInvokeForTest(t, "--repo", repo, "--json", "doctor", "--db", db)
	var shape map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &shape); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"status", "repo", "checked_at", "checks", "main", "manifest", "objects", "stale_locks", "gc_auto", "remote", "sidecar", "maintenance"} {
		if _, ok := shape[key]; !ok {
			t.Fatalf("doctor JSON lacks %q: %s", key, raw)
		}
	}
	if string(shape["stale_locks"]) != "[]" {
		t.Fatalf("stale_locks must be an empty array, got %s", shape["stale_locks"])
	}

	code, text, _ := cliInvokeForTest(t, "--repo", repo, "doctor")
	if code != 0 || !strings.Contains(text, "Status:") || !strings.Contains(text, "loose_objects") {
		t.Fatalf("unexpected text report (%d): %q", code, text)
	}
}

func TestDoctorWarnings(t *testing.T) {
	cases := []struct {
		name  string
		check string
		craft func(t *testing.T, repo, db string)
	}{
		{"stale lock", doctorapp.CheckStaleLocks, func(t *testing.T, repo, _ string) {
			lock := filepath.Join(repo, "refs", "heads", "main.lock")
			if err := os.WriteFile(lock, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			old := time.Now().Add(-time.Hour)
			if err := os.Chtimes(lock, old, old); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing manifest", doctorapp.CheckManifest, func(t *testing.T, repo, _ string) {
			if err := os.Remove(filepath.Join(repo, "db.yaml")); err != nil {
				t.Fatal(err)
			}
		}},
		// Many loose objects: covered with real objects by the gitrepo
		// TestDoctorServiceOnCraftedRepository (5000 files are slow to write).
		{"sidecar behind", doctorapp.CheckSidecar, func(t *testing.T, repo, _ string) {
			cliPutDocForTest(t, repo, "users", "u2", `{"name":"grace"}`)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo, db := healthyRepoForDoctor(t)
			tc.craft(t, repo, db)
			code, out, stderr := runDoctorForTest(t, repo, "--db", db)
			if code != doctorExitWarn || out.Status != "warn" || stderr != "" {
				t.Fatalf("expected exit 1/warn without stderr, got %d %s %q: %+v", code, out.Status, stderr, out.Checks)
			}
			if check := doctorCheckForTest(t, out, tc.check); check.Status != "warn" {
				t.Fatalf("%s = %+v", tc.check, check)
			}
		})
	}
}

func TestDoctorCriticalAndErrors(t *testing.T) {
	repo, db := healthyRepoForDoctor(t)
	if err := os.WriteFile(filepath.Join(repo, "refs", "heads", "main"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, stderr := runDoctorForTest(t, repo, "--db", db)
	if code != doctorExitCritical || out.Status != "critical" || stderr != "" {
		t.Fatalf("an empty main ref must be critical, got %d %+v %q", code, out.Checks, stderr)
	}
	if check := doctorCheckForTest(t, out, doctorapp.CheckMainRef); check.Status != "critical" {
		t.Fatalf("main_ref = %+v", check)
	}

	// A broken manifest is reported, not fatal.
	repo2, _ := healthyRepoForDoctor(t)
	if err := os.WriteFile(filepath.Join(repo2, "db.yaml"), []byte("version: nope\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, _ = runDoctorForTest(t, repo2)
	if code != doctorExitCritical || doctorCheckForTest(t, out, doctorapp.CheckManifest).Status != "critical" {
		t.Fatalf("an invalid db.yaml must be critical, got %d %+v", code, out.Checks)
	}

	code, stdoutOut, stderr := runDoctorForTest(t, t.TempDir())
	if code != ExitInternal || stdoutOut.Status != "" {
		t.Fatalf("a non-repository must fail with an error, got %d %+v", code, stdoutOut)
	}
	if _, message := cliDecodeErrorForTest(t, stderr); !strings.Contains(message, "not a git repository") {
		t.Fatalf("unexpected error %q", stderr)
	}
}
