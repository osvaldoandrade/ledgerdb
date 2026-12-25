package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type repairCLIResult struct {
	stdout string
	err    error
	exit   ExitError
}

// runRepairTestCLI runs the real command tree in-process, like the binary
// would, with auto-sync disabled (no remote).
func runRepairTestCLI(t *testing.T, args ...string) repairCLIResult {
	t.Helper()
	root := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(append([]string{"--sync=false"}, args...))
	err := root.ExecuteContext(context.Background())
	return repairCLIResult{stdout: stdout.String(), err: err, exit: NormalizeError(err)}
}

func mustRunRepairTestCLI(t *testing.T, args ...string) string {
	t.Helper()
	result := runRepairTestCLI(t, args...)
	if result.err != nil {
		t.Fatalf("ledgerdb %s: %v", strings.Join(args, " "), result.err)
	}
	return result.stdout
}

// initRepairTestRepo creates a repository with `ledgerdb init` and one
// document per collection given.
func initRepairTestRepo(t *testing.T, layout string, collections ...string) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "src")
	mustRunRepairTestCLI(t, "--repo", repo, "init", "--name", "src", "--layout", layout, "--history-mode", "append")
	for _, collection := range collections {
		mustRunRepairTestCLI(t, "--repo", repo, "doc", "put", collection, "d1", "--payload", `{"n":9007199254740993}`)
	}
	return repo
}

func removeRepairTestManifest(t *testing.T, repo string) {
	t.Helper()
	if err := os.Remove(filepath.Join(repo, "db.yaml")); err != nil {
		t.Fatalf("remove db.yaml: %v", err)
	}
}

func decodeRepairOutput(t *testing.T, raw string) repairManifestOutput {
	t.Helper()
	var output repairManifestOutput
	if err := json.Unmarshal([]byte(raw), &output); err != nil {
		t.Fatalf("decode repair output %q: %v", raw, err)
	}
	return output
}

// Reproduces B2 through the CLI: `ledgerdb clone` of a sharded repository
// (created by `ledgerdb init`, whose HEAD names the unborn master branch)
// must succeed and serve the documents.
func TestCLICloneOfShardedRepositoryServesDocuments(t *testing.T) {
	src := initRepairTestRepo(t, "sharded", "users")
	dst := filepath.Join(t.TempDir(), "dst")

	mustRunRepairTestCLI(t, "clone", src, dst)
	out := mustRunRepairTestCLI(t, "--repo", dst, "--json", "doc", "get", "users", "d1")
	var got struct {
		Doc json.RawMessage `json:"doc"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("decode doc get: %v (%s)", err, out)
	}
	if !strings.Contains(string(got.Doc), "9007199254740993") {
		t.Fatalf("expected the document (with its exact number), got %s", got.Doc)
	}

	status := mustRunRepairTestCLI(t, "--repo", dst, "--json", "status")
	if !strings.Contains(status, `"stream_layout": "sharded"`) {
		t.Fatalf("expected the clone's db.yaml to record sharded, got %s", status)
	}
}

func TestCLIRepairManifestWritesDetectedFormat(t *testing.T) {
	repo := initRepairTestRepo(t, "sharded", "users", "orders")
	removeRepairTestManifest(t, repo)

	output := decodeRepairOutput(t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
	if output.Action != "created" || output.Manifest.StreamLayout != "sharded" || output.Manifest.HistoryMode != "append" {
		t.Fatalf("unexpected repair output %+v", output)
	}
	if !output.Detected.Found || output.Detected.Collections != 2 || output.Detected.Ref != "refs/heads/main" {
		t.Fatalf("unexpected detection %+v", output.Detected)
	}
	if output.Warnings == nil {
		t.Fatal("warnings must be an array, not null")
	}

	again := decodeRepairOutput(t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
	if again.Action != "unchanged" || again.Previous == nil {
		t.Fatalf("expected a second repair to be a no-op, got %+v", again)
	}

	text := mustRunRepairTestCLI(t, "--repo", repo, "repair", "manifest")
	if !strings.Contains(text, "unchanged") || !strings.Contains(text, "sharded/append") {
		t.Fatalf("unexpected text output %q", text)
	}
}

func TestCLIRepairManifestRefusesToContradictDocuments(t *testing.T) {
	repo := initRepairTestRepo(t, "sharded", "users")
	removeRepairTestManifest(t, repo)

	result := runRepairTestCLI(t, "--repo", repo, "repair", "manifest", "--layout", "flat")
	if result.exit.Code != ExitConflict || result.exit.Kind != KindConflict || !strings.Contains(result.exit.Error(), "--force") {
		t.Fatalf("expected a conflict pointing to --force, got %d %s: %v", result.exit.Code, result.exit.Kind, result.err)
	}
	if _, err := os.Stat(filepath.Join(repo, "db.yaml")); !os.IsNotExist(err) {
		t.Fatalf("db.yaml must not be written on refusal, got %v", err)
	}

	invalid := runRepairTestCLI(t, "--repo", repo, "repair", "manifest", "--layout", "diagonal")
	if invalid.exit.Code != ExitInvalid || invalid.exit.Kind != KindValidation {
		t.Fatalf("expected a validation error, got %d %s: %v", invalid.exit.Code, invalid.exit.Kind, invalid.err)
	}
}

// A repository whose documents mix layouts (written by a client that fell
// back to flat) cannot be opened without db.yaml; `repair manifest` must
// still run, explain the choice and write it when forced.
func TestCLIRepairManifestResolvesAmbiguousRepository(t *testing.T) {
	repo := initRepairTestRepo(t, "sharded", "users")
	mustRunRepairTestCLI(t, "--repo", repo, "repair", "manifest", "--layout", "flat", "--force")
	mustRunRepairTestCLI(t, "--repo", repo, "doc", "put", "orders", "d1", "--payload", `{}`)
	removeRepairTestManifest(t, repo)

	blocked := runRepairTestCLI(t, "--repo", repo, "doc", "get", "users", "d1")
	if blocked.err == nil || !strings.Contains(blocked.err.Error(), "repair manifest") {
		t.Fatalf("expected reads to point to `repair manifest`, got %v", blocked.err)
	}

	undecided := runRepairTestCLI(t, "--repo", repo, "repair", "manifest")
	if undecided.exit.Code != ExitInvalid || !strings.Contains(undecided.exit.Error(), "--layout") {
		t.Fatalf("expected a validation error asking for --layout, got %d: %v", undecided.exit.Code, undecided.err)
	}
	unforced := runRepairTestCLI(t, "--repo", repo, "repair", "manifest", "--layout", "sharded", "--history-mode", "append")
	if unforced.exit.Code != ExitConflict {
		t.Fatalf("expected a conflict without --force, got %d: %v", unforced.exit.Code, unforced.err)
	}

	output := decodeRepairOutput(t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest", "--layout", "sharded", "--history-mode", "append", "--force"))
	if output.Action != "created" || !output.Detected.Ambiguous || len(output.Warnings) == 0 {
		t.Fatalf("unexpected forced repair %+v", output)
	}
	if out := mustRunRepairTestCLI(t, "--repo", repo, "doc", "get", "users", "d1"); !strings.Contains(out, "9007199254740993") {
		t.Fatalf("expected users/d1 after the repair, got %q", out)
	}
}

func TestCLIRepairManifestRequiresRepository(t *testing.T) {
	result := runRepairTestCLI(t, "--repo", t.TempDir(), "repair", "manifest")
	if result.err == nil || !strings.Contains(result.err.Error(), "repository does not exist") {
		t.Fatalf("expected a missing repository error, got %v", result.err)
	}
}

// A damaged db.yaml blocks every command in the root hook; `repair manifest`
// must still run and rewrite it, keeping the fields that are still readable.
func TestCLIRepairManifestRewritesDamagedManifest(t *testing.T) {
	repo := initRepairTestRepo(t, "sharded", "users")
	damaged := "version: 2\nname: shop\nstream_layout: shardd\nhistory_mode: append\napplied_migrations: 0001_init\n"
	if err := os.WriteFile(filepath.Join(repo, "db.yaml"), []byte(damaged), 0o644); err != nil {
		t.Fatalf("write db.yaml: %v", err)
	}

	blocked := runRepairTestCLI(t, "--repo", repo, "doc", "get", "users", "d1")
	if blocked.err == nil || !strings.Contains(blocked.err.Error(), "repair manifest") {
		t.Fatalf("expected the parse error to point to `repair manifest`, got %v", blocked.err)
	}

	output := decodeRepairOutput(t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
	if output.Action != "updated" || output.Manifest.StreamLayout != "sharded" || output.Manifest.Name != "shop" || len(output.Warnings) != 1 {
		t.Fatalf("unexpected repair of a damaged db.yaml: %+v", output)
	}
	raw, err := os.ReadFile(filepath.Join(repo, "db.yaml"))
	if err != nil || !strings.Contains(string(raw), "applied_migrations: 0001_init") {
		t.Fatalf("expected applied_migrations to survive the rewrite, got %q (%v)", raw, err)
	}
	if out := mustRunRepairTestCLI(t, "--repo", repo, "doc", "get", "users", "d1"); !strings.Contains(out, "9007199254740993") {
		t.Fatalf("expected users/d1 after the repair, got %q", out)
	}
}
