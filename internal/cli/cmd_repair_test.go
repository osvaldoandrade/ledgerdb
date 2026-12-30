package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// repairCLIResult is the outcome of runRepairTestCLI: stdout, the error the
// command returned, and how the CLI classifies that error (the zero
// ExitError when there is none).
type repairCLIResult struct {
	stdout string
	err    error
	exit   ExitError
}

// runRepairTestCLI runs args through runCLI (a process of its own, no
// executor) with --sync=false, so that no write fetches from or pushes to
// an origin whatever LEDGERDB_AUTO_SYNC says, and classifies the error with
// NormalizeError.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func runRepairTestCLI(t *testing.T, args ...string) repairCLIResult {
	t.Helper()
	stdout, err := runCLI(t, append([]string{"--sync=false"}, args...)...)
	return repairCLIResult{stdout: stdout, err: err, exit: NormalizeError(err)}
}

// mustRunRepairTestCLI is runRepairTestCLI for an invocation that must
// succeed: it fails the test when the command returns an error, and returns
// stdout.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func mustRunRepairTestCLI(t *testing.T, args ...string) string {
	t.Helper()
	result := runRepairTestCLI(t, args...)
	if result.err != nil {
		t.Fatalf("ledgerdb %s: %v", strings.Join(args, " "), result.err)
	}
	return result.stdout
}

// initRepairTestRepo creates a repository named "src" with `ledgerdb init`,
// in the given layout and append mode, and one document d1 per collection
// given, whose payload holds a number above 2^53 that a reader must keep
// exactly.
//
// Time: O(k·w) | Space: O(1), where k is len(collections) and w the cost of
// one write.
func initRepairTestRepo(t *testing.T, layout string, collections ...string) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "src")
	mustRunRepairTestCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "src", "--layout", layout, "--history-mode", "append")
	for _, collection := range collections {
		mustRunRepairTestCLI(t, "--repo", repo, "doc", "put", collection, "d1", "--payload", `{"n":9007199254740993}`)
	}
	return repo
}

// removeRepairTestManifest deletes db.yaml of repo, as a plain git clone
// lacks it, and fails the test when it cannot.
//
// Time: O(1) | Space: O(1).
func removeRepairTestManifest(t *testing.T, repo string) {
	t.Helper()
	if err := os.Remove(filepath.Join(repo, "db.yaml")); err != nil {
		t.Fatalf("remove db.yaml: %v", err)
	}
}

// TestCLICloneOfShardedRepositoryServesDocuments reproduces through the CLI
// the bug fixed in #129 (missing db.yaml): db.yaml is not part of git, so a
// clone of a sharded repository used to be read as the flat layout and miss
// its documents. `ledgerdb clone` of a sharded repository (created by
// `ledgerdb init`, whose HEAD names the unborn master branch) must succeed,
// serve the documents with their exact numbers, and record the sharded
// layout in the db.yaml it writes.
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

// TestCLIRepairManifestWritesDetectedFormat checks repair manifest on a
// repository without db.yaml: it writes the layout and history mode it
// detects from the documents and says what it found, its JSON keeps
// warnings an array, and a second run changes nothing and says so, in JSON
// and in text.
func TestCLIRepairManifestWritesDetectedFormat(t *testing.T) {
	repo := initRepairTestRepo(t, "sharded", "users", "orders")
	removeRepairTestManifest(t, repo)

	output := decodeJSON[repairManifestOutput](t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
	if output.Action != "created" || output.Manifest.StreamLayout != "sharded" || output.Manifest.HistoryMode != "append" {
		t.Fatalf("unexpected repair output %+v", output)
	}
	if !output.Detected.Found || output.Detected.Collections != 2 || output.Detected.Ref != "refs/heads/main" {
		t.Fatalf("unexpected detection %+v", output.Detected)
	}
	if output.Warnings == nil {
		t.Fatal("warnings must be an array, not null")
	}

	again := decodeJSON[repairManifestOutput](t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
	if again.Action != "unchanged" || again.Previous == nil {
		t.Fatalf("expected a second repair to be a no-op, got %+v", again)
	}

	text := mustRunRepairTestCLI(t, "--repo", repo, "repair", "manifest")
	if !strings.Contains(text, "unchanged") || !strings.Contains(text, "sharded/append") {
		t.Fatalf("unexpected text output %q", text)
	}
}

// TestCLIRepairManifestRefusesToContradictDocuments checks that repair
// manifest asked for a layout the documents contradict refuses with a
// conflict (exit 4) that points to --force and writes nothing, and that a
// layout that does not exist is a validation error (exit 2).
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

// TestCLIRepairManifestResolvesAmbiguousRepository: a repository whose
// documents mix layouts (written by a client that fell back to flat) cannot
// be opened without db.yaml; `repair manifest` must still run, explain the
// choice and write it when forced.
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

	output := decodeJSON[repairManifestOutput](t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest", "--layout", "sharded", "--history-mode", "append", "--force"))
	if output.Action != "created" || !output.Detected.Ambiguous || len(output.Warnings) == 0 {
		t.Fatalf("unexpected forced repair %+v", output)
	}
	if out := mustRunRepairTestCLI(t, "--repo", repo, "doc", "get", "users", "d1"); !strings.Contains(out, "9007199254740993") {
		t.Fatalf("expected users/d1 after the repair, got %q", out)
	}
}

// TestCLIRepairManifestRequiresRepository checks that repair manifest of a
// directory that holds no repository fails with an error that says the
// repository does not exist.
func TestCLIRepairManifestRequiresRepository(t *testing.T) {
	result := runRepairTestCLI(t, "--repo", t.TempDir(), "repair", "manifest")
	if result.err == nil || !strings.Contains(result.err.Error(), "repository does not exist") {
		t.Fatalf("expected a missing repository error, got %v", result.err)
	}
}

// TestCLIRepairManifestRewritesDamagedManifest: a damaged db.yaml blocks
// every command in the pre-run of the root; `repair manifest` must still
// run and rewrite it, keeping the fields that are still readable.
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

	output := decodeJSON[repairManifestOutput](t, mustRunRepairTestCLI(t, "--repo", repo, "--json", "repair", "manifest"))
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
