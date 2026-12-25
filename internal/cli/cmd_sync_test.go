package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// syncCLIEnv prepares a bare remote standing in for the team remote. Pushes
// to a local path use the system git-receive-pack.
func syncCLIEnv(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git CLI not available")
	}
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	t.Setenv("NO_COLOR", "1")
	t.Setenv("LEDGERDB_AUTO_SYNC", "true")
	remote := filepath.Join(t.TempDir(), "remote.git")
	_, err := git.PlainInitWithOptions(remote, &git.PlainInitOptions{
		Bare:        true,
		InitOptions: git.InitOptions{DefaultBranch: plumbing.ReferenceName("refs/heads/main")},
	})
	if err != nil {
		t.Fatalf("init remote: %v", err)
	}
	return remote
}

// syncCLIRun executes the real command tree in-process and returns stdout.
func syncCLIRun(t *testing.T, args ...string) (string, error) {
	t.Helper()
	cmd := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return stdout.String(), err
}

func syncCLIMust(t *testing.T, args ...string) string {
	t.Helper()
	out, err := syncCLIRun(t, args...)
	if err != nil {
		t.Fatalf("ledgerdb %v: %v", args, err)
	}
	return out
}

// syncCLIPair returns a repository initialized with origin (holding one
// published document) and a clone of it with the same manifest.
func syncCLIPair(t *testing.T, remote string) (string, string) {
	t.Helper()
	a := filepath.Join(t.TempDir(), "a")
	syncCLIMust(t, "--repo", a, "init", "--name", "team", "--layout", "sharded", "--history-mode", "append", "--remote", remote)
	syncCLIMust(t, "--repo", a, "doc", "put", "users", "seed", "--payload", `{"v":0}`)

	b := filepath.Join(t.TempDir(), "b")
	syncCLIMust(t, "clone", remote, b)
	manifest, err := os.ReadFile(filepath.Join(a, "db.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b, "db.yaml"), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	return a, b
}

// syncCLIDoc returns users/<docID> from `doc get --json`, compacted.
func syncCLIDoc(t *testing.T, repo, docID string) string {
	t.Helper()
	var got struct {
		Doc json.RawMessage `json:"doc"`
	}
	if err := json.Unmarshal([]byte(syncCLIMust(t, "--repo", repo, "--sync=false", "--json", "doc", "get", "users", docID)), &got); err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, got.Doc); err != nil {
		t.Fatal(err)
	}
	return compact.String()
}

func syncCLIDecode(t *testing.T, out string) syncOutput {
	t.Helper()
	var result syncOutput
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("decode sync output %q: %v", out, err)
	}
	return result
}

func TestSyncCommandIntegratesBothWays(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	syncCLIMust(t, "--repo", a, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	syncCLIMust(t, "--repo", b, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"v":1}`)

	first := syncCLIDecode(t, syncCLIMust(t, "--repo", b, "--json", "sync"))
	if !first.Remote || !first.Pushed || first.Replayed != 0 || len(first.Conflicts) != 0 {
		t.Fatalf("b sync: %+v", first)
	}
	second := syncCLIDecode(t, syncCLIMust(t, "--repo", a, "--json", "sync"))
	if !second.Fetched || second.Replayed != 1 || !second.Pushed || second.OnConflict != "fail" {
		t.Fatalf("a sync: %+v", second)
	}
	third := syncCLIDecode(t, syncCLIMust(t, "--repo", b, "--json", "sync"))
	if !third.FastForwarded || third.Pushed || third.LocalHead != second.LocalHead {
		t.Fatalf("b catch-up sync: %+v", third)
	}

	if got := syncCLIDoc(t, b, "alice"); got != `{"v":1}` {
		t.Fatalf("alice on b = %s", got)
	}

	text := syncCLIMust(t, "--repo", b, "sync")
	if !bytes.Contains([]byte(text), []byte("Pushed: false")) {
		t.Fatalf("unexpected text output:\n%s", text)
	}
}

func TestSyncCommandConflictReportsAndResolves(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	syncCLIMust(t, "--repo", b, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v":"remote"}`)
	syncCLIMust(t, "--repo", b, "sync")
	syncCLIMust(t, "--repo", a, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v":"local"}`)

	_, err := syncCLIRun(t, "--repo", a, "--json", "sync")
	exitErr := NormalizeError(err)
	if exitErr.Code != ExitConflict || exitErr.Kind != KindConflict || exitErr.Retryable {
		t.Fatalf("conflict error = %+v", exitErr)
	}
	var buf bytes.Buffer
	if err := writeCLIError(&buf, exitErr, true); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		Kind      string `json:"kind"`
		Retryable bool   `json:"retryable"`
		Details   struct {
			Docs []struct {
				Collection string `json:"collection"`
				DocID      string `json:"doc_id"`
				Stream     string `json:"stream"`
			} `json:"docs"`
			ConflictsRef string `json:"conflicts_ref"`
		} `json:"details"`
	}
	if err := json.Unmarshal(buf.Bytes(), &payload); err != nil {
		t.Fatalf("decode error JSON %s: %v", buf.String(), err)
	}
	if len(payload.Details.Docs) != 1 || payload.Details.Docs[0].Collection != "users" ||
		payload.Details.Docs[0].DocID != "seed" || payload.Details.ConflictsRef == "" {
		t.Fatalf("conflict details = %s", buf.String())
	}

	resolved := syncCLIDecode(t, syncCLIMust(t, "--repo", a, "--json", "sync", "--on-conflict", "ours"))
	if resolved.Resolution != "ours" || len(resolved.Conflicts) != 1 || !resolved.Pushed ||
		resolved.ConflictsRef != payload.Details.ConflictsRef {
		t.Fatalf("ours sync: %+v", resolved)
	}
	syncCLIMust(t, "--repo", b, "sync")
	if got := syncCLIDoc(t, b, "seed"); got != `{"v":"local"}` {
		t.Fatalf("seed on b = %s, want the local version kept by ours", got)
	}
}

func TestAutoSyncWritesPublishOverRemoteChanges(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	// Each write fetches (fast-forward only), commits and publishes.
	syncCLIMust(t, "--repo", b, "doc", "put", "users", "bob", "--payload", `{"v":1}`)
	syncCLIMust(t, "--repo", a, "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	// a's unpublished commit must survive b's autosync fetches and be
	// replayed by a's next autosync write.
	syncCLIMust(t, "--repo", a, "--sync=false", "doc", "put", "users", "carol", "--payload", `{"v":1}`)
	syncCLIMust(t, "--repo", b, "doc", "put", "users", "bob", "--payload", `{"v":2}`)
	syncCLIMust(t, "--repo", a, "doc", "put", "users", "dave", "--payload", `{"v":1}`)
	syncCLIMust(t, "--repo", b, "sync")

	for _, doc := range []string{"alice", "bob", "carol", "dave", "seed"} {
		if _, err := syncCLIRun(t, "--repo", b, "--sync=false", "--json", "doc", "get", "users", doc); err != nil {
			t.Fatalf("doc %s missing on b: %v", doc, err)
		}
	}
	var verify struct {
		Streams int               `json:"streams"`
		Valid   int               `json:"valid"`
		Issues  []json.RawMessage `json:"issues"`
	}
	if err := json.Unmarshal([]byte(syncCLIMust(t, "--repo", b, "--json", "integrity", "verify")), &verify); err != nil {
		t.Fatal(err)
	}
	if verify.Streams != 5 || verify.Valid != 5 || len(verify.Issues) != 0 {
		t.Fatalf("integrity verify on b: %+v", verify)
	}
}

func TestPushCommandStillPublishesAndRejectsStale(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	syncCLIMust(t, "--repo", a, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	syncCLIMust(t, "--repo", a, "push")
	syncCLIMust(t, "--repo", b, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"v":1}`)
	_, err := syncCLIRun(t, "--repo", b, "push")
	if exitErr := NormalizeError(err); exitErr.Code != ExitConflict || exitErr.Retryable {
		t.Fatalf("stale push error = %+v (%v)", exitErr, err)
	}
}

func TestSyncCommandValidationAndNoRemote(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git CLI not available")
	}
	repo := filepath.Join(t.TempDir(), "solo")
	syncCLIMust(t, "--repo", repo, "init", "--name", "solo")

	_, err := syncCLIRun(t, "--repo", repo, "sync", "--on-conflict", "mine")
	if exitErr := NormalizeError(err); exitErr.Code != ExitInvalid || exitErr.Kind != KindValidation {
		t.Fatalf("invalid policy error = %+v", exitErr)
	}

	result := syncCLIDecode(t, syncCLIMust(t, "--repo", repo, "--json", "sync"))
	if result.Remote || result.Pushed || result.Conflicts == nil {
		t.Fatalf("sync without origin: %+v", result)
	}
}

// TestAmendModeWithARemoteExplainsItself: amend commits have no parent, so
// updating a document the remote already has stops the sync. doctor warns
// about the setup before that happens, and the conflict says why it happened
// and what to use instead.
func TestAmendModeWithARemoteExplainsItself(t *testing.T) {
	remote := syncCLIEnv(t)
	a := filepath.Join(t.TempDir(), "a")
	syncCLIMust(t, "--repo", a, "init", "--name", "team", "--layout", "sharded", "--history-mode", "amend", "--remote", remote)
	syncCLIMust(t, "--repo", a, "doc", "put", "users", "u1", "--payload", `{"v":1}`)

	_, out, _ := runDoctorForTest(t, a)
	if check := doctorCheckForTest(t, out, "remote"); check.Status != "warn" || !strings.Contains(check.Message, "history mode amend") {
		t.Fatalf("doctor remote check = %+v, want a warning about amend", check)
	}

	_, err := syncCLIRun(t, "--repo", a, "doc", "put", "users", "u1", "--payload", `{"v":2}`)
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) || !conflict.AmendMode {
		t.Fatalf("second put of u1: got %v, want a SyncConflictError in amend mode", err)
	}
	if !strings.Contains(err.Error(), "use append mode for a repository that syncs") {
		t.Fatalf("conflict message does not explain amend: %q", err.Error())
	}
}
