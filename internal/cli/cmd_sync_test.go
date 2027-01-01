package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// syncCLIEnv prepares a test that talks to origin: it skips the test without
// git, and returns a new bare repository standing in for the team remote
// (charRemote). Pushes to, and fetches from, a local path run the system
// git-receive-pack and git-upload-pack.
//
// For the rest of the test (t.Setenv, so the test must not be parallel) git
// never prompts for credentials. The invocations of the test carry the
// environment of a user who set no variable (invoke), so output carries no
// colour and every write syncs with origin unless it says --sync=false,
// whatever the developer's shell says.
//
// Time: O(p) | Space: O(1), where p is the number of directories of PATH
// (testutil.RequireGitOnPath), plus the few files of an empty bare repository.
func syncCLIEnv(t *testing.T) string {
	t.Helper()
	testutil.RequireGitOnPath(t)
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	remote := filepath.Join(t.TempDir(), "remote.git")
	charRemote(t, remote)
	return remote
}

// syncCLIPair returns a repository initialized with origin (holding one
// published document) and a clone of it with the same manifest. db.yaml is
// not part of git, so the clone gets a copy of the first one's.
//
// Time: O(s) | Space: O(m), where s is the cost of its three invocations
// (init, a put that publishes itself, clone) and m the size of db.yaml.
func syncCLIPair(t *testing.T, remote string) (string, string) {
	t.Helper()
	a := filepath.Join(t.TempDir(), "a")
	mustRunCLI(t, "--repo", a, "--durability", "relaxed", "init", "--name", "team", "--layout", "sharded", "--history-mode", "append", "--remote", remote)
	mustRunCLI(t, "--repo", a, "doc", "put", "users", "seed", "--payload", `{"v":0}`)

	b := filepath.Join(t.TempDir(), "b")
	mustRunCLI(t, "clone", remote, b)
	manifest, err := os.ReadFile(filepath.Join(a, "db.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b, "db.yaml"), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	return a, b
}

// syncCLIDoc returns users/<docID> from `doc get --json`, compacted, read
// without the automatic sync so that it shows what repo holds. It fails the
// test when the document cannot be read.
//
// Time: O(r + d) | Space: O(d), where r is the cost of one read and d the
// size of the document.
func syncCLIDoc(t *testing.T, repo, docID string) string {
	t.Helper()
	var got struct {
		Doc json.RawMessage `json:"doc"`
	}
	if err := json.Unmarshal([]byte(mustRunCLI(t, "--repo", repo, "--sync=false", "--json", "doc", "get", "users", docID)), &got); err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, got.Doc); err != nil {
		t.Fatal(err)
	}
	return compact.String()
}

// TestSyncCommandIntegratesBothWays checks sync between two clones of one
// origin, each with a local commit: the first pushes, the second replays its
// commit on top of origin's and pushes, the first then fast-forwards, and
// both end up with every document. The text output says what was pushed.
func TestSyncCommandIntegratesBothWays(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	mustRunCLI(t, "--repo", a, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	mustRunCLI(t, "--repo", b, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"v":1}`)

	first := decodeJSON[syncOutput](t, mustRunCLI(t, "--repo", b, "--json", "sync"))
	if !first.Remote || !first.Pushed || first.Replayed != 0 || len(first.Conflicts) != 0 {
		t.Fatalf("b sync: %+v", first)
	}
	second := decodeJSON[syncOutput](t, mustRunCLI(t, "--repo", a, "--json", "sync"))
	if !second.Fetched || second.Replayed != 1 || !second.Pushed || second.OnConflict != "fail" {
		t.Fatalf("a sync: %+v", second)
	}
	third := decodeJSON[syncOutput](t, mustRunCLI(t, "--repo", b, "--json", "sync"))
	if !third.FastForwarded || third.Pushed || third.LocalHead != second.LocalHead {
		t.Fatalf("b catch-up sync: %+v", third)
	}

	if got := syncCLIDoc(t, b, "alice"); got != `{"v":1}` {
		t.Fatalf("alice on b = %s", got)
	}

	text := mustRunCLI(t, "--repo", b, "sync")
	if !bytes.Contains([]byte(text), []byte("Pushed: false")) {
		t.Fatalf("unexpected text output:\n%s", text)
	}
}

// TestSyncCommandConflictReportsAndResolves checks a document changed on
// both sides: sync fails with a conflict (exit 4, not retryable) whose JSON
// details name the document and the ref that preserves the local commits,
// and --on-conflict ours resolves it, keeps the local version, reports the
// same ref and publishes the result.
func TestSyncCommandConflictReportsAndResolves(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	mustRunCLI(t, "--repo", b, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v":"remote"}`)
	mustRunCLI(t, "--repo", b, "sync")
	mustRunCLI(t, "--repo", a, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v":"local"}`)

	_, err := runCLI(t, "--repo", a, "--json", "sync")
	exitErr := NormalizeError(err)
	if exitErr.Code != ExitConflict || exitErr.Kind != KindConflict || exitErr.Retryable {
		t.Fatalf("conflict error = %+v", exitErr)
	}
	var buf bytes.Buffer
	if err := writeCLIError(&buf, exitErr, true, nil); err != nil {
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

	resolved := decodeJSON[syncOutput](t, mustRunCLI(t, "--repo", a, "--json", "sync", "--on-conflict", "ours"))
	if resolved.Resolution != "ours" || len(resolved.Conflicts) != 1 || !resolved.Pushed ||
		resolved.ConflictsRef != payload.Details.ConflictsRef {
		t.Fatalf("ours sync: %+v", resolved)
	}
	mustRunCLI(t, "--repo", b, "sync")
	if got := syncCLIDoc(t, b, "seed"); got != `{"v":"local"}` {
		t.Fatalf("seed on b = %s, want the local version kept by ours", got)
	}
}

// TestAutoSyncWritesPublishOverRemoteChanges checks the automatic sync of
// writes: each write fetches (fast-forward only), commits and publishes,
// interleaved writes of two clones all reach origin, and a commit made with
// --sync=false survives the other side's writes and is replayed by the next
// synced write. Every stream of the result verifies.
func TestAutoSyncWritesPublishOverRemoteChanges(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	// Each write fetches (fast-forward only), commits and publishes.
	mustRunCLI(t, "--repo", b, "doc", "put", "users", "bob", "--payload", `{"v":1}`)
	mustRunCLI(t, "--repo", a, "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	// a's unpublished commit must survive b's autosync fetches and be
	// replayed by a's next autosync write.
	mustRunCLI(t, "--repo", a, "--sync=false", "doc", "put", "users", "carol", "--payload", `{"v":1}`)
	mustRunCLI(t, "--repo", b, "doc", "put", "users", "bob", "--payload", `{"v":2}`)
	mustRunCLI(t, "--repo", a, "doc", "put", "users", "dave", "--payload", `{"v":1}`)
	mustRunCLI(t, "--repo", b, "sync")

	for _, doc := range []string{"alice", "bob", "carol", "dave", "seed"} {
		if _, err := runCLI(t, "--repo", b, "--sync=false", "--json", "doc", "get", "users", doc); err != nil {
			t.Fatalf("doc %s missing on b: %v", doc, err)
		}
	}
	var verify struct {
		Streams int               `json:"streams"`
		Valid   int               `json:"valid"`
		Issues  []json.RawMessage `json:"issues"`
	}
	if err := json.Unmarshal([]byte(mustRunCLI(t, "--repo", b, "--json", "integrity", "verify")), &verify); err != nil {
		t.Fatal(err)
	}
	if verify.Streams != 5 || verify.Valid != 5 || len(verify.Issues) != 0 {
		t.Fatalf("integrity verify on b: %+v", verify)
	}
}

// TestPushCommandStillPublishesAndRejectsStale checks push beside sync: it
// publishes local commits, and a push from a clone that is behind origin
// fails with a conflict that is not retryable (pushing again cannot
// succeed without a sync).
func TestPushCommandStillPublishesAndRejectsStale(t *testing.T) {
	remote := syncCLIEnv(t)
	a, b := syncCLIPair(t, remote)

	mustRunCLI(t, "--repo", a, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"v":1}`)
	mustRunCLI(t, "--repo", a, "push")
	mustRunCLI(t, "--repo", b, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"v":1}`)
	_, err := runCLI(t, "--repo", b, "push")
	if exitErr := NormalizeError(err); exitErr.Code != ExitConflict || exitErr.Retryable {
		t.Fatalf("stale push error = %+v (%v)", exitErr, err)
	}
}

// TestSyncCommandValidationAndNoRemote checks that an unknown
// --on-conflict is a validation error (exit 2), and that sync of a
// repository without origin succeeds and says there is no remote, with an
// empty (not null) list of conflicts.
func TestSyncCommandValidationAndNoRemote(t *testing.T) {
	testutil.RequireGitOnPath(t)
	repo := filepath.Join(t.TempDir(), "solo")
	mustRunCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "solo")

	_, err := runCLI(t, "--repo", repo, "sync", "--on-conflict", "mine")
	if exitErr := NormalizeError(err); exitErr.Code != ExitInvalid || exitErr.Kind != KindValidation {
		t.Fatalf("invalid policy error = %+v", exitErr)
	}

	result := decodeJSON[syncOutput](t, mustRunCLI(t, "--repo", repo, "--json", "sync"))
	if result.Remote || result.Pushed || result.Conflicts == nil {
		t.Fatalf("sync without origin: %+v", result)
	}
}

// TestAnOriginWithoutURLFailsTheExchange checks the commands that talk to
// origin on a repository whose origin has no URL in the git configuration,
// or an empty one, from a process whose current directory is a repository
// of its own: sync, push, and the fetch before a write, say so and exit 1,
// the write is not made, and the other repository is left alone. The
// fetches panicked, and the push wrote main into the current directory.
func TestAnOriginWithoutURLFailsTheExchange(t *testing.T) {
	bystander := syncCLIEnv(t)
	t.Chdir(bystander)
	const want = "read git remote: origin has no URL (set remote.origin.url)"
	for _, line := range []string{"fetch = +refs/heads/*:refs/remotes/origin/*", "url ="} {
		repo := filepath.Join(t.TempDir(), "r")
		mustRunCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "r")
		mustRunCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "u0", "--payload", `{"v":0}`)
		config, err := os.OpenFile(filepath.Join(repo, "config"), os.O_APPEND|os.O_WRONLY, 0)
		if err == nil {
			_, err = config.WriteString("[remote \"origin\"]\n\t" + line + "\n")
			err = errors.Join(err, config.Close())
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{{"push"}, {"sync"}, {"doc", "put", "users", "u1", "--payload", `{"v":1}`}} {
			_, err := runCLI(t, append([]string{"--repo", repo}, args...)...)
			if exitErr := NormalizeError(err); exitErr.Code != ExitInternal || exitErr.Kind != KindInternal || exitErr.Error() != want {
				t.Errorf("%s, %s: error %+v, want exit 1 and %q", line, args[0], exitErr, want)
			}
		}
		if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "get", "users", "u1"); !errors.Is(err, domain.ErrDocNotFound) {
			t.Errorf("%s: get of the write that failed: %v, want ErrDocNotFound", line, err)
		}
		if _, err := os.Stat(filepath.Join(bystander, "refs", "heads", "main")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: the push reached the current directory: %v", line, err)
		}
	}
}

// TestAmendModeWithARemoteExplainsItself: amend commits have no parent, so
// updating a document the remote already has stops the sync. doctor warns
// about the setup before that happens, and the conflict says why it happened
// and what to use instead.
func TestAmendModeWithARemoteExplainsItself(t *testing.T) {
	remote := syncCLIEnv(t)
	a := filepath.Join(t.TempDir(), "a")
	mustRunCLI(t, "--repo", a, "--durability", "relaxed", "init", "--name", "team", "--layout", "sharded", "--history-mode", "amend", "--remote", remote)
	mustRunCLI(t, "--repo", a, "doc", "put", "users", "u1", "--payload", `{"v":1}`)

	_, out, _ := runDoctorForTest(t, a)
	if check := doctorCheckForTest(t, out, "remote"); check.Status != "warn" || !strings.Contains(check.Message, "history mode amend") {
		t.Fatalf("doctor remote check = %+v, want a warning about amend", check)
	}

	_, err := runCLI(t, "--repo", a, "doc", "put", "users", "u1", "--payload", `{"v":2}`)
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) || !conflict.AmendMode {
		t.Fatalf("second put of u1: got %v, want a SyncConflictError in amend mode", err)
	}
	if !strings.Contains(err.Error(), "use append mode for a repository that syncs") {
		t.Fatalf("conflict message does not explain amend: %q", err.Error())
	}
}
