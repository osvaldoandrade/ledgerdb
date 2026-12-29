package ledgerdbsdk

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// sdkSyncRemote creates the bare team remote, with main as its default
// branch, in a temporary directory of the test and returns its path; pushes
// to a local path use the system git-receive-pack. It skips the test without
// git on PATH, and sets GIT_TERMINAL_PROMPT=0 with t.Setenv, so that git
// never waits for credentials (and the calling test cannot be parallel).
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func sdkSyncRemote(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git CLI not available")
	}
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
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

// sdkSyncManifest writes the db.yaml of the team repository, sharded/append,
// into the repository store is bound to: the first repository needs one, and
// a clone needs its own, since db.yaml is not versioned. It records the name "team" and
// the current time where writeFormatTestManifest records a fixed name and
// time; no sync test reads either, and merging the two would change the
// files these tests write, so both stay. It fails the test when the write
// fails.
//
// Time: O(1) | Space: O(1).
func sdkSyncManifest(t *testing.T, store *gitrepo.Store) {
	t.Helper()
	manifest := domain.Manifest{
		Version:      domain.ManifestVersion,
		Name:         "team",
		CreatedAt:    time.Now(),
		StreamLayout: domain.StreamLayoutSharded,
		HistoryMode:  domain.HistoryModeAppend,
	}
	if err := store.WriteManifest(context.Background(), manifest); err != nil {
		t.Fatal(err)
	}
}

// sdkSyncRepos returns a repository initialized with origin and a clone of it
// taken after the first published write (users/seed, through an auto-sync
// client), both with db.yaml. It fails the test when a step fails.
//
// Time: O(1) | Space: O(1): one write, its push and one clone of a remote
// that holds it.
func sdkSyncRepos(t *testing.T, remote string) (string, string) {
	t.Helper()
	ctx := context.Background()
	a := filepath.Join(t.TempDir(), "a")
	store := process().Git.NewStore(a, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	sdkSyncManifest(t, store)
	if err := store.SetRemote(ctx, "origin", remote); err != nil {
		t.Fatal(err)
	}
	client := sdkSyncClient(t, a, true)
	if _, err := client.PutJSON(ctx, "users", "seed", map[string]any{"v": 0}); err != nil {
		t.Fatalf("seed put: %v", err)
	}

	b := filepath.Join(t.TempDir(), "b")
	if err := process().Git.Clone(ctx, remote, b); err != nil {
		t.Fatal(err)
	}
	sdkSyncManifest(t, process().Git.NewStore(b, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}))
	return a, b
}

// sdkSyncClient returns a client of repo with DefaultConfig and the given
// auto sync, closed when the test ends (newFormatTestClient). Unlike
// offlineTestConfig it keeps the fetch before each index sync, as a client
// of a repository with origin has it.
//
// Time: O(m) | Space: O(m), as New, where m is the size of db.yaml.
func sdkSyncClient(t *testing.T, repo string, autoSync bool) *Client {
	t.Helper()
	cfg := DefaultConfig(repo)
	cfg.AutoSync = autoSync
	return newFormatTestClient(t, cfg)
}

// sdkSyncDoc returns the field v of users/<docID> as client reads it, or ""
// when v is missing or not a string, and fails the test when the read
// fails.
//
// Time: O(s) | Space: O(s), where s is the size of the document.
func sdkSyncDoc(t *testing.T, client *Client, docID string) string {
	t.Helper()
	var doc map[string]any
	if _, err := client.GetInto(context.Background(), "users", docID, &doc); err != nil {
		t.Fatalf("get %s: %v", docID, err)
	}
	value, _ := doc["v"].(string)
	return value
}

// TestClientAutoSyncPublishesAndIntegrates checks AutoSync between two
// clones of one remote: a write on the clone that is behind first
// fast-forwards it with the pre-write fetch and then publishes, and a Sync
// of the other brings that write in by fast-forward without pushing. Each
// side then reads the other's document. This is the SDK's version of the
// CLI's --sync, which applications rely on to share a repository.
func TestClientAutoSyncPublishesAndIntegrates(t *testing.T) {
	remote := sdkSyncRemote(t)
	ctx := context.Background()
	a, b := sdkSyncRepos(t, remote)
	clientA := sdkSyncClient(t, a, true)
	clientB := sdkSyncClient(t, b, true)

	if _, err := clientB.PutJSON(ctx, "users", "bob", map[string]any{"v": "b"}); err != nil {
		t.Fatalf("b put: %v", err)
	}
	// a is behind: the pre-write fetch fast-forwards it, the write publishes.
	if _, err := clientA.PutJSON(ctx, "users", "alice", map[string]any{"v": "a"}); err != nil {
		t.Fatalf("a put: %v", err)
	}
	result, err := clientB.Sync(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("b sync: %v", err)
	}
	if !result.Remote || !result.FastForwarded || result.Pushed {
		t.Fatalf("b sync result: %+v", result)
	}
	if got := sdkSyncDoc(t, clientB, "alice"); got != "a" {
		t.Fatalf("alice on b = %q", got)
	}
	if got := sdkSyncDoc(t, clientA, "bob"); got != "b" {
		t.Fatalf("bob on a = %q", got)
	}
}

// TestClientSyncConflictErrorAndResolution checks the conflict path of the
// SDK: an auto-sync write on a repository whose unpublished commit and the
// remote changed the same document fails with ErrSyncConflict, as a
// *SyncConflictError that names the document and the ref keeping the local
// commits, and loses nothing local; an unknown policy fails with
// ErrInvalidConflictPolicy; ConflictOurs then keeps the local version,
// pushes it, and the other clone sees it after its own Sync.
func TestClientSyncConflictErrorAndResolution(t *testing.T) {
	remote := sdkSyncRemote(t)
	ctx := context.Background()
	a, b := sdkSyncRepos(t, remote)
	clientB := sdkSyncClient(t, b, true)
	localA := sdkSyncClient(t, a, false)
	autoA := sdkSyncClient(t, a, true)

	if _, err := clientB.PutJSON(ctx, "users", "seed", map[string]any{"v": "remote"}); err != nil {
		t.Fatalf("b put: %v", err)
	}
	if _, err := localA.PutJSON(ctx, "users", "seed", map[string]any{"v": "local"}); err != nil {
		t.Fatalf("a local put: %v", err)
	}

	// An autosync write on a publishes through Sync, which stops on the
	// conflicting unpublished commit instead of discarding it.
	_, err := autoA.PutJSON(ctx, "users", "other", map[string]any{"v": "x"})
	if !errors.Is(err, ErrSyncConflict) {
		t.Fatalf("autosync write: expected ErrSyncConflict, got %v", err)
	}
	var conflict *SyncConflictError
	if !errors.As(err, &conflict) || len(conflict.Conflicts) != 1 ||
		conflict.Conflicts[0].Collection != "users" || conflict.Conflicts[0].DocID != "seed" || conflict.Ref == "" {
		t.Fatalf("conflict details: %+v", conflict)
	}
	if got := sdkSyncDoc(t, localA, "seed"); got != "local" {
		t.Fatalf("local version lost: %q", got)
	}

	if _, err := localA.Sync(ctx, SyncOptions{OnConflict: "mine"}); !errors.Is(err, ErrInvalidConflictPolicy) {
		t.Fatalf("expected ErrInvalidConflictPolicy, got %v", err)
	}
	result, err := localA.Sync(ctx, SyncOptions{OnConflict: ConflictOurs})
	if err != nil {
		t.Fatalf("sync ours: %v", err)
	}
	if result.Resolution != ConflictOurs || len(result.Conflicts) != 1 || !result.Pushed || result.ConflictsRef != conflict.Ref {
		t.Fatalf("sync ours result: %+v", result)
	}
	if _, err := clientB.Sync(ctx, SyncOptions{}); err != nil {
		t.Fatalf("b sync: %v", err)
	}
	if got := sdkSyncDoc(t, clientB, "seed"); got != "local" {
		t.Fatalf("seed on b = %q, want the local version kept by ours", got)
	}
	if got := sdkSyncDoc(t, clientB, "other"); got != "x" {
		t.Fatalf("other on b = %q", got)
	}
}
