package ledgerdbsdk

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// sdkSyncRemote creates the bare team remote, with main as its default
// branch, in a temporary directory of the test and returns its path; pushes
// to a local path use the system git-receive-pack. It skips the test without
// git on PATH, keeps the developer's git configuration out of the git
// processes the test starts (testutil.RequireGit: the two ends of every
// fetch and push run in the environment of the test process), and sets
// GIT_TERMINAL_PROMPT=0, so that git never waits for credentials. All of it
// with t.Setenv, so the calling test cannot be parallel.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func sdkSyncRemote(t *testing.T) string {
	t.Helper()
	testutil.RequireGit(t)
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

// TestAutoSyncWriteReturnsItsResultWhenTheSyncFails checks what a caller
// learns of a write that is committed while the sync after it failed: the
// result of the write comes back with the error, so the caller knows which
// commit and which transaction it now holds locally and does not write
// again. The error is still the conflict of the sync, text and all. The
// result used to be the zero PutResult, which left a caller unable to tell
// a write that was committed from one that never happened.
func TestAutoSyncWriteReturnsItsResultWhenTheSyncFails(t *testing.T) {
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

	result, err := autoA.PutJSON(ctx, "users", "other", map[string]any{"v": "x"})
	var conflict *SyncConflictError
	if !errors.Is(err, ErrSyncConflict) || !errors.Is(err, domain.ErrSyncConflict) || !errors.As(err, &conflict) {
		t.Fatalf("autosync write whose sync conflicts: %v; want the conflict of the sync", err)
	}
	if want := "ledgerdb-sdk: sync conflict: 1 document(s) changed both locally and remotely (users/seed); local commits preserved at " +
		conflict.Ref + "; resolve with `ledgerdb sync --on-conflict theirs|ours`"; err.Error() != want {
		t.Fatalf("error text %q, want %q", err.Error(), want)
	}
	if result.CommitHash == "" || result.TxHash == "" || result.TxID == "" {
		t.Fatalf("result of a committed write whose sync failed = %+v; want its commit, tx hash and tx id", result)
	}
	// The result names what the repository now holds.
	doc, err := localA.Get(ctx, "users", "other")
	if err != nil || doc.TxID != result.TxID || doc.TxHash != result.TxHash {
		t.Fatalf("the document the write committed: %+v, %v; want the transaction %s the result names", doc, err, result.TxID)
	}
	if head := sdkMainHead(t, a); head != result.CommitHash {
		t.Fatalf("local main = %s, want the commit %s the result names", head, result.CommitHash)
	}

	// A write that fails before it commits still returns nothing.
	result, err = autoA.Patch(ctx, "users", "missing", []byte(`[{"op":"add","path":"/a","value":1}]`))
	if !errors.Is(err, ErrNotFound) || result != (PutResult{}) {
		t.Fatalf("a write that failed = %+v, %v; want ErrNotFound and the zero result", result, err)
	}
}

// sdkMainHead returns the commit refs/heads/main of the repository at repo
// points to, and fails the test when the ref does not resolve.
//
// Time: O(1) | Space: O(1): one repository opened, one ref read.
func sdkMainHead(t *testing.T, repo string) string {
	t.Helper()
	r, err := git.PlainOpen(repo)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := r.Reference(plumbing.ReferenceName("refs/heads/main"), true)
	if err != nil {
		t.Fatal(err)
	}
	return ref.Hash().String()
}

// TestPushRejectedMatchesErrSyncConflict checks the error of a Push origin
// refuses because it is ahead: it matches ErrSyncConflict, the sentinel a
// Sync of the same repository reports its conflicts with, where a caller
// could only compare its text before, and it still reads "remote ahead;
// sync required" and matches what it matched.
func TestPushRejectedMatchesErrSyncConflict(t *testing.T) {
	remote := sdkSyncRemote(t)
	ctx := context.Background()
	a, b := sdkSyncRepos(t, remote)
	clientB := sdkSyncClient(t, b, true)
	localA := sdkSyncClient(t, a, false)

	if err := localA.Push(ctx); err != nil {
		t.Fatalf("Push with nothing to push: %v", err)
	}
	if _, err := clientB.PutJSON(ctx, "users", "bob", map[string]any{"v": "b"}); err != nil {
		t.Fatalf("b put: %v", err)
	}
	if _, err := localA.PutJSON(ctx, "users", "alice", map[string]any{"v": "a"}); err != nil {
		t.Fatalf("a local put: %v", err)
	}
	err := localA.Push(ctx)
	if !errors.Is(err, ErrSyncConflict) {
		t.Fatalf("Push when origin is ahead: %v; want an error that matches ErrSyncConflict", err)
	}
	if !errors.Is(err, domain.ErrSyncConflict) || err.Error() != "remote ahead; sync required" {
		t.Fatalf("Push when origin is ahead: %q; want the text and the domain error it always had", err)
	}
	var conflict *SyncConflictError
	if errors.As(err, &conflict) {
		t.Fatalf("a rejected push names no documents, got %+v", conflict)
	}
	// Sync integrates, as the error says.
	if result, err := localA.Sync(ctx, SyncOptions{}); err != nil || !result.Pushed || result.Replayed != 1 {
		t.Fatalf("Sync after the rejected push = %+v, %v", result, err)
	}
}
