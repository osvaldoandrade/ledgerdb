package gitrepo

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestSyncPushesTheCommitItIntegrated lands a local write between the
// integration and the push of a sync (the runtime's beforePush hook), as a
// second writer of the same repository does. The push must publish the
// commit the sync integrated, the one it reports as RemoteHead, and leave
// the later write for the next sync.
//
// The push used to name the branch, so it published whatever main had
// become, while the result still named the commit before it: RemoteHead was
// a commit origin's main was not at. The tracking ref must follow the push
// too, and is now moved by the push itself, by a compare-and-swap that the
// reflog records: go-git used to rewrite the file in place.
func TestSyncPushesTheCommitItIntegrated(t *testing.T) {
	rt := charRequireGitForSync(t)
	started := time.Now()
	ctx := context.Background()
	remote, a, _ := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	seed := syncTestMain(t, remote)
	first := syncTestPut(t, a, "users", "first", `{"v":1}`)
	integrated := syncTestMain(t, a.repoPath)

	raced := ""
	rt.hooks.beforePush = func(int) {
		if raced == "" {
			raced = syncTestPut(t, a, "users", "raced", `{"v":1}`)
		}
	}
	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil || !result.Pushed || raced == "" {
		t.Fatalf("Sync = %+v, %v (raced write %q)", result, err, raced)
	}
	published := syncTestMain(t, remote)
	if published != integrated || result.RemoteHead != published.String() {
		t.Fatalf("origin's main is at %s and the sync reports %s; want both at %s, the commit the sync integrated", published, result.RemoteHead, integrated)
	}
	if got := syncTestRef(t, a.repoPath, domain.RemoteMainRef); got != published {
		t.Fatalf("the tracking ref is at %s, want %s, what was pushed", got, published)
	}
	pushed := charRefMove{from: seed.String(), to: published.String(), message: "ledgerdb push: main published to origin"}
	if got := charLastMove(t, a.repoPath, domain.RemoteMainRef, started); got != pushed {
		t.Fatalf("the reflog of the tracking ref ends with %+v, want %+v", got, pushed)
	}
	if !syncTestVerifyChains(t, remote).txs[first] || syncTestVerifyChains(t, remote).txs[raced] {
		t.Fatal("origin must hold the write the sync integrated, and not yet the one that raced it")
	}
	if got := charHead(t, a, "raced"); got != raced {
		t.Fatalf("the write that raced the push was lost locally (head %q)", got)
	}

	// The next sync publishes the write that raced.
	rt.hooks.beforePush = nil
	result, err = a.Sync(ctx, domain.SyncOptions{})
	if err != nil || !result.Pushed || syncTestMain(t, remote) != syncTestMain(t, a.repoPath) || !syncTestVerifyChains(t, remote).txs[raced] {
		t.Fatalf("the next Sync = %+v, %v; want the raced write published", result, err)
	}
}

// TestPushFallbackNamesTheCommit checks the push through the git binary,
// which runs when go-git cannot authenticate (here: a remote go-git does
// not find): it is given the commit to publish, not the branch, by a sync,
// which names the commit it integrated, and by Push, which names the commit
// main is at when it starts. Run with a git that records its arguments.
//
// go-git starts git's receive-pack itself before it gives up, so the test
// keeps the configuration of the machine out of the process environment and
// does not run in parallel.
func TestPushFallbackNamesTheCommit(t *testing.T) {
	processGitEnv(t, testutil.IsolatedGitEnv...)
	rt, record := syncTestFakeGit(t, "", "", 0)
	ctx := context.Background()
	store := syncTestRepo(t, rt, StoreOptions{}, t.TempDir()+"/nowhere.git")
	syncTestPut(t, store, "users", "a", `{"v":1}`)
	local := syncTestMain(t, store.repoPath)
	want := "args=-c gc.auto=0 -c maintenance.auto=false -C " + store.repoPath +
		" push --porcelain origin " + local.String() + ":refs/heads/main\n"

	outcome, err := rt.origin.PushMain(ctx, store.repoPath, local, plumbing.ZeroHash)
	if err != nil || !outcome.HasOrigin || outcome.UpToDate || outcome.Sent != local {
		t.Fatalf("pushMain = %+v, %v", outcome, err)
	}
	got, err := os.ReadFile(record)
	if err != nil || !strings.HasSuffix(string(got), want) {
		t.Fatalf("git was run as %q (%v), want ...%q", got, err, want)
	}
	if err := os.Remove(record); err != nil {
		t.Fatal(err)
	}
	if err := store.Push(ctx); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if got, err := os.ReadFile(record); err != nil || !strings.HasSuffix(string(got), want) {
		t.Fatalf("Push ran git as %q (%v), want ...%q", got, err, want)
	}
}

// TestPushOfAMainThatDoesNotReadNamesTheBranch checks the one push that
// still names the branch: local main holds something that is no commit id,
// so there is no commit to name, and the push goes on as it always did, with
// the branch, for go-git, or git, to make of the ref what it does. Reading
// the ref must not become an error of its own.
//
// go-git starts git's receive-pack itself before it gives up, so the test
// keeps the configuration of the machine out of the process environment and
// does not run in parallel.
func TestPushOfAMainThatDoesNotReadNamesTheBranch(t *testing.T) {
	processGitEnv(t, testutil.IsolatedGitEnv...)
	rt, record := syncTestFakeGit(t, "", "", 0)
	store := syncTestRepo(t, rt, StoreOptions{}, t.TempDir()+"/nowhere.git")
	syncTestPut(t, store, "users", "a", `{"v":1}`)
	if err := os.WriteFile(filepath.Join(store.repoPath, "refs", "heads", "main"), []byte("not an object id\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.Push(context.Background()); err != nil {
		t.Fatalf("Push with a main that does not read: %v", err)
	}
	got, err := os.ReadFile(record)
	if want := " push --porcelain origin refs/heads/main:refs/heads/main\n"; err != nil || !strings.HasSuffix(string(got), want) {
		t.Fatalf("git was run as %q (%v), want ...%q", got, err, want)
	}
}

// TestSignedReplayKeepsWhoWroteTheCommit checks the commit a sync writes
// when it replays a signed commit on top of origin's main. The rewrite is
// signed again, by `git commit-tree -S`, and must keep what an unsigned
// replay keeps: the author, whole (name, email, date and zone), and the
// name and email of the committer, with the committer's time now.
//
// git used to be told that ledgerdb wrote the commit, now: every signed
// commit a sync replayed lost its author and its date. It skips where git
// cannot sign with SSH.
func TestSignedReplayKeepsWhoWroteTheCommit(t *testing.T) {
	rt := syncTestSSHSigning(t)
	// The signing configuration is the test's own; the system's stays out.
	processGitEnv(t, "GIT_CONFIG_NOSYSTEM=1")
	started := time.Now()
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	signed := rt.NewStore(a.repoPath, StoreOptions{SignCommits: true})
	syncTestPut(t, b, "users", "bob", `{"v":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}

	// A signed commit of somebody else, written long ago in another zone:
	// the commit of a write, made again with that identity, then main
	// moved to it.
	syncTestPut(t, signed, "users", "alice", `{"v":1}`)
	repo, err := git.PlainOpen(a.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	written, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if written.PGPSignature == "" {
		t.Skip("git did not sign the commit (ssh signing unsupported)")
	}
	who := commitIdentity{
		author:    object.Signature{Name: "Alice Example", Email: "alice@example.com", When: time.Date(2001, 2, 3, 4, 5, 6, 0, time.FixedZone("", -3*3600))},
		committer: object.Signature{Name: "Carol Example", Email: "carol@example.com", When: time.Date(2002, 3, 4, 5, 6, 7, 0, time.UTC)},
	}
	parent := plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), written.ParentHashes[0])
	hash, err := signed.commitTree(ctx, written.TreeHash, parent, txIDFromMessage(written.Message), who, 0)
	if err != nil {
		t.Fatalf("commitTree with an identity: %v", err)
	}
	if err := objstore.UpdateRef(a.repoPath, objstore.RefUpdate{Name: plumbing.ReferenceName(mainRefName), Expected: written.Hash, Next: hash}, rt.durability); err != nil {
		t.Fatal(err)
	}
	original, err := repo.CommitObject(hash)
	if err != nil {
		t.Fatal(err)
	}
	if original.Author.Name != "Alice Example" || !original.Author.When.Equal(who.author.When) || original.Committer.Email != "carol@example.com" {
		t.Fatalf("commitTree wrote the commit by %s / %s", original.Author.String(), original.Committer.String())
	}

	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("Sync = %+v, %v; want the signed commit replayed and pushed", result, err)
	}
	replayed, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Hash == original.Hash || replayed.PGPSignature == "" || replayed.Message != original.Message {
		t.Fatalf("the replayed commit %s is not a signed rewrite of %s with its message", replayed.Hash, original.Hash)
	}
	_, zone := replayed.Author.When.Zone()
	if replayed.Author.Name != "Alice Example" || replayed.Author.Email != "alice@example.com" ||
		!replayed.Author.When.Equal(who.author.When) || zone != -3*3600 {
		t.Fatalf("the replayed commit is by %s; want the author of the original, %s", replayed.Author.String(), original.Author.String())
	}
	if replayed.Committer.Name != "Carol Example" || replayed.Committer.Email != "carol@example.com" ||
		replayed.Committer.When.Before(started.Add(-2*time.Second)) || replayed.Committer.When.After(time.Now().Add(2*time.Second)) {
		t.Fatalf("the replayed commit was committed by %s; want the committer of the original, now", replayed.Committer.String())
	}
}
