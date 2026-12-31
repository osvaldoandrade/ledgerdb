package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charConflictsRef matches the ref a sync saves the local tip under:
// refs/ledgerdb/conflicts/ and the UTC time with nine decimals of a second.
// It is compiled once and only read (a Regexp is safe for concurrent use).
var charConflictsRef = regexp.MustCompile(`^refs/ledgerdb/conflicts/[0-9]{8}T[0-9]{6}\.[0-9]{9}Z$`)

// charULID matches a transaction id made by the store itself: 26 characters
// of Crockford's base 32. It is compiled once and only read, like
// charConflictsRef.
var charULID = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`)

// charRequireGitForSync skips a test that pushes to, or fetches from, a local
// remote when git is missing (go-git runs git's upload and receive programs
// for that), keeps the git configuration of the machine out of it and gives
// git a fixed identity, and returns a runtime of the test's own. It is
// requireGitInEnv and syncTestRequireGit together: the tests of sync_test.go
// call only the second, and read the machine's git configuration. Both set
// environment variables with t.Setenv, so the test must not be parallel.
//
// Time: O(d) | Space: O(1), where d is the number of directories in PATH
// (two exec.LookPath calls).
func charRequireGitForSync(t *testing.T) *Runtime {
	t.Helper()
	requireGitInEnv(t)
	return syncTestRequireGit(t)
}

// charSyncOptions are the options of the stores of the sync tests. Their
// writes do not wait for the disk (relaxed durability), which changes
// nothing they leave behind and keeps these tests, which write a lot, quick
// on a busy machine; a sync takes from the durability of its store only how
// it flushes what a replay wrote, which leaves the same files and refs at
// every level (TestSyncFlushesThroughTheRuntimeAsItsDurabilitySays).
func charSyncOptions() StoreOptions {
	return StoreOptions{Durability: domain.DurabilityRelaxed}
}

// charLastMove returns the last line of the reflog of ref in repo, checked
// as charReflog checks every line (a reflog without lines fails the test).
//
// Time: O(s) | Space: O(s), where s is the size of the reflog.
func charLastMove(t *testing.T, repo, ref string, started time.Time) charRefMove {
	t.Helper()
	moves := charReflog(t, repo, ref, started)
	return moves[len(moves)-1]
}

// TestCharacterizationCloneOnDisk pins what Clone leaves in the directory it
// creates: a bare repository with main and its remote-tracking ref at the
// commit of the remote, one pack, and a db.yaml written for the format found
// in the documents, named after the directory and without a creation date.
// A clone has no reflog and no lock file: go-git writes the refs, and nothing
// was locked.
//
// db.yaml is not in git, so a clone is where it is written anew; a refactor of
// the manifest inference must keep producing these bytes.
func TestCharacterizationCloneOnDisk(t *testing.T) {
	rt := charRequireGitForSync(t)
	ctx := context.Background()
	remote, source, _ := syncTestSeededPair(t, rt, charSyncOptions(), domain.HistoryModeAppend)
	tip := syncTestMain(t, source.repoPath).String()

	clone := filepath.Join(t.TempDir(), "team ledger")
	if err := rt.Clone(ctx, remote, clone); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	gittest.EqualStrings(t, "directory of the clone", charListing(t, clone), []string{
		"HEAD",
		"config",
		"db.yaml",
		"objects/",
		"objects/info/",
		"objects/pack/",
		"refs/",
		"refs/heads/",
		"refs/heads/main",
		"refs/remotes/",
		"refs/remotes/origin/",
		"refs/remotes/origin/main",
		"refs/tags/",
	})
	cloned := []string{
		"HEAD -> refs/heads/main",
		"refs/heads/main " + tip,
		"refs/remotes/origin/main " + tip,
	}
	gittest.EqualStrings(t, "refs of the clone", charRefs(t, clone), cloned)
	// The repository whose push made that remote has the same refs: the
	// push recorded where origin's main is.
	gittest.EqualStrings(t, "refs of the repository that pushed", charRefs(t, source.repoPath), cloned)
	if got := charReadFile(t, clone, "db.yaml"); got != "version: 2\nname: team ledger\nstream_layout: sharded\nhistory_mode: append\n" {
		t.Fatalf("db.yaml of the clone holds %q", got)
	}
	packs, err := filepath.Glob(filepath.Join(clone, "objects", "pack", "pack-*.pack"))
	if err != nil || len(packs) != 1 {
		t.Fatalf("the clone has %d packs (%v), want the one pack that was fetched", len(packs), err)
	}
	manifest, from, err := rt.ResolveManifest(ctx, clone, clone)
	want := domain.Manifest{Version: 2, Name: "team ledger", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}
	if err != nil || from != ManifestSourceFile || !charSameManifest(manifest, want) {
		t.Fatalf("ResolveManifest of the clone = %+v from %q, %v", manifest, from, err)
	}

	// The path must not exist: an existing directory, or a file, is refused
	// with os.ErrExist and is left alone.
	err = rt.Clone(ctx, remote, clone)
	if !errors.Is(err, os.ErrExist) || err.Error() != "clone path already exists: file already exists" {
		t.Fatalf("Clone into an existing directory: %v", err)
	}
	file := filepath.Join(clone, "db.yaml")
	err = rt.Clone(ctx, remote, file)
	if !errors.Is(err, os.ErrExist) || err.Error() != "clone path is a file: file already exists" {
		t.Fatalf("Clone onto a file: %v", err)
	}
}

// TestCharacterizationRepositoryWithoutRemote pins that a repository that has
// no origin (a local-only database) is not an error for the operations that
// talk to one: Fetch and Push do nothing, and Sync, whatever its options,
// reports that there is no remote and leaves every ref as it was.
//
// With auto-sync on, the CLI fetches before every write and syncs after it,
// remote or not: a refactor of the remote lookup must not turn "no origin"
// into a failure.
func TestCharacterizationRepositoryWithoutRemote(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	tip := charReadMain(t, repo).hash.String()
	refs := charRefs(t, repo)
	listing := charListing(t, repo)

	if err := store.Fetch(ctx); err != nil {
		t.Fatalf("Fetch without origin: %v", err)
	}
	if err := store.Push(ctx); err != nil {
		t.Fatalf("Push without origin: %v", err)
	}
	want := domain.SyncResult{LocalHeadBefore: tip, LocalHead: tip, Attempts: 1}
	for _, options := range []domain.SyncOptions{{}, {PushFirst: true, OnConflict: domain.ConflictOurs, MaxAttempts: 7}} {
		if result, err := store.Sync(ctx, options); err != nil || !reflect.DeepEqual(result, want) {
			t.Fatalf("Sync(%+v) without origin = %+v, %v; want %+v", options, result, err, want)
		}
	}
	gittest.EqualStrings(t, "refs after fetch, push and sync without origin", charRefs(t, repo), refs)
	gittest.EqualStrings(t, "repository directory after fetch, push and sync without origin", charListing(t, repo), listing)
}

// TestCharacterizationRemoteThatCannotBeUsed pins the errors for an origin
// that is there in the configuration but not in fact.
//
//   - Cloning a remote without any commit fails with go-git's
//     transport.ErrEmptyRemoteRepository behind "clone git repo: ", and
//     leaves no directory.
//   - Fetching from, pushing to or syncing with a path where there is no
//     repository fails with transport.ErrRepositoryNotFound; since that is
//     also what a server answers to a key it does not know, git is tried
//     too, and its own message follows in parentheses.
//
// The prefixes are written by this package. The sentinels are go-git's and
// must stay in the chain: the adapter itself tests for them (an empty remote
// is "nothing to integrate" for a fetch, "not found" is what makes it try
// git). The text git adds is not pinned.
func TestCharacterizationRemoteThatCannotBeUsed(t *testing.T) {
	rt := charRequireGitForSync(t)
	ctx := context.Background()

	clone := filepath.Join(t.TempDir(), "clone")
	err := rt.Clone(ctx, syncTestRemote(t), clone)
	if !errors.Is(err, transport.ErrEmptyRemoteRepository) || err.Error() != "clone git repo: remote repository is empty" {
		t.Fatalf("Clone of a remote without commits: %v", err)
	}
	if _, err := os.Stat(clone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a failed clone left its directory: %v", err)
	}

	store, repo := charRepoWithDocs(t, rt, "a")
	tip := charReadMain(t, repo).hash.String()
	if err := store.SetRemote(ctx, "origin", filepath.Join(t.TempDir(), "nowhere.git")); err != nil {
		t.Fatalf("SetRemote: %v", err)
	}
	const fetchPrefix = "fetch git repo: repository not found (git fetch fallback: git fetch: "
	const pushPrefix = "push git repo: repository not found (git push fallback: git push: "
	if err := store.Fetch(ctx); !errors.Is(err, transport.ErrRepositoryNotFound) || !strings.HasPrefix(err.Error(), fetchPrefix) {
		t.Fatalf("Fetch from a remote that is not there: %v", err)
	}
	if err := store.Push(ctx); !errors.Is(err, transport.ErrRepositoryNotFound) || !strings.HasPrefix(err.Error(), pushPrefix) {
		t.Fatalf("Push to a remote that is not there: %v", err)
	}
	result, err := store.Sync(ctx, domain.SyncOptions{})
	if !errors.Is(err, transport.ErrRepositoryNotFound) || !strings.HasPrefix(err.Error(), fetchPrefix) {
		t.Fatalf("Sync with a remote that is not there: %v", err)
	}
	if want := (domain.SyncResult{LocalHeadBefore: tip, LocalHead: tip, Attempts: 1}); !reflect.DeepEqual(result, want) {
		t.Fatalf("result of a sync that could not fetch = %+v; want %+v", result, want)
	}
	gittest.EqualStrings(t, "refs after the failed operations", charRefs(t, repo), []string{"HEAD -> refs/heads/main", "refs/heads/main " + tip})
}

// TestCharacterizationSyncMovesOfMainOnDisk pins every way fetch and sync
// move refs/heads/main, by the line each leaves in its reflog, with the
// result Sync reports for it:
//
//   - Fetch, when main is behind: "ledgerdb fetch: fast-forward to
//     origin/main";
//   - Sync, when main is behind: "ledgerdb sync: fast-forward to origin/main";
//   - Sync, when both sides have commits: the local ones are replayed and the
//     line is "ledgerdb sync: replay <n> local commit(s) onto <remote tip>".
//
// It also pins what a replay writes: the rewritten commit keeps the author,
// the author's time, the committer's name and the message of the original
// and gets the remote tip as parent; and, unlike a write, which stores its
// objects in a pack, a replay stores the commit and the trees it rewrites as
// loose objects.
//
// The reflog lines are how an operator reads what happened to main, and the
// loose objects are what maintenance later packs.
func TestCharacterizationSyncMovesOfMainOnDisk(t *testing.T) {
	rt := charRequireGitForSync(t)
	started := time.Now()
	ctx := context.Background()
	opts := charSyncOptions()
	_, a, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAppend)
	seed := syncTestMain(t, a.repoPath).String()
	publish := func(docID string) string {
		t.Helper()
		syncTestPut(t, b, "users", docID, `{"from":"b"}`)
		result, err := b.Sync(ctx, domain.SyncOptions{})
		if err != nil || !result.Pushed {
			t.Fatalf("publish %s from the other clone: %+v, %v", docID, result, err)
		}
		return syncTestMain(t, b.repoPath).String()
	}

	// Behind, Fetch.
	first := publish("b1")
	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got, want := charLastMove(t, a.repoPath, "refs/heads/main", started), (charRefMove{from: seed, to: first, message: "ledgerdb fetch: fast-forward to origin/main"}); got != want {
		t.Fatalf("reflog after Fetch: %+v, want %+v", got, want)
	}

	// Behind, Sync.
	second := publish("b2")
	result, err := a.Sync(ctx, domain.SyncOptions{})
	want := domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: first, LocalHead: second, RemoteHead: second, FastForwarded: true, Attempts: 1}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("Sync when behind = %+v, %v; want %+v", result, err, want)
	}
	if got, want := charLastMove(t, a.repoPath, "refs/heads/main", started), (charRefMove{from: first, to: second, message: "ledgerdb sync: fast-forward to origin/main"}); got != want {
		t.Fatalf("reflog after Sync when behind: %+v, want %+v", got, want)
	}
	if loose := charLooseObjects(t, a.repoPath); len(loose) != 0 {
		t.Fatalf("loose objects before any replay: %v", loose)
	}

	// Up to date: nothing moves, nothing is pushed.
	result, err = a.Sync(ctx, domain.SyncOptions{})
	want = domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: second, LocalHead: second, RemoteHead: second, Attempts: 1}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("Sync when up to date = %+v, %v; want %+v", result, err, want)
	}

	// Both sides have a commit: replay.
	third := publish("b3")
	localTx := syncTestPut(t, a, "users", "a1", `{"from":"a"}`)
	local := charReadMain(t, a.repoPath)
	result, err = a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync with a local commit to replay: %v", err)
	}
	replayed := charReadMain(t, a.repoPath)
	want = domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: local.hash.String(), LocalHead: replayed.hash.String(),
		RemoteHead: replayed.hash.String(), Replayed: 1, Pushed: true, Attempts: 1}
	if !reflect.DeepEqual(result, want) {
		t.Fatalf("Sync with a replay = %+v; want %+v", result, want)
	}
	wantMove := charRefMove{from: local.hash.String(), to: replayed.hash.String(), message: "ledgerdb sync: replay 1 local commit(s) onto " + third}
	if got := charLastMove(t, a.repoPath, "refs/heads/main", started); got != wantMove {
		t.Fatalf("reflog after a replay: %+v, want %+v", got, wantMove)
	}
	gittest.EqualStrings(t, "refs after the syncs", charRefs(t, a.repoPath), []string{
		"HEAD -> refs/heads/main",
		"refs/heads/main " + replayed.hash.String(),
		"refs/remotes/origin/main " + replayed.hash.String(),
	})

	was, now := local.commit, replayed.commit
	if now.Hash == was.Hash || len(now.ParentHashes) != 1 || now.ParentHashes[0].String() != third {
		t.Fatalf("replayed commit %s has parents %v, want a new commit on the remote tip %s", now.Hash, now.ParentHashes, third)
	}
	if now.Message != was.Message || !strings.HasPrefix(now.Message, "ledgerdb tx ") {
		t.Fatalf("replayed commit message %q, original %q", now.Message, was.Message)
	}
	if now.Author.Name != was.Author.Name || now.Author.Email != was.Author.Email || !now.Author.When.Equal(was.Author.When) {
		t.Fatalf("replayed commit author %s, original %s", now.Author.String(), was.Author.String())
	}
	if now.Committer.Name != "ledgerdb" || now.Committer.Email != "ledgerdb@local" || now.Committer.When.Before(was.Committer.When) {
		t.Fatalf("replayed commit committer %s, original %s", now.Committer.String(), was.Committer.String())
	}
	if _, offset := now.Committer.When.Zone(); offset != 0 {
		t.Fatalf("replayed commit committer time %v is not in UTC", now.Committer.When)
	}
	if got := charHead(t, a, "a1"); got != localTx {
		t.Fatalf("head of the replayed document = %q, want the same transaction, %q", got, localTx)
	}

	// The commit and the nine trees between the root and the two directories
	// of the document (documents/ and state/, each with users/, the two
	// shard levels above the document), written loose.
	loose := charLooseObjects(t, a.repoPath)
	if len(loose) != 10 {
		t.Fatalf("a replay of one commit left %d loose objects, want 10: %v", len(loose), loose)
	}
	if !slices.Contains(loose, replayed.hash.String()) {
		t.Fatalf("the replayed commit %s is not among the loose objects %v", replayed.hash, loose)
	}
}

// TestCharacterizationPushRejectedAndSyncConflict pins the two errors a
// writer gets when the remote has work it does not have.
//
//   - Push returns domain.ErrSyncConflict itself, "remote ahead; sync
//     required".
//   - Sync, when the same document changed on both sides, returns a
//     *domain.SyncConflictError: the document by collection, id and stream
//     directory, the ref under which the local tip was saved, both tips, and
//     a text that names all of it. Neither main nor the remote moved, and
//     Sync reports the same in its result.
//   - The ref is refs/ledgerdb/conflicts/<UTC time to the nanosecond>, with a
//     reflog line of its own; asking again reuses it, and resolving the
//     conflict keeps it.
//   - With "ours" the local version is written again on top of the remote
//     one, in a commit "ledgerdb tx <new id>" by ledgerdb, and the reflog
//     says "replay 0 local commit(s)": the count is of commits replayed as
//     they were, which a resolution is not (pinned as found).
func TestCharacterizationPushRejectedAndSyncConflict(t *testing.T) {
	rt := charRequireGitForSync(t)
	started := time.Now()
	ctx := context.Background()
	opts := charSyncOptions()
	remote, a, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAppend)

	syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync from the other clone: %v", err)
	}
	remoteTip := syncTestMain(t, remote).String()
	localTx := syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
	localTip := syncTestMain(t, a.repoPath).String()

	if err := a.Push(ctx); err != domain.ErrSyncConflict || err.Error() != "remote ahead; sync required" {
		t.Fatalf("Push when the remote is ahead: %v; want domain.ErrSyncConflict itself", err)
	}

	result, err := a.Sync(ctx, domain.SyncOptions{})
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) || !errors.Is(err, domain.ErrSyncConflict) {
		t.Fatalf("Sync with a conflict: %v; want a *domain.SyncConflictError", err)
	}
	if !charConflictsRef.MatchString(conflict.Ref) {
		t.Fatalf("conflicts ref %q does not have the form refs/ledgerdb/conflicts/<time>", conflict.Ref)
	}
	saved, parseErr := time.Parse("20060102T150405.000000000Z", strings.TrimPrefix(conflict.Ref, "refs/ledgerdb/conflicts/"))
	if parseErr != nil || saved.Before(started.Add(-time.Second)) || saved.After(time.Now().Add(time.Second)) {
		t.Fatalf("conflicts ref %q does not carry the UTC time of the sync (%v)", conflict.Ref, parseErr)
	}
	stream := "users/be/55/DOC_be55374ba23a975a16855823efbf8320217c20bb5290057b7b8d6590c1479da3"
	wantConflict := domain.SyncConflictError{
		Conflicts:  []domain.SyncConflict{{Collection: "users", DocID: "seed", Stream: stream}},
		Ref:        conflict.Ref,
		LocalHead:  localTip,
		RemoteHead: remoteTip,
	}
	if !reflect.DeepEqual(*conflict, wantConflict) {
		t.Fatalf("conflict = %+v; want %+v", *conflict, wantConflict)
	}
	wantText := "sync conflict: 1 document(s) changed both locally and remotely (users/seed); local commits preserved at " +
		conflict.Ref + "; resolve with `ledgerdb sync --on-conflict theirs|ours`"
	if err.Error() != wantText {
		t.Fatalf("conflict text %q, want %q", err.Error(), wantText)
	}
	wantResult := domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: localTip, LocalHead: localTip, RemoteHead: remoteTip,
		Attempts: 1, Conflicts: wantConflict.Conflicts, ConflictsRef: conflict.Ref}
	if !reflect.DeepEqual(result, wantResult) {
		t.Fatalf("result of a sync with a conflict = %+v; want %+v", result, wantResult)
	}
	refs := []string{
		"HEAD -> refs/heads/main",
		"refs/heads/main " + localTip,
		conflict.Ref + " " + localTip,
		"refs/remotes/origin/main " + remoteTip,
	}
	gittest.EqualStrings(t, "refs after a sync with a conflict", charRefs(t, a.repoPath), refs)
	if got := charReadFile(t, a.repoPath, conflict.Ref); got != localTip+"\n" {
		t.Fatalf("%s holds %q", conflict.Ref, got)
	}
	wantMove := charRefMove{from: charZeroHash, to: localTip, message: "ledgerdb sync: preserve local main before conflict resolution"}
	if moves := charReflog(t, a.repoPath, conflict.Ref, started); len(moves) != 1 || moves[0] != wantMove {
		t.Fatalf("reflog of the conflicts ref = %+v, want %+v", moves, wantMove)
	}
	if got := syncTestMain(t, remote).String(); got != remoteTip {
		t.Fatalf("a sync with a conflict moved the remote to %s", got)
	}

	// Asking again changes nothing and names the same ref.
	_, err = a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictFail})
	if err == nil || err.Error() != wantText {
		t.Fatalf("second sync with the conflict: %v; want the same error", err)
	}
	gittest.EqualStrings(t, "refs after a second sync with the conflict", charRefs(t, a.repoPath), refs)

	// Ours.
	result, err = a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs})
	if err != nil {
		t.Fatalf("Sync keeping ours: %v", err)
	}
	resolved := charReadMain(t, a.repoPath)
	wantResult = domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: localTip, LocalHead: resolved.hash.String(), RemoteHead: resolved.hash.String(),
		Pushed: true, Attempts: 1, Resolution: domain.ConflictOurs, Conflicts: wantConflict.Conflicts, ConflictsRef: conflict.Ref}
	if !reflect.DeepEqual(result, wantResult) {
		t.Fatalf("result of a sync keeping ours = %+v; want %+v", result, wantResult)
	}
	commit := resolved.commit
	txID, isTx := strings.CutPrefix(commit.Message, "ledgerdb tx ")
	if !isTx || !charULID.MatchString(txID) {
		t.Fatalf("resolution commit message %q, want \"ledgerdb tx \" and a new id", commit.Message)
	}
	if commit.Author.Name != "ledgerdb" || commit.Author.Email != "ledgerdb@local" || commit.Author.String() != commit.Committer.String() ||
		len(commit.ParentHashes) != 1 || commit.ParentHashes[0].String() != remoteTip {
		t.Fatalf("resolution commit by %s / %s on %v; want ledgerdb on the remote tip %s", commit.Author.String(), commit.Committer.String(), commit.ParentHashes, remoteTip)
	}
	wantMove = charRefMove{from: localTip, to: resolved.hash.String(), message: "ledgerdb sync: replay 0 local commit(s) onto " + remoteTip}
	if got := charLastMove(t, a.repoPath, "refs/heads/main", started); got != wantMove {
		t.Fatalf("reflog after keeping ours: %+v, want %+v", got, wantMove)
	}
	gittest.EqualStrings(t, "refs after keeping ours", charRefs(t, a.repoPath), []string{
		"HEAD -> refs/heads/main",
		"refs/heads/main " + resolved.hash.String(),
		conflict.Ref + " " + localTip,
		"refs/remotes/origin/main " + resolved.hash.String(),
	})
	if got := string(syncTestSnapshot(t, a, "users", "seed")); got != `{"v":"local"}` {
		t.Fatalf("document after keeping ours = %s", got)
	}
	if got := charHead(t, a, "seed"); got == localTx || got == "" {
		t.Fatalf("head of the document after keeping ours = %q: want a new transaction, not the local one", got)
	}
}

// TestCharacterizationSyncConflictInAmendMode pins the conflict of a
// repository in amend history mode: the error says so in its AmendMode field,
// taken from the history mode of the service that runs the sync (the Sync
// helper of these tests builds it from domain.SyncOptions.HistoryMode), and
// its text ends with the advice to use append mode.
func TestCharacterizationSyncConflictInAmendMode(t *testing.T) {
	rt := charRequireGitForSync(t)
	ctx := context.Background()
	opts := charSyncOptions()
	_, _, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAmend)
	syncTestPut(t, b, "users", "seed", `{"v":"changed"}`)

	_, err := b.Sync(ctx, domain.SyncOptions{HistoryMode: domain.HistoryModeAmend})
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) || !conflict.AmendMode || len(conflict.Conflicts) != 1 || conflict.Conflicts[0].Label() != "users/seed" {
		t.Fatalf("Sync of an amend-mode repository: %v", err)
	}
	const advice = "; resolve with `ledgerdb sync --on-conflict theirs|ours`; history mode amend makes commits without parent, " +
		"so every update of a document the remote already has conflicts: use append mode for a repository that syncs"
	if want := "sync conflict: 1 document(s) changed both locally and remotely (users/seed); local commits preserved at " + conflict.Ref + advice; err.Error() != want {
		t.Fatalf("conflict text %q, want %q", err.Error(), want)
	}
	// The same repository synced in append mode (options that name no mode)
	// reports the conflict without the flag: the sync's option decides, not
	// the data.
	_, err = rt.NewStore(b.repoPath, StoreOptions{}).Sync(ctx, domain.SyncOptions{})
	if !errors.As(err, &conflict) || conflict.AmendMode {
		t.Fatalf("Sync of the same repository in append mode: %v", err)
	}
}

// charCommitFileOnMain commits one more file at the root of the tree of main
// (replacing a root entry of the same name), as another tool would: through
// a go-git handle of its own, by someone@example.com at
// 2023-11-14T22:13:20Z, with the message "edit <name>". It then moves main
// to that commit through go-git. Any error fails the test.
//
// Time: O(e·log e + s) | Space: O(e + s), where e is the number of entries
// of the root tree and s len(content): three objects written (blob, root
// tree, commit).
func charCommitFileOnMain(t *testing.T, repoDir, name, content string) {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatalf("open %s: %v", repoDir, err)
	}
	main := plumbing.ReferenceName("refs/heads/main")
	ref, err := repo.Reference(main, false)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	parent, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatalf("read commit: %v", err)
	}
	tree, err := parent.Tree()
	if err != nil {
		t.Fatalf("read tree: %v", err)
	}
	store := func(encode func(plumbing.EncodedObject) error) plumbing.Hash {
		t.Helper()
		encoded := repo.Storer.NewEncodedObject()
		if err := encode(encoded); err != nil {
			t.Fatalf("encode object: %v", err)
		}
		id, err := repo.Storer.SetEncodedObject(encoded)
		if err != nil {
			t.Fatalf("store object: %v", err)
		}
		return id
	}
	blob := store(func(encoded plumbing.EncodedObject) error {
		encoded.SetType(plumbing.BlobObject)
		writer, err := encoded.Writer()
		if err != nil {
			return err
		}
		if _, err := writer.Write([]byte(content)); err != nil {
			return err
		}
		return writer.Close()
	})
	entries := []object.TreeEntry{{Name: name, Mode: filemode.Regular, Hash: blob}}
	for _, entry := range tree.Entries {
		if entry.Name != name {
			entries = append(entries, entry)
		}
	}
	sort.Sort(object.TreeEntrySorter(entries))
	root := store((&object.Tree{Entries: entries}).Encode)
	who := object.Signature{Name: "someone", Email: "someone@example.com", When: time.Unix(1_700_000_000, 0).UTC()}
	commit := store((&object.Commit{Author: who, Committer: who, Message: "edit " + name, TreeHash: root, ParentHashes: []plumbing.Hash{ref.Hash()}}).Encode)
	if err := repo.Storer.SetReference(plumbing.NewHashReference(main, commit)); err != nil {
		t.Fatalf("move main: %v", err)
	}
}

// TestCharacterizationSyncConflictOutsideDocuments pins what sync does with
// a path that is not a document (a file another tool committed next to
// documents/ and state/) when both sides changed it: it is one conflict,
// identified by its path alone, and "ours" writes the local version back in
// a commit "ledgerdb tx sync keep-local <path>".
//
// Pinned as found: the message has the prefix of a transaction commit though
// what follows is not a transaction id, and the conflict text counts the path
// as a "document".
func TestCharacterizationSyncConflictOutsideDocuments(t *testing.T) {
	rt := charRequireGitForSync(t)
	ctx := context.Background()
	opts := charSyncOptions()
	remote, a, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAppend)

	charCommitFileOnMain(t, b.repoPath, "NOTES.txt", "remote\n")
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push from the other clone: %v", err)
	}
	remoteTip := syncTestMain(t, remote).String()
	charCommitFileOnMain(t, a.repoPath, "NOTES.txt", "local\n")
	localTip := syncTestMain(t, a.repoPath).String()

	_, err := a.Sync(ctx, domain.SyncOptions{})
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) || !reflect.DeepEqual(conflict.Conflicts, []domain.SyncConflict{{Stream: "NOTES.txt"}}) {
		t.Fatalf("Sync with a conflict outside documents: %v", err)
	}
	if want := "sync conflict: 1 document(s) changed both locally and remotely (NOTES.txt); local commits preserved at " +
		conflict.Ref + "; resolve with `ledgerdb sync --on-conflict theirs|ours`"; err.Error() != want {
		t.Fatalf("conflict text %q, want %q", err.Error(), want)
	}

	result, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs})
	if err != nil || result.Resolution != domain.ConflictOurs || !result.Pushed || result.Replayed != 0 || result.ConflictsRef != conflict.Ref {
		t.Fatalf("Sync keeping ours = %+v, %v", result, err)
	}
	resolved := charReadMain(t, a.repoPath)
	if resolved.commit.Message != "ledgerdb tx sync keep-local NOTES.txt" {
		t.Fatalf("resolution commit message %q", resolved.commit.Message)
	}
	if resolved.commit.Author.Name != "ledgerdb" || resolved.commit.Author.Email != "ledgerdb@local" ||
		len(resolved.commit.ParentHashes) != 1 || resolved.commit.ParentHashes[0].String() != remoteTip {
		t.Fatalf("resolution commit by %s on %v; want ledgerdb on the remote tip %s", resolved.commit.Author.String(), resolved.commit.ParentHashes, remoteTip)
	}
	if got := resolved.contents["NOTES.txt"]; got != "local\n" {
		t.Fatalf("NOTES.txt after keeping ours holds %q", got)
	}
	gittest.EqualStrings(t, "root tree after keeping ours", resolved.roots, []string{"0100644 NOTES.txt", "0040000 documents", "0040000 state"})
	if got := syncTestMain(t, remote).String(); got != resolved.hash.String() {
		t.Fatalf("the remote is at %s, want the resolution %s", got, resolved.hash)
	}
	if got := syncTestRef(t, a.repoPath, conflict.Ref).String(); got != localTip {
		t.Fatalf("the conflicts ref is at %s, want the local tip %s", got, localTip)
	}
}

// TestCharacterizationSyncGivesUpWhenRemoteKeepsMoving pins the error of a
// sync whose push is rejected on every attempt because the remote moved in
// between: it matches domain.ErrRemoteChanged, says how many attempts were
// made, and carries the reason of the last rejection after a fixed prefix.
// The local commit is not lost: it is on main, replayed.
func TestCharacterizationSyncGivesUpWhenRemoteKeepsMoving(t *testing.T) {
	rt := charRequireGitForSync(t)
	ctx := context.Background()
	opts := charSyncOptions()
	_, a, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAppend)
	localTx := syncTestPut(t, a, "users", "a1", `{"from":"a"}`)

	rt.hooks.beforePush = func(attempt int) {
		syncTestPut(t, b, "users", fmt.Sprintf("b%d", attempt), `{"from":"b"}`)
		if err := b.Push(ctx); err != nil {
			t.Errorf("push from the other clone: %v", err)
		}
	}
	t.Cleanup(func() { rt.hooks.beforePush = nil })

	result, err := a.Sync(ctx, domain.SyncOptions{MaxAttempts: 2})
	const prefix = "remote changed during sync; retry (gave up after 2 attempts): push rejected: origin main moved: "
	if !errors.Is(err, domain.ErrRemoteChanged) || !strings.HasPrefix(err.Error(), prefix) || errors.Is(err, domain.ErrSyncConflict) {
		t.Fatalf("Sync against a remote that keeps moving: %v; want domain.ErrRemoteChanged and the text %q...", err, prefix)
	}
	if result.Attempts != 2 || result.Pushed || result.Replayed != 1 || !result.Remote || !result.Fetched {
		t.Fatalf("result = %+v; want two attempts, one commit replayed, nothing pushed", result)
	}
	if got := charHead(t, a, "a1"); got != localTx {
		t.Fatalf("head of the local document after giving up = %q, want %q", got, localTx)
	}
}
