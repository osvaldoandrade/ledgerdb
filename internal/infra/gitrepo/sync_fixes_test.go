package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage/memory"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// Regression tests of the defects the sync had when its rules lived in this
// package. Each runs a whole sync, the use case over a store (Store.Sync of
// sync_usecase_test.go), against a bare remote, like the tests of
// sync_test.go, and fails on the code before its fix.

// syncTestState returns the transaction of the state entry of
// collection/docID on main of the repository of store, and fails the test
// when it cannot be read or decoded.
//
// Time: O(r + x) | Space: O(x), as syncTestSnapshot.
func syncTestState(tb testing.TB, store *Store, collection, docID string) domain.Transaction {
	tb.Helper()
	blob, err := store.LoadHeadTx(context.Background(), domain.StatePath(domain.StreamLayoutSharded, collection, docID))
	if err != nil {
		tb.Fatalf("LoadHeadTx state %s/%s: %v", collection, docID, err)
	}
	tx, err := txv3.Decoder{}.Decode(blob.Bytes)
	if err != nil {
		tb.Fatalf("decode state %s/%s: %v", collection, docID, err)
	}
	return tx
}

// TestSyncAmendOursKeepsWhatOnlyOriginChanged is the probe of the defect of
// "ours" in the amend mode. A write of that mode is a commit without parent
// that holds the whole tree, and the sync read every document in it as a
// local change: a document only origin had changed since the clone last
// synced was a conflict, and "ours" wrote the stale local copy over
// origin's version and pushed it (origin's {"v":"remote"} came back as
// {"v":0}).
//
// The commit is now read against the last tree of origin local main was
// built on: the one the reflog of main records, else the tracking ref as it
// was before the fetch. Only when the repository records neither is it read
// against nothing, as before.
func TestSyncAmendOursKeepsWhatOnlyOriginChanged(t *testing.T) {
	ctx := context.Background()
	amend := domain.SyncOptions{HistoryMode: domain.HistoryModeAmend}
	ours := domain.SyncOptions{OnConflict: domain.ConflictOurs, HistoryMode: domain.HistoryModeAmend}
	// setup returns a clone that changed one document of its own, of an
	// origin that changed another, users/seed, since they parted.
	setup := func(t *testing.T) (remote string, a *Store, onlyLocal string) {
		t.Helper()
		rt := syncTestRequireGit(t)
		remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAmend)
		// Origin's change: b's update of a document origin already has is a
		// conflict of the amend mode, which b settles for itself.
		syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
		if _, err := b.Sync(ctx, ours); err != nil {
			t.Fatalf("sync of the other clone: %v", err)
		}
		return remote, a, syncTestPut(t, a, "users", "only-local", `{"v":1}`)
	}
	check := func(t *testing.T, remote string, a *Store, onlyLocal string, opts domain.SyncOptions) {
		t.Helper()
		result, err := a.Sync(ctx, opts)
		if err != nil || len(result.Conflicts) != 0 || result.Replayed != 1 || !result.Pushed {
			t.Fatalf("Sync = %+v, %v; want the local commit replayed and pushed without a conflict", result, err)
		}
		if got := string(syncTestSnapshot(t, a, "users", "seed")); got != `{"v":"remote"}` {
			t.Fatalf("users/seed = %s after the sync: the version only origin changed was overwritten", got)
		}
		if got := charHead(t, a, "only-local"); got != onlyLocal {
			t.Fatalf("head of the local document = %q, want %q", got, onlyLocal)
		}
		if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
			t.Fatal("origin did not receive the sync")
		}
		syncTestVerifyChains(t, remote)
	}

	t.Run("ours", func(t *testing.T) {
		remote, a, onlyLocal := setup(t)
		check(t, remote, a, onlyLocal, ours)
	})
	t.Run("fail", func(t *testing.T) {
		remote, a, onlyLocal := setup(t)
		check(t, remote, a, onlyLocal, amend)
	})
	t.Run("without a reflog, from the tracking ref", func(t *testing.T) {
		remote, a, onlyLocal := setup(t)
		if err := os.Remove(filepath.Join(a.repoPath, "logs", "refs", "heads", "main")); err != nil {
			t.Fatal(err)
		}
		check(t, remote, a, onlyLocal, ours)
	})
	t.Run("after a replay that was never pushed", func(t *testing.T) {
		// The clone replays its write onto origin but loses every push, then
		// writes again: its new commit, a root, holds the replayed tree. What
		// it was built on is the commit the replay was made onto, which the
		// reflog reaches through the replayed commit origin never got.
		rt := syncTestRequireGit(t)
		remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAmend)
		other := newTestRuntime(t).NewStore(b.repoPath, StoreOptions{}) // a runtime without the hook below
		syncTestSetMode(t, other, domain.HistoryModeAmend)
		publish := func(docID, payload string, opts domain.SyncOptions) {
			t.Helper()
			syncTestPut(t, other, "users", docID, payload)
			if _, err := other.Sync(ctx, opts); err != nil {
				t.Errorf("sync of the other clone after %s: %v", docID, err)
			}
		}
		publish("z", `{"v":1}`, amend)
		first := syncTestPut(t, a, "users", "x", `{"v":"x"}`)
		rt.hooks.beforePush = func(attempt int) { publish(fmt.Sprintf("moved-%d", attempt), `{"v":0}`, amend) }
		t.Cleanup(func() { rt.hooks.beforePush = nil })
		if _, err := a.Sync(ctx, domain.SyncOptions{HistoryMode: domain.HistoryModeAmend, MaxAttempts: 2}); !errors.Is(err, domain.ErrRemoteChanged) {
			t.Fatalf("Sync against an origin that keeps moving: %v", err)
		}
		rt.hooks.beforePush = nil
		replayed := syncTestMain(t, a.repoPath)
		if replayed == syncTestMain(t, remote) {
			t.Fatal("the replayed commit was pushed after all")
		}
		// Origin changes a document the clone holds as the replay found it.
		publish("z", `{"v":2}`, ours)
		second := syncTestPut(t, a, "users", "y", `{"v":"y"}`)

		result, err := a.Sync(ctx, ours)
		if err != nil || len(result.Conflicts) != 0 || result.Replayed != 1 || !result.Pushed {
			t.Fatalf("Sync = %+v, %v; want the local commit replayed and pushed without a conflict", result, err)
		}
		if got := string(syncTestSnapshot(t, a, "users", "z")); got != `{"v":2}` {
			t.Fatalf("users/z = %s after the sync: the version only origin changed was overwritten", got)
		}
		if charHead(t, a, "x") != first || charHead(t, a, "y") != second {
			t.Fatal("a local document was lost")
		}
		if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
			t.Fatal("origin did not receive the sync")
		}
	})
	t.Run("an update of a document origin already has still conflicts", func(t *testing.T) {
		// What the amend mode always said of a commit without parent, and the
		// error still says: the sync does not take such an update for a
		// change only one side made.
		_, a, _ := setup(t)
		syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
		_, err := a.Sync(ctx, amend)
		conflict := syncTestRequireConflict(t, err)
		if got := syncTestConflictLabels(conflict.Conflicts); !slices.Equal(got, []string{"users/seed"}) || !conflict.AmendMode {
			t.Fatalf("conflicts = %v (amend mode %v), want users/seed alone", got, conflict.AmendMode)
		}
	})
	t.Run("with neither, every document is a change, as before", func(t *testing.T) {
		_, a, _ := setup(t)
		for _, rel := range []string{"logs/refs/heads/main", domain.RemoteMainRef} {
			if err := os.Remove(filepath.Join(a.repoPath, filepath.FromSlash(rel))); err != nil {
				t.Fatal(err)
			}
		}
		_, err := a.Sync(ctx, amend)
		conflict := syncTestRequireConflict(t, err)
		if got := syncTestConflictLabels(conflict.Conflicts); !slices.Equal(got, []string{"users/seed"}) {
			t.Fatalf("conflicts = %v, want users/seed, which the commit holds and origin changed", got)
		}
	})
}

// TestSyncOfACollectionNamedLikeAStreamDirectory checks that a collection
// whose name starts with DOC_, which a collection may, is a collection to a
// sync and not one document: two clones that write different documents of
// it integrate without a conflict. The sync took every entry below
// documents/ that started with DOC_ for the directory of one document, so
// the two writes were one unit changed on both sides: a conflict under
// fail, the local document dropped from main under theirs, and "local
// stream is missing" under ours.
func TestSyncOfACollectionNamedLikeAStreamDirectory(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	syncTestPut(t, b, "DOC_orders", "o-1", `{"total":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync of the other clone: %v", err)
	}
	syncTestPut(t, a, "DOC_orders", "o-2", `{"total":2}`)
	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil || len(result.Conflicts) != 0 || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("Sync = %+v, %v; want one commit replayed and pushed without a conflict", result, err)
	}
	for id, want := range map[string]string{"o-1": `{"total":1}`, "o-2": `{"total":2}`} {
		if got := string(syncTestSnapshot(t, a, "DOC_orders", id)); got != want {
			t.Fatalf("DOC_orders/%s = %s, want %s", id, got, want)
		}
	}
	if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
		t.Fatal("origin did not receive the sync")
	}

	// Both sides change one document of that collection: that is a conflict,
	// of that document, and ours keeps the local version.
	syncTestPut(t, b, "DOC_orders", "o-1", `{"total":10}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("second sync of the other clone: %v", err)
	}
	syncTestPut(t, a, "DOC_orders", "o-1", `{"total":11}`)
	_, err = a.Sync(ctx, domain.SyncOptions{})
	conflict := syncTestRequireConflict(t, err)
	if got := syncTestConflictLabels(conflict.Conflicts); !slices.Equal(got, []string{"DOC_orders/o-1"}) {
		t.Fatalf("conflicts = %v, want the one document both sides changed", got)
	}
	if _, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs}); err != nil {
		t.Fatalf("sync keeping ours: %v", err)
	}
	if got := string(syncTestSnapshot(t, a, "DOC_orders", "o-1")); got != `{"total":11}` {
		t.Fatalf("DOC_orders/o-1 after keeping ours = %s", got)
	}

	// On origin as on the clone, the two documents are two streams whose
	// transactions link without a gap (syncTestVerifyChains fails the test
	// otherwise, and tells a document from the collection by its level, as
	// the sync does).
	for _, repo := range []string{remote, a.repoPath} {
		chains := syncTestVerifyChains(t, repo).chains
		if len(chains["DOC_orders/o-1"]) == 0 || len(chains["DOC_orders/o-2"]) == 0 {
			t.Fatalf("streams of %s = %v, want one chain for each document of DOC_orders", repo, chains)
		}
	}
}

// TestFetchAndSyncRefuseATornMain checks that a zero-length refs/heads/main,
// what a power loss left of the non-atomic ref writes of old releases, stops
// the two steps that move local main for a fetch and for a sync, as it stops
// a write. Both read the empty ref as a branch that does not exist: the
// fast-forward of a fetch then "created" main at origin's tip, and an
// integration took origin's main as it was, so the local commits origin did
// not have were orphaned without a word. (The transfer itself stops earlier
// on such a ref, since go-git reads every loose ref; the steps below are
// what stood between a torn main and its replacement whenever the transfer
// went through, a ref torn after it included.)
func TestFetchAndSyncRefuseATornMain(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push of the other clone: %v", err)
	}
	syncTestPut(t, a, "users", "unpublished", `{"v":2}`)
	// The transfer: origin's tip is in the repository, main untouched.
	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	remoteTip := syncTestMain(t, remote)
	mainFile := filepath.Join(a.repoPath, filepath.FromSlash(mainRefName))
	if err := os.WriteFile(mainFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		name string
		run  func() error
		want error // nil: any error
	}{
		{"the fast-forward of a fetch", func() error { _, err := rt.fastForwardMain(ctx, a.repoPath, remoteTip); return err }, errMainRefEmpty},
		{"the integration of a sync", func() error {
			return a.Integrate(ctx, remoteapp.Fetched{Origin: true, Tip: remoteTip.String()}, func(in remoteapp.Integration) error {
				t.Errorf("the integration ran, with local main read as %q", in.Local())
				return nil
			})
		}, errMainRefEmpty},
		{"Fetch", func() error { return a.Fetch(ctx) }, nil},
		{"Sync", func() error { _, err := a.Sync(ctx, domain.SyncOptions{}); return err }, nil},
	}
	for _, step := range steps {
		err := step.run()
		if err == nil || (step.want != nil && !errors.Is(err, step.want)) {
			t.Fatalf("%s over a torn main: %v; want the error of a torn main", step.name, err)
		}
		if data, err := os.ReadFile(mainFile); err != nil || len(data) != 0 {
			t.Fatalf("%s wrote %q over the torn main (%v): the local history is gone", step.name, data, err)
		}
	}
	if got := syncTestMain(t, remote); got != remoteTip {
		t.Fatalf("origin moved to %s", got)
	}
}

// TestSyncOursKeepsTheSchemaVersion checks that the transaction an "ours"
// resolution writes carries the schema version of the local state it
// re-applies. The resolution dropped it, so the sidecar recorded an empty
// schema version for every document a sync resolved.
func TestSyncOursKeepsTheSchemaVersion(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync of the other clone: %v", err)
	}
	if _, err := syncTestWriteTx(a, domain.Transaction{Collection: "users", DocID: "seed", Op: domain.TxOpPut,
		Snapshot: []byte(`{"v":"local"}`), SchemaVersion: "sha256:7"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs}); err != nil {
		t.Fatalf("sync keeping ours: %v", err)
	}
	resolved := syncTestState(t, a, "users", "seed")
	if string(resolved.Snapshot) != `{"v":"local"}` || resolved.SchemaVersion != "sha256:7" {
		t.Fatalf("resolution = %s with schema version %q; want the local document with the version it was validated against", resolved.Snapshot, resolved.SchemaVersion)
	}
}

// syncTestCommitTree commits, in the repository at repoDir, the tree of main
// with edits applied, on top of main, and moves main to it through go-git,
// as another tool would. Any error fails the test.
//
// Time: O(s) | Space: O(s), where s is the entries of the trees on the
// edited paths.
func syncTestCommitTree(t *testing.T, repoDir string, edits []treeEdit) {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	name := plumbing.ReferenceName(mainRefName)
	ref, err := repo.Reference(name, false)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatal(err)
	}
	tree, err := applyTreeEdits(repo.Storer, parent.TreeHash, edits)
	if err != nil {
		t.Fatal(err)
	}
	who := object.Signature{Name: "someone", Email: "someone@example.com", When: time.Unix(1_700_000_000, 0).UTC()}
	obj := repo.Storer.NewEncodedObject()
	if err := (&object.Commit{Author: who, Committer: who, Message: "edit", TreeHash: tree, ParentHashes: []plumbing.Hash{ref.Hash()}}).Encode(obj); err != nil {
		t.Fatal(err)
	}
	commit, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(name, commit)); err != nil {
		t.Fatal(err)
	}
}

// TestSyncRefusesACollectionGitTakesForItsDirectory checks that neither a
// fetch nor a sync brings into local main a collection named as git names
// its own directory, which an older release, or another tool, could write
// to origin: a document under documents/.git can never be read back, and it
// breaks `integrity verify` and `stats` for the whole repository, which is
// why a put refuses to create one. A repository that already holds such a
// collection keeps syncing: nothing would be brought in.
func TestSyncRefusesACollectionGitTakesForItsDirectory(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	repo, err := git.PlainOpen(b.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	blob := blobFor(t, repo.Storer, "tx/current.txpb\n")
	syncTestCommitTree(t, b.repoPath, []treeEdit{
		{Path: "documents/.GIT/DOC_x/HEAD", Hash: blob, Mode: filemode.Regular},
		{Path: "state/.GIT/DOC_x/HEAD", Hash: blob, Mode: filemode.Regular},
	})
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push of the tree with the collection: %v", err)
	}
	// A copy of the clone that holds the collection, to sync later.
	holder := filepath.Join(t.TempDir(), "holder")
	if err := os.CopyFS(holder, os.DirFS(b.repoPath)); err != nil {
		t.Fatal(err)
	}

	local := syncTestMain(t, a.repoPath)
	const want = `origin's main holds the collection ".GIT", which git takes for its own directory: invalid collection name`
	steps := map[string]func() error{
		"Fetch": func() error { return a.Fetch(ctx) },
		"Sync":  func() error { _, err := a.Sync(ctx, domain.SyncOptions{}); return err },
	}
	for name, step := range steps {
		if err := step(); !errors.Is(err, domain.ErrInvalidCollectionName) || err.Error() != want {
			t.Fatalf("%s of an origin with the collection: %v; want %q", name, err, want)
		}
		if got := syncTestMain(t, a.repoPath); got != local {
			t.Fatalf("%s moved local main to %s", name, got)
		}
	}
	// A local commit does not change the answer: the replay would bring the
	// collection in just the same.
	syncTestPut(t, a, "users", "alice", `{"v":1}`)
	local = syncTestMain(t, a.repoPath)
	if _, err := a.Sync(ctx, domain.SyncOptions{}); !errors.Is(err, domain.ErrInvalidCollectionName) || syncTestMain(t, a.repoPath) != local {
		t.Fatalf("Sync with a local commit: %v, main at %s; want the refusal and main at %s", err, syncTestMain(t, a.repoPath), local)
	}
	if got := syncTestMain(t, remote); got != syncTestMain(t, b.repoPath) {
		t.Fatalf("origin moved to %s", got)
	}

	// The clone that holds the collection already takes what origin gets
	// next, by fast-forward and by replay.
	syncTestPut(t, b, "users", "bob", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push after the collection: %v", err)
	}
	held := rt.NewStore(holder, StoreOptions{})
	if err := held.Fetch(ctx); err != nil || syncTestMain(t, holder) != syncTestMain(t, remote) {
		t.Fatalf("Fetch of the clone that holds the collection: %v, main at %s, origin at %s", err, syncTestMain(t, holder), syncTestMain(t, remote))
	}
	syncTestPut(t, b, "users", "carol", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("second push after the collection: %v", err)
	}
	syncTestPut(t, held, "users", "dave", `{"v":1}`)
	if result, err := held.Sync(ctx, domain.SyncOptions{}); err != nil || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("Sync of the clone that holds the collection = %+v, %v", result, err)
	}
}

// syncTestFlushCounts counts the events of a flushLog (flush_cost_test.go)
// by primitive and by what was flushed: a key is "<primitive> <kind>", the
// primitive being "writeout", "barrier", "dir" (the writeout of a
// directory), "external", "fullDir" or "device" (a file flushed to the
// device), and the kind "pack" for objects/pack and its files, "object"
// for a loose object or one of its directories, "ref" for anything under
// refs/, and "other" for the rest.
//
// The kind is read from the path itself (the first of /objects/pack,
// /objects and /refs/ it holds), so it does not depend on how the test and
// the store spell the path of the repository.
//
// Time: O(e) | Space: O(1), where e is len(events).
func syncTestFlushCounts(events []string) map[string]int {
	// The longer prefixes first: "write out" starts two others.
	primitives := [...][2]string{
		{"write out dir ", "dir"}, {"write out object ", "external"}, {"write out ", "writeout"},
		{"barrier ", "barrier"}, {"flush dir ", "fullDir"}, {"flush file ", "device"},
	}
	kinds := [...][2]string{{"/objects/pack", "pack"}, {"/objects", "object"}, {"/refs/", "ref"}}
	counts := make(map[string]int)
	for _, event := range events {
		for _, primitive := range primitives {
			path, ok := strings.CutPrefix(event, primitive[0])
			if !ok {
				continue
			}
			kind := "other"
			for _, k := range kinds {
				if strings.Contains(path, k[0]) {
					kind = k[1]
					break
				}
			}
			counts[primitive[1]+" "+kind]++
			break
		}
	}
	return counts
}

// TestSyncFlushesThroughTheRuntimeAsItsDurabilitySays pins the flushes of
// one sync that fetches a pack, replays one local commit and pushes, at
// each durability of the store that syncs, through the flush primitives of
// its runtime (which no test could observe while the sync called the
// operating system itself):
//
//   - the pack the fetch brought is flushed to the device, file by file, and
//     its directory after it, at every durability;
//   - the loose objects the replay wrote follow the durability, with the
//     protocol of a document write: written out, with their directories,
//     under full and ordered, and not flushed to the device one by one;
//     nothing under relaxed;
//   - the move of main is flushed like the ref of a write: a barrier and one
//     flush of the device under full, a barrier and a writeout of the
//     directory under ordered, nothing under relaxed.
func TestSyncFlushesThroughTheRuntimeAsItsDurabilitySays(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a sync flushes no object file on Windows, which cannot flush a read-only handle")
	}
	ctx := context.Background()
	for _, tc := range []struct {
		durability domain.Durability
		// the flushes of what the replay wrote, per loose object and for the
		// ref; a count of -1 stands for "the number of loose objects".
		want map[string]int
	}{
		{domain.DurabilityFull, map[string]int{"writeout object": -1, "device object": 0, "dir object": -1, "writeout ref": 1, "barrier ref": 1, "fullDir ref": 1, "dir ref": 0}},
		{domain.DurabilityOrdered, map[string]int{"writeout object": -1, "device object": 0, "dir object": -1, "writeout ref": 1, "barrier ref": 1, "fullDir ref": 0, "dir ref": 1}},
		{domain.DurabilityRelaxed, map[string]int{"writeout object": 0, "device object": 0, "dir object": 0, "writeout ref": 0, "barrier ref": 0, "fullDir ref": 0, "dir ref": 0}},
	} {
		t.Run(string(tc.durability), func(t *testing.T) {
			rt := syncTestRequireGit(t)
			_, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
			syncTestPut(t, b, "users", "from-b", `{"v":1}`)
			if err := b.Push(ctx); err != nil {
				t.Fatalf("push of the other clone: %v", err)
			}
			syncTestPut(t, a, "users", "from-a", `{"v":2}`)

			// The sync runs on a runtime of its own, whose flushes are counted.
			watched := newTestRuntime(t)
			log := &flushLog{}
			log.install(watched)
			result, err := watched.NewStore(a.repoPath, StoreOptions{Durability: tc.durability}).Sync(ctx, domain.SyncOptions{})
			if err != nil || result.Replayed != 1 || !result.Pushed {
				t.Fatalf("Sync = %+v, %v", result, err)
			}
			counts := syncTestFlushCounts(log.take(a.repoPath))

			loose := len(charLooseObjects(t, a.repoPath))
			if loose != 10 {
				t.Fatalf("the replay left %d loose objects, want 10", loose)
			}
			// The fetch: the pack and its index (and its reverse index, when
			// go-git wrote one), then the directory, whatever the durability.
			if got := counts["device pack"]; got < 2 || counts["fullDir pack"] != 1 {
				t.Errorf("fetched pack: %d file(s) flushed to the device and %d flush(es) of the directory; want the pack, its index and one flush of the directory (%v)", got, counts["fullDir pack"], counts)
			}
			for key, want := range tc.want {
				switch {
				case want == -1 && key == "dir object":
					// One writeout per directory of an object, and one of
					// objects/ itself: at least two, at most one per object
					// and one more.
					if got := counts[key]; got < 2 || got > loose+1 {
						t.Errorf("%s = %d, want the directories of %d objects and objects/ itself (%v)", key, got, loose, counts)
					}
				case want == -1:
					want = loose
					fallthrough
				default:
					if got := counts[key]; got != want {
						t.Errorf("%s = %d, want %d (%v)", key, got, want, counts)
					}
				}
			}
		})
	}
}

// TestAReplayRefusesADurabilityThatDoesNotExist checks that a sync with
// local commits to replay, run through a store whose durability nobody can
// read, fails with the error of the parser, as a document write through
// that store does, and leaves main where it was. Before, the move of main
// read the durability a second time and took one it did not know for full:
// the same store refused a put and flushed a replay. A sync that only
// fast-forwards asks its store for no durability, and still goes through.
func TestAReplayRefusesADurabilityThatDoesNotExist(t *testing.T) {
	ctx := context.Background()
	rt := syncTestRequireGit(t)
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push of the other clone: %v", err)
	}
	syncTestPut(t, a, "users", "from-a", `{"v":2}`)
	main := syncTestMain(t, a.repoPath)

	const text = `invalid durability "fsync-always": expected "full", "ordered" or "relaxed"`
	careless := StoreOptions{Durability: "fsync-always"}
	result, err := rt.NewStore(a.repoPath, careless).Sync(ctx, domain.SyncOptions{})
	if !errors.Is(err, domain.ErrInvalidDurability) || err.Error() != text {
		t.Fatalf("a sync that replays through a store with a durability that does not exist = %+v, %v; want %q", result, err, text)
	}
	if got := syncTestMain(t, a.repoPath); got != main {
		t.Fatalf("main moved from %s to %s although the replay was refused", main, got)
	}

	// The same repository syncs through a store whose durability is one.
	if result, err := a.Sync(ctx, domain.SyncOptions{}); err != nil || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("the sync that followed = %+v, %v; want one commit replayed and pushed", result, err)
	}
	// The other clone is behind now: its sync writes nothing of its own.
	if result, err := rt.NewStore(b.repoPath, careless).Sync(ctx, domain.SyncOptions{}); err != nil || !result.FastForwarded {
		t.Fatalf("a sync that only fast-forwards, through the same kind of store = %+v, %v; want a fast-forward", result, err)
	}
	if got, want := syncTestMain(t, b.repoPath), syncTestMain(t, a.repoPath); got != want {
		t.Fatalf("main of the clone that fast-forwarded = %s, want %s", got, want)
	}
}

// TestTreeReaderFindsEntriesWhateverTheOrder pins the lookup of an entry by
// name a sync reads trees with (findEntry), for the two trees a lookup that
// counts on git's order would read differently: one that names an entry
// twice, of which the first is the entry, and one whose entries are out of
// order, in which an entry after a greater name is still found. Origin's
// trees are whatever the tool that pushed them wrote, and a document a sync
// did not find is one it would take for deleted. The lookup of the scans
// (childEntry) asks go-git, which stops early in a tree that is not sorted:
// the two are not one helper, and this is what keeps them apart.
func TestTreeReaderFindsEntriesWhateverTheOrder(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	first, second, other := blobFor(t, s, "first"), blobFor(t, s, "second"), blobFor(t, s, "other")
	// go-git encodes no tree that is out of order, so the object is written
	// as git stores it: "<mode> <name>", a zero byte and the 20 bytes of the
	// id, one entry after the other.
	var raw []byte
	for _, entry := range []struct {
		name string
		hash plumbing.Hash
	}{{"b", first}, {"a", other}, {"b", second}} {
		raw = append(append(append(raw, "100644 "+entry.name...), 0), entry.hash[:]...)
	}
	obj := s.NewEncodedObject()
	obj.SetType(plumbing.TreeObject)
	w, err := obj.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	root, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	r := newTreeReader(s)
	if entry, ok, err := r.entry(root, "b"); err != nil || !ok || entry.Hash != first {
		t.Fatalf("the entry of a name the tree holds twice: %s, found %v, %v; want the first, %s", entry.Hash, ok, err, first)
	}
	if entry, ok, err := r.entry(root, "a"); err != nil || !ok || entry.Hash != other {
		t.Fatalf("an entry after a greater name: %s, found %v, %v; want %s", entry.Hash, ok, err, other)
	}
	if _, ok, err := r.entry(root, "c"); err != nil || ok {
		t.Fatalf("a name the tree does not hold: found %v, %v", ok, err)
	}
}

// TestTreeReaderRefusesABlobShorterThanItDeclares checks that the reader of
// an integration reads a file as every other read of the adapter reads a
// blob (blobBytes): whole, or not at all. A blob that holds fewer bytes than
// it declares, a loose object a crash cut short, is an error that names the
// path, where the reader used to hand back the bytes that were there, and a
// sync went on with half a transaction.
func TestTreeReaderRefusesABlobShorterThanItDeclares(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	obj := s.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	w, err := obj.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	obj.SetSize(10)
	short, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	whole := blobFor(t, s, "abc")
	root, err := objstore.WriteTree(s, &object.Tree{Entries: []object.TreeEntry{
		{Name: "short", Mode: filemode.Regular, Hash: short},
		{Name: "whole", Mode: filemode.Regular, Hash: whole},
	}})
	if err != nil {
		t.Fatal(err)
	}
	r := newTreeReader(s)
	if data, ok, err := r.file(root, "whole"); err != nil || !ok || string(data) != "abc" {
		t.Fatalf("a whole blob: %q, found %v, %v", data, ok, err)
	}
	data, _, err := r.file(root, "short")
	if !errors.Is(err, io.ErrUnexpectedEOF) || err.Error() != "read short: unexpected EOF" {
		t.Fatalf("a blob of 3 bytes that declares 10: %q, %v; want \"read short: unexpected EOF\"", data, err)
	}
}

// TestTreeReaderCacheIsBounded checks that the reader of an integration
// keeps a bounded number of decoded trees, counted in entries, where it
// kept every tree it ever read: a replay of many commits over a large
// directory held every version of it until the sync ended. A tree is read
// right whether it is cached or was dropped, and one larger than the bound
// is cached alone.
func TestTreeReaderCacheIsBounded(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	blob := blobFor(t, s, "x")
	tree := func(n int, seed string) plumbing.Hash {
		entries := make([]object.TreeEntry, n)
		for i := range entries {
			entries[i] = object.TreeEntry{Name: fmt.Sprintf("%s-%06d", seed, i), Mode: filemode.Regular, Hash: blob}
		}
		hash, err := objstore.WriteTree(s, &object.Tree{Entries: entries})
		if err != nil {
			t.Fatal(err)
		}
		return hash
	}
	const each = 1000
	hashes := make([]plumbing.Hash, 3*maxCachedTreeEntries/each)
	for i := range hashes {
		hashes[i] = tree(each, fmt.Sprintf("t%03d", i))
	}
	r := newTreeReader(s)
	for round := 0; round < 2; round++ {
		for i, hash := range hashes {
			got, err := r.tree(hash)
			if err != nil || len(got.Entries) != each || got.Entries[0].Name != fmt.Sprintf("t%03d-000000", i) {
				t.Fatalf("tree %d read wrong: %v", i, err)
			}
			if r.entries > maxCachedTreeEntries || r.entries != each*len(r.trees) {
				t.Fatalf("after %d trees the reader holds %d entries in %d trees; the bound is %d", i+1, r.entries, len(r.trees), maxCachedTreeEntries)
			}
		}
	}
	if len(r.trees) >= len(hashes) {
		t.Fatalf("the reader kept all %d trees", len(r.trees))
	}
	huge := tree(maxCachedTreeEntries+1, "huge")
	if got, err := r.tree(huge); err != nil || len(got.Entries) != maxCachedTreeEntries+1 {
		t.Fatalf("a tree larger than the bound: %v", err)
	}
	if len(r.trees) != 1 || r.entries != maxCachedTreeEntries+1 {
		t.Fatalf("a tree larger than the bound is cached with %d others (%d entries)", len(r.trees)-1, r.entries)
	}
	// The same tree again is the cached one, and keeping a tree twice counts
	// it once.
	first, _ := r.tree(huge)
	r.keep(huge, &object.Tree{})
	if again, _ := r.tree(huge); again != first || r.entries != maxCachedTreeEntries+1 {
		t.Fatal("a cached tree was replaced or counted twice")
	}
	if empty, err := r.tree(plumbing.ZeroHash); err != nil || len(empty.Entries) != 0 {
		t.Fatalf("the zero hash reads as %v, %v; want an empty tree", empty, err)
	}
}

// TestEachReflogMoveReadsNewestFirst checks the reader of the reflog of
// main that tells a sync what a commit without parent was built on: the
// moves come newest first, across the blocks the file is read in, a line
// that is no move is skipped, the limit stops the reading, and a missing log
// gives nothing.
func TestEachReflogMoveReadsNewestFirst(t *testing.T) {
	t.Parallel()
	gitDir := t.TempDir()
	name := plumbing.ReferenceName(mainRefName)
	hash := func(i int) plumbing.Hash { return plumbing.NewHash(fmt.Sprintf("%040x", i)) }
	moves := func(limit int) (olds, news []plumbing.Hash) {
		eachReflogMove(gitDir, name, limit, func(old, next plumbing.Hash) bool {
			olds, news = append(olds, old), append(news, next)
			return true
		})
		return olds, news
	}
	if olds, _ := moves(10); olds != nil {
		t.Fatalf("a repository without reflog gave %d moves", len(olds))
	}

	// 1,200 moves of about 160 bytes each: several blocks of 32 KiB.
	const n = 1200
	var log strings.Builder
	for i := 1; i <= n; i++ {
		if i == n-2 {
			log.WriteString("not a move\n")
			log.WriteString(strings.Repeat("z", 90) + "\n")
		}
		fmt.Fprintf(&log, "%s %s ledgerdb <ledgerdb@local> %d +0000\tledgerdb tx %s\n", hash(i-1), hash(i), 1_700_000_000+i, strings.Repeat("M", 60))
	}
	path := filepath.Join(gitDir, "logs", filepath.FromSlash(mainRefName))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(log.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	olds, news := moves(n + 100)
	if len(news) != n {
		t.Fatalf("read %d moves, want %d", len(news), n)
	}
	for i := range news {
		if news[i] != hash(n-i) || olds[i] != hash(n-i-1) {
			t.Fatalf("move %d = %s -> %s, want %s -> %s", i, olds[i], news[i], hash(n-i-1), hash(n-i))
		}
	}
	// The limit counts lines, the two that are no moves included.
	if _, news := moves(5); len(news) != 3 || news[0] != hash(n) || news[2] != hash(n-2) {
		t.Fatalf("with a limit of 5 lines: %v", news)
	}
	// The visitor stops the reading.
	seen := 0
	eachReflogMove(gitDir, name, n, func(_, _ plumbing.Hash) bool {
		seen++
		return seen < 4
	})
	if seen != 4 {
		t.Fatalf("the visitor was called %d times after it asked to stop at 4", seen)
	}
	// A last line a writer has not finished is read when it holds both hashes.
	if err := os.WriteFile(path, []byte(fmt.Sprintf("%s %s ledgerdb", hash(7), hash(8))), 0o644); err != nil {
		t.Fatal(err)
	}
	if olds, news := moves(10); len(news) != 1 || olds[0] != hash(7) || news[0] != hash(8) {
		t.Fatalf("an unfinished last line: %v -> %v", olds, news)
	}
}

// TestPushRecordsWhatOriginHasWhenItAlreadyHadIt checks that a push that
// finds origin's main at the commit already moves a tracking ref that says
// otherwise, so that the next push that pins origin there is not refused
// for nothing. The sync used to do it after the push, with a second
// compare-and-swap that the push itself now makes.
func TestPushRecordsWhatOriginHasWhenItAlreadyHadIt(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, _ := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	seed := syncTestMain(t, a.repoPath)
	syncTestPut(t, a, "users", "alice", `{"v":1}`)
	if err := a.Push(ctx); err != nil {
		t.Fatal(err)
	}
	pushed := syncTestMain(t, a.repoPath)
	// The tracking ref falls behind what origin has, as when another
	// process published the same commit.
	gitDir := objstore.ResolveGitDir(a.repoPath)
	if err := objstore.UpdateRef(gitDir, objstore.RefUpdate{Name: plumbing.ReferenceName(domain.RemoteMainRef), Expected: pushed, Next: seed, NoSync: true}, rt.durability); err != nil {
		t.Fatal(err)
	}
	outcome, err := rt.origin.PushMain(ctx, a.repoPath, pushed, plumbing.ZeroHash)
	if err != nil || !outcome.UpToDate {
		t.Fatalf("push of a commit origin has = %+v, %v", outcome, err)
	}
	if got := syncTestRef(t, a.repoPath, domain.RemoteMainRef); got != pushed {
		t.Fatalf("tracking ref = %s after the push, want %s, which origin has", got, pushed)
	}
}

// TestSyncStopsBeforeMainWhenAReplayedObjectCannotBeFlushed checks the order
// of a replay under full durability: an object that cannot be written out
// fails the sync before local main moves, so main never names an object that
// may not be on disk, and nothing is pushed.
func TestSyncStopsBeforeMainWhenAReplayedObjectCannotBeFlushed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a sync flushes no object file on Windows")
	}
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push of the other clone: %v", err)
	}
	syncTestPut(t, a, "users", "from-a", `{"v":2}`)
	local, remoteTip := syncTestMain(t, a.repoPath), syncTestMain(t, remote)

	failing := newTestRuntime(t)
	broken := errors.New("device gone")
	writeout := failing.durability.Writeout
	failing.durability.Writeout = func(f *os.File) error {
		if strings.Contains(filepath.ToSlash(f.Name()), "/objects/") {
			return broken
		}
		return writeout(f)
	}
	result, err := failing.NewStore(a.repoPath, StoreOptions{}).Sync(ctx, domain.SyncOptions{})
	if !errors.Is(err, broken) || !strings.HasPrefix(err.Error(), "sync ") || result.Pushed {
		t.Fatalf("Sync whose replayed objects cannot be written out = %+v, %v", result, err)
	}
	if got := syncTestMain(t, a.repoPath); got != local {
		t.Fatalf("local main moved to %s although its objects were not flushed", got)
	}
	if got := syncTestMain(t, remote); got != remoteTip {
		t.Fatalf("origin moved to %s", got)
	}
	// Under relaxed durability the same sync flushes nothing, and goes through.
	if result, err := failing.NewStore(a.repoPath, StoreOptions{Durability: domain.DurabilityRelaxed}).Sync(ctx, domain.SyncOptions{}); err != nil || !result.Pushed {
		t.Fatalf("the same sync under relaxed durability = %+v, %v", result, err)
	}
}
