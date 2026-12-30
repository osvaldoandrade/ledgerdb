package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
	"google.golang.org/protobuf/proto"
)

// charOrderDir is the directory of document orders/o1: "DOC_" and the SHA-256
// of "orders/o1"; the sharded layout puts it below 2b/7f/.
const charOrderDir = "DOC_2b7ffb64b093968cc483b9569856622d9c45936b34bc7afd77a361af9a7fa934"

// charHistory is a repository with four commits on main, one per write, and
// what the tree of each added; store is bound to repo.
type charHistory struct {
	store   *Store
	repo    string
	commits []string
	// txPaths and statePaths are, per commit, the transaction file the write
	// added below documents/ and the one it wrote below state/.
	txPaths, statePaths []string
}

// newCharHistory writes, in the sharded layout and the given history mode, a
// put of users/u1, a put of orders/o1, a patch of users/u1 and a delete of
// orders/o1, as the transactions 1 to 4 of a charWriter (relaxed
// durability), and records what each commit added. A failed write fails the
// test.
//
// Time: O(w) | Space: O(w), where w is the cost of the four writes through
// the use cases.
func newCharHistory(t *testing.T, mode domain.HistoryMode) charHistory {
	t.Helper()
	w := newCharWriter(t, testRuntime, domain.StreamLayoutSharded, mode, domain.DurabilityRelaxed)
	h := charHistory{store: w.store, repo: w.repo}
	users, orders := "users/bf/fe/"+charDocDir, "orders/2b/7f/"+charOrderDir
	steps := []struct {
		stream, op string
		write      func() (chain.PutResult, error)
	}{
		{users, "put", func() (chain.PutResult, error) {
			return w.put.Put(w.ctx, "users", "u1", []byte(`{"name":"Ada","n":1}`))
		}},
		{orders, "put", func() (chain.PutResult, error) {
			return w.put.Put(w.ctx, "orders", "o1", []byte(`{"total":10}`))
		}},
		{users, "patch", func() (chain.PutResult, error) {
			return w.patch.Patch(w.ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":2}]`))
		}},
		{orders, "delete", func() (chain.PutResult, error) {
			return w.delete.Delete(w.ctx, "orders", "o1")
		}},
	}
	for i, step := range steps {
		w.at(i + 1)
		result, err := step.write()
		if err != nil {
			t.Fatalf("%s of %s: %v", step.op, step.stream, err)
		}
		name := charCurrentTx
		if mode == domain.HistoryModeAppend {
			name = fmt.Sprintf("%d_%s.txpb", charTxNanos(i+1), step.op)
		}
		h.commits = append(h.commits, result.CommitHash)
		h.txPaths = append(h.txPaths, "documents/"+step.stream+"/tx/"+name)
		h.statePaths = append(h.statePaths, "state/"+step.stream+"/tx/"+charCurrentTx)
	}
	return h
}

// charTxPaths returns the paths of commit transactions, in the order given.
//
// Time: O(n) | Space: O(n), where n is len(txs).
func charTxPaths(txs []indexapp.CommitTx) []string {
	paths := make([]string, 0, len(txs))
	for _, tx := range txs {
		paths = append(paths, tx.Path)
	}
	return paths
}

// TestCharacterizationCommitQueriesInAppendMode pins what the queries over
// the history of main return for a known history of four writes: the commits
// in each order and range, the transactions a commit added below documents/
// and below state/ (with the bytes the tree holds), and the records the stats
// read from a commit.
//
// The index, the stats and the doctor are built on these lists, and rely on
// their order (oldest first for ListCommitHashes, newest first for
// CommitsInRange), on the lower bound being exclusive and on the exact paths.
//
// Looks like a bug, pinned: CollectCommitTxs does not tell documents/ from
// state/, so every put and delete comes back twice (stream and state hold the
// same transaction) and every patch comes back as the patch followed by the
// merge snapshot of the state, with the same timestamp and another hash.
func TestCharacterizationCommitQueriesInAppendMode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newCharHistory(t, domain.HistoryModeAppend)
	store, repo, c := h.store, h.repo, h.commits
	main := charReadMain(t, repo)
	if main.hash.String() != c[3] {
		t.Fatalf("main is %s, the last write reported %s", main.hash, c[3])
	}

	list := func(since string) []string {
		t.Helper()
		commits, err := store.ListCommitHashes(ctx, since)
		if err != nil {
			t.Fatalf("ListCommitHashes(%q): %v", since, err)
		}
		return commits
	}
	gittest.EqualStrings(t, "ListCommitHashes from the start", list(""), c)
	gittest.EqualStrings(t, "ListCommitHashes after the second commit", list(c[1]), c[2:])
	if got := list(c[3]); got != nil {
		t.Fatalf("ListCommitHashes after the tip = %v, want nil", got)
	}

	inRange := func(from, to string) []string {
		t.Helper()
		commits, err := store.CommitsInRange(ctx, from, to)
		if err != nil {
			t.Fatalf("CommitsInRange(%q, %q): %v", from, to, err)
		}
		return commits
	}
	gittest.EqualStrings(t, "CommitsInRange up to the tip", inRange("", c[3]), []string{c[3], c[2], c[1], c[0]})
	gittest.EqualStrings(t, "CommitsInRange after the second commit", inRange(c[1], c[3]), []string{c[3], c[2]})
	if got := inRange(c[3], c[3]); got != nil {
		t.Fatalf("CommitsInRange from the tip to itself = %v, want nil", got)
	}
	if got := inRange(c[3], c[1]); got != nil {
		t.Fatalf("CommitsInRange from the tip back to an ancestor = %v, want nil", got)
	}

	for i, commit := range c {
		txs, err := store.CommitTxs(ctx, commit)
		if err != nil {
			t.Fatalf("CommitTxs(commit %d): %v", i+1, err)
		}
		gittest.EqualStrings(t, "CommitTxs", charTxPaths(txs), []string{h.txPaths[i]})
		stateTxs, err := store.commitTxsForRoot(ctx, commit, domain.StateRoot)
		if err != nil {
			t.Fatalf("commitTxsForRoot(state, commit %d): %v", i+1, err)
		}
		gittest.EqualStrings(t, "commitTxsForRoot(state)", charTxPaths(stateTxs), []string{h.statePaths[i]})
		for _, tx := range append(txs, stateTxs...) {
			// The trees of later commits still hold the file, except a state
			// entry that a later write replaced: compare with this commit.
			want, ok := charReadCommitFile(t, repo, commit, tx.Path)
			if !ok || string(tx.Bytes) != want {
				t.Fatalf("commit %d: %s returned %d bytes, the tree holds %d", i+1, tx.Path, len(tx.Bytes), len(want))
			}
		}
	}

	record := func(collection, id string, op domain.TxOp, commit int, path string) statsapp.TxRecord {
		t.Helper()
		data, ok := charReadCommitFile(t, repo, c[commit], path)
		if !ok {
			t.Fatalf("commit %d has no %s", commit+1, path)
		}
		return statsapp.TxRecord{Collection: collection, DocID: id, Op: op, TxHash: domain.TxHash([]byte(data)), Timestamp: charTxNanos(commit + 1)}
	}
	wantRecords := [][]statsapp.TxRecord{
		{record("users", "u1", domain.TxOpPut, 0, h.txPaths[0]), record("users", "u1", domain.TxOpPut, 0, h.statePaths[0])},
		{record("orders", "o1", domain.TxOpPut, 1, h.txPaths[1]), record("orders", "o1", domain.TxOpPut, 1, h.statePaths[1])},
		{record("users", "u1", domain.TxOpPatch, 2, h.txPaths[2]), record("users", "u1", domain.TxOpMerge, 2, h.statePaths[2])},
		{record("orders", "o1", domain.TxOpDelete, 3, h.txPaths[3]), record("orders", "o1", domain.TxOpDelete, 3, h.statePaths[3])},
	}
	for i, commit := range c {
		records, err := store.CollectCommitTxs(ctx, commit)
		if err != nil || !reflect.DeepEqual(records, wantRecords[i]) {
			t.Fatalf("CollectCommitTxs(commit %d) = %+v, %v; want %+v", i+1, records, err, wantRecords[i])
		}
	}
	if wantRecords[0][0].TxHash != wantRecords[0][1].TxHash || wantRecords[2][0].TxHash == wantRecords[2][1].TxHash {
		t.Fatal("the fixture changed: a put must be one blob in stream and state, a patch two")
	}

	// A name, a full id and the start of an id all resolve to the commit.
	for _, ref := range []string{"HEAD", "main", "refs/heads/main", c[3], c[3][:8]} {
		if got, err := store.ResolveRefHash(ctx, ref); err != nil || got != c[3] {
			t.Fatalf("ResolveRefHash(%q) = %q, %v; want %s", ref, got, err, c[3])
		}
	}
	for _, tc := range []struct {
		local, remote string
		ahead, behind int
	}{
		{"refs/heads/main", c[1], 2, 0},
		{c[1], "refs/heads/main", 0, 2},
		{"main", "HEAD", 0, 0},
		{"refs/heads/main", "refs/remotes/origin/main", 0, 0}, // no such ref: zeros, not an error
		{"refs/remotes/origin/main", "refs/heads/main", 0, 0},
	} {
		ahead, behind, err := store.AheadBehind(ctx, tc.local, tc.remote)
		if err != nil || ahead != tc.ahead || behind != tc.behind {
			t.Fatalf("AheadBehind(%s, %s) = %d, %d, %v; want %d, %d", tc.local, tc.remote, ahead, behind, err, tc.ahead, tc.behind)
		}
	}

	// A commit with two parents, as only another tool can make: the index
	// refuses it, the stats read its whole tree.
	merge := charCommitWithParents(t, repo, main.commit.TreeHash, main.hash, plumbing.NewHash(c[2]))
	if txs, err := store.CommitTxs(ctx, merge); err != indexapp.ErrMergeCommitUnsupported || txs != nil {
		t.Fatalf("CommitTxs of a merge commit = %v, %v; want index.ErrMergeCommitUnsupported itself", txs, err)
	}
	records, err := store.CollectCommitTxs(ctx, merge)
	if err != nil || len(records) != len(main.paths)-4 {
		t.Fatalf("CollectCommitTxs of a merge commit = %d records, %v; want one per transaction file of the tree, %d", len(records), err, len(main.paths)-4)
	}
}

// TestCharacterizationCommitQueriesInAmendMode pins the same queries where
// commits have no parent: main is a history of one commit, whose "changes"
// are everything its tree holds, and a commit main pointed to before is not
// part of it.
//
// This is what makes the index of an amend-mode repository resync from
// scratch (its last indexed commit is never found): pinned as it is, since
// the index and the sync are written around it.
func TestCharacterizationCommitQueriesInAmendMode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newCharHistory(t, domain.HistoryModeAmend)
	store, c := h.store, h.commits
	tip := c[3]

	commits, err := store.ListCommitHashes(ctx, "")
	if err != nil {
		t.Fatalf("ListCommitHashes: %v", err)
	}
	gittest.EqualStrings(t, "ListCommitHashes", commits, []string{tip})
	if _, err := store.ListCommitHashes(ctx, c[2]); err != indexapp.ErrCommitNotFound {
		t.Fatalf("ListCommitHashes after the commit main had before: %v; want index.ErrCommitNotFound itself", err)
	}
	inRange, err := store.CommitsInRange(ctx, c[2], tip)
	if err != nil {
		t.Fatalf("CommitsInRange: %v", err)
	}
	gittest.EqualStrings(t, "CommitsInRange after the commit main had before", inRange, []string{tip})
	if ahead, behind, err := store.AheadBehind(ctx, tip, c[2]); err != nil || ahead != 1 || behind != 1 {
		t.Fatalf("AheadBehind(tip, previous tip) = %d, %d, %v; want 1, 1: unrelated commits", ahead, behind, err)
	}

	// Every commit is a root: its transactions are all those of its tree, in
	// tree order (orders before users).
	orders, users := "orders/2b/7f/"+charOrderDir+"/tx/"+charCurrentTx, "users/bf/fe/"+charDocDir+"/tx/"+charCurrentTx
	txs, err := store.CommitTxs(ctx, tip)
	if err != nil {
		t.Fatalf("CommitTxs: %v", err)
	}
	gittest.EqualStrings(t, "CommitTxs of the tip", charTxPaths(txs), []string{"documents/" + orders, "documents/" + users})
	stateTxs, err := store.commitTxsForRoot(ctx, tip, domain.StateRoot)
	if err != nil {
		t.Fatalf("commitTxsForRoot(state): %v", err)
	}
	gittest.EqualStrings(t, "commitTxsForRoot(state) of the tip", charTxPaths(stateTxs), []string{"state/" + orders, "state/" + users})
	first, err := store.CommitTxs(ctx, c[0])
	if err != nil {
		t.Fatalf("CommitTxs of the first commit: %v", err)
	}
	gittest.EqualStrings(t, "CommitTxs of the first commit", charTxPaths(first), []string{"documents/" + users})
}

// TestCharacterizationStatsRecordsOfUnusualTransactions pins how
// CollectCommitTxs reads transaction files that the writers of this release
// do not produce but that it must keep reading:
//
//   - a transaction that does not name its collection gets the collection of
//     its path, the directory below documents/ or state/, and none when the
//     file is anywhere else;
//   - any file below a tx/ directory whose name ends in .txpb counts, whatever
//     the root; other files are skipped;
//   - a file that is not a transaction fails the whole call, with its path.
func TestCharacterizationStatsRecordsOfUnusualTransactions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)
	unnamed, err := proto.Marshal(&txv3.Transaction{
		TxId: "01CHARUNNAMED", Timestamp: 5, DocId: "a", Op: txv3.Transaction_PUT,
		Payload: &txv3.Transaction_Snapshot{Snapshot: []byte(`{}`)},
	})
	if err != nil {
		t.Fatalf("encode a transaction without collection: %v", err)
	}
	files := map[string][]byte{
		"documents/legacy/DOC_a/HEAD":          []byte("tx/5_put.txpb\n"),
		"documents/legacy/DOC_a/tx/5_put.txpb": unnamed,
		"documents/legacy/DOC_a/tx/notes.txt":  []byte("not a transaction file"),
		"state/legacy/DOC_a/tx/current.txpb":   unnamed,
		"elsewhere/DOC_a/tx/5_put.txpb":        unnamed,
	}
	commitFiles(t, repo, files)
	records, err := store.CollectCommitTxs(ctx, charReadMain(t, repo).hash.String())
	record := statsapp.TxRecord{DocID: "a", Op: domain.TxOpPut, TxHash: domain.TxHash(unnamed), Timestamp: 5}
	inLegacy := record
	inLegacy.Collection = "legacy"
	// Tree order: documents, elsewhere, state.
	if want := []statsapp.TxRecord{inLegacy, record, inLegacy}; err != nil || !reflect.DeepEqual(records, want) {
		t.Fatalf("CollectCommitTxs = %+v, %v; want %+v", records, err, want)
	}

	files["documents/legacy/DOC_b/tx/6_put.txpb"] = []byte("\xff not a transaction")
	commitFiles(t, repo, files)
	records, err = store.CollectCommitTxs(ctx, charReadMain(t, repo).hash.String())
	if records != nil || err == nil || !strings.HasPrefix(err.Error(), "decode tx documents/legacy/DOC_b/tx/6_put.txpb: ") {
		t.Fatalf("CollectCommitTxs over a file that is not a transaction = %+v, %v", records, err)
	}
}

// charReadCommitFile returns the content of path in the tree of commit, read
// through a go-git handle opened for the occasion, and false when the tree
// has no such file. A commit that cannot be read, or a blob that cannot be
// read, fails the test.
//
// Time: O(T + s) | Space: O(T + s), where T is the size of the trees on the
// path to the file and s the size of the file.
func charReadCommitFile(t *testing.T, repoDir, commit, path string) (string, bool) {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatalf("open %s: %v", repoDir, err)
	}
	c, err := repo.CommitObject(plumbing.NewHash(commit))
	if err != nil {
		t.Fatalf("read commit %s: %v", commit, err)
	}
	file, err := c.File(path)
	if err != nil {
		return "", false
	}
	content, err := file.Contents()
	if err != nil {
		t.Fatalf("read %s of %s: %v", path, commit, err)
	}
	return content, true
}

// charCommitWithParents stores a commit of tree with the given parents,
// through a go-git handle of its own, and returns its id. No ref points to
// it. It stands for what only another tool writes, such as a merge commit.
//
// Time: O(p) | Space: O(p), where p is len(parents): one object written.
func charCommitWithParents(t *testing.T, repoDir string, tree plumbing.Hash, parents ...plumbing.Hash) string {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatalf("open %s: %v", repoDir, err)
	}
	who := object.Signature{Name: "someone", Email: "someone@example.com"}
	commit := &object.Commit{Author: who, Committer: who, Message: "merged by another tool", TreeHash: tree, ParentHashes: parents}
	encoded := repo.Storer.NewEncodedObject()
	if err := commit.Encode(encoded); err != nil {
		t.Fatalf("encode commit: %v", err)
	}
	id, err := repo.Storer.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store commit: %v", err)
	}
	return id.String()
}

// charDirBytes adds up the sizes of the files below root whose slash
// separated path, relative to root, keep accepts. A directory that cannot be
// walked fails the test.
//
// Time: O(e) | Space: O(d), where e is the number of entries below root and
// d the largest number of entries of one directory (filepath.WalkDir reads
// each directory whole).
func charDirBytes(t *testing.T, root string, keep func(rel string) bool) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if !keep(filepath.ToSlash(rel)) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("measure %s: %v", root, err)
	}
	return total
}

// TestCharacterizationObjectCountsAndSizes pins the numbers the stats and
// maintenance report about what is on disk, against sizes the test adds up
// itself:
//
//   - RepoDiskBytes of a bare repository is every file of its directory,
//     db.yaml and collections/ included;
//   - ObjectStats counts loose objects and packs, and as pending every object
//     that is not in the largest pack;
//   - CountObjects is `git count-objects -v`: loose objects, packs, the size
//     of the loose objects in bytes (git reports whole KiB) and of packs plus
//     indexes in KiB;
//   - PruneLoose with "now" deletes the loose objects nothing refers to, and
//     leaves every pack.
//
// These are the adapter's own arithmetic over file names; the refactor of
// stats.go and maintenance.go must keep the same files counted.
func TestCharacterizationObjectCountsAndSizes(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, rt, "a", "b", "c")
	maintainer := rt.NewMaintainer(repo)
	if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "counted"}); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	if err := store.WriteSchema(ctx, "users", []byte(`{"type":"object"}`), nil); err != nil {
		t.Fatalf("WriteSchema: %v", err)
	}
	all := func(string) bool { return true }
	if size, err := store.RepoDiskBytes(ctx); err != nil || size != charDirBytes(t, repo, all) {
		t.Fatalf("RepoDiskBytes = %d, %v; want every file of the directory, %d bytes", size, err, charDirBytes(t, repo, all))
	}

	packs := charPacks(t, repo)
	var objects, largest int64
	for _, count := range packs {
		objects += int64(count)
		largest = max(largest, int64(count))
	}
	packBytes := charDirBytes(t, repo, func(rel string) bool {
		return strings.HasPrefix(rel, "objects/pack/") && strings.HasSuffix(rel, ".pack")
	})
	idxBytes := charDirBytes(t, repo, func(rel string) bool {
		return strings.HasPrefix(rel, "objects/pack/") && strings.HasSuffix(rel, ".idx")
	})
	want := domain.ObjectStats{Packs: 3, PackBytes: packBytes, IdxBytes: idxBytes, PendingObjects: objects - largest}
	if stats, err := maintainer.ObjectStats(ctx); err != nil || stats != want {
		t.Fatalf("ObjectStats = %+v, %v; want %+v", stats, err, want)
	}

	// Two objects nothing refers to, written loose by another handle.
	maintTestGarbage(t, repo, 2)
	looseBytes := charDirBytes(t, repo, func(rel string) bool {
		return strings.HasPrefix(rel, "objects/") && !strings.HasPrefix(rel, "objects/pack/") && !strings.HasPrefix(rel, "objects/info/")
	})
	want.LooseObjects, want.LooseBytes, want.PendingObjects = 2, looseBytes, want.PendingObjects+2
	if stats, err := maintainer.ObjectStats(ctx); err != nil || stats != want {
		t.Fatalf("ObjectStats with loose objects = %+v, %v; want %+v", stats, err, want)
	}
	counted, err := store.CountObjects(ctx)
	if err != nil {
		t.Fatalf("CountObjects: %v", err)
	}
	// The size of the loose objects is what git measures on this file system
	// (blocks in use where it can tell), so only its unit is checked.
	if counted.LooseObjects != 2 || counted.PackCount != 3 || counted.SizePackKB != (packBytes+idxBytes)/1024 ||
		counted.SizeBytes < 0 || counted.SizeBytes%1024 != 0 {
		t.Fatalf("CountObjects = %+v; want 2 loose objects, 3 packs of %d KiB with their indexes, and a loose size in whole KiB", counted, (packBytes+idxBytes)/1024)
	}

	if err := maintainer.PruneLoose(ctx, "now"); err != nil {
		t.Fatalf("PruneLoose: %v", err)
	}
	want.LooseObjects, want.LooseBytes, want.PendingObjects = 0, 0, want.PendingObjects-2
	if stats, err := maintainer.ObjectStats(ctx); err != nil || stats != want {
		t.Fatalf("ObjectStats after PruneLoose = %+v, %v; want %+v", stats, err, want)
	}
	if counted, err := store.CountObjects(ctx); err != nil || counted.LooseObjects != 0 || counted.SizeBytes != 0 || counted.PackCount != 3 {
		t.Fatalf("CountObjects after PruneLoose = %+v, %v", counted, err)
	}
	if streams, err := store.ListDocStreams(ctx); err != nil || len(streams) != 3 {
		t.Fatalf("ListDocStreams after PruneLoose = %v, %v", streams, err)
	}

	// The version git reports is kept as git wrote it.
	version, err := parseGitVersion("git version 2.39.2.windows.1\n")
	if err != nil || version.String() != "2.39.2.windows.1" {
		t.Fatalf("parseGitVersion = %q, %v", version.String(), err)
	}
}

// TestCharacterizationStorageFindsPackedAndLooseObjects pins the two lookups
// of the cached handle's storage that go-git calls and no test exercised:
// whether an object exists, and its size, for an object in a pack written by
// LedgerDB, for a loose object written by another handle, and for an id that
// names nothing. It also pins that ReadBlob returns a loose blob.
//
// The storage answers packed objects itself and leaves loose ones to go-git;
// a refactor of the cache must keep both paths, or objects git wrote loose
// (a signed commit, a truncate plan) stop being found.
func TestCharacterizationStorageFindsPackedAndLooseObjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repoDir := charRepoWithDocs(t, testRuntime, "a")
	main := charReadMain(t, repoDir)

	other, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	blob := other.Storer.NewEncodedObject()
	blob.SetType(plumbing.BlobObject)
	writer, err := blob.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("a loose blob")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	loose, err := other.Storer.SetEncodedObject(blob)
	if err != nil {
		t.Fatalf("write a loose object: %v", err)
	}
	id := loose.String()
	if _, err := os.Stat(filepath.Join(repoDir, "objects", id[:2], id[2:])); err != nil {
		t.Fatalf("the object was not written loose: %v", err)
	}

	repo, release, err := testRuntime.acquireRepo(repoDir)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	encodedCommit, err := other.Storer.EncodedObject(plumbing.CommitObject, main.hash)
	if err != nil {
		release()
		t.Fatalf("read the commit through another handle: %v", err)
	}
	for _, tc := range []struct {
		what string
		id   plumbing.Hash
		size int64
		err  error
	}{
		{"a packed commit", main.hash, encodedCommit.Size(), nil},
		{"a loose blob", loose, int64(len("a loose blob")), nil},
		{"an unknown id", plumbing.NewHash(charHashA), 0, plumbing.ErrObjectNotFound},
	} {
		if err := repo.Storer.HasEncodedObject(tc.id); err != tc.err {
			release()
			t.Fatalf("HasEncodedObject of %s: %v; want %v", tc.what, err, tc.err)
		}
		if size, err := repo.Storer.EncodedObjectSize(tc.id); err != tc.err || size != tc.size {
			release()
			t.Fatalf("EncodedObjectSize of %s = %d, %v; want %d, %v", tc.what, size, err, tc.size, tc.err)
		}
	}
	release()

	if data, err := store.ReadBlob(ctx, id); err != nil || string(data) != "a loose blob" {
		t.Fatalf("ReadBlob of a loose blob = %q, %v", data, err)
	}
}

// TestCharacterizationLoadStatus pins the status of a repository as the
// adapter fills it: whether it is bare, the commit of main, and the manifest
// when db.yaml is there. Path is never filled here. A db.yaml with a problem
// fails the whole status with that problem alone: unlike LoadManifest, the
// text has no hint about repairing the manifest.
func TestCharacterizationLoadStatus(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)

	status, err := store.LoadStatus(ctx)
	if err != nil || !reflect.DeepEqual(status, domain.RepoStatus{IsBare: true}) {
		t.Fatalf("LoadStatus of a new repository = %+v, %v; want only IsBare", status, err)
	}

	head := charPut(t, store, "a", 1)
	main := charReadMain(t, repo).hash.String()
	manifest := domain.Manifest{Version: 2, Name: "ledger", StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend,
		AppliedMigrations: []string{"0001_users"}}
	if err := store.WriteManifest(ctx, manifest); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	status, err = store.LoadStatus(ctx)
	want := domain.RepoStatus{IsBare: true, HasHead: true, HeadHash: main, HasManifest: true, Manifest: manifest}
	if err != nil || !reflect.DeepEqual(status, want) {
		t.Fatalf("LoadStatus = %+v, %v; want %+v", status, err, want)
	}
	if head == "" || status.Path != "" {
		t.Fatalf("LoadStatus filled Path with %q", status.Path)
	}

	writeManifestTestFile(t, repo, "version: 2\nstream_layout: shardd\n")
	status, err = store.LoadStatus(ctx)
	if err == nil || err.Error() != "parse manifest stream_layout: invalid stream layout: shardd" || !reflect.DeepEqual(status, domain.RepoStatus{}) {
		t.Fatalf("LoadStatus with a damaged db.yaml = %+v, %v", status, err)
	}
}

// TestCharacterizationSetRemote pins what SetRemote writes to the git config
// and how it reads its arguments: an empty name is "origin", a URL over HTTP
// or HTTPS gets ".git" appended when it does not end with it, any other URL
// is kept as given, blanks around both are dropped, setting a remote again
// replaces its URL, and an empty URL does nothing at all.
//
// The remote's URL is what fetch, push and the credentials lookup read: a
// refactor must keep the config section go-git and git both understand.
func TestCharacterizationSetRemote(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)
	initial := charReadFile(t, repo, "config")

	if err := store.SetRemote(ctx, "origin", " \t"); err != nil {
		t.Fatalf("SetRemote with an empty URL: %v", err)
	}
	if got := charReadFile(t, repo, "config"); got != initial {
		t.Fatalf("SetRemote with an empty URL rewrote the config: %q", got)
	}

	if err := store.SetRemote(ctx, " ", " https://example.com/org/ledger "); err != nil {
		t.Fatalf("SetRemote: %v", err)
	}
	const section = "[remote \"origin\"]\n\turl = https://example.com/org/ledger.git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
	if got := charReadFile(t, repo, "config"); got != initial+section {
		t.Fatalf("config after SetRemote holds %q, want %q", got, initial+section)
	}

	urls := func(name string) []string {
		t.Helper()
		opened, err := git.PlainOpen(repo)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := opened.Config()
		if err != nil {
			t.Fatal(err)
		}
		remote, ok := cfg.Remotes[name]
		if !ok {
			return nil
		}
		if len(remote.Fetch) != 1 || remote.Fetch[0].String() != "+refs/heads/*:refs/remotes/"+name+"/*" {
			t.Fatalf("remote %s fetches %v", name, remote.Fetch)
		}
		return remote.URLs
	}
	for _, tc := range []struct{ name, url, remote, stored string }{
		{"origin", "http://example.com/plain", "origin", "http://example.com/plain.git"},
		{"origin", "https://example.com/org/ledger.git", "origin", "https://example.com/org/ledger.git"},
		{"origin", "git@example.com:org/ledger", "origin", "git@example.com:org/ledger"},
		{"origin", "ssh://git@example.com/org/ledger", "origin", "ssh://git@example.com/org/ledger"},
		{"origin", "/srv/git/ledger", "origin", "/srv/git/ledger"},
		{" mirror ", "file:///srv/git/mirror", "mirror", "file:///srv/git/mirror"},
	} {
		if err := store.SetRemote(ctx, tc.name, tc.url); err != nil {
			t.Fatalf("SetRemote(%q, %q): %v", tc.name, tc.url, err)
		}
		gittest.EqualStrings(t, "URLs of remote "+tc.remote+" after SetRemote("+tc.url+")", urls(tc.remote), []string{tc.stored})
	}
	gittest.EqualStrings(t, "URLs of origin after another remote was added", urls("origin"), []string{"/srv/git/ledger"})
	if !strings.HasPrefix(charReadFile(t, repo, "config"), initial) {
		t.Fatalf("SetRemote changed the settings of Init: %q", charReadFile(t, repo, "config"))
	}
}

// TestCharacterizationRemoteCredentialsFromEnvironment pins the environment
// variables that give a remote over HTTPS its credentials, part of the
// configuration users have in their shells and CI: the token is the first
// non-blank of LEDGERDB_GIT_TOKEN, GITHUB_TOKEN and GH_TOKEN, the user name is
// LEDGERDB_GIT_USERNAME or else "x-access-token", and no other kind of URL
// gets any.
//
// Pinned as found, though it looks like an oversight: the token is sent with
// the blanks around it (only the test for "blank" trims).
//
// It used to pin a leak as well, which is fixed: GITHUB_TOKEN and GH_TOKEN
// went to whatever host the remote named, and every token went over plain
// http://. The two tokens of GitHub now go to GitHub alone, and no token
// goes over http:// (TestRemoteTokensGoOnlyWhereTheyBelong has the rest of
// the rule); the assertions about them changed with it.
func TestCharacterizationRemoteCredentialsFromEnvironment(t *testing.T) {
	const url = "https://example.com/org/ledger.git"
	const github = "https://github.com/org/ledger.git"
	for _, name := range []string{"LEDGERDB_GIT_TOKEN", "GITHUB_TOKEN", "GH_TOKEN", "LEDGERDB_GIT_USERNAME", "GITHUB_SERVER_URL", "GH_HOST"} {
		t.Setenv(name, "")
	}
	credentials := func(rawURL string) *http.BasicAuth {
		t.Helper()
		auth, err := remote.AuthForURL(rawURL)
		if err != nil {
			t.Fatalf("authForURL(%q): %v", rawURL, err)
		}
		if auth == nil {
			return nil
		}
		basic, ok := auth.(*http.BasicAuth)
		if !ok {
			t.Fatalf("authForURL(%q) = %T, want basic credentials", rawURL, auth)
		}
		return basic
	}
	expect := func(step string, got *http.BasicAuth, user, token string) {
		t.Helper()
		if got == nil || got.Username != user || got.Password != token {
			t.Fatalf("%s: credentials %+v, want %s:%s", step, got, user, token)
		}
	}

	if got := credentials(url); got != nil {
		t.Fatalf("credentials without any token: %+v", got)
	}
	t.Setenv("GH_TOKEN", "from-gh")
	expect("GH_TOKEN alone", credentials(github), "x-access-token", "from-gh")
	t.Setenv("GITHUB_TOKEN", "from-github")
	expect("GITHUB_TOKEN before GH_TOKEN", credentials(github), "x-access-token", "from-github")
	if got := credentials(url); got != nil {
		t.Fatalf("the tokens of GitHub were offered to another host: %+v", got)
	}
	t.Setenv("LEDGERDB_GIT_TOKEN", "from-ledgerdb")
	expect("LEDGERDB_GIT_TOKEN first", credentials(url), "x-access-token", "from-ledgerdb")
	t.Setenv("LEDGERDB_GIT_USERNAME", "  deploy  ")
	expect("LEDGERDB_GIT_USERNAME", credentials(url), "deploy", "from-ledgerdb")
	t.Setenv("LEDGERDB_GIT_TOKEN", "   ")
	expect("a blank LEDGERDB_GIT_TOKEN is skipped", credentials(github), "deploy", "from-github")
	t.Setenv("LEDGERDB_GIT_TOKEN", " padded ")
	expect("a token keeps its blanks", credentials(url), "deploy", " padded ")
	if got := credentials("http://example.com/org/ledger.git"); got != nil {
		t.Fatalf("plain http got the token: %+v", got)
	}

	for _, other := range []string{"", "  ", "ssh://git@example.com/org/ledger.git", "git@example.com:org/ledger.git", "/srv/git/ledger", "file:///srv/git/ledger"} {
		if got := credentials(other); got != nil {
			t.Fatalf("credentials for %q: %+v, want none", other, got)
		}
	}
	if auth, err := remote.AuthForURL("https://[::1"); auth != nil || err == nil || !strings.HasPrefix(err.Error(), "parse remote URL: ") {
		t.Fatalf("authForURL of a malformed URL = %v, %v", auth, err)
	}
}

// TestCharacterizationWithoutGitProgram pins what the operations that run
// the git program return on a machine that does not have it: an error that
// wraps exec.ErrNotFound, whose text starts with the name of the step. It
// also pins two side effects, as found: Bundle has already created the
// directory of the bundle file when it notices, RestoreBundle has created
// nothing; and a gc with an unreadable prune expiry reports the missing git,
// not the expiry (the expiry cannot be checked without git).
//
// The test hides git by emptying PATH.
func TestCharacterizationWithoutGitProgram(t *testing.T) {
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	maintainer := testRuntime.NewMaintainer(repo)
	out := t.TempDir()
	bundle := filepath.Join(out, "backups", "today", "ledger.bundle")
	restored := filepath.Join(out, "restored")
	t.Setenv("PATH", "")

	for _, tc := range []struct {
		name   string
		prefix string
		call   func() error
	}{
		{"Bundle", "git binary not available for bundle: ", func() error { return store.Bundle(ctx, bundle) }},
		{"RestoreBundle", "git binary not available for restore: ", func() error { return testRuntime.RestoreBundle(ctx, bundle, restored) }},
		{"RunGC", "git gc: ", func() error { return store.RunGC(ctx, "") }},
		{"RunGC with an unreadable expiry", "git gc: ", func() error { return store.RunGC(ctx, "next tuesday-ish") }},
		{"CountObjects", "git count-objects: ", func() error { _, err := store.CountObjects(ctx); return err }},
		{"Maintainer.PackRefs", "git pack-refs: ", func() error { return maintainer.PackRefs(ctx) }},
		{"Maintainer.ExpireReflogs", "git reflog: ", func() error { return maintainer.ExpireReflogs(ctx, "90.days.ago") }},
		{"Maintainer.PruneLoose", "git prune: ", func() error { return maintainer.PruneLoose(ctx, "now") }},
		{"Maintainer.CheckConnectivity", "git fsck: ", func() error { _, err := maintainer.CheckConnectivity(ctx); return err }},
	} {
		err := tc.call()
		if !errors.Is(err, exec.ErrNotFound) || !strings.HasPrefix(err.Error(), tc.prefix) {
			t.Errorf("%s without git: %v; want exec.ErrNotFound behind %q", tc.name, err, tc.prefix)
		}
	}
	gittest.EqualStrings(t, "what Bundle and RestoreBundle left behind", charListing(t, out), []string{"backups/", "backups/today/"})
	// The repository itself is as it was, and still readable without git.
	gittest.EqualStrings(t, "repository directory after the failed calls", charListing(t, repo), charWrittenListing())
	if streams, err := store.ListDocStreams(ctx); err != nil || len(streams) != 1 {
		t.Fatalf("ListDocStreams without git = %v, %v", streams, err)
	}
}

// TestCharacterizationBundleCarriesEveryRefAndNothingElse pins what a bundle
// holds and what restoring it gives: every ref of the repository (main, the
// refs/ledgerdb/ bookkeeping, the branches of a truncate) at the same commit,
// HEAD on main, the settings of Init; and none of the files that are not in
// git, db.yaml and collections/, which a backup has to carry by other means.
//
// Backups are read back by later releases: a refactor of Bundle that narrows
// the refs it asks git for (heads only, say) silently drops the verified
// marker and the preserved conflicts from every backup.
func TestCharacterizationBundleCarriesEveryRefAndNothingElse(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, rt, "a", "b")
	main := charReadMain(t, repo).hash.String()
	if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "source"}); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	if err := store.WriteSchema(ctx, "users", []byte(`{}`), nil); err != nil {
		t.Fatalf("WriteSchema: %v", err)
	}
	for _, ref := range []string{"refs/ledgerdb/verified", "refs/ledgerdb/conflicts/20261225T101500.000000001Z"} {
		if moved, err := store.UpdateLedgerRef(ctx, ref, "", main); err != nil || !moved {
			t.Fatalf("UpdateLedgerRef(%s): %v, %v", ref, moved, err)
		}
	}
	refs := charRefs(t, repo)
	if len(refs) != 4 {
		t.Fatalf("refs of the source: %v", refs)
	}

	out := t.TempDir()
	bundle := filepath.Join(out, "ledger.bundle")
	if err := store.Bundle(ctx, bundle); err != nil {
		t.Fatalf("Bundle: %v", err)
	}
	restored := filepath.Join(out, "restored")
	if err := rt.RestoreBundle(ctx, bundle, restored); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	gittest.EqualStrings(t, "refs of the restored repository", charRefs(t, restored), refs)
	if got := charReadFile(t, restored, "HEAD"); got != "ref: refs/heads/main\n" {
		t.Fatalf("HEAD of the restored repository holds %q", got)
	}
	if got, want := charReadFile(t, restored, "config"), charReadFile(t, repo, "config"); got != want {
		t.Fatalf("config of the restored repository holds %q, want that of Init, %q", got, want)
	}
	for _, name := range charListing(t, restored) {
		if name == "db.yaml" || strings.HasPrefix(name, "collections") {
			t.Fatalf("the restored repository has %s, which is not in git", name)
		}
	}
	for _, id := range []string{"a", "b"} {
		if got, want := charHead(t, rt.NewStore(restored, store.options), id), charHead(t, store, id); got == "" || got != want {
			t.Fatalf("head of %s in the restored repository = %q, want %q", id, got, want)
		}
	}
}
