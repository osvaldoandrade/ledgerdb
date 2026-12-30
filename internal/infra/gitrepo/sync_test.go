package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// syncTestGitEnv gives git a fixed author and committer and turns its
// terminal prompt off. Read-only.
var syncTestGitEnv = []string{
	"GIT_AUTHOR_NAME=ledgerdb-test", "GIT_AUTHOR_EMAIL=test@ledgerdb.local",
	"GIT_COMMITTER_NAME=ledgerdb-test", "GIT_COMMITTER_EMAIL=test@ledgerdb.local",
	"GIT_TERMINAL_PROMPT=0",
}

// syncTestRequireGit skips tests that push to a local bare remote: go-git's file
// transport runs git-upload-pack/git-receive-pack from the system git. It also
// gives git a fixed author and committer and turns its terminal prompt off
// (syncTestGitEnv), and returns a runtime of the test's own. Unlike
// requireGit it leaves the machine's git configuration in place
// (syncTestSSHSigning relies on a global configuration of its own). It sets
// the variables in the environment of the process (processGitEnv), where
// the programs go-git starts for the remote read them as the runner's git
// does, so the test must not be parallel.
//
// Time: O(d) | Space: O(1), where d is the number of directories in PATH
// (exec.LookPath).
func syncTestRequireGit(tb testing.TB) *Runtime {
	tb.Helper()
	testutil.RequireGitOnPath(tb)
	processGitEnv(tb, syncTestGitEnv...)
	return newTestRuntime(tb)
}

// syncTestRemote creates an empty bare repository whose HEAD points at main,
// standing in for the team remote (GitHub in production), in a temporary
// directory of tb; it fails the test when git init fails.
//
// Time: O(1) | Space: O(1): one repository initialized.
func syncTestRemote(tb testing.TB) string {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "remote.git")
	_, err := git.PlainInitWithOptions(dir, &git.PlainInitOptions{
		Bare:        true,
		InitOptions: git.InitOptions{DefaultBranch: plumbing.ReferenceName(mainRefName)},
	})
	if err != nil {
		tb.Fatalf("init bare remote: %v", err)
	}
	return dir
}

// syncTestRepo initializes a LedgerDB repository with origin set to remote,
// in a temporary directory of tb, and returns a store of rt with opts bound
// to it; an empty remote leaves it without origin. It fails the test when
// Init or SetRemote fails.
//
// Time: O(1) | Space: O(1): Init and the config write touch a fixed set of
// files.
func syncTestRepo(tb testing.TB, rt *Runtime, opts StoreOptions, remote string) *Store {
	tb.Helper()
	ctx := context.Background()
	store := rt.NewStore(filepath.Join(tb.TempDir(), "ledger"), opts)
	if err := store.Init(ctx); err != nil {
		tb.Fatalf("Init: %v", err)
	}
	if remote != "" {
		if err := store.SetRemote(ctx, "origin", remote); err != nil {
			tb.Fatalf("SetRemote: %v", err)
		}
	}
	return store
}

// syncTestClone clones remote with rt into a temporary directory of tb
// (Clone also writes the db.yaml of the format it finds) and returns a store
// of rt with opts bound to the clone; it fails the test when the clone
// fails.
//
// Time: O(R) | Space: O(R), where R is the size of what the remote holds.
func syncTestClone(tb testing.TB, rt *Runtime, opts StoreOptions, remote string) *Store {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "clone")
	if err := rt.Clone(context.Background(), remote, dir); err != nil {
		tb.Fatalf("Clone: %v", err)
	}
	return rt.NewStore(dir, opts)
}

// syncTestSeededPair returns a remote holding one document plus the stores
// of rt, with opts, of two repositories (a: initialized with origin, b:
// cloned) that both start at the remote tip, and whose writes through
// syncTestWriteTx follow mode (syncTestSetMode). The document is users/seed,
// {"v":0}, written in mode and pushed by a. The syncs of a test name the
// mode in their own options.
//
// Time: O(1) | Space: O(1): three repositories, one write, one push and the
// clone of a one-document history.
func syncTestSeededPair(tb testing.TB, rt *Runtime, opts StoreOptions, mode domain.HistoryMode) (remote string, a, b *Store) {
	tb.Helper()
	remote = syncTestRemote(tb)
	a = syncTestRepo(tb, rt, opts, remote)
	syncTestSetMode(tb, a, mode)
	syncTestPut(tb, a, "users", "seed", `{"v":0}`)
	if err := a.Push(context.Background()); err != nil {
		tb.Fatalf("seed push: %v", err)
	}
	b = syncTestClone(tb, rt, opts, remote)
	syncTestSetMode(tb, b, mode)
	return remote, a, b
}

// syncTestModes holds the history mode a test chose for the writes of each
// of its stores, by *Store: a store has no mode of its own (each write names
// one, chain.TxWrite.HistoryMode), but syncTestWriteTx must still write as
// the test meant. A store missing from it writes in the append mode.
// syncTestSetMode fills it, and the cleanup of the test that filled it
// empties it. A sync.Map: parallel tests fill it, and the writers of
// runConcurrentSyncScenario read it from several goroutines at once.
var syncTestModes sync.Map

// syncTestSetMode makes the writes syncTestWriteTx hands store follow mode,
// until tb ends (see syncTestModes).
//
// Time: O(1) | Space: O(1).
func syncTestSetMode(tb testing.TB, store *Store, mode domain.HistoryMode) {
	syncTestModes.Store(store, mode)
	tb.Cleanup(func() { syncTestModes.Delete(store) })
}

// syncTestPut writes a PUT transaction the way doc.PutService does (stream
// tx plus state entry) into the repository store is bound to and returns
// the stream tx hash. It is syncTestWriteTx with a payload, failing the test on error,
// so it runs on the test's goroutine.
//
// Time: O(w) | Space: O(w), where w is the cost of one syncTestWriteTx.
func syncTestPut(tb testing.TB, store *Store, collection, docID, payload string) string {
	tb.Helper()
	txHash, err := syncTestWriteTx(store, domain.Transaction{
		Collection: collection,
		DocID:      docID,
		Op:         domain.TxOpPut,
		Snapshot:   []byte(payload),
	})
	if err != nil {
		tb.Fatalf("put %s/%s: %v", collection, docID, err)
	}
	return txHash
}

// syncTestDelete writes a DELETE transaction of collection/docID the same
// way and returns the stream tx hash. It stays apart from syncTestPut because
// the two differ in the operation and in the payload a put carries and a
// delete has not.
//
// Time: O(w) | Space: O(w), where w is the cost of one syncTestWriteTx.
func syncTestDelete(tb testing.TB, store *Store, collection, docID string) string {
	tb.Helper()
	txHash, err := syncTestWriteTx(store, domain.Transaction{
		Collection: collection,
		DocID:      docID,
		Op:         domain.TxOpDelete,
	})
	if err != nil {
		tb.Fatalf("delete %s/%s: %v", collection, docID, err)
	}
	return txHash
}

// syncTestTxSeq numbers what the sync tests make up: the ids of the
// transactions of syncTestWriteTx and the offset that keeps their
// timestamps, and so their tx file names, apart; and the commits of
// TestRelateHistories. It is shared by the whole test binary on purpose:
// ids and file names must not collide between the repositories of one test,
// whose histories meet on the remote, nor between goroutines writing at
// once. It is only ever changed with Add, so concurrent writers use it
// safely.
var syncTestTxSeq atomic.Int64

// syncTestWriteTx writes tx to its stream (sharded layout) and its state
// entry, in the repository store is bound to, the way doc.PutService and
// doc.DeleteService do, in the history mode the test chose for store
// (syncTestModes), and returns the stream tx hash. It fills a missing TxID
// and Timestamp from syncTestTxSeq, chains tx to the stream head in append
// mode (in amend mode the stream holds only its current tx), and gives the
// state entry the same transaction without its parent, so the two differ
// once the stream has a history.
//
// Errors: those of LoadStreamHead, Encode and PutTx, as they are; it returns
// them instead of failing the test, so it is safe to call from any goroutine.
//
// Time: O(w) | Space: O(w), where w is the cost of one write through the
// store (PutTx) and of the stream head it reads first.
func syncTestWriteTx(store *Store, tx domain.Transaction) (string, error) {
	ctx := context.Background()
	seq := syncTestTxSeq.Add(1)
	if tx.TxID == "" {
		tx.TxID = fmt.Sprintf("01HTEST%010d", seq)
	}
	if tx.Timestamp == 0 {
		tx.Timestamp = time.Now().UnixNano() + seq
	}
	recorded, _ := syncTestModes.Load(store)
	mode, _ := recorded.(domain.HistoryMode)
	streamPath := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if mode != domain.HistoryModeAmend {
		parent, err := store.LoadStreamHead(ctx, streamPath)
		if err != nil {
			return "", err
		}
		tx.ParentHash = parent
	}
	txBytes, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		return "", err
	}
	stateTx := tx
	stateTx.ParentHash = ""
	stateBytes, err := txv3.Encoder{}.Encode(stateTx)
	if err != nil {
		return "", err
	}
	txHash := hash.SHA256{}.SumHex(txBytes)
	_, err = store.PutTx(ctx, chain.TxWrite{
		StreamPath:   streamPath,
		TxBytes:      txBytes,
		TxHash:       txHash,
		Tx:           tx,
		HistoryMode:  mode,
		StatePath:    domain.StatePath(domain.StreamLayoutSharded, tx.Collection, tx.DocID),
		StateTxBytes: stateBytes,
		StateTxHash:  hash.SHA256{}.SumHex(stateBytes),
		StateTx:      stateTx,
	})
	if err != nil {
		return "", err
	}
	return txHash, nil
}

// syncTestRef reads the ref name of repoPath from disk the way
// objstore.UpdateRef compares it (the loose ref, else packed-refs), and
// returns plumbing.ZeroHash when the ref does not exist. It resolves the git
// directory from the path alone, without a handle of the runtime's cache, so
// reading a ref does not change which handles are open. A read error fails
// the test.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty (see objstore.ReadRef).
func syncTestRef(tb testing.TB, repoPath, name string) plumbing.Hash {
	tb.Helper()
	value, err := objstore.ReadRef(objstore.ResolveGitDir(repoPath), plumbing.ReferenceName(name))
	if err != nil {
		tb.Fatalf("read %s: %v", name, err)
	}
	return value
}

// syncTestMain is syncTestRef of refs/heads/main.
//
// Time: O(r) | Space: O(1), as for syncTestRef.
func syncTestMain(tb testing.TB, repoPath string) plumbing.Hash {
	tb.Helper()
	return syncTestRef(tb, repoPath, mainRefName)
}

// syncTestSnapshot returns the state/ snapshot of a document on main of the
// repository store is bound to (nil when deleted), and fails the test when
// the state entry cannot be read or decoded.
//
// Time: O(r + x) | Space: O(x), where r is the cost of locating the state
// entry through the store (LoadHeadTx) and x the size of its transaction.
func syncTestSnapshot(tb testing.TB, store *Store, collection, docID string) []byte {
	tb.Helper()
	blob, err := store.LoadHeadTx(context.Background(), domain.StatePath(domain.StreamLayoutSharded, collection, docID))
	if err != nil {
		tb.Fatalf("LoadHeadTx state %s/%s: %v", collection, docID, err)
	}
	tx, err := txv3.Decode(blob.Bytes)
	if err != nil {
		tb.Fatalf("decode state %s/%s: %v", collection, docID, err)
	}
	if tx.Op == domain.TxOpDelete {
		return nil
	}
	return tx.Snapshot
}

// syncChainReport is what syncTestVerifyChains found on main.
type syncChainReport struct {
	// chains maps "collection/doc_id" to the stream's tx hashes, head first.
	chains map[string][]string
	// txs holds every tx hash stored under documents/.
	txs map[string]bool
}

// syncTestVerifyChains walks every document stream on main of repoPath (a ledger or
// the bare remote): every tx decodes, the chain from HEAD follows ParentHash
// to a root without gaps, and no tx file is orphaned. In amend mode a stream
// holds only its current tx. It reads through a go-git handle opened for the
// occasion, returns an empty report when main has no documents/ tree, and
// fails the test on anything else that is wrong. A stream directory is told
// from a collection as the adapter tells them, by its level
// (domain.IsStreamDir): a collection named "DOC_orders" is walked into, not
// read as one stream.
//
// Time: O(T + X) | Space: O(T + X), where T is the size of the trees below
// documents/ and X the total size of the transactions, each read and decoded.
func syncTestVerifyChains(tb testing.TB, repoPath string) syncChainReport {
	tb.Helper()
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		tb.Fatalf("open %s: %v", repoPath, err)
	}
	ref, err := repo.Reference(plumbing.ReferenceName(mainRefName), true)
	if err != nil {
		tb.Fatalf("read main of %s: %v", repoPath, err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		tb.Fatalf("read main commit: %v", err)
	}
	root, err := commit.Tree()
	if err != nil {
		tb.Fatalf("read main tree: %v", err)
	}
	report := syncChainReport{chains: map[string][]string{}, txs: map[string]bool{}}
	docs, err := root.Tree(domain.DocumentsRoot)
	if err != nil {
		return report
	}
	// depth counts the directories between documents/ and tree: a collection
	// may be named like a stream directory, and only the level tells them
	// apart (domain.IsStreamDir).
	var walk func(tree *object.Tree, dir string, depth int)
	walk = func(tree *object.Tree, dir string, depth int) {
		for _, entry := range tree.Entries {
			if entry.Mode != filemode.Dir {
				continue
			}
			sub, err := tree.Tree(entry.Name)
			if err != nil {
				tb.Fatalf("read %s/%s: %v", dir, entry.Name, err)
			}
			if domain.IsStreamDir(entry.Name, depth) {
				key, chain := syncTestVerifyStream(tb, sub, path.Join(dir, entry.Name))
				report.chains[key] = chain
				for _, h := range chain {
					report.txs[h] = true
				}
				continue
			}
			walk(sub, path.Join(dir, entry.Name), depth+1)
		}
	}
	walk(docs, domain.DocumentsRoot, 0)
	return report
}

// syncTestVerifyStream checks one stream, the tree of a DOC_ directory at
// dir: HEAD names a tx file, every tx file decodes, and the chain from HEAD
// follows ParentHash to a root through every tx file and no other. It
// returns the stream's "collection/doc_id" and its tx hashes, head first; a
// missing file, a broken link, a cycle or an orphaned tx fails the test.
//
// Time: O(X) | Space: O(X), where X is the total size of the stream's tx
// files.
func syncTestVerifyStream(tb testing.TB, stream *object.Tree, dir string) (string, []string) {
	tb.Helper()
	headFile, err := stream.File(domain.StreamHeadFile)
	if err != nil {
		tb.Fatalf("%s: missing HEAD: %v", dir, err)
	}
	headContent, _ := headFile.Contents()
	txTree, err := stream.Tree(domain.TxDirName)
	if err != nil {
		tb.Fatalf("%s: missing tx dir: %v", dir, err)
	}
	byHash := map[string]domain.Transaction{}
	for _, entry := range txTree.Entries {
		file, err := txTree.TreeEntryFile(&entry)
		if err != nil {
			tb.Fatalf("%s: read %s: %v", dir, entry.Name, err)
		}
		reader, _ := file.Reader()
		data, _ := io.ReadAll(reader)
		_ = reader.Close()
		tx, err := txv3.Decode(data)
		if err != nil {
			tb.Fatalf("%s: decode %s: %v", dir, entry.Name, err)
		}
		byHash[hash.SHA256{}.SumHex(data)] = tx
	}
	headTx, err := stream.File(path.Join(strings.TrimSpace(headContent)))
	if err != nil {
		tb.Fatalf("%s: HEAD points to missing %q: %v", dir, headContent, err)
	}
	headBytes, _ := headTx.Contents()
	var chain []string
	var key string
	current := hash.SHA256{}.SumHex([]byte(headBytes))
	for current != "" {
		tx, ok := byHash[current]
		if !ok {
			tb.Fatalf("%s: chain broken, tx %s missing", dir, current)
		}
		if key == "" {
			key = tx.Collection + "/" + tx.DocID
		}
		chain = append(chain, current)
		if len(chain) > len(byHash) {
			tb.Fatalf("%s: chain cycle", dir)
		}
		current = tx.ParentHash
	}
	if len(chain) != len(byHash) {
		tb.Fatalf("%s: %d tx files but chain from HEAD has %d (orphaned txs)", dir, len(byHash), len(chain))
	}
	return key, chain
}

// syncTestRequireConflict returns the *domain.SyncConflictError behind err,
// and fails the test unless there is one and err also matches
// domain.ErrSyncConflict.
func syncTestRequireConflict(tb testing.TB, err error) *domain.SyncConflictError {
	tb.Helper()
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) {
		tb.Fatalf("expected *domain.SyncConflictError, got %v", err)
	}
	if !errors.Is(err, domain.ErrSyncConflict) {
		tb.Fatalf("sync conflict must wrap domain.ErrSyncConflict: %v", err)
	}
	return conflict
}

// syncTestConflictLabels returns the labels of conflicts ("collection/doc_id",
// or the path of a conflict outside documents/), sorted.
//
// Time: O(n·log n) | Space: O(n), where n is len(conflicts).
func syncTestConflictLabels(conflicts []domain.SyncConflict) []string {
	labels := make([]string, 0, len(conflicts))
	for _, c := range conflicts {
		labels = append(labels, c.Label())
	}
	sort.Strings(labels)
	return labels
}

// TestFetchKeepsUnpublishedLocalCommits reproduces a data loss Fetch once
// caused: it used "+refs/heads/*:refs/heads/*", so fetching while a local
// commit was not yet pushed force-overwrote refs/heads/main and silently
// dropped the commit. Now a fetch moves only refs/remotes/origin/main when
// the histories diverged, and the local commit and its document stay.
func TestFetchKeepsUnpublishedLocalCommits(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push from b: %v", err)
	}
	remoteTip := syncTestMain(t, b.repoPath)

	localTx := syncTestPut(t, a, "users", "from-a", `{"v":2}`)
	localTip := syncTestMain(t, a.repoPath)

	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	if got := syncTestMain(t, a.repoPath); got != localTip {
		t.Fatalf("Fetch moved local main from %s to %s: the unpublished local commit was discarded", localTip, got)
	}
	if got := charHead(t, a, "from-a"); got != localTx {
		t.Fatalf("local document head = %q, want %q", got, localTx)
	}
	if got := syncTestRef(t, a.repoPath, domain.RemoteMainRef); got != remoteTip {
		t.Fatalf("refs/remotes/origin/main = %s, want remote tip %s", got, remoteTip)
	}
}

// TestFetchFastForwardsWhenLocalIsBehind checks that Fetch moves main to the
// remote tip when the local repository has nothing of its own, so a document
// another clone published reads locally.
func TestFetchFastForwardsWhenLocalIsBehind(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	bTx := syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if err := b.Push(ctx); err != nil {
		t.Fatalf("push from b: %v", err)
	}

	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got, want := syncTestMain(t, a.repoPath), syncTestMain(t, b.repoPath); got != want {
		t.Fatalf("local main = %s, want fast-forward to %s", got, want)
	}
	if got := charHead(t, a, "from-b"); got != bTx {
		t.Fatalf("fetched document head = %q, want %q", got, bTx)
	}
}

// TestFetchCreatesMissingMain checks that Fetch into a repository that has
// origin but no main yet (never written) creates main at the remote tip.
func TestFetchCreatesMissingMain(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, _ := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	fresh := syncTestRepo(t, rt, StoreOptions{}, remote)
	if err := fresh.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got, want := syncTestMain(t, fresh.repoPath), syncTestMain(t, a.repoPath); got != want {
		t.Fatalf("main = %s, want %s", got, want)
	}
}

// TestFetchLeavesLocalAheadUntouched checks that Fetch leaves main alone when
// the local repository is ahead of the remote: only a sync or a push
// publishes local commits.
func TestFetchLeavesLocalAheadUntouched(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, _ := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	syncTestPut(t, a, "users", "local", `{"v":1}`)
	localTip := syncTestMain(t, a.repoPath)
	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got := syncTestMain(t, a.repoPath); got != localTip {
		t.Fatalf("main moved from %s to %s", localTip, got)
	}
}

// TestFetchWithoutOriginOrRemoteMain checks that Fetch does nothing, without
// error, for a repository without origin and for one whose origin has no
// main yet (an empty remote): main stays where it was in both.
func TestFetchWithoutOriginOrRemoteMain(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()

	local := syncTestRepo(t, rt, StoreOptions{}, "")
	syncTestPut(t, local, "users", "u1", `{"v":1}`)
	tip := syncTestMain(t, local.repoPath)
	if err := local.Fetch(ctx); err != nil {
		t.Fatalf("Fetch without origin: %v", err)
	}

	empty := syncTestRemote(t)
	withEmptyRemote := syncTestRepo(t, rt, StoreOptions{}, empty)
	syncTestPut(t, withEmptyRemote, "users", "u1", `{"v":1}`)
	emptyTip := syncTestMain(t, withEmptyRemote.repoPath)
	if err := withEmptyRemote.Fetch(ctx); err != nil {
		t.Fatalf("Fetch from empty remote: %v", err)
	}
	if syncTestMain(t, local.repoPath) != tip || syncTestMain(t, withEmptyRemote.repoPath) != emptyTip {
		t.Fatal("Fetch moved main without a remote main")
	}
}

// TestSyncWithoutOrigin checks that Sync of a repository without origin
// succeeds and reports that it found no remote, fetched nothing and pushed
// nothing. It needs no git program.
func TestSyncWithoutOrigin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	local := syncTestRepo(t, testRuntime, StoreOptions{}, "")
	result, err := local.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Remote || result.Fetched || result.Pushed {
		t.Fatalf("unexpected result without origin: %+v", result)
	}
}

// TestSyncRejectsUnknownConflictPolicy checks that an unknown conflict
// policy fails with domain.ErrInvalidConflictPolicy before the path is
// looked at: the directory here is not even a repository.
func TestSyncRejectsUnknownConflictPolicy(t *testing.T) {
	t.Parallel()
	_, err := NewStore(t.TempDir()).Sync(context.Background(), domain.SyncOptions{OnConflict: "mine"})
	if !errors.Is(err, domain.ErrInvalidConflictPolicy) {
		t.Fatalf("expected ErrInvalidConflictPolicy, got %v", err)
	}
}

// TestSyncPublishesToEmptyRemote checks the first sync of a repository whose
// remote is empty: it pushes main, the remote then holds the transaction in
// an intact chain, and refs/remotes/origin/main records the push.
func TestSyncPublishesToEmptyRemote(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote := syncTestRemote(t)
	a := syncTestRepo(t, rt, StoreOptions{}, remote)
	txHash := syncTestPut(t, a, "users", "u1", `{"v":1}`)

	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !result.Remote || !result.Pushed {
		t.Fatalf("expected a push, got %+v", result)
	}
	if got, want := syncTestMain(t, remote), syncTestMain(t, a.repoPath); got != want {
		t.Fatalf("remote main = %s, want %s", got, want)
	}
	if !syncTestVerifyChains(t, remote).txs[txHash] {
		t.Fatal("pushed tx missing on remote")
	}
	if got := syncTestRef(t, a.repoPath, domain.RemoteMainRef); got != syncTestMain(t, a.repoPath) {
		t.Fatalf("tracking ref = %s after push, want %s", got, syncTestMain(t, a.repoPath))
	}
}

// TestSyncTwoWritersOnDifferentDocs has two clones write different documents
// (one of them also deletes the seed): both syncs succeed, every tx reaches
// the remote, the replayed txs keep their bytes (same hashes), the clones
// converge on the remote tip, and the chains and the remote's objects (git
// fsck) stay valid.
func TestSyncTwoWritersOnDifferentDocs(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	aFirst := syncTestPut(t, a, "users", "alice", `{"name":"alice"}`)
	aSecond := syncTestPut(t, a, "users", "alice", `{"name":"alice","v":2}`)
	aOrder := syncTestPut(t, a, "orders", "o-1", `{"total":10}`)
	bTx := syncTestPut(t, b, "users", "bob", `{"name":"bob"}`)
	bDelete := syncTestDelete(t, b, "users", "seed")

	resultB, err := b.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync b: %v", err)
	}
	if !resultB.Pushed || resultB.Replayed != 0 {
		t.Fatalf("b should push without replay: %+v", resultB)
	}

	resultA, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if !resultA.Pushed || resultA.Replayed != 3 || len(resultA.Conflicts) != 0 {
		t.Fatalf("a should replay its 3 commits and push: %+v", resultA)
	}

	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("second sync b: %v", err)
	}
	remoteTip := syncTestMain(t, remote)
	if syncTestMain(t, a.repoPath) != remoteTip || syncTestMain(t, b.repoPath) != remoteTip {
		t.Fatalf("clones did not converge: a=%s b=%s remote=%s", syncTestMain(t, a.repoPath), syncTestMain(t, b.repoPath), remoteTip)
	}

	report := syncTestVerifyChains(t, remote)
	for _, tx := range []string{aFirst, aSecond, aOrder, bTx, bDelete} {
		if !report.txs[tx] {
			t.Fatalf("tx %s missing on remote main", tx)
		}
	}
	if got := report.chains["users/alice"]; len(got) != 2 || got[0] != aSecond || got[1] != aFirst {
		t.Fatalf("alice chain = %v, want [%s %s]", got, aSecond, aFirst)
	}
	if got := charHead(t, a, "alice"); got != aSecond {
		t.Fatalf("replayed head changed bytes: %s != %s", got, aSecond)
	}
	if syncTestSnapshot(t, a, "users", "seed") != nil {
		t.Fatal("b's delete of seed was lost")
	}
	if fsckOut, err := gitCommand(rt, "-C", remote, "fsck", "--connectivity-only").CombinedOutput(); err != nil {
		t.Fatalf("git fsck on remote: %v\n%s", err, fsckOut)
	}
}

// TestSyncConflictFailPreservesLocal writes the same document on both sides.
// The default policy fails with a conflict that names it, moves neither
// local main nor the remote, and saves the local tip under
// refs/ledgerdb/conflicts/; a retried sync reuses that ref.
func TestSyncConflictFailPreservesLocal(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
	syncTestPut(t, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a.repoPath)
	remoteTip := syncTestMain(t, remote)

	result, err := a.Sync(ctx, domain.SyncOptions{})
	conflict := syncTestRequireConflict(t, err)
	if got := syncTestConflictLabels(conflict.Conflicts); len(got) != 1 || got[0] != "users/seed" {
		t.Fatalf("conflicts = %v, want [users/seed]", got)
	}
	if !strings.HasPrefix(conflict.Ref, conflictRefPrefix) || syncTestRef(t, a.repoPath, conflict.Ref) != localTip {
		t.Fatalf("conflicts ref %q does not preserve local tip %s", conflict.Ref, localTip)
	}
	if result.ConflictsRef != conflict.Ref || result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, a.repoPath) != localTip {
		t.Fatal("local main moved on conflict")
	}
	if syncTestMain(t, remote) != remoteTip {
		t.Fatal("remote moved on conflict")
	}

	// A retried sync reports the same conflict and reuses the same ref.
	_, err = a.Sync(ctx, domain.SyncOptions{})
	if again := syncTestRequireConflict(t, err); again.Ref != conflict.Ref {
		t.Fatalf("retry created a new conflicts ref %q (first %q)", again.Ref, conflict.Ref)
	}
}

// TestSyncConflictTheirs checks the "theirs" resolution: the conflicting
// document takes the remote version, a local document nobody else touched
// survives, the local tip is kept under the conflicts ref, and local and
// remote end on one commit with valid chains.
func TestSyncConflictTheirs(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	remoteSeed := syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
	onlyLocal := syncTestPut(t, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a.repoPath)

	result, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictTheirs})
	if err != nil {
		t.Fatalf("sync theirs: %v", err)
	}
	if result.Resolution != domain.ConflictTheirs || len(result.Conflicts) != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
		t.Fatal("local and remote main differ after sync")
	}
	if got := charHead(t, a, "seed"); got != remoteSeed {
		t.Fatalf("seed head = %s, want remote version %s", got, remoteSeed)
	}
	if got := charHead(t, a, "only-local"); got != onlyLocal {
		t.Fatalf("non-conflicting local doc lost: head %q", got)
	}
	if syncTestRef(t, a.repoPath, result.ConflictsRef) != localTip {
		t.Fatal("local version of the conflicting doc is not preserved")
	}
	syncTestVerifyChains(t, remote)
}

// TestSyncConflictOurs checks the "ours" resolution with two conflicts, a
// document updated on both sides and one the local side deleted while the
// remote updated it: the local final versions win (the delete included), a
// local document nobody else touched survives, the local history is kept
// under the conflicts ref, and the remote chain of the document is extended
// by one local transaction, not rewritten.
func TestSyncConflictOurs(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	remoteSeed := syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	syncTestPut(t, b, "users", "gone", `{"v":"remote"}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("fetch a: %v", err)
	}
	syncTestPut(t, b, "users", "gone", `{"v":"remote-2"}`)
	syncTestPut(t, b, "users", "seed", `{"v":"remote-2"}`)
	remoteSeed2 := charHead(t, b, "seed")
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}

	syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
	syncTestPut(t, a, "users", "seed", `{"v":"local-final"}`)
	syncTestDelete(t, a, "users", "gone")
	onlyLocal := syncTestPut(t, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a.repoPath)

	result, err := a.Sync(ctx, domain.SyncOptions{OnConflict: domain.ConflictOurs})
	if err != nil {
		t.Fatalf("sync ours: %v", err)
	}
	if got := syncTestConflictLabels(result.Conflicts); len(got) != 2 || got[0] != "users/gone" || got[1] != "users/seed" {
		t.Fatalf("conflicts = %v", got)
	}
	if result.Resolution != domain.ConflictOurs || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
		t.Fatal("local and remote main differ after sync")
	}
	if got := string(syncTestSnapshot(t, a, "users", "seed")); got != `{"v":"local-final"}` {
		t.Fatalf("seed = %s, want local final snapshot", got)
	}
	if syncTestSnapshot(t, a, "users", "gone") != nil {
		t.Fatal("local delete of gone was not kept")
	}
	if got := charHead(t, a, "only-local"); got != onlyLocal {
		t.Fatalf("non-conflicting local doc lost: head %q", got)
	}
	if syncTestRef(t, a.repoPath, result.ConflictsRef) != localTip {
		t.Fatal("local history of the conflicting docs is not preserved")
	}

	report := syncTestVerifyChains(t, remote)
	seedChain := report.chains["users/seed"]
	if len(seedChain) != 4 || seedChain[1] != remoteSeed2 || seedChain[2] != remoteSeed {
		t.Fatalf("seed chain must be the remote chain plus one local tx, got %v", seedChain)
	}
}

// TestSyncAmendModeDivergenceConflicts covers amend history mode, whose
// commits have no parent, so diverged clones share no merge base: sync
// reports the conflict and discards nothing, and "ours" publishes the local
// version on top of the remote tip. Every write and every sync of the test
// is in the amend mode.
func TestSyncAmendModeDivergenceConflicts(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAmend)
	amend := domain.SyncOptions{HistoryMode: domain.HistoryModeAmend}
	ours := domain.SyncOptions{OnConflict: domain.ConflictOurs, HistoryMode: domain.HistoryModeAmend}

	// b's amend commit has no parent, so it is unrelated to the remote tip
	// as well: the default policy refuses to guess, ours publishes it.
	syncTestPut(t, b, "users", "seed", `{"v":"remote"}`)
	_, err := b.Sync(ctx, amend)
	_ = syncTestRequireConflict(t, err)
	if _, err := b.Sync(ctx, ours); err != nil {
		t.Fatalf("sync b ours: %v", err)
	}
	remoteTip := syncTestMain(t, remote)

	syncTestPut(t, a, "users", "seed", `{"v":"local"}`)
	localTip := syncTestMain(t, a.repoPath)

	_, err = a.Sync(ctx, amend)
	conflict := syncTestRequireConflict(t, err)
	if got := syncTestConflictLabels(conflict.Conflicts); len(got) != 1 || got[0] != "users/seed" {
		t.Fatalf("conflicts = %v", got)
	}
	if syncTestMain(t, a.repoPath) != localTip || syncTestRef(t, a.repoPath, conflict.Ref) != localTip {
		t.Fatal("local amend commit was not preserved")
	}
	if syncTestMain(t, remote) != remoteTip {
		t.Fatal("remote moved on conflict")
	}

	// Taking ours publishes the local version on top of the remote tip.
	if _, err := a.Sync(ctx, ours); err != nil {
		t.Fatalf("sync a ours: %v", err)
	}
	if got := string(syncTestSnapshot(t, a, "users", "seed")); got != `{"v":"local"}` {
		t.Fatalf("seed = %s, want local version", got)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) {
		t.Fatal("remote did not receive the resolution")
	}
	syncTestVerifyChains(t, remote)
}

// TestSyncRetriesWhenRemoteMovesBeforePush moves the remote between a's
// integrate and push (the runtime's beforePush hook, reset by t.Cleanup): the
// first push is rejected and the next cycle replays on top of the new remote
// tip.
func TestSyncRetriesWhenRemoteMovesBeforePush(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	aTx := syncTestPut(t, a, "users", "alice", `{"v":1}`)
	var bTx string
	rt.hooks.beforePush = func(attempt int) {
		if attempt != 1 {
			return
		}
		bTx = syncTestPut(t, b, "users", "bob", `{"v":1}`)
		if err := b.Push(ctx); err != nil {
			t.Errorf("push from b: %v", err)
		}
	}
	t.Cleanup(func() { rt.hooks.beforePush = nil })

	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Attempts != 2 || !result.Pushed {
		t.Fatalf("expected a successful second attempt, got %+v", result)
	}
	report := syncTestVerifyChains(t, remote)
	if !report.txs[aTx] || !report.txs[bTx] {
		t.Fatal("a tx is missing on the remote after the retried sync")
	}
}

// TestSyncGivesUpWhenRemoteKeepsMoving checks that a sync whose push loses,
// on every attempt, to a remote that moved in between gives up after
// MaxAttempts with domain.ErrRemoteChanged, and that the local commit stays
// on local main, replayed.
func TestSyncGivesUpWhenRemoteKeepsMoving(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)

	syncTestPut(t, a, "users", "alice", `{"v":1}`)
	localTip := syncTestMain(t, a.repoPath)
	rt.hooks.beforePush = func(attempt int) {
		syncTestPut(t, b, "users", fmt.Sprintf("bob-%d", attempt), `{"v":1}`)
		if err := b.Push(ctx); err != nil {
			t.Errorf("push from b: %v", err)
		}
	}
	t.Cleanup(func() { rt.hooks.beforePush = nil })

	result, err := a.Sync(ctx, domain.SyncOptions{MaxAttempts: 2})
	if !errors.Is(err, domain.ErrRemoteChanged) {
		t.Fatalf("expected ErrRemoteChanged, got %v", err)
	}
	if result.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", result.Attempts)
	}
	// The local commit is still on local main (replayed, same tx bytes).
	if got := charHead(t, a, "alice"); got == "" {
		t.Fatal("local commit lost after giving up")
	}
	if syncTestMain(t, a.repoPath) == localTip {
		t.Fatal("expected local main to hold the replayed commits")
	}
}

// TestSyncPushFirst checks the PushFirst option, which auto-sync uses after
// a write: when the remote has not moved, sync pushes without fetching; when
// it has, the rejected push falls back to the full cycle of fetch, replay and
// push. On the way it checks that a plain Push of a repository that is
// behind fails with domain.ErrSyncConflict.
func TestSyncPushFirst(t *testing.T) {
	rt := syncTestRequireGit(t)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	syncTestPut(t, a, "users", "alice", `{"v":1}`)
	result, err := a.Sync(ctx, domain.SyncOptions{PushFirst: true})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !result.Pushed || result.Fetched {
		t.Fatalf("expected a direct push without fetch, got %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a.repoPath) || syncTestRef(t, a.repoPath, domain.RemoteMainRef) != syncTestMain(t, a.repoPath) {
		t.Fatal("remote or tracking ref not updated")
	}

	// When the remote moved, the push-first attempt is rejected and the full
	// cycle replays on top of it.
	syncTestPut(t, b, "users", "bob", `{"v":1}`)
	if err := b.Push(ctx); err == nil {
		t.Fatal("b is behind: plain push must be rejected")
	} else if !errors.Is(err, domain.ErrSyncConflict) {
		t.Fatalf("expected ErrSyncConflict from a rejected push, got %v", err)
	}
	if _, err := b.Sync(ctx, domain.SyncOptions{PushFirst: true}); err != nil {
		t.Fatalf("Sync b: %v", err)
	}
	syncTestPut(t, a, "users", "alice", `{"v":2}`)
	result, err = a.Sync(ctx, domain.SyncOptions{PushFirst: true})
	if err != nil {
		t.Fatalf("Sync a: %v", err)
	}
	if !result.Fetched || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("expected fallback to fetch+replay+push, got %+v", result)
	}
	syncTestVerifyChains(t, remote)
}

// TestRelateHistories checks how relateHistories relates a local and a
// remote commit (same, behind, ahead, diverged, unrelated, also across a
// merge commit) and the merge base it finds, how many commits
// localOnlyCommits gives a replay, and that a local history with a merge
// commit is refused with errNonLinearHistory, which matches
// domain.ErrSyncConflict. The commits are built by hand on the empty tree.
//
// The test runs beside others, its sub-tests one after the other: they share
// repo, a go-git handle that is not safe for concurrent use, and the test
// goes on writing commits through it after them.
func TestRelateHistories(t *testing.T) {
	t.Parallel()
	store := syncTestRepo(t, testRuntime, StoreOptions{}, "")
	repo, err := git.PlainOpen(store.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(parents ...plumbing.Hash) plumbing.Hash {
		sig := object.Signature{Name: "t", Email: "t@t", When: time.Unix(int64(len(parents))+syncTestTxSeq.Add(1), 0)}
		obj := repo.Storer.NewEncodedObject()
		c := &object.Commit{Author: sig, Committer: sig, Message: fmt.Sprint(syncTestTxSeq.Load()), TreeHash: syncTestEmptyTree(t, repo), ParentHashes: parents}
		if err := c.Encode(obj); err != nil {
			t.Fatal(err)
		}
		h, err := repo.Storer.SetEncodedObject(obj)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	root := commit()
	a1 := commit(root)
	a2 := commit(a1)
	b1 := commit(root)
	merge := commit(b1, a2)
	other := commit()

	cases := []struct {
		name          string
		local, remote plumbing.Hash
		kind          historyRelation
		base          plumbing.Hash
		localOnly     int
	}{
		{"same", a2, a2, relSame, a2, 0},
		{"behind", a1, a2, relBehind, a1, 0},
		{"ahead", a2, root, relAhead, root, 0},
		{"diverged", a2, b1, relDiverged, root, 2},
		{"unrelated", a2, other, relUnrelated, plumbing.ZeroHash, 3},
		{"behind through merge", a2, merge, relBehind, a2, 0},
		{"diverged against merge", commit(a2), commit(merge), relDiverged, a2, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rel, err := relateHistories(context.Background(), repo, tc.local, tc.remote)
			if err != nil {
				t.Fatal(err)
			}
			if rel.kind != tc.kind || rel.base != tc.base {
				t.Fatalf("relation = %v base %s, want %v base %s", rel.kind, rel.base, tc.kind, tc.base)
			}
			if tc.kind == relDiverged || tc.kind == relUnrelated {
				commits, err := localOnlyCommits(context.Background(), repo, rel, tc.local)
				if err != nil {
					t.Fatal(err)
				}
				if len(commits) != tc.localOnly || commits[len(commits)-1].Hash != tc.local {
					t.Fatalf("local-only commits = %d, want %d ending at local", len(commits), tc.localOnly)
				}
			}
		})
	}

	// Replay refuses merge commits on the local side.
	localAfterMerge, remoteAfterA2 := commit(merge), commit(a2)
	rel, err := relateHistories(context.Background(), repo, localAfterMerge, remoteAfterA2)
	if err != nil {
		t.Fatal(err)
	}
	if rel.kind != relDiverged || rel.base != a2 {
		t.Fatalf("relation = %v base %s, want diverged at a2", rel.kind, rel.base)
	}
	_, err = localOnlyCommits(context.Background(), repo, rel, localAfterMerge)
	if !errors.Is(err, errNonLinearHistory) || !errors.Is(err, domain.ErrSyncConflict) {
		t.Fatalf("expected errNonLinearHistory, got %v", err)
	}
}

// syncTestEmptyTree stores the empty tree in repo and returns its id; an
// error fails the test.
//
// Time: O(1) | Space: O(1): one object written.
func syncTestEmptyTree(tb testing.TB, repo *git.Repository) plumbing.Hash {
	tb.Helper()
	obj := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{}).Encode(obj); err != nil {
		tb.Fatal(err)
	}
	h, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		tb.Fatal(err)
	}
	return h
}

// TestApplyPathEditsRewritesTouchedTrees checks the tree editor as a replay
// uses it (treeEditor with the reader and the recorder of an integration),
// with which a sync rewrites trees: path edits add a nested file and remove
// a stream, an untouched stream keeps its tree id, changedUnits reports
// exactly the changed units (the top-level directory of a path outside
// documents/, the stream of a document), and every object written is
// recorded for the flush before main moves.
func TestApplyPathEditsRewritesTouchedTrees(t *testing.T) {
	t.Parallel()
	store := syncTestRepo(t, testRuntime, StoreOptions{}, "")
	syncTestPut(t, store, "users", "u1", `{"v":1}`)
	syncTestPut(t, store, "users", "u2", `{"v":1}`)
	repo, err := git.PlainOpen(store.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := repo.CommitObject(syncTestMain(t, store.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	trees := newTreeReader(repo.Storer)
	wrote := recorder{EncodedObjectStorer: repo.Storer}
	w := treeEditor{objects: &wrote, trees: trees, keepFiles: true}
	blob, err := objstore.WriteBlob(&wrote, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	u1 := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
	u2 := domain.StreamPath(domain.StreamLayoutSharded, "users", "u2")
	tree, err := w.apply(commit.TreeHash, []treeEdit{
		{Path: "extra/a/b.txt", Mode: filemode.Regular, Hash: blob},
		{Path: u1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if e, ok, _ := trees.entry(tree, "extra/a/b.txt"); !ok || e.Hash != blob {
		t.Fatal("added file missing")
	}
	if _, ok, _ := trees.entry(tree, u1); ok {
		t.Fatal("deleted stream still present")
	}
	before, _, _ := trees.entry(commit.TreeHash, u2)
	after, ok, _ := trees.entry(tree, u2)
	if !ok || after.Hash != before.Hash {
		t.Fatal("untouched stream changed")
	}
	units, err := trees.changedUnits(commit.TreeHash, tree)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, u := range units {
		keys = append(keys, u.Key)
	}
	sort.Strings(keys)
	wantKey := strings.TrimPrefix(u1, domain.DocumentsRoot+"/")
	if len(keys) != 2 || keys[0] != "extra" || keys[1] != wantKey {
		t.Fatalf("changed units = %v, want [extra %s]", keys, wantKey)
	}
	if len(wrote.written) == 0 {
		t.Fatal("written objects are not tracked for fsync")
	}
}

// TestSyncReplaysSignedCommits checks that a store that signs commits
// re-signs the commits it replays (Store.commitTree) and keeps their
// "ledgerdb tx <id>" message. It skips where git cannot sign with SSH.
func TestSyncReplaysSignedCommits(t *testing.T) {
	rt := syncTestSSHSigning(t)

	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	signed := rt.NewStore(a.repoPath, StoreOptions{SignCommits: true})
	syncTestPut(t, b, "users", "bob", `{"v":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	aliceTx := syncTestPut(t, signed, "users", "alice", `{"v":1}`)
	repo, err := git.PlainOpen(a.repoPath)
	if err != nil {
		t.Fatal(err)
	}
	original, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if original.PGPSignature == "" {
		t.Skip("git did not sign the commit (ssh signing unsupported)")
	}

	result, err := signed.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if result.Replayed != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	replayed, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Hash == original.Hash || replayed.PGPSignature == "" {
		t.Fatalf("replayed commit %s is not a signed rewrite of %s", replayed.Hash, original.Hash)
	}
	if replayed.Message != original.Message {
		t.Fatalf("message %q, want %q", replayed.Message, original.Message)
	}
	if !syncTestVerifyChains(t, remote).txs[aliceTx] {
		t.Fatal("signed replay did not publish the tx")
	}
}

// syncTestSSHSigning makes git sign commits with a throwaway SSH key, through
// a global git config of the test's own. It skips when git or ssh-keygen is
// missing. It sets environment variables with t.Setenv (syncTestRequireGit's
// and GIT_CONFIG_GLOBAL), so the test must not be parallel, and returns the
// runtime of syncTestRequireGit.
//
// Time: O(d) | Space: O(1), where d is the number of directories in PATH:
// one ssh-keygen process and one small file written.
func syncTestSSHSigning(t *testing.T) *Runtime {
	t.Helper()
	rt := syncTestRequireGit(t)
	keygen, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Skip("ssh-keygen not available")
	}
	keyDir := t.TempDir()
	key := filepath.Join(keyDir, "id_ed25519")
	if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-f", key).CombinedOutput(); err != nil {
		t.Skipf("ssh-keygen: %v %s", err, out)
	}
	gitConfig := filepath.Join(keyDir, "gitconfig")
	// git config reads '\' as an escape: Windows paths go in with '/'.
	if err := os.WriteFile(gitConfig, []byte("[gpg]\n\tformat = ssh\n[user]\n\tsigningkey = "+filepath.ToSlash(key)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", gitConfig)
	return rt
}

// TestSyncKeepsSignaturesWithoutSign checks that commits written with --sign
// and then replayed by a sync that was not given --sign stay signed, and that
// unsigned commits stay unsigned. The replay used to sign only when the sync
// itself signed, so publishing stripped the signatures of local work.
func TestSyncKeepsSignaturesWithoutSign(t *testing.T) {
	rt := syncTestSSHSigning(t)

	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	signed := rt.NewStore(a.repoPath, StoreOptions{SignCommits: true})
	repo, err := git.PlainOpen(a.repoPath)
	if err != nil {
		t.Fatal(err)
	}

	// Remote moves, then a writes signed: the sync must replay a's commit.
	syncTestPut(t, b, "users", "bob", `{"v":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	aliceTx := syncTestPut(t, signed, "users", "alice", `{"v":1}`)
	original, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if original.PGPSignature == "" {
		t.Skip("git did not sign the commit (ssh signing unsupported)")
	}
	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if result.Replayed != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	replayed, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Hash == original.Hash || replayed.PGPSignature == "" {
		t.Fatalf("replayed commit %s of signed %s is not signed", replayed.Hash, original.Hash)
	}
	if replayed.Message != original.Message {
		t.Fatalf("message %q, want %q", replayed.Message, original.Message)
	}

	// The same with an unsigned commit: the replay does not sign it.
	syncTestPut(t, b, "users", "bob", `{"v":2}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b again: %v", err)
	}
	carolTx := syncTestPut(t, a, "users", "carol", `{"v":1}`)
	if result, err := a.Sync(ctx, domain.SyncOptions{}); err != nil || result.Replayed != 1 {
		t.Fatalf("sync a again: %+v %v", result, err)
	}
	unsigned, err := repo.CommitObject(syncTestMain(t, a.repoPath))
	if err != nil {
		t.Fatal(err)
	}
	if unsigned.PGPSignature != "" {
		t.Fatalf("replayed commit %s of an unsigned commit is signed", unsigned.Hash)
	}

	chains := syncTestVerifyChains(t, remote)
	if !chains.txs[aliceTx] || !chains.txs[carolTx] {
		t.Fatal("replayed transactions were not published")
	}
}
