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
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// syncTestRequireGit skips tests that push to a local bare remote: go-git's file
// transport runs git-upload-pack/git-receive-pack from the system git.
func syncTestRequireGit(tb testing.TB) {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git CLI not available")
	}
	tb.Setenv("GIT_AUTHOR_NAME", "ledgerdb-test")
	tb.Setenv("GIT_AUTHOR_EMAIL", "test@ledgerdb.local")
	tb.Setenv("GIT_COMMITTER_NAME", "ledgerdb-test")
	tb.Setenv("GIT_COMMITTER_EMAIL", "test@ledgerdb.local")
	tb.Setenv("GIT_TERMINAL_PROMPT", "0")
}

// syncTestRemote creates an empty bare repository whose HEAD points at main,
// standing in for the team remote (GitHub in production).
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

// syncTestRepo initializes a LedgerDB repository with origin set to remote.
func syncTestRepo(tb testing.TB, store *Store, remote string) string {
	tb.Helper()
	ctx := context.Background()
	dir := filepath.Join(tb.TempDir(), "ledger")
	if err := store.Init(ctx, dir); err != nil {
		tb.Fatalf("Init: %v", err)
	}
	if remote != "" {
		if err := store.SetRemote(ctx, dir, "origin", remote); err != nil {
			tb.Fatalf("SetRemote: %v", err)
		}
	}
	return dir
}

func syncTestClone(tb testing.TB, store *Store, remote string) string {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "clone")
	if err := store.Clone(context.Background(), remote, dir); err != nil {
		tb.Fatalf("Clone: %v", err)
	}
	return dir
}

// syncTestSeededPair returns a remote holding one document plus two repositories
// (a: initialized with origin, b: cloned) that both start at the remote tip.
func syncTestSeededPair(tb testing.TB, store *Store) (remote, a, b string) {
	tb.Helper()
	remote = syncTestRemote(tb)
	a = syncTestRepo(tb, store, remote)
	syncTestPut(tb, store, a, "users", "seed", `{"v":0}`)
	if err := store.Push(context.Background(), a); err != nil {
		tb.Fatalf("seed push: %v", err)
	}
	b = syncTestClone(tb, store, remote)
	return remote, a, b
}

// syncTestPut writes a PUT transaction the way doc.PutService does (stream tx plus
// state entry) and returns the stream tx hash.
func syncTestPut(tb testing.TB, store *Store, repoPath, collection, docID, payload string) string {
	tb.Helper()
	txHash, err := syncTestWriteTx(store, repoPath, domain.Transaction{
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

func syncTestDelete(tb testing.TB, store *Store, repoPath, collection, docID string) string {
	tb.Helper()
	txHash, err := syncTestWriteTx(store, repoPath, domain.Transaction{
		Collection: collection,
		DocID:      docID,
		Op:         domain.TxOpDelete,
	})
	if err != nil {
		tb.Fatalf("delete %s/%s: %v", collection, docID, err)
	}
	return txHash
}

var syncTestTxSeq atomic.Int64

// syncTestWriteTx is safe to call from any goroutine.
func syncTestWriteTx(store *Store, repoPath string, tx domain.Transaction) (string, error) {
	ctx := context.Background()
	seq := syncTestTxSeq.Add(1)
	if tx.TxID == "" {
		tx.TxID = fmt.Sprintf("01HTEST%010d", seq)
	}
	if tx.Timestamp == 0 {
		tx.Timestamp = time.Now().UnixNano() + seq
	}
	streamPath := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if store.historyMode() != domain.HistoryModeAmend {
		parent, err := store.LoadStreamHead(ctx, repoPath, streamPath)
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
	_, err = store.PutTx(ctx, doc.TxWrite{
		RepoPath:     repoPath,
		StreamPath:   streamPath,
		TxBytes:      txBytes,
		TxHash:       txHash,
		Tx:           tx,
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

func syncTestRef(tb testing.TB, repoPath, name string) plumbing.Hash {
	tb.Helper()
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		tb.Fatalf("resolve git dir: %v", err)
	}
	value, err := readRefValue(gitDir, plumbing.ReferenceName(name))
	if err != nil {
		tb.Fatalf("read %s: %v", name, err)
	}
	return value
}

func syncTestMain(tb testing.TB, repoPath string) plumbing.Hash {
	tb.Helper()
	return syncTestRef(tb, repoPath, mainRefName)
}

func syncTestDocHead(tb testing.TB, store *Store, repoPath, collection, docID string) string {
	tb.Helper()
	head, err := store.LoadStreamHead(context.Background(), repoPath, domain.StreamPath(domain.StreamLayoutSharded, collection, docID))
	if err != nil {
		tb.Fatalf("LoadStreamHead %s/%s: %v", collection, docID, err)
	}
	return head
}

// syncTestSnapshot returns the state/ snapshot of a document on main (nil when
// deleted).
func syncTestSnapshot(tb testing.TB, store *Store, repoPath, collection, docID string) []byte {
	tb.Helper()
	blob, err := store.LoadHeadTx(context.Background(), repoPath, domain.StatePath(domain.StreamLayoutSharded, collection, docID))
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

type syncChainReport struct {
	// chains maps "collection/doc_id" to the stream's tx hashes, head first.
	chains map[string][]string
	// txs holds every tx hash stored under documents/.
	txs map[string]bool
}

// syncTestVerifyChains walks every document stream on main of repoPath (a ledger or
// the bare remote): every tx decodes, the chain from HEAD follows ParentHash
// to a root without gaps, and no tx file is orphaned. In amend mode a stream
// holds only its current tx.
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
	var walk func(tree *object.Tree, dir string)
	walk = func(tree *object.Tree, dir string) {
		for _, entry := range tree.Entries {
			if entry.Mode != filemode.Dir {
				continue
			}
			sub, err := tree.Tree(entry.Name)
			if err != nil {
				tb.Fatalf("read %s/%s: %v", dir, entry.Name, err)
			}
			if strings.HasPrefix(entry.Name, "DOC_") {
				key, chain := syncTestVerifyStream(tb, sub, path.Join(dir, entry.Name))
				report.chains[key] = chain
				for _, h := range chain {
					report.txs[h] = true
				}
				continue
			}
			walk(sub, path.Join(dir, entry.Name))
		}
	}
	walk(docs, domain.DocumentsRoot)
	return report
}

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

func syncTestConflictLabels(conflicts []domain.SyncConflict) []string {
	labels := make([]string, 0, len(conflicts))
	for _, c := range conflicts {
		labels = append(labels, c.Label())
	}
	sort.Strings(labels)
	return labels
}

// TestFetchKeepsUnpublishedLocalCommits reproduces finding B1: Fetch used
// "+refs/heads/*:refs/heads/*", so fetching while a local commit was not yet
// pushed force-overwrote refs/heads/main and silently dropped the commit.
func TestFetchKeepsUnpublishedLocalCommits(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	_, a, b := syncTestSeededPair(t, store)

	syncTestPut(t, store, b, "users", "from-b", `{"v":1}`)
	if err := store.Push(ctx, b); err != nil {
		t.Fatalf("push from b: %v", err)
	}
	remoteTip := syncTestMain(t, b)

	localTx := syncTestPut(t, store, a, "users", "from-a", `{"v":2}`)
	localTip := syncTestMain(t, a)

	if err := store.Fetch(ctx, a); err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	if got := syncTestMain(t, a); got != localTip {
		t.Fatalf("Fetch moved local main from %s to %s: the unpublished local commit was discarded", localTip, got)
	}
	if got := syncTestDocHead(t, store, a, "users", "from-a"); got != localTx {
		t.Fatalf("local document head = %q, want %q", got, localTx)
	}
	if got := syncTestRef(t, a, remoteMainRefName); got != remoteTip {
		t.Fatalf("refs/remotes/origin/main = %s, want remote tip %s", got, remoteTip)
	}
}

func TestFetchFastForwardsWhenLocalIsBehind(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	_, a, b := syncTestSeededPair(t, store)

	bTx := syncTestPut(t, store, b, "users", "from-b", `{"v":1}`)
	if err := store.Push(ctx, b); err != nil {
		t.Fatalf("push from b: %v", err)
	}

	if err := store.Fetch(ctx, a); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got, want := syncTestMain(t, a), syncTestMain(t, b); got != want {
		t.Fatalf("local main = %s, want fast-forward to %s", got, want)
	}
	if got := syncTestDocHead(t, store, a, "users", "from-b"); got != bTx {
		t.Fatalf("fetched document head = %q, want %q", got, bTx)
	}
}

func TestFetchCreatesMissingMain(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, _ := syncTestSeededPair(t, store)

	fresh := syncTestRepo(t, store, remote)
	if err := store.Fetch(ctx, fresh); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got, want := syncTestMain(t, fresh), syncTestMain(t, a); got != want {
		t.Fatalf("main = %s, want %s", got, want)
	}
}

func TestFetchLeavesLocalAheadUntouched(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	_, a, _ := syncTestSeededPair(t, store)

	syncTestPut(t, store, a, "users", "local", `{"v":1}`)
	localTip := syncTestMain(t, a)
	if err := store.Fetch(ctx, a); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got := syncTestMain(t, a); got != localTip {
		t.Fatalf("main moved from %s to %s", localTip, got)
	}
}

func TestFetchWithoutOriginOrRemoteMain(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()

	local := syncTestRepo(t, store, "")
	syncTestPut(t, store, local, "users", "u1", `{"v":1}`)
	tip := syncTestMain(t, local)
	if err := store.Fetch(ctx, local); err != nil {
		t.Fatalf("Fetch without origin: %v", err)
	}

	empty := syncTestRemote(t)
	withEmptyRemote := syncTestRepo(t, store, empty)
	syncTestPut(t, store, withEmptyRemote, "users", "u1", `{"v":1}`)
	emptyTip := syncTestMain(t, withEmptyRemote)
	if err := store.Fetch(ctx, withEmptyRemote); err != nil {
		t.Fatalf("Fetch from empty remote: %v", err)
	}
	if syncTestMain(t, local) != tip || syncTestMain(t, withEmptyRemote) != emptyTip {
		t.Fatal("Fetch moved main without a remote main")
	}
}

func TestSyncWithoutOrigin(t *testing.T) {
	ctx := context.Background()
	store := NewStore()
	local := syncTestRepo(t, store, "")
	result, err := store.Sync(ctx, local, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Remote || result.Fetched || result.Pushed {
		t.Fatalf("unexpected result without origin: %+v", result)
	}
}

func TestSyncRejectsUnknownConflictPolicy(t *testing.T) {
	_, err := NewStore().Sync(context.Background(), t.TempDir(), domain.SyncOptions{OnConflict: "mine"})
	if !errors.Is(err, domain.ErrInvalidConflictPolicy) {
		t.Fatalf("expected ErrInvalidConflictPolicy, got %v", err)
	}
}

func TestSyncPublishesToEmptyRemote(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote := syncTestRemote(t)
	a := syncTestRepo(t, store, remote)
	txHash := syncTestPut(t, store, a, "users", "u1", `{"v":1}`)

	result, err := store.Sync(ctx, a, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !result.Remote || !result.Pushed {
		t.Fatalf("expected a push, got %+v", result)
	}
	if got, want := syncTestMain(t, remote), syncTestMain(t, a); got != want {
		t.Fatalf("remote main = %s, want %s", got, want)
	}
	if !syncTestVerifyChains(t, remote).txs[txHash] {
		t.Fatal("pushed tx missing on remote")
	}
	if got := syncTestRef(t, a, remoteMainRefName); got != syncTestMain(t, a) {
		t.Fatalf("tracking ref = %s after push, want %s", got, syncTestMain(t, a))
	}
}

// TestSyncTwoWritersOnDifferentDocs is scenario (b): two clones write
// different documents; both syncs succeed, every tx reaches the remote, the
// replayed txs keep their bytes (same hashes) and all chains stay valid.
func TestSyncTwoWritersOnDifferentDocs(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)

	aFirst := syncTestPut(t, store, a, "users", "alice", `{"name":"alice"}`)
	aSecond := syncTestPut(t, store, a, "users", "alice", `{"name":"alice","v":2}`)
	aOrder := syncTestPut(t, store, a, "orders", "o-1", `{"total":10}`)
	bTx := syncTestPut(t, store, b, "users", "bob", `{"name":"bob"}`)
	bDelete := syncTestDelete(t, store, b, "users", "seed")

	resultB, err := store.Sync(ctx, b, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync b: %v", err)
	}
	if !resultB.Pushed || resultB.Replayed != 0 {
		t.Fatalf("b should push without replay: %+v", resultB)
	}

	resultA, err := store.Sync(ctx, a, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if !resultA.Pushed || resultA.Replayed != 3 || len(resultA.Conflicts) != 0 {
		t.Fatalf("a should replay its 3 commits and push: %+v", resultA)
	}

	if _, err := store.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("second sync b: %v", err)
	}
	remoteTip := syncTestMain(t, remote)
	if syncTestMain(t, a) != remoteTip || syncTestMain(t, b) != remoteTip {
		t.Fatalf("clones did not converge: a=%s b=%s remote=%s", syncTestMain(t, a), syncTestMain(t, b), remoteTip)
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
	if got := syncTestDocHead(t, store, a, "users", "alice"); got != aSecond {
		t.Fatalf("replayed head changed bytes: %s != %s", got, aSecond)
	}
	if syncTestSnapshot(t, store, a, "users", "seed") != nil {
		t.Fatal("b's delete of seed was lost")
	}
	if fsckOut, err := exec.Command("git", "-C", remote, "fsck", "--connectivity-only").CombinedOutput(); err != nil {
		t.Fatalf("git fsck on remote: %v\n%s", err, fsckOut)
	}
}

// TestSyncConflictFailPreservesLocal is scenario (c): the same document was
// written on both sides. The default policy fails, keeps local main and
// saves its tip under refs/ledgerdb/conflicts/.
func TestSyncConflictFailPreservesLocal(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)

	syncTestPut(t, store, b, "users", "seed", `{"v":"remote"}`)
	if _, err := store.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	syncTestPut(t, store, a, "users", "seed", `{"v":"local"}`)
	syncTestPut(t, store, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a)
	remoteTip := syncTestMain(t, remote)

	result, err := store.Sync(ctx, a, domain.SyncOptions{})
	conflict := syncTestRequireConflict(t, err)
	if got := syncTestConflictLabels(conflict.Conflicts); len(got) != 1 || got[0] != "users/seed" {
		t.Fatalf("conflicts = %v, want [users/seed]", got)
	}
	if !strings.HasPrefix(conflict.Ref, conflictRefPrefix) || syncTestRef(t, a, conflict.Ref) != localTip {
		t.Fatalf("conflicts ref %q does not preserve local tip %s", conflict.Ref, localTip)
	}
	if result.ConflictsRef != conflict.Ref || result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, a) != localTip {
		t.Fatal("local main moved on conflict")
	}
	if syncTestMain(t, remote) != remoteTip {
		t.Fatal("remote moved on conflict")
	}

	// A retried sync reports the same conflict and reuses the same ref.
	_, err = store.Sync(ctx, a, domain.SyncOptions{})
	if again := syncTestRequireConflict(t, err); again.Ref != conflict.Ref {
		t.Fatalf("retry created a new conflicts ref %q (first %q)", again.Ref, conflict.Ref)
	}
}

func TestSyncConflictTheirs(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)

	remoteSeed := syncTestPut(t, store, b, "users", "seed", `{"v":"remote"}`)
	if _, err := store.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	syncTestPut(t, store, a, "users", "seed", `{"v":"local"}`)
	onlyLocal := syncTestPut(t, store, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a)

	result, err := store.Sync(ctx, a, domain.SyncOptions{OnConflict: domain.ConflictTheirs})
	if err != nil {
		t.Fatalf("sync theirs: %v", err)
	}
	if result.Resolution != domain.ConflictTheirs || len(result.Conflicts) != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a) {
		t.Fatal("local and remote main differ after sync")
	}
	if got := syncTestDocHead(t, store, a, "users", "seed"); got != remoteSeed {
		t.Fatalf("seed head = %s, want remote version %s", got, remoteSeed)
	}
	if got := syncTestDocHead(t, store, a, "users", "only-local"); got != onlyLocal {
		t.Fatalf("non-conflicting local doc lost: head %q", got)
	}
	if syncTestRef(t, a, result.ConflictsRef) != localTip {
		t.Fatal("local version of the conflicting doc is not preserved")
	}
	syncTestVerifyChains(t, remote)
}

func TestSyncConflictOurs(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)

	remoteSeed := syncTestPut(t, store, b, "users", "seed", `{"v":"remote"}`)
	syncTestPut(t, store, b, "users", "gone", `{"v":"remote"}`)
	if _, err := store.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	if err := store.Fetch(ctx, a); err != nil {
		t.Fatalf("fetch a: %v", err)
	}
	syncTestPut(t, store, b, "users", "gone", `{"v":"remote-2"}`)
	syncTestPut(t, store, b, "users", "seed", `{"v":"remote-2"}`)
	remoteSeed2 := syncTestDocHead(t, store, b, "users", "seed")
	if _, err := store.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}

	syncTestPut(t, store, a, "users", "seed", `{"v":"local"}`)
	syncTestPut(t, store, a, "users", "seed", `{"v":"local-final"}`)
	syncTestDelete(t, store, a, "users", "gone")
	onlyLocal := syncTestPut(t, store, a, "users", "only-local", `{"v":1}`)
	localTip := syncTestMain(t, a)

	result, err := store.Sync(ctx, a, domain.SyncOptions{OnConflict: domain.ConflictOurs})
	if err != nil {
		t.Fatalf("sync ours: %v", err)
	}
	if got := syncTestConflictLabels(result.Conflicts); len(got) != 2 || got[0] != "users/gone" || got[1] != "users/seed" {
		t.Fatalf("conflicts = %v", got)
	}
	if result.Resolution != domain.ConflictOurs || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a) {
		t.Fatal("local and remote main differ after sync")
	}
	if got := string(syncTestSnapshot(t, store, a, "users", "seed")); got != `{"v":"local-final"}` {
		t.Fatalf("seed = %s, want local final snapshot", got)
	}
	if syncTestSnapshot(t, store, a, "users", "gone") != nil {
		t.Fatal("local delete of gone was not kept")
	}
	if got := syncTestDocHead(t, store, a, "users", "only-local"); got != onlyLocal {
		t.Fatalf("non-conflicting local doc lost: head %q", got)
	}
	if syncTestRef(t, a, result.ConflictsRef) != localTip {
		t.Fatal("local history of the conflicting docs is not preserved")
	}

	report := syncTestVerifyChains(t, remote)
	seedChain := report.chains["users/seed"]
	if len(seedChain) != 4 || seedChain[1] != remoteSeed2 || seedChain[2] != remoteSeed {
		t.Fatalf("seed chain must be the remote chain plus one local tx, got %v", seedChain)
	}
}

// TestSyncAmendModeDivergenceConflicts is scenario (e): amend-mode commits
// have no parent, so diverged clones share no merge base. Sync reports the
// conflict and discards nothing.
func TestSyncAmendModeDivergenceConflicts(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := testRuntime.NewStore(StoreOptions{HistoryMode: domain.HistoryModeAmend})
	remote, a, b := syncTestSeededPair(t, store)

	// b's amend commit has no parent, so it is unrelated to the remote tip
	// as well: the default policy refuses to guess, ours publishes it.
	syncTestPut(t, store, b, "users", "seed", `{"v":"remote"}`)
	_, err := store.Sync(ctx, b, domain.SyncOptions{})
	_ = syncTestRequireConflict(t, err)
	if _, err := store.Sync(ctx, b, domain.SyncOptions{OnConflict: domain.ConflictOurs}); err != nil {
		t.Fatalf("sync b ours: %v", err)
	}
	remoteTip := syncTestMain(t, remote)

	syncTestPut(t, store, a, "users", "seed", `{"v":"local"}`)
	localTip := syncTestMain(t, a)

	_, err = store.Sync(ctx, a, domain.SyncOptions{})
	conflict := syncTestRequireConflict(t, err)
	if got := syncTestConflictLabels(conflict.Conflicts); len(got) != 1 || got[0] != "users/seed" {
		t.Fatalf("conflicts = %v", got)
	}
	if syncTestMain(t, a) != localTip || syncTestRef(t, a, conflict.Ref) != localTip {
		t.Fatal("local amend commit was not preserved")
	}
	if syncTestMain(t, remote) != remoteTip {
		t.Fatal("remote moved on conflict")
	}

	// Taking ours publishes the local version on top of the remote tip.
	if _, err := store.Sync(ctx, a, domain.SyncOptions{OnConflict: domain.ConflictOurs}); err != nil {
		t.Fatalf("sync a ours: %v", err)
	}
	if got := string(syncTestSnapshot(t, store, a, "users", "seed")); got != `{"v":"local"}` {
		t.Fatalf("seed = %s, want local version", got)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a) {
		t.Fatal("remote did not receive the resolution")
	}
	syncTestVerifyChains(t, remote)
}

// TestSyncRetriesWhenRemoteMovesBeforePush moves the remote between a's
// integrate and push: the first push is rejected and the next cycle replays
// on top of the new remote tip.
func TestSyncRetriesWhenRemoteMovesBeforePush(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)

	aTx := syncTestPut(t, store, a, "users", "alice", `{"v":1}`)
	var bTx string
	testRuntime.hooks.beforePush = func(attempt int) {
		if attempt != 1 {
			return
		}
		bTx = syncTestPut(t, store, b, "users", "bob", `{"v":1}`)
		if err := store.Push(ctx, b); err != nil {
			t.Errorf("push from b: %v", err)
		}
	}
	t.Cleanup(func() { testRuntime.hooks.beforePush = nil })

	result, err := store.Sync(ctx, a, domain.SyncOptions{})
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

func TestSyncGivesUpWhenRemoteKeepsMoving(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	_, a, b := syncTestSeededPair(t, store)

	syncTestPut(t, store, a, "users", "alice", `{"v":1}`)
	localTip := syncTestMain(t, a)
	testRuntime.hooks.beforePush = func(attempt int) {
		syncTestPut(t, store, b, "users", fmt.Sprintf("bob-%d", attempt), `{"v":1}`)
		if err := store.Push(ctx, b); err != nil {
			t.Errorf("push from b: %v", err)
		}
	}
	t.Cleanup(func() { testRuntime.hooks.beforePush = nil })

	result, err := store.Sync(ctx, a, domain.SyncOptions{MaxAttempts: 2})
	if !errors.Is(err, domain.ErrRemoteChanged) {
		t.Fatalf("expected ErrRemoteChanged, got %v", err)
	}
	if result.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", result.Attempts)
	}
	// The local commit is still on local main (replayed, same tx bytes).
	if got := syncTestDocHead(t, store, a, "users", "alice"); got == "" {
		t.Fatal("local commit lost after giving up")
	}
	if syncTestMain(t, a) == localTip {
		t.Fatal("expected local main to hold the replayed commits")
	}
}

func TestSyncPushFirst(t *testing.T) {
	syncTestRequireGit(t)
	ctx := context.Background()
	store := NewStore()
	remote, a, b := syncTestSeededPair(t, store)
	if err := store.Fetch(ctx, a); err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	syncTestPut(t, store, a, "users", "alice", `{"v":1}`)
	result, err := store.Sync(ctx, a, domain.SyncOptions{PushFirst: true})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !result.Pushed || result.Fetched {
		t.Fatalf("expected a direct push without fetch, got %+v", result)
	}
	if syncTestMain(t, remote) != syncTestMain(t, a) || syncTestRef(t, a, remoteMainRefName) != syncTestMain(t, a) {
		t.Fatal("remote or tracking ref not updated")
	}

	// When the remote moved, the push-first attempt is rejected and the full
	// cycle replays on top of it.
	syncTestPut(t, store, b, "users", "bob", `{"v":1}`)
	if err := store.Push(ctx, b); err == nil {
		t.Fatal("b is behind: plain push must be rejected")
	} else if !errors.Is(err, domain.ErrSyncConflict) {
		t.Fatalf("expected ErrSyncConflict from a rejected push, got %v", err)
	}
	if _, err := store.Sync(ctx, b, domain.SyncOptions{PushFirst: true}); err != nil {
		t.Fatalf("Sync b: %v", err)
	}
	syncTestPut(t, store, a, "users", "alice", `{"v":2}`)
	result, err = store.Sync(ctx, a, domain.SyncOptions{PushFirst: true})
	if err != nil {
		t.Fatalf("Sync a: %v", err)
	}
	if !result.Fetched || result.Replayed != 1 || !result.Pushed {
		t.Fatalf("expected fallback to fetch+replay+push, got %+v", result)
	}
	syncTestVerifyChains(t, remote)
}

func TestRelateHistories(t *testing.T) {
	store := NewStore()
	dir := syncTestRepo(t, store, "")
	repo, err := git.PlainOpen(dir)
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

func TestApplyPathEditsRewritesTouchedTrees(t *testing.T) {
	store := NewStore()
	dir := syncTestRepo(t, store, "")
	syncTestPut(t, store, dir, "users", "u1", `{"v":1}`)
	syncTestPut(t, store, dir, "users", "u2", `{"v":1}`)
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := repo.CommitObject(syncTestMain(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	trees := newTreeReader(repo.Storer)
	var written []plumbing.Hash
	w := treeWriter{trees: trees, storer: repo.Storer, written: &written}
	blob, err := w.storeBlob([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	u1 := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
	u2 := domain.StreamPath(domain.StreamLayoutSharded, "users", "u2")
	tree, err := w.apply(commit.TreeHash, []pathEdit{
		{path: "extra/a/b.txt", entry: &object.TreeEntry{Mode: filemode.Regular, Hash: blob}},
		{path: u1},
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
		keys = append(keys, u.key)
	}
	sort.Strings(keys)
	wantKey := strings.TrimPrefix(u1, domain.DocumentsRoot+"/")
	if len(keys) != 2 || keys[0] != "extra" || keys[1] != wantKey {
		t.Fatalf("changed units = %v, want [extra %s]", keys, wantKey)
	}
	if len(written) == 0 {
		t.Fatal("written objects are not tracked for fsync")
	}
}

// TestSyncReplaysSignedCommits: a store that signs commits re-signs replayed
// commits with writeSignedCommit and keeps their "ledgerdb tx <id>" message.
func TestSyncReplaysSignedCommits(t *testing.T) {
	syncTestSSHSigning(t)

	ctx := context.Background()
	plain := NewStore()
	signed := testRuntime.NewStore(StoreOptions{SignCommits: true})
	remote, a, b := syncTestSeededPair(t, plain)
	syncTestPut(t, plain, b, "users", "bob", `{"v":1}`)
	if _, err := plain.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	aliceTx := syncTestPut(t, signed, a, "users", "alice", `{"v":1}`)
	repo, err := git.PlainOpen(a)
	if err != nil {
		t.Fatal(err)
	}
	original, err := repo.CommitObject(syncTestMain(t, a))
	if err != nil {
		t.Fatal(err)
	}
	if original.PGPSignature == "" {
		t.Skip("git did not sign the commit (ssh signing unsupported)")
	}

	result, err := signed.Sync(ctx, a, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if result.Replayed != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	replayed, err := repo.CommitObject(syncTestMain(t, a))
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
// missing.
func syncTestSSHSigning(t *testing.T) {
	t.Helper()
	syncTestRequireGit(t)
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
}

// TestSyncKeepsSignaturesWithoutSign: commits written with --sign and then
// replayed by a sync that was not given --sign stay signed, and unsigned
// commits stay unsigned. The replay used to sign only when the sync itself
// signed, so publishing stripped the signatures of local work.
func TestSyncKeepsSignaturesWithoutSign(t *testing.T) {
	syncTestSSHSigning(t)

	ctx := context.Background()
	plain := NewStore()
	signed := testRuntime.NewStore(StoreOptions{SignCommits: true})
	remote, a, b := syncTestSeededPair(t, plain)
	repo, err := git.PlainOpen(a)
	if err != nil {
		t.Fatal(err)
	}

	// Remote moves, then a writes signed: the sync must replay a's commit.
	syncTestPut(t, plain, b, "users", "bob", `{"v":1}`)
	if _, err := plain.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	aliceTx := syncTestPut(t, signed, a, "users", "alice", `{"v":1}`)
	original, err := repo.CommitObject(syncTestMain(t, a))
	if err != nil {
		t.Fatal(err)
	}
	if original.PGPSignature == "" {
		t.Skip("git did not sign the commit (ssh signing unsupported)")
	}
	result, err := plain.Sync(ctx, a, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if result.Replayed != 1 || !result.Pushed {
		t.Fatalf("unexpected result: %+v", result)
	}
	replayed, err := repo.CommitObject(syncTestMain(t, a))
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
	syncTestPut(t, plain, b, "users", "bob", `{"v":2}`)
	if _, err := plain.Sync(ctx, b, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b again: %v", err)
	}
	carolTx := syncTestPut(t, plain, a, "users", "carol", `{"v":1}`)
	if result, err := plain.Sync(ctx, a, domain.SyncOptions{}); err != nil || result.Replayed != 1 {
		t.Fatalf("sync a again: %+v %v", result, err)
	}
	unsigned, err := repo.CommitObject(syncTestMain(t, a))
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
