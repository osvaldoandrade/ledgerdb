package gitrepo

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage/memory"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// synthState is the complete set of documents of a synthetic commit:
// collection -> doc id -> payload ("" means a delete tx).
type synthState map[string]map[string]string

// synthRepo builds LedgerDB-shaped commits directly from objects, written as
// one packfile per commit, so tests can afford thousands of documents.
//
// A commit holds only the state/ tree, which is what StateTxsSince and the
// state sync read; seq numbers the transactions it encodes (their id and
// timestamp), so a changed payload always gets new bytes. Main is moved
// with go-git directly, outside the store's repository lock and
// compare-and-swap.
// Concurrency: one goroutine, the test's (t).
type synthRepo struct {
	t      testing.TB
	path   string
	layout domain.StreamLayout
	head   plumbing.Hash
	seq    int64
	// txs keeps the encoded tx of unchanged documents byte-identical across
	// commits, like a real repository where untouched state entries keep
	// their blob.
	txs map[string]synthTx
}

// synthTx is the encoded transaction synthRepo keeps for one document, with
// the payload it encodes: an unchanged payload reuses the bytes, and so the
// blob.
type synthTx struct {
	payload string
	bytes   []byte
}

// newSynthRepo creates an empty repository in a temporary directory (Init
// through a store of testRuntime bound to it) for synthetic commits in
// layout. The
// handle testRuntime caches for it is dropped at cleanup. Fails the test
// with t.Fatalf when Init fails.
//
// Time: O(1) | Space: O(1): one repository created on disk.
func newSynthRepo(t testing.TB, layout domain.StreamLayout) *synthRepo {
	t.Helper()
	dir := t.TempDir()
	if err := NewStore(dir).Init(context.Background()); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	// Release the handle the test runtime caches (and its object cache) with
	// the directory, so large synthetic repositories do not stay alive for
	// the rest of the test binary.
	t.Cleanup(func() { testRuntime.invalidateRepo(dir) })
	return &synthRepo{t: t, path: dir, layout: layout, txs: make(map[string]synthTx)}
}

// txBytes returns the TxV3 bytes of the state entry of collection/id with
// payload: a put of payload, or a delete when payload is empty. The bytes of
// the last call for the document come back when the payload did not change;
// otherwise a new transaction is encoded with the next seq as id and
// timestamp. Fails the test with t.Fatalf when encoding fails.
//
// Time: O(x) | Space: O(x), where x is len(payload).
func (r *synthRepo) txBytes(collection, id, payload string) []byte {
	key := collection + "/" + id
	if cached, ok := r.txs[key]; ok && cached.payload == payload {
		return cached.bytes
	}
	r.seq++
	tx := domain.Transaction{
		TxID:       fmt.Sprintf("tx-%08d", r.seq),
		Timestamp:  r.seq,
		Collection: collection,
		DocID:      id,
		Op:         domain.TxOpPut,
		Snapshot:   []byte(payload),
	}
	if payload == "" {
		tx.Op = domain.TxOpDelete
		tx.Snapshot = nil
	}
	encoded, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		r.t.Fatalf("encode tx: %v", err)
	}
	r.txs[key] = synthTx{payload: payload, bytes: encoded}
	return encoded
}

// commit writes state as the state/ root of a new commit on main.
//
// Every document gets a state entry: a HEAD naming tx/current.txpb, and
// that file holding the document's transaction (see txBytes). It returns
// the new commit. Fails the test with t.Fatalf on any error.
//
// Time: O(n·x + P) | Space: O(n·x), where n is the number of documents of
// state, x the size of one transaction and P the cost of commitTree.
func (r *synthRepo) commit(state synthState) plumbing.Hash {
	r.t.Helper()
	mem := memory.NewStorage()
	root := newSynthTree()
	head := blobFor(r.t, mem, domain.TxDirName+"/"+domain.TxCompactFile+"\n")
	for collection, docs := range state {
		for id, payload := range docs {
			blob := blobFor(r.t, mem, r.txBytes(collection, id, payload))
			docPath := filepath.ToSlash(domain.StatePath(r.layout, collection, id))
			root.add(path.Join(docPath, domain.StreamHeadFile), head)
			root.add(path.Join(docPath, domain.TxDirName, domain.TxCompactFile), blob)
		}
	}
	return r.commitTree(mem, root)
}

// commitTree writes root (and everything in mem) as a commit on main.
//
// The commit's parent is the previous commit of r, if any. The objects of
// mem the repository lacks go into one pack through go-git's pack writer
// (buffered by 1 MiB), then main moves to the commit. It returns the
// commit. Fails the test with t.Fatalf on any error.
//
// Time: O(m + S) | Space: O(m + S), where m is the number of objects in mem
// (each checked against the repository) and S their total size.
func (r *synthRepo) commitTree(mem *memory.Storage, root *synthTree) plumbing.Hash {
	r.t.Helper()
	treeHash := root.write(r.t, mem)
	sig := object.Signature{Name: "test", Email: "test@example.com", When: time.Unix(1_700_000_000+r.seq, 0)}
	commit := &object.Commit{Author: sig, Committer: sig, Message: "synthetic", TreeHash: treeHash}
	if !r.head.IsZero() {
		commit.ParentHashes = []plumbing.Hash{r.head}
	}
	commitHash := writeMemObject(r.t, mem, commit)

	repo, err := git.PlainOpen(r.path)
	if err != nil {
		r.t.Fatalf("open repo: %v", err)
	}
	var hashes []plumbing.Hash
	iter, err := mem.IterEncodedObjects(plumbing.AnyObject)
	if err != nil {
		r.t.Fatalf("iterate objects: %v", err)
	}
	if err := iter.ForEach(func(obj plumbing.EncodedObject) error {
		if repo.Storer.HasEncodedObject(obj.Hash()) != nil {
			hashes = append(hashes, obj.Hash())
		}
		return nil
	}); err != nil {
		r.t.Fatalf("collect objects: %v", err)
	}
	writer, err := repo.Storer.(storer.PackfileWriter).PackfileWriter()
	if err != nil {
		r.t.Fatalf("pack writer: %v", err)
	}
	buffered := bufio.NewWriterSize(writer, 1<<20)
	if _, err := packfile.NewEncoder(buffered, mem, false).Encode(hashes, 0); err != nil {
		r.t.Fatalf("encode pack: %v", err)
	}
	if err := buffered.Flush(); err != nil {
		r.t.Fatalf("flush pack: %v", err)
	}
	if err := writer.Close(); err != nil {
		r.t.Fatalf("write pack: %v", err)
	}
	ref := plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), commitHash)
	if err := repo.Storer.SetReference(ref); err != nil {
		r.t.Fatalf("update main: %v", err)
	}
	r.head = commitHash
	return commitHash
}

// stateTree returns the id of the state/ tree of commit, read with a go-git
// handle opened for the occasion: what a sidecar records as its
// LastStateTree. Fails the test with t.Fatalf when the commit or its state
// tree cannot be read.
//
// Time: O(T) | Space: O(T), where T is the size of the commit's root tree.
func (r *synthRepo) stateTree(commit plumbing.Hash) plumbing.Hash {
	r.t.Helper()
	repo, err := git.PlainOpen(r.path)
	if err != nil {
		r.t.Fatalf("open repo: %v", err)
	}
	c, err := repo.CommitObject(commit)
	if err != nil {
		r.t.Fatalf("read commit: %v", err)
	}
	tree, err := c.Tree()
	if err != nil {
		r.t.Fatalf("read tree: %v", err)
	}
	state, err := tree.Tree(domain.StateRoot)
	if err != nil {
		r.t.Fatalf("read state tree: %v", err)
	}
	return state.Hash
}

// synthTree is a directory tree of blob ids built in memory, path by path,
// and written bottom-up as git trees: files maps a name to its blob, dirs a
// name to its subdirectory.
type synthTree struct {
	files map[string]plumbing.Hash
	dirs  map[string]*synthTree
}

// newSynthTree returns an empty synthTree.
func newSynthTree() *synthTree {
	return &synthTree{files: make(map[string]plumbing.Hash), dirs: make(map[string]*synthTree)}
}

// add places blob at the slash-separated filePath below n, making the
// directories on the way; adding a path again replaces its blob.
//
// Time: O(d) | Space: O(d), where d is the number of components of
// filePath (at most d new directories).
func (n *synthTree) add(filePath string, blob plumbing.Hash) {
	parts := strings.Split(filePath, "/")
	node := n
	for _, dir := range parts[:len(parts)-1] {
		child := node.dirs[dir]
		if child == nil {
			child = newSynthTree()
			node.dirs[dir] = child
		}
		node = child
	}
	node.files[parts[len(parts)-1]] = blob
}

// write stores n and every directory below it as git trees through s,
// entries in git's order, and returns the id of n's tree. It recurses once
// per directory. Fails the test with t.Fatalf when a tree cannot be stored.
//
// Time: O(E·log w) | Space: O(E), where E is the number of entries below n
// and w the number of entries of its largest directory (each is sorted).
func (n *synthTree) write(t testing.TB, s storer.EncodedObjectStorer) plumbing.Hash {
	entries := make([]object.TreeEntry, 0, len(n.files)+len(n.dirs))
	for name, blob := range n.files {
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Regular, Hash: blob})
	}
	for name, child := range n.dirs {
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: child.write(t, s)})
	}
	sort.Sort(object.TreeEntrySorter(entries))
	return writeMemObject(t, s, &object.Tree{Entries: entries})
}

// writeMemObject stores obj, a tree or a commit, encoded through s, and
// returns its id. Fails the test with t.Fatalf when it does not encode or s
// refuses it.
//
// Time: O(o) | Space: O(o), where o is the size of the encoded object.
func writeMemObject(t testing.TB, s storer.EncodedObjectStorer, obj interface {
	Encode(plumbing.EncodedObject) error
}) plumbing.Hash {
	encoded := s.NewEncodedObject()
	if err := obj.Encode(encoded); err != nil {
		t.Fatalf("encode object: %v", err)
	}
	h, err := s.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store object: %v", err)
	}
	return h
}

// usersState returns a synthState of n documents of the users collection,
// u00000 to u<n-1> (five digits), the i-th with the payload payload(i).
//
// Time: O(n) | Space: O(n), plus what payload costs.
func usersState(n int, payload func(i int) string) synthState {
	docs := make(map[string]string, n)
	for i := 0; i < n; i++ {
		docs[fmt.Sprintf("u%05d", i)] = payload(i)
	}
	return synthState{"users": docs}
}

// assertRepoUnlocked fails when the cached repository handle is held, i.e.
// when a callback would deadlock on (or stall) any other repository access.
//
// It acquires and releases the handle of testRuntime on a goroutine of its
// own and gives it 5 seconds; when the handle stays held, the test fails
// and the goroutine stays blocked until the handle is released.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack (acquireRepo lists them), plus up to 5 s of waiting.
func assertRepoUnlocked(t *testing.T, repoPath string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, release, err := testRuntime.acquireRepo(repoPath); err == nil {
			release()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the repository handle is held while the batch callback runs")
	}
}

// collectedBatch is what collectStateBatches records of one batch: the
// paths of its transactions, in order, their total size in bytes, and
// whether it was marked last.
type collectedBatch struct {
	paths []string
	bytes int64
	last  bool
}

// collectStateBatches runs StateTxsSince on repoPath from state with limits,
// through a store of testRuntime bound to it, and returns its result, every batch it
// delivered and the decoded transaction of every path.
//
// The callback checks that the handle is free while it runs
// (assertRepoUnlocked) and fails the read when a path comes twice or a
// transaction does not decode. Fails the test with t.Fatalf when
// StateTxsSince fails.
//
// Time: O(n·x + b·p·log p) | Space: O(n·x), where n is the number of
// transactions delivered, x the size of one, b the number of batches and p
// the number of files in objects/pack.
func collectStateBatches(t *testing.T, repoPath string, state indexapp.State, limits indexapp.BatchLimits) (indexapp.StateTxsResult, []collectedBatch, map[string]domain.Transaction) {
	t.Helper()
	var batches []collectedBatch
	txs := make(map[string]domain.Transaction)
	result, err := NewStore(repoPath).StateTxsSince(context.Background(), state, limits, func(batch indexapp.StateBatch) error {
		assertRepoUnlocked(t, repoPath)
		collected := collectedBatch{last: batch.Last}
		for _, item := range batch.Txs {
			tx, err := txv3.Decoder{}.Decode(item.Bytes)
			if err != nil {
				return fmt.Errorf("decode %s: %w", item.Path, err)
			}
			if _, dup := txs[item.Path]; dup {
				return fmt.Errorf("path %s delivered twice", item.Path)
			}
			txs[item.Path] = tx
			collected.paths = append(collected.paths, item.Path)
			collected.bytes += int64(len(item.Bytes))
		}
		batches = append(batches, collected)
		return nil
	})
	if err != nil {
		t.Fatalf("StateTxsSince: %v", err)
	}
	return result, batches, txs
}

// docIDs returns "<collection>/<doc id>" of every transaction of txs,
// sorted, to compare what was delivered with what was expected.
//
// Time: O(n·log n) | Space: O(n), where n is len(txs).
func docIDs(txs map[string]domain.Transaction) []string {
	ids := make([]string, 0, len(txs))
	for _, tx := range txs {
		ids = append(ids, tx.Collection+"/"+tx.DocID)
	}
	sort.Strings(ids)
	return ids
}

// TestStateTxsSinceStreamsBoundedBatches checks a full read of the state
// (nothing indexed yet), in both layouts: every state transaction comes
// once, in batches of at most MaxTxs (ceil(550/64) = 9 of them), only the
// last marked last, each path a state entry's current.txpb, and the result
// names the head commit and its state tree. The sidecar commits one SQLite
// transaction per batch: without the bound, memory and transaction size
// would grow with the repository.
func TestStateTxsSinceStreamsBoundedBatches(t *testing.T) {
	t.Parallel()
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutSharded, domain.StreamLayoutFlat} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			repo := newSynthRepo(t, layout)
			state := usersState(400, func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) })
			state["orders"] = map[string]string{}
			for i := 0; i < 150; i++ {
				state["orders"][fmt.Sprintf("o%03d", i)] = `{"total":1}`
			}
			head := repo.commit(state)

			result, batches, txs := collectStateBatches(t, repo.path, indexapp.State{}, indexapp.BatchLimits{MaxTxs: 64})
			if result.HeadHash != head.String() || result.StateHash != repo.stateTree(head).String() {
				t.Fatalf("unexpected snapshot %+v", result)
			}
			if len(txs) != 550 {
				t.Fatalf("expected every state tx once, got %d", len(txs))
			}
			if len(batches) != 9 {
				t.Fatalf("expected ceil(550/64)=9 batches, got %d", len(batches))
			}
			for i, batch := range batches {
				if len(batch.paths) > 64 {
					t.Fatalf("batch %d holds %d txs, limit 64", i, len(batch.paths))
				}
				if batch.last != (i == len(batches)-1) {
					t.Fatalf("batch %d last=%v", i, batch.last)
				}
				for _, p := range batch.paths {
					if !strings.HasPrefix(p, "state/") || !strings.HasSuffix(p, "/tx/current.txpb") {
						t.Fatalf("unexpected tx path %s", p)
					}
				}
			}
		})
	}
}

// TestStateTxsSinceCapsBatchBytes checks that MaxBytes closes a batch too:
// 40 documents of about 10 KB with a 50 KB cap come in at least 8 batches,
// none more than one transaction over the cap. Without it a few large
// documents would make one batch, and one SQLite transaction, as large as
// the state.
func TestStateTxsSinceCapsBatchBytes(t *testing.T) {
	t.Parallel()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	big := strings.Repeat("x", 10_000)
	repo.commit(usersState(40, func(i int) string { return fmt.Sprintf(`{"n":%d,"pad":%q}`, i, big) }))

	const maxBytes = 50_000
	_, batches, txs := collectStateBatches(t, repo.path, indexapp.State{}, indexapp.BatchLimits{MaxTxs: 1000, MaxBytes: maxBytes})
	if len(txs) != 40 {
		t.Fatalf("expected 40 txs, got %d", len(txs))
	}
	if len(batches) < 8 {
		t.Fatalf("expected the byte cap to split 40 x 10KB into >= 8 batches, got %d", len(batches))
	}
	for i, batch := range batches {
		// A batch closes as soon as it reaches the cap, so it exceeds it by
		// at most one tx.
		if batch.bytes >= maxBytes+11_000 {
			t.Fatalf("batch %d holds %d bytes", i, batch.bytes)
		}
	}
}

// TestStateTxsSinceDeliversOnlyTheDiff checks an incremental read: from an
// indexed commit only the documents changed since (changed, deleted and
// added) come, in one last batch, whether the sidecar recorded the state
// tree, only the commit (an older sidecar), or a tree that no longer exists;
// and a sidecar that is up to date gets one empty last batch. Reading the
// whole state at every sync would make each tick of `index watch` cost the
// size of the repository.
//
// The test runs beside others, its sub-tests one after the other: they read
// one repository, so a sibling's read would hold the cached handle that
// assertRepoUnlocked expects free, and repo.stateTree fails the parent test,
// which must still be running.
func TestStateTxsSinceDeliversOnlyTheDiff(t *testing.T) {
	t.Parallel()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	state := usersState(300, func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) })
	first := repo.commit(state)
	firstState := repo.stateTree(first)

	state["users"]["u00001"] = `{"n":"changed"}`
	state["users"]["u00002"] = `{"n":"changed"}`
	state["users"]["u00150"] = `{"n":"changed"}`
	state["users"]["u00007"] = ""
	state["users"]["new-a"] = `{"n":"a"}`
	state["users"]["new-b"] = `{"n":"b"}`
	second := repo.commit(state)
	want := []string{"users/new-a", "users/new-b", "users/u00001", "users/u00002", "users/u00007", "users/u00150"}

	cases := map[string]indexapp.State{
		"recorded state tree":       {LastCommit: first.String(), LastStateTree: firstState.String()},
		"commit only (old sidecar)": {LastCommit: first.String()},
		"recorded tree pruned":      {LastCommit: first.String(), LastStateTree: strings.Repeat("ab", 20)},
	}
	for name, indexed := range cases {
		t.Run(name, func(t *testing.T) {
			result, batches, txs := collectStateBatches(t, repo.path, indexed, indexapp.BatchLimits{})
			if result.HeadHash != second.String() {
				t.Fatalf("unexpected head %s", result.HeadHash)
			}
			if got := docIDs(txs); strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("expected only the changed docs %v, got %v", want, got)
			}
			if len(batches) != 1 || !batches[0].last {
				t.Fatalf("expected a single last batch, got %+v", batches)
			}
		})
	}

	t.Run("up to date", func(t *testing.T) {
		indexed := indexapp.State{LastCommit: second.String(), LastStateTree: repo.stateTree(second).String()}
		_, batches, txs := collectStateBatches(t, repo.path, indexed, indexapp.BatchLimits{})
		if len(txs) != 0 || len(batches) != 1 || !batches[0].last {
			t.Fatalf("expected one empty last batch, got %d txs in %+v", len(txs), batches)
		}
	})
}

// TestStateTxsSinceSetupErrorsComeBeforeAnyBatch checks what StateTxsSince
// reports before it delivers anything: a repository without main has
// nothing to index (a zero result, no error, no batch); an indexed commit
// that is gone fails with indexapp.ErrCommitNotFound, and a head without a
// state/ tree with indexapp.ErrStateUnavailable, both before any batch. The
// sync recovers from them (a rebuild with AllowReset, a fall back to the
// history sync) only while no batch has been committed.
func TestStateTxsSinceSetupErrorsComeBeforeAnyBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fail := func(indexapp.StateBatch) error {
		t.Fatal("no batch may be delivered")
		return nil
	}

	empty := newSynthRepo(t, domain.StreamLayoutSharded)
	result, err := NewStore(empty.path).StateTxsSince(ctx, indexapp.State{}, indexapp.BatchLimits{}, fail)
	if err != nil || result != (indexapp.StateTxsResult{}) {
		t.Fatalf("a repository without main has nothing to index, got %+v (%v)", result, err)
	}

	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	repo.commit(usersState(3, func(int) string { return `{}` }))
	missing := indexapp.State{LastCommit: strings.Repeat("cd", 20)}
	if _, err := NewStore(repo.path).StateTxsSince(ctx, missing, indexapp.BatchLimits{}, fail); !errors.Is(err, indexapp.ErrCommitNotFound) {
		t.Fatalf("expected ErrCommitNotFound, got %v", err)
	}

	noState := newSynthRepo(t, domain.StreamLayoutSharded)
	mem := memory.NewStorage()
	root := newSynthTree()
	root.add("documents/readme.txt", blobFor(t, mem, "hi"))
	noState.commitTree(mem, root)
	if _, err := NewStore(noState.path).StateTxsSince(ctx, indexapp.State{}, indexapp.BatchLimits{}, fail); !errors.Is(err, indexapp.ErrStateUnavailable) {
		t.Fatalf("expected ErrStateUnavailable, got %v", err)
	}
}

// TestStateTxsSinceStopsOnCallbackError checks that an error of the batch
// callback ends the read at once and comes back as it is (errors.Is): one
// call, no further batch. The sync's callback fails when SQLite does; going
// on would deliver batches after a commit that failed.
func TestStateTxsSinceStopsOnCallbackError(t *testing.T) {
	t.Parallel()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	repo.commit(usersState(10, func(int) string { return `{}` }))
	stop := errors.New("stop")
	calls := 0
	_, err := NewStore(repo.path).StateTxsSince(context.Background(), indexapp.State{}, indexapp.BatchLimits{MaxTxs: 3}, func(indexapp.StateBatch) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("expected the callback error after one batch, got %v after %d calls", err, calls)
	}
}

// indexTestCountingStore wraps the SQLite store to observe transactions and
// inject a crash between batches.
//
// It stands for the sidecar (indexapp.Store); every method but Begin is the
// wrapped store's. commits counts the Commit calls; the failCommitAt-th one
// (counted from 1; 0 for none) rolls back and fails instead; upserts holds
// the number of upserts of each transaction committed, and stateCommits the
// numbers of the committed transactions that recorded the state.
// Concurrency: one sync at a time (plain fields).
type indexTestCountingStore struct {
	*sqliteindex.Store
	failCommitAt int
	commits      int
	upserts      []int
	stateCommits []int
}

// Begin opens a SQLite transaction and wraps it in a countingTx that
// reports to c.
//
// Errors: those of the wrapped store's Begin, as they are.
//
// Time: O(1) | Space: O(1), on top of the SQLite BEGIN.
func (c *indexTestCountingStore) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := c.Store.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countingTx{StoreTx: tx, store: c}, nil
}

// countingTx is one sidecar transaction of an indexTestCountingStore: it
// counts its upserts and notes whether it recorded the state, and lets its
// store fail its Commit. Every other method is the wrapped transaction's.
type countingTx struct {
	indexapp.StoreTx
	store   *indexTestCountingStore
	upserts int
	state   bool
}

// UpsertDoc counts the upsert and forwards it.
//
// Time: O(1) | Space: O(1), on top of the SQLite upsert.
func (c *countingTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	c.upserts++
	return c.StoreTx.UpsertDoc(ctx, collection, record)
}

// SetState notes that the transaction records a commit as the indexed
// state (every transaction checks the state; one that is not the last of a
// state sync records no commit), and forwards it.
//
// Time: O(1) | Space: O(1), on top of the SQLite write.
func (c *countingTx) SetState(ctx context.Context, expected, next indexapp.State) error {
	c.state = next.LastCommit != ""
	return c.StoreTx.SetState(ctx, expected, next)
}

// Commit commits the transaction and records its upserts and, when it set
// the state, its number; as the store's failCommitAt-th commit it rolls back
// instead, as a crash would leave it.
//
// Errors: "injected crash" for the commit chosen to fail; the SQLite
// commit's error, as it is.
//
// Time: O(1) | Space: O(1), on top of the SQLite COMMIT or ROLLBACK.
func (c *countingTx) Commit() error {
	c.store.commits++
	if c.store.failCommitAt == c.store.commits {
		_ = c.Rollback()
		return errors.New("injected crash")
	}
	if err := c.StoreTx.Commit(); err != nil {
		return err
	}
	c.store.upserts = append(c.store.upserts, c.upserts)
	if c.state {
		c.store.stateCommits = append(c.store.stateCommits, c.store.commits)
	}
	return nil
}

// newIndexService returns the sidecar sync use case with the real codecs and
// the wall clock, fetching, reading commits and state from a store of
// testRuntime bound to repoPath and writing to store; specs, when not nil,
// gives the index specs of the collections.
func newIndexService(repoPath string, store indexapp.Store, specs indexapp.SpecReader) *indexapp.SyncService {
	source := NewStore(repoPath)
	codecs := chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{}, Decoder: txv3.Decoder{}, Patcher: jsonpatch.Patcher{},
		Clock: platform.RealClock{},
	}
	return indexapp.NewSyncService(indexapp.Ports{Fetcher: source, Commits: source, Store: store, Canonicalizer: codecs.Canonicalizer, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock}, indexapp.Options{IndexSpecs: specs})
}

// countRows returns the integer that query (one row, one column: a
// COUNT(*)) yields on the SQLite database of store. Fails the test with
// t.Fatalf when the query fails.
//
// Time: O(r) | Space: O(1), where r is the number of rows the query scans.
func countRows(t *testing.T, store *sqliteindex.Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := store.DB().QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// TestIndexSyncStreamsLargeStateAndRecoversFromACrash checks the state sync
// of 10,000 documents into the real SQLite sidecar: the first sync commits
// five transactions of 2,000 documents and records the head in the last
// one only. An incremental sync of 5,000 changed documents that crashes
// after its first batch leaves the state tree it diffed from recorded,
// without a commit, with that batch's 2,000 rows already updated; the next
// sync diffs again from that tree and converges. Recording the head early
// would make a crash skip the documents of the batches that never committed.
func TestIndexSyncStreamsLargeStateAndRecoversFromACrash(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	const docs = 10_000
	state := usersState(docs, func(i int) string { return fmt.Sprintf(`{"n":%d,"rev":1}`, i) })
	first := repo.commit(state)

	sqlite, err := sqliteindex.OpenWithOptions(context.Background(), filepath.Join(t.TempDir(), "index.db"), sqliteindex.OpenOptions{Fast: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = sqlite.Close() }()
	store := &indexTestCountingStore{Store: sqlite}
	service := newIndexService(repo.path, store, nil)
	opts := indexapp.SyncOptions{Mode: indexapp.ModeState}

	result, err := service.Sync(ctx, opts)
	if err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	if result.Batches != 5 || result.DocsUpserted != docs || result.LastCommit != first.String() {
		t.Fatalf("unexpected result %+v", result)
	}
	if strings.Trim(strings.Repeat("2000,", 5), ",") != joinInts(store.upserts) {
		t.Fatalf("expected 5 transactions of 2000 docs, got %v", store.upserts)
	}
	if joinInts(store.stateCommits) != "5" {
		t.Fatalf("ledger_index_state must be written by the last batch only, got %v", store.stateCommits)
	}
	if n := countRows(t, sqlite, `SELECT COUNT(*) FROM collection_users WHERE deleted = 0`); n != docs {
		t.Fatalf("expected %d rows, got %d", docs, n)
	}

	// A large incremental update crashes after its first batch.
	for i := 0; i < 5000; i++ {
		state["users"][fmt.Sprintf("u%05d", i)] = fmt.Sprintf(`{"n":%d,"rev":2}`, i)
	}
	second := repo.commit(state)
	store.failCommitAt = store.commits + 2
	if _, err := service.Sync(ctx, opts); err == nil {
		t.Fatal("expected the injected crash")
	}
	indexed, err := sqlite.GetState(ctx)
	if err != nil || indexed.LastCommit != "" || indexed.LastStateTree != repo.stateTree(first).String() {
		t.Fatalf("a crash must leave the state tree the sync diffed from, and no commit, got %+v (%v)", indexed, err)
	}
	partial := countRows(t, sqlite, `SELECT COUNT(*) FROM collection_users WHERE json_extract(payload, '$.rev') = 2`)
	if partial != 2000 {
		t.Fatalf("expected exactly the first batch to be committed, got %d updated rows", partial)
	}

	store.failCommitAt = 0
	result, err = service.Sync(ctx, opts)
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if result.LastCommit != second.String() || result.DocsUpserted != 5000 {
		t.Fatalf("the resync must re-diff from the previous state, got %+v", result)
	}
	if n := countRows(t, sqlite, `SELECT COUNT(*) FROM collection_users WHERE json_extract(payload, '$.rev') = 2`); n != 5000 {
		t.Fatalf("expected the update to converge, got %d updated rows", n)
	}
	indexed, err = sqlite.GetState(ctx)
	if err != nil || indexed.LastCommit != second.String() || indexed.LastStateTree != repo.stateTree(second).String() {
		t.Fatalf("expected the state to reach the head, got %+v (%v)", indexed, err)
	}
}

// joinInts returns values in decimal, comma separated, to compare a list of
// counts with an expected string.
//
// Time: O(n) | Space: O(n), where n is len(values).
func joinInts(values []int) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = fmt.Sprint(v)
	}
	return strings.Join(parts, ",")
}

// TestIndexSyncRecordsUniqueViolationsInsteadOfFailing checks a unique index
// spec over duplicate keys: the sync still indexes every document, records
// the duplicate (key ["a@x"], documents u1 and u2) in
// ledger_index_violations and reports one violation; once the duplicate is
// fixed, the next sync clears it. Failing the sync on a duplicate would stop
// indexing the whole repository because of one document.
func TestIndexSyncRecordsUniqueViolationsInsteadOfFailing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	indexesDir := filepath.Join(repo.path, "collections", "users")
	if err := os.MkdirAll(indexesDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	spec := `[{"name":"by_email","fields":["email"],"unique":true}]`
	if err := os.WriteFile(filepath.Join(indexesDir, "indexes.json"), []byte(spec), 0o644); err != nil {
		t.Fatalf("write indexes: %v", err)
	}
	state := synthState{"users": {
		"u1": `{"email":"a@x"}`,
		"u2": `{"email":"a@x"}`,
		"u3": `{"email":"b@x"}`,
	}}
	repo.commit(state)

	sqlite, err := sqliteindex.Open(context.Background(), filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = sqlite.Close() }()
	service := newIndexService(repo.path, sqlite, NewStore(repo.path))
	opts := indexapp.SyncOptions{Mode: indexapp.ModeState}

	result, err := service.Sync(ctx, opts)
	if err != nil {
		t.Fatalf("a duplicate must not block the sync: %v", err)
	}
	if result.UniqueViolations != 1 || result.DocsUpserted != 3 {
		t.Fatalf("unexpected result %+v", result)
	}
	var key, ids string
	if err := sqlite.DB().QueryRow(`SELECT key_json, doc_ids_json FROM ledger_index_violations WHERE collection = 'users' AND index_name = 'by_email'`).Scan(&key, &ids); err != nil {
		t.Fatalf("read violation: %v", err)
	}
	if key != `["a@x"]` || ids != `["u1","u2"]` {
		t.Fatalf("unexpected violation %s %s", key, ids)
	}

	state["users"]["u2"] = `{"email":"c@x"}`
	repo.commit(state)
	result, err = service.Sync(ctx, opts)
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if result.UniqueViolations != 0 {
		t.Fatalf("expected the fixed duplicate to be cleared, got %+v", result)
	}
}
