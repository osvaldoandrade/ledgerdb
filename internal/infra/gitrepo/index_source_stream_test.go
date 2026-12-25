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

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// synthState is the complete set of documents of a synthetic commit:
// collection -> doc id -> payload ("" means a delete tx).
type synthState map[string]map[string]string

// synthRepo builds LedgerDB-shaped commits directly from objects, written as
// one packfile per commit, so tests can afford thousands of documents.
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

type synthTx struct {
	payload string
	bytes   []byte
}

func newSynthRepo(t testing.TB, layout domain.StreamLayout) *synthRepo {
	t.Helper()
	dir := t.TempDir()
	if err := NewStore().Init(context.Background(), dir); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	// Release the handle the test runtime caches (and its object cache) with
	// the directory, so large synthetic repositories do not stay alive for
	// the rest of the test binary.
	t.Cleanup(func() { testRuntime.invalidateRepo(dir) })
	return &synthRepo{t: t, path: dir, layout: layout, txs: make(map[string]synthTx)}
}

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
func (r *synthRepo) commit(state synthState) plumbing.Hash {
	r.t.Helper()
	mem := memory.NewStorage()
	root := newSynthTree()
	head := writeMemBlob(r.t, mem, []byte(domain.TxDirName+"/"+domain.TxCompactFile+"\n"))
	for collection, docs := range state {
		for id, payload := range docs {
			blob := writeMemBlob(r.t, mem, r.txBytes(collection, id, payload))
			docPath := filepath.ToSlash(domain.StatePath(r.layout, collection, id))
			root.add(path.Join(docPath, domain.StreamHeadFile), head)
			root.add(path.Join(docPath, domain.TxDirName, domain.TxCompactFile), blob)
		}
	}
	return r.commitTree(mem, root)
}

// commitTree writes root (and everything in mem) as a commit on main.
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

type synthTree struct {
	files map[string]plumbing.Hash
	dirs  map[string]*synthTree
}

func newSynthTree() *synthTree {
	return &synthTree{files: make(map[string]plumbing.Hash), dirs: make(map[string]*synthTree)}
}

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

func writeMemBlob(t testing.TB, s storer.EncodedObjectStorer, data []byte) plumbing.Hash {
	obj := s.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		t.Fatalf("blob writer: %v", err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatalf("write blob: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close blob: %v", err)
	}
	h, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store blob: %v", err)
	}
	return h
}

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

func usersState(n int, payload func(i int) string) synthState {
	docs := make(map[string]string, n)
	for i := 0; i < n; i++ {
		docs[fmt.Sprintf("u%05d", i)] = payload(i)
	}
	return synthState{"users": docs}
}

// assertRepoUnlocked fails when the cached repository handle is held, i.e.
// when a callback would deadlock on (or stall) any other repository access.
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

type collectedBatch struct {
	paths []string
	bytes int64
	last  bool
}

func collectStateBatches(t *testing.T, repoPath string, state indexapp.State, limits indexapp.BatchLimits) (indexapp.StateTxsResult, []collectedBatch, map[string]domain.Transaction) {
	t.Helper()
	var batches []collectedBatch
	txs := make(map[string]domain.Transaction)
	result, err := NewStore().StateTxsSince(context.Background(), repoPath, state, limits, func(batch indexapp.StateBatch) error {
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

func docIDs(txs map[string]domain.Transaction) []string {
	ids := make([]string, 0, len(txs))
	for _, tx := range txs {
		ids = append(ids, tx.Collection+"/"+tx.DocID)
	}
	sort.Strings(ids)
	return ids
}

func TestStateTxsSinceStreamsBoundedBatches(t *testing.T) {
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutSharded, domain.StreamLayoutFlat} {
		t.Run(string(layout), func(t *testing.T) {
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

func TestStateTxsSinceCapsBatchBytes(t *testing.T) {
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

func TestStateTxsSinceDeliversOnlyTheDiff(t *testing.T) {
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

func TestStateTxsSinceSetupErrorsComeBeforeAnyBatch(t *testing.T) {
	ctx := context.Background()
	fail := func(indexapp.StateBatch) error {
		t.Fatal("no batch may be delivered")
		return nil
	}

	empty := newSynthRepo(t, domain.StreamLayoutSharded)
	result, err := NewStore().StateTxsSince(ctx, empty.path, indexapp.State{}, indexapp.BatchLimits{}, fail)
	if err != nil || result != (indexapp.StateTxsResult{}) {
		t.Fatalf("a repository without main has nothing to index, got %+v (%v)", result, err)
	}

	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	repo.commit(usersState(3, func(int) string { return `{}` }))
	missing := indexapp.State{LastCommit: strings.Repeat("cd", 20)}
	if _, err := NewStore().StateTxsSince(ctx, repo.path, missing, indexapp.BatchLimits{}, fail); !errors.Is(err, indexapp.ErrCommitNotFound) {
		t.Fatalf("expected ErrCommitNotFound, got %v", err)
	}

	noState := newSynthRepo(t, domain.StreamLayoutSharded)
	mem := memory.NewStorage()
	root := newSynthTree()
	root.add("documents/readme.txt", writeMemBlob(t, mem, []byte("hi")))
	noState.commitTree(mem, root)
	if _, err := NewStore().StateTxsSince(ctx, noState.path, indexapp.State{}, indexapp.BatchLimits{}, fail); !errors.Is(err, indexapp.ErrStateUnavailable) {
		t.Fatalf("expected ErrStateUnavailable, got %v", err)
	}
}

func TestStateTxsSinceStopsOnCallbackError(t *testing.T) {
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	repo.commit(usersState(10, func(int) string { return `{}` }))
	stop := errors.New("stop")
	calls := 0
	_, err := NewStore().StateTxsSince(context.Background(), repo.path, indexapp.State{}, indexapp.BatchLimits{MaxTxs: 3}, func(indexapp.StateBatch) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("expected the callback error after one batch, got %v after %d calls", err, calls)
	}
}

// indexTestCountingStore wraps the SQLite store to observe transactions and inject a
// crash between batches.
type indexTestCountingStore struct {
	*sqliteindex.Store
	failCommitAt int
	commits      int
	upserts      []int
	stateCommits []int
}

func (c *indexTestCountingStore) Begin(ctx context.Context) (indexapp.StoreTx, error) {
	tx, err := c.Store.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countingTx{StoreTx: tx, store: c}, nil
}

type countingTx struct {
	indexapp.StoreTx
	store   *indexTestCountingStore
	upserts int
	state   bool
}

func (c *countingTx) UpsertDoc(ctx context.Context, collection string, record indexapp.DocRecord) error {
	c.upserts++
	return c.StoreTx.UpsertDoc(ctx, collection, record)
}

func (c *countingTx) SetState(ctx context.Context, state indexapp.State) error {
	c.state = true
	return c.StoreTx.SetState(ctx, state)
}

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

func newIndexService(store indexapp.Store, specs indexapp.IndexSpecReader) *indexapp.SyncService {
	source := NewStore()
	service := indexapp.NewSyncService(source, source, store, canonicaljson.Canonicalizer{}, txv3.Decoder{}, jsonpatch.Patcher{}, hash.SHA256{})
	if specs != nil {
		service.WithIndexSpecReader(specs)
	}
	return service
}

func countRows(t *testing.T, store *sqliteindex.Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := store.DB().QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

func TestIndexSyncStreamsLargeStateAndRecoversFromACrash(t *testing.T) {
	ctx := context.Background()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	const docs = 10_000
	state := usersState(docs, func(i int) string { return fmt.Sprintf(`{"n":%d,"rev":1}`, i) })
	first := repo.commit(state)

	sqlite, err := sqliteindex.OpenWithOptions(filepath.Join(t.TempDir(), "index.db"), sqliteindex.OpenOptions{Fast: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = sqlite.Close() }()
	store := &indexTestCountingStore{Store: sqlite}
	service := newIndexService(store, nil)
	opts := indexapp.SyncOptions{Mode: indexapp.ModeState}

	result, err := service.Sync(ctx, repo.path, opts)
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
	if _, err := service.Sync(ctx, repo.path, opts); err == nil {
		t.Fatal("expected the injected crash")
	}
	indexed, err := sqlite.GetState(ctx)
	if err != nil || indexed.LastCommit != first.String() {
		t.Fatalf("a crash must leave the previous state, got %+v (%v)", indexed, err)
	}
	partial := countRows(t, sqlite, `SELECT COUNT(*) FROM collection_users WHERE json_extract(payload, '$.rev') = 2`)
	if partial != 2000 {
		t.Fatalf("expected exactly the first batch to be committed, got %d updated rows", partial)
	}

	store.failCommitAt = 0
	result, err = service.Sync(ctx, repo.path, opts)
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

func joinInts(values []int) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = fmt.Sprint(v)
	}
	return strings.Join(parts, ",")
}

func TestIndexSyncRecordsUniqueViolationsInsteadOfFailing(t *testing.T) {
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

	sqlite, err := sqliteindex.Open(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = sqlite.Close() }()
	service := newIndexService(sqlite, NewStore())
	opts := indexapp.SyncOptions{Mode: indexapp.ModeState}

	result, err := service.Sync(ctx, repo.path, opts)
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
	result, err = service.Sync(ctx, repo.path, opts)
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if result.UniqueViolations != 0 {
		t.Fatalf("expected the fixed duplicate to be cleared, got %+v", result)
	}
}
