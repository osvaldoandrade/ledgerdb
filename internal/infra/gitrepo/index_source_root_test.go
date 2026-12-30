package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests and the benchmark of the transactions of a commit without parent:
// every commit of the amend mode, whose "changes" are all the transactions
// its tree holds (commitTxFiles). The listing walks the whole tree, and
// must read only the transactions it returns.

// amendRepo creates a repository whose documents were written in the amend
// mode, through the put use case (sharded layout, relaxed durability), and
// returns a store of rt bound to it and the commit main names: a commit
// without parent, holding, for every document, its transaction and a HEAD
// below documents/ and the same two below state/. ids names the documents,
// as "<collection>/<id>". Fails tb when a write fails.
//
// Time: O(n·w) | Space: O(w), where n is len(ids) and w the cost of one put
// through the use case.
func amendRepo(tb testing.TB, rt *Runtime, ids ...string) (*Store, string) {
	tb.Helper()
	ctx := context.Background()
	dir := tb.TempDir()
	store := rt.NewStore(dir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		tb.Fatalf("Init: %v", err)
	}
	put := newTestPutService(dir, store, domain.HistoryModeAmend)
	for _, id := range ids {
		collection, docID, _ := strings.Cut(id, "/")
		if _, err := put.Put(ctx, collection, docID, []byte(fmt.Sprintf(`{"id":%q}`, id))); err != nil {
			tb.Fatalf("Put %s: %v", id, err)
		}
	}
	return store, syncTestMain(tb, dir).String()
}

// blobCounter is the storer of a repository handle that counts the blobs
// read through it: every lookup of an object asked for as a blob, which is
// how go-git loads the content of a file.
//
// Concurrency: guarded by the handle it is installed on, whose operations
// run one at a time.
type blobCounter struct {
	storage.Storer
	blobs int
}

// EncodedObject counts a lookup of a blob and hands it to the storer.
func (c *blobCounter) EncodedObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	if t == plumbing.BlobObject {
		c.blobs++
	}
	return c.Storer.EncodedObject(t, h)
}

// countBlobReads puts a blobCounter in front of the storer of the handle rt
// caches for repoPath, for the rest of the test, and returns it. The
// operations of the stores of rt on that repository then read through it.
// The storer of the handle comes back when the test ends, before its
// directory goes: the handle closes its pack files through it, and Windows
// removes no file that is open.
//
// Requires: only reads follow: a write asks the handle for its filesystem
// storage, which the counter hides.
func countBlobReads(tb testing.TB, rt *Runtime, repoPath string) *blobCounter {
	tb.Helper()
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		tb.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	counter := &blobCounter{Storer: repo.Storer}
	repo.Storer = counter
	tb.Cleanup(func() {
		current, release, err := rt.acquireRepo(repoPath)
		if err != nil {
			return
		}
		if current == repo {
			repo.Storer = counter.Storer
		}
		release()
	})
	return counter
}

// TestTxsOfACommitWithoutParentReadOnlyWhatTheyReturn checks what the
// listing of the transactions of a commit without parent reads: one blob
// for each transaction it returns, whatever else the tree holds. The commit
// of an amend-mode repository of five documents holds twenty files (a
// transaction and a HEAD below documents/, and the same two below state/,
// for each); the index sync asks for the five transactions below
// documents/, and the statistics for the ten of both roots.
//
// Before, the listing went through go-git's file iterator, which looks up
// the blob of every file before the caller sees its name: twenty lookups
// for each of the three calls, and, as every commit of the amend mode is
// one without parent, one for every file of the repository in a history
// sync.
func TestTxsOfACommitWithoutParentReadOnlyWhatTheyReturn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	store, tip := amendRepo(t, rt, "users/a", "users/b", "users/c", "orders/x", "orders/y")
	counter := countBlobReads(t, rt, store.repoPath)

	for _, tc := range []struct {
		name string
		list func() (int, error)
		want int
	}{
		{"CommitTxs", func() (int, error) {
			txs, err := store.CommitTxs(ctx, tip)
			return len(txs), err
		}, 5},
		{"commitTxsForRoot(state)", func() (int, error) {
			txs, err := store.commitTxsForRoot(ctx, tip, domain.StateRoot)
			return len(txs), err
		}, 5},
		{"CollectCommitTxs", func() (int, error) {
			records, err := store.CollectCommitTxs(ctx, tip)
			return len(records), err
		}, 10},
	} {
		counter.blobs = 0
		got, err := tc.list()
		if err != nil || got != tc.want {
			t.Fatalf("%s = %d transaction(s), %v; want %d", tc.name, got, err, tc.want)
		}
		if counter.blobs != tc.want {
			t.Errorf("%s read %d blob(s) to return %d transaction(s); want one read each", tc.name, counter.blobs, tc.want)
		}
	}
}

// fileWalkTxs lists the transaction files of the tree of commitHash below
// root (both roots for the empty one) the way the listing did before it
// walked the tree by names: through go-git's file iterator, every file
// loaded, then filtered. It is the reference the listing is compared with.
//
// Time: O(f + b) | Space: O(f + b), where f is the number of files of the
// tree and b their total size.
func fileWalkTxs(tb testing.TB, rt *Runtime, repoPath, commitHash, root string) []indexapp.CommitTx {
	tb.Helper()
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		tb.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	commit, err := repo.CommitObject(plumbing.NewHash(commitHash))
	if err != nil {
		tb.Fatalf("read commit: %v", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		tb.Fatalf("read tree: %v", err)
	}
	var txs []indexapp.CommitTx
	files := tree.Files()
	defer files.Close()
	for {
		file, err := files.Next()
		if errors.Is(err, io.EOF) {
			return txs
		}
		if err != nil {
			tb.Fatalf("walk files: %v", err)
		}
		if !isTxPathForRoot(file.Name, root) {
			continue
		}
		data, err := blobBytes(&file.Blob)
		if err != nil {
			tb.Fatalf("read %s: %v", file.Name, err)
		}
		txs = append(txs, indexapp.CommitTx{Path: file.Name, Bytes: data})
	}
}

// sameTxs fails tb unless got and want hold the same transactions, path and
// bytes, in the same order.
func sameTxs(tb testing.TB, what string, got, want []indexapp.CommitTx) {
	tb.Helper()
	if len(got) != len(want) {
		tb.Fatalf("%s: %d transaction(s), want %d", what, len(got), len(want))
	}
	for i := range want {
		if got[i].Path != want[i].Path || !bytes.Equal(got[i].Bytes, want[i].Bytes) {
			tb.Fatalf("%s: transaction %d is %s (%d bytes), want %s (%d bytes)", what, i, got[i].Path, len(got[i].Bytes), want[i].Path, len(want[i].Bytes))
		}
	}
}

// TestTxsOfACommitWithoutParentAreThoseOfItsFiles compares the listing of
// the transactions of a commit without parent with the walk of every file
// of its tree it replaced: the same transactions, in the same order, with
// the same bytes, below each root, in a repository of two collections.
func TestTxsOfACommitWithoutParentAreThoseOfItsFiles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	ids := []string{"users/a", "orders/x", "users/b", "orders/y", "users/c", "audit/only"}
	store, tip := amendRepo(t, rt, ids...)

	documents, err := store.CommitTxs(ctx, tip)
	if err != nil {
		t.Fatalf("CommitTxs: %v", err)
	}
	sameTxs(t, "below documents/", documents, fileWalkTxs(t, rt, store.repoPath, tip, domain.DocumentsRoot))
	state, err := store.commitTxsForRoot(ctx, tip, domain.StateRoot)
	if err != nil {
		t.Fatalf("commitTxsForRoot(state): %v", err)
	}
	sameTxs(t, "below state/", state, fileWalkTxs(t, rt, store.repoPath, tip, domain.StateRoot))
	if len(documents) != len(ids) || len(state) != len(ids) {
		t.Fatalf("%d transaction(s) below documents/ and %d below state/, want %d each", len(documents), len(state), len(ids))
	}

	records, err := store.CollectCommitTxs(ctx, tip)
	if err != nil {
		t.Fatalf("CollectCommitTxs: %v", err)
	}
	both := fileWalkTxs(t, rt, store.repoPath, tip, "")
	if len(records) != len(both) || len(both) != 2*len(ids) {
		t.Fatalf("CollectCommitTxs = %d record(s), the file walk %d; want %d", len(records), len(both), 2*len(ids))
	}
	for i, record := range records {
		if want := domain.TxHash(both[i].Bytes); record.TxHash != want {
			t.Fatalf("record %d is of the transaction %s, want %s, that of %s", i, record.TxHash, want, both[i].Path)
		}
	}
}

// amendBenchDocs is the number of documents of the repository
// BenchmarkCommitTxsAmend lists.
const amendBenchDocs = 500

// BenchmarkCommitTxsAmend times what a history sync reads of an amend-mode
// repository of 500 documents: the commits of main, which is one, and the
// transactions of that commit below documents/, every one its tree holds.
// Each iteration reads through a handle opened anew, as the one `index
// sync --mode history` of a process does: nothing is in the object cache.
// The allocations are the measure: the walk used to look up the blob of
// every file of the tree, four for each document, to return one.
func BenchmarkCommitTxsAmend(b *testing.B) {
	ctx := context.Background()
	rt := newTestRuntime(b)
	ids := make([]string, amendBenchDocs)
	for i := range ids {
		ids[i] = fmt.Sprintf("users/u%05d", i)
	}
	store, tip := amendRepo(b, rt, ids...)
	want := fileWalkTxs(b, rt, store.repoPath, tip, domain.DocumentsRoot)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		rt.invalidateRepo(store.repoPath)
		b.StartTimer()
		commits, err := store.ListCommitHashes(ctx, "")
		if err != nil || len(commits) != 1 || commits[0] != tip {
			b.Fatalf("ListCommitHashes = %v, %v; want the one commit of main", commits, err)
		}
		txs, err := store.CommitTxs(ctx, commits[0])
		b.StopTimer()
		if err != nil {
			b.Fatalf("CommitTxs: %v", err)
		}
		sameTxs(b, "the transactions of the commit", txs, want)
		b.StartTimer()
	}
}

// TestChangedFilesAreReadByTheirIds checks how the listing of a commit
// reads a file its diff reports: by the id the diff carries, without the
// tree (none is given here, where the lookup of the path from the root
// would need one), with the answers of that lookup: the content, "file not
// found" for an id that names no blob, and, for a path go-git refuses to
// look up, the lookup's own refusal.
func TestChangedFilesAreReadByTheirIds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
	head, err := store.LoadHeadTx(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	h, err := rt.take(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	defer h.release()
	_, root, err := loadMain(h.repo)
	if err != nil {
		t.Fatal(err)
	}
	at := func(name string, id plumbing.Hash) object.ChangeEntry {
		return object.ChangeEntry{Name: name, TreeEntry: object.TreeEntry{Name: path.Base(name), Mode: filemode.Regular, Hash: id}}
	}
	id := plumbing.ComputeHash(plumbing.BlobObject, head.Bytes)

	if got, err := changedFile(h.repo, nil, at(head.Path, id)); err != nil || !bytes.Equal(got, head.Bytes) {
		t.Fatalf("changedFile by id, without a tree = %d bytes, %v; want the %d of the transaction", len(got), err, len(head.Bytes))
	}
	want, wantErr := readTreeFile(root, head.Path)
	if got, err := changedFile(h.repo, root, at(head.Path, id)); !bytes.Equal(got, want) || err != nil || wantErr != nil {
		t.Fatalf("changedFile = %d bytes, %v; the lookup of the path gives %d, %v", len(got), err, len(want), wantErr)
	}
	if _, err := changedFile(h.repo, nil, at(head.Path, plumbing.NewHash(charHashA))); err != object.ErrFileNotFound {
		t.Fatalf("changedFile of an id that names no blob: %v; want object.ErrFileNotFound itself", err)
	}
	refused := "documents/.git/DOC_x/tx/1_put.txpb"
	_, wantErr = readTreeFile(root, refused)
	if _, err := changedFile(h.repo, root, at(refused, id)); err == nil || wantErr == nil || err.Error() != wantErr.Error() {
		t.Fatalf("changedFile of a path go-git refuses: %v; the lookup says %v", err, wantErr)
	}
}
