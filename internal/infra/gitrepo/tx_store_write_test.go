package gitrepo

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// putTxDoc returns a put of users/<id> at timestamp ts, with the id "01H"+id,
// the snapshot {"id":"<id>"} and no parent: the transaction the write tests
// of this package start from (charPut chains it and renames it).
func putTxDoc(id string, ts int64) domain.Transaction {
	return domain.Transaction{
		TxID: "01H" + id, Timestamp: ts, Collection: "users", DocID: id,
		Op: domain.TxOpPut, Snapshot: []byte(`{"id":"` + id + `"}`),
	}
}

// TestPutTxWaitsForMaintenanceLock checks that a write waits for the lock
// maintenance holds only as long as the runtime's write timeout (shortened
// to 100 ms here), then fails with domain.ErrRepoBusy, and that the same
// write goes through once the lock is released.
func TestPutTxWaitsForMaintenanceLock(t *testing.T) {
	shortenLockTimeout(t, &testRuntime.writeLockTimeout)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	tx := putTxDoc("locked", 1)
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)

	maintenance, err := objstore.LockRepoExclusive(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutTx(ctx, buildTxWrite(t, stream, tx)); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("expected ErrRepoBusy during maintenance, got %v", err)
	}
	if err := maintenance.Unlock(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutTx(ctx, buildTxWrite(t, stream, tx)); err != nil {
		t.Fatalf("PutTx after maintenance: %v", err)
	}
}

// TestPutTxOutsideRepositoryCreatesNoLockFile checks that a write into a
// directory that is not a repository fails before it takes the repository
// lock, so it leaves no ledgerdb.lock there (Truncate does, see
// TestCharacterizationTruncateOutsideRepository).
func TestPutTxOutsideRepositoryCreatesNoLockFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	tx := putTxDoc("nowhere", 1)
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if _, err := NewStore(dir).PutTx(ctx, buildTxWrite(t, stream, tx)); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
	if _, err := os.Stat(filepath.Join(dir, domain.RepoLockFile)); !os.IsNotExist(err) {
		t.Fatalf("lock file created outside a repository: %v", err)
	}
}

// TestPutTxExpectedStreamHead checks write.ExpectedStreamHead in writes of
// both history modes: chain.ExpectNoStream creates a stream and refuses an
// existing one, a stale head is refused, the current head is accepted, and a
// write without an expectation goes through. A refusal is
// domain.ErrHeadChanged, which PutTx returns at once instead of retrying.
func TestPutTxExpectedStreamHead(t *testing.T) {
	t.Parallel()
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			repoDir := t.TempDir()
			store := NewStore(repoDir)
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "e")
			parent := ""
			write := func(ts int64, expected string) (chain.TxWrite, error) {
				tx := domain.Transaction{
					TxID: "01HEXP", Timestamp: ts, Collection: "users", DocID: "e",
					Op: domain.TxOpPut, Snapshot: []byte(`{"ts":1}`),
				}
				if mode == domain.HistoryModeAppend {
					tx.ParentHash = parent
				}
				w := buildTxWrite(t, stream, tx)
				w.HistoryMode = mode
				w.ExpectedStreamHead = expected
				_, err := store.PutTx(ctx, w)
				return w, err
			}

			first, err := write(1, chain.ExpectNoStream)
			if err != nil {
				t.Fatalf("create with ExpectNoStream: %v", err)
			}
			parent = first.TxHash
			if _, err := write(2, chain.ExpectNoStream); !errors.Is(err, domain.ErrHeadChanged) {
				t.Fatalf("ExpectNoStream on an existing stream: got %v", err)
			}
			if _, err := write(3, "stale-head"); !errors.Is(err, domain.ErrHeadChanged) {
				t.Fatalf("stale ExpectedStreamHead: got %v", err)
			}
			second, err := write(4, first.TxHash)
			if err != nil {
				t.Fatalf("matching ExpectedStreamHead: %v", err)
			}
			parent = second.TxHash
			if _, err := write(5, ""); err != nil {
				t.Fatalf("no expectation: %v", err)
			}
		})
	}
}

// TestPutTxFollowsTheHistoryModeOfEachWrite pins the store side of the
// history mode: a store has no mode of its own, so one store writes every
// transaction as the HistoryMode of its write says, whatever the writes
// before it said.
//
//   - amend: the transaction replaces tx/current.txpb, which HEAD names, in
//     a commit without parent;
//   - "append": the transaction gets tx/<timestamp>_<op>.txpb, in a commit
//     whose parent is main, and a ParentHash that is not the stream's head
//     fails with domain.ErrHeadChanged, as it does in a mode that is none
//     ("rewrite"), which counts as append.
//
// The amend writes name the stream's head as their parent, so that they do
// not depend on whether amend compares the two: TestPutTxExpectedStreamHead
// pins that it does not, with amend writes without parent on an existing
// stream. The other cases are pinned through writes elsewhere: the file name
// and the parent of an unknown mode by TestCharacterizationInvalidOptionErrors
// and, for a write without a mode, the file name by
// TestCharacterizationPutTxStoresWhatItIsGiven, the parent by
// TestCharacterizationHandleFollowsRepackByAnotherProcess and the refusal of
// a stale parent by TestCharacterizationWriteConflictErrors.
func TestPutTxFollowsTheHistoryModeOfEachWrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "m")
	head := ""
	// put hands store a put of users/m at ts with parent, in mode; a write
	// that goes through becomes the head.
	put := func(ts int64, parent string, mode domain.HistoryMode) (chain.TxWrite, error) {
		t.Helper()
		tx := putTxDoc("m", ts)
		tx.ParentHash = parent
		write := buildTxWrite(t, stream, tx)
		write.HistoryMode = mode
		_, err := store.PutTx(ctx, write)
		if err == nil {
			head = write.TxHash
		}
		return write, err
	}
	// check reads main from disk after step and fails the test unless HEAD
	// names tx/<file>, which holds the bytes of write, the stream's tx/ holds
	// files, and the commit's parents are parents. It returns main.
	//
	// Time: O(T + f·log f) | Space: O(T), where f is the number of files of
	// the tree of main and T the size of that tree and its blobs, which
	// charReadMain reads.
	check := func(step string, write chain.TxWrite, file string, files []string, parents ...string) charMain {
		t.Helper()
		main := charReadMain(t, repo)
		if got := main.contents[stream+"/HEAD"]; got != "tx/"+file+"\n" {
			t.Fatalf("%s: stream HEAD holds %q, want %q", step, got, "tx/"+file+"\n")
		}
		if main.contents[stream+"/tx/"+file] != string(write.TxBytes) {
			t.Fatalf("%s: tx/%s does not hold the bytes of the write", step, file)
		}
		var names, got []string
		for _, p := range main.paths {
			if name, ok := strings.CutPrefix(p, stream+"/tx/"); ok {
				names = append(names, name)
			}
		}
		gittest.EqualStrings(t, "tx files after "+step, names, files)
		for _, parent := range main.commit.ParentHashes {
			got = append(got, parent.String())
		}
		gittest.EqualStrings(t, "parents of the commit of "+step, got, parents)
		return main
	}

	main := charReadMain(t, repo).hash.String()
	first, err := put(1, "", domain.HistoryModeAppend)
	if err != nil {
		t.Fatalf("append write: %v", err)
	}
	check("the append write", first, "1_put.txpb", []string{"1_put.txpb"}, main)

	stale := strings.Repeat("0", 64)
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, "rewrite"} {
		if _, err := put(2, stale, mode); !errors.Is(err, domain.ErrHeadChanged) {
			t.Fatalf("write in mode %q with a parent that is not the head: %v; want domain.ErrHeadChanged", mode, err)
		}
	}

	amended, err := put(3, head, domain.HistoryModeAmend)
	if err != nil {
		t.Fatalf("amend write: %v", err)
	}
	check("the amend write", amended, domain.TxCompactFile, []string{"1_put.txpb", domain.TxCompactFile})
	replaced, err := put(4, head, domain.HistoryModeAmend)
	if err != nil {
		t.Fatalf("second amend write: %v", err)
	}
	main = check("the second amend write", replaced, domain.TxCompactFile, []string{"1_put.txpb", domain.TxCompactFile}).hash.String()

	last, err := put(5, head, domain.HistoryModeAppend)
	if err != nil {
		t.Fatalf("append write after amend: %v", err)
	}
	check("the append write after amend", last, "5_put.txpb", []string{"1_put.txpb", "5_put.txpb", domain.TxCompactFile}, main)
}

// consumerRetryPattern is the message pattern existing desktop consumers retry on
// (src/main/ipc.ts isLedgerDbRefConcurrencyError, in the desktop client's
// repository): a contention error must keep matching it. It is compiled once
// and only read (a Regexp is safe for concurrent use).
var consumerRetryPattern = regexp.MustCompile(`(?i)reference has changed concurrently|cannot lock ref .* but expected `)

// TestPutTxRetriesWhileGitHoldsTheRefLock checks a write against a git
// process that holds refs/heads/main.lock: a lock never released exhausts
// the casMaxRetries attempts and fails with an error that matches both
// domain.ErrHeadChanged and storage.ErrReferenceHasChanged and the pattern
// existing consumers retry on; a lock released during the backoff costs only
// a retry. The release is made from the casRetry hook, which the write
// calls on its own goroutine between the lost attempt and the wait: a
// goroutine that slept 30 ms raced the budget of the write (375 ms in all)
// on a busy machine, and could release the lock before the first attempt.
func TestPutTxRetriesWhileGitHoldsTheRefLock(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, putTxDoc("seed", 1))
	lockPath := filepath.Join(repoDir, "refs", "heads", "main.lock")

	// A lock that is never released exhausts the CAS budget: the error says
	// it was contention on main (retryable), not a document conflict.
	if err := os.WriteFile(lockPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	counter := &cascadeRetryCounter{}
	installRetryHook(t, counter)
	tx := putTxDoc("blocked", 2)
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	_, err := store.PutTx(ctx, buildTxWrite(t, stream, tx))
	if !errors.Is(err, domain.ErrHeadChanged) || !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Fatalf("expected ErrHeadChanged wrapping the ref error, got %v", err)
	}
	if !consumerRetryPattern.MatchString(err.Error()) {
		t.Fatalf("error %q no longer matches the pattern existing consumers retry on", err)
	}
	if counter.total() != casMaxRetries {
		t.Fatalf("expected %d CAS attempts, got %d", casMaxRetries, counter.total())
	}

	// A lock released while the writer backs off is just a retry: the hook
	// runs when the writer has lost an attempt to the lock and before it
	// waits, so the release falls inside the backoff on every run, however
	// the goroutines are scheduled.
	lost := 0
	testRuntime.hooks.casRetry = func(int) {
		lost++
		_ = os.Remove(lockPath)
	}
	if _, err := store.PutTx(ctx, buildTxWrite(t, stream, tx)); err != nil {
		t.Fatalf("PutTx after the lock was released: %v", err)
	}
	if lost != 1 {
		t.Fatalf("the write lost %d attempts to a lock released during its first backoff, want 1", lost)
	}
}

// mainTreeEntryHash returns the id of the entry at entryPath in the tree of
// main, read through the runtime's cached handle (acquired and released
// here); a missing entry or a read error fails the test.
//
// Time: O(T) | Space: O(T), where T is the size of the trees on the path to
// the entry.
func mainTreeEntryHash(t *testing.T, repoDir, entryPath string) string {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, tree, err := loadMain(repo)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := tree.FindEntry(entryPath)
	if err != nil {
		if errors.Is(err, object.ErrEntryNotFound) || errors.Is(err, object.ErrDirectoryNotFound) {
			t.Fatalf("missing tree entry %s", entryPath)
		}
		t.Fatal(err)
	}
	return entry.Hash.String()
}

// streamHeadPath returns the tree path of the transaction file the HEAD of
// stream names, as store reads it in the repository it is bound to
// (LoadHeadTx); a read error fails the test.
// Unlike charHead, which gives that transaction's hash, it gives where the
// blob is, so a test can compare it with the state entry.
//
// Time: O(r) | Space: O(r), where r is the cost of one LoadHeadTx.
func streamHeadPath(t *testing.T, store *Store, stream string) string {
	t.Helper()
	head, err := store.LoadHeadTx(context.Background(), stream)
	if err != nil {
		t.Fatalf("LoadHeadTx(%s): %v", stream, err)
	}
	return head.Path
}

// TestPutAndDeleteStoreOneBlobForStreamAndState checks the state entry of a
// put/delete is the stream tx blob itself (one blob, half the write I/O),
// while a patch keeps a materialized merge snapshot.
func TestPutAndDeleteStoreOneBlobForStreamAndState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "dedupe")
	state := domain.StatePath(domain.StreamLayoutSharded, "users", "dedupe")
	stateTxPath := path.Join(state, domain.TxDirName, domain.TxCompactFile)
	put := newTestPutService(repoDir, store, domain.HistoryModeAppend)

	sameBlob := func(step string) {
		t.Helper()
		streamBlob := mainTreeEntryHash(t, repoDir, streamHeadPath(t, store, stream))
		if stateBlob := mainTreeEntryHash(t, repoDir, stateTxPath); stateBlob != streamBlob {
			t.Fatalf("%s: state blob %s differs from stream blob %s", step, stateBlob, streamBlob)
		}
	}

	if _, err := put.Put(ctx, "users", "dedupe", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	sameBlob("first put")
	// The second put carries a ParentHash; it is now kept in the state copy.
	second, err := put.Put(ctx, "users", "dedupe", []byte(`{"v":2}`))
	if err != nil {
		t.Fatal(err)
	}
	sameBlob("put with parent")
	got, err := newTestGetService(repoDir, store).Get(ctx, "users", "dedupe")
	if err != nil || got.TxHash != second.TxHash || string(got.Payload) != `{"v":2}` {
		t.Fatalf("state read: payload=%s txHash=%s (want %s) err=%v", got.Payload, got.TxHash, second.TxHash, err)
	}

	patched, err := newTestPatchService(repoDir, store, store, domain.HistoryModeAppend).Patch(ctx, "users", "dedupe",
		[]byte(`[{"op":"replace","path":"/v","value":3}]`))
	if err != nil {
		t.Fatal(err)
	}
	streamBlob := mainTreeEntryHash(t, repoDir, streamHeadPath(t, store, stream))
	if stateBlob := mainTreeEntryHash(t, repoDir, stateTxPath); stateBlob == streamBlob {
		t.Fatal("patch state should be a materialized snapshot, not the patch tx")
	}
	got, err = newTestGetService(repoDir, store).Get(ctx, "users", "dedupe")
	if err != nil || got.Op != domain.TxOpMerge || string(got.Payload) != `{"v":3}` || got.TxHash == patched.TxHash {
		t.Fatalf("patched state: %+v err=%v", got, err)
	}

	del := newTestDeleteService(repoDir, store, store, domain.HistoryModeAppend)
	if _, err := del.Delete(ctx, "users", "dedupe"); err != nil {
		t.Fatal(err)
	}
	sameBlob("delete")
	if _, err := newTestGetService(repoDir, store).Get(ctx, "users", "dedupe"); !errors.Is(err, doc.ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}
