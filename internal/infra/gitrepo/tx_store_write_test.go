package gitrepo

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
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
	store := NewStore()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	tx := putTxDoc("locked", 1)
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)

	maintenance, err := LockRepoExclusive(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx)); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("expected ErrRepoBusy during maintenance, got %v", err)
	}
	if err := maintenance.Unlock(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx)); err != nil {
		t.Fatalf("PutTx after maintenance: %v", err)
	}
}

// TestPutTxOutsideRepositoryCreatesNoLockFile checks that a write into a
// directory that is not a repository fails before it takes the repository
// lock, so it leaves no ledgerdb.lock there (Truncate does, see
// TestCharacterizationTruncateOutsideRepository).
func TestPutTxOutsideRepositoryCreatesNoLockFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tx := putTxDoc("nowhere", 1)
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	if _, err := NewStore().PutTx(ctx, buildTxWrite(t, dir, stream, tx)); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
	if _, err := os.Stat(filepath.Join(dir, domain.RepoLockFile)); !os.IsNotExist(err) {
		t.Fatalf("lock file created outside a repository: %v", err)
	}
}

// TestPutTxExpectedStreamHead checks write.ExpectedStreamHead in both
// history modes: doc.ExpectNoStream creates a stream and refuses an existing
// one, a stale head is refused, the current head is accepted, and a write
// without an expectation goes through. A refusal is domain.ErrHeadChanged,
// which PutTx returns at once instead of retrying.
func TestPutTxExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			repoDir := t.TempDir()
			store := testRuntime.NewStore(StoreOptions{HistoryMode: mode})
			if err := store.Init(ctx, repoDir); err != nil {
				t.Fatal(err)
			}
			stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "e")
			parent := ""
			write := func(ts int64, expected string) (doc.TxWrite, error) {
				tx := domain.Transaction{
					TxID: "01HEXP", Timestamp: ts, Collection: "users", DocID: "e",
					Op: domain.TxOpPut, Snapshot: []byte(`{"ts":1}`),
				}
				if mode == domain.HistoryModeAppend {
					tx.ParentHash = parent
				}
				w := buildTxWrite(t, repoDir, stream, tx)
				w.ExpectedStreamHead = expected
				_, err := store.PutTx(ctx, w)
				return w, err
			}

			first, err := write(1, doc.ExpectNoStream)
			if err != nil {
				t.Fatalf("create with ExpectNoStream: %v", err)
			}
			parent = first.TxHash
			if _, err := write(2, doc.ExpectNoStream); !errors.Is(err, domain.ErrHeadChanged) {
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
// a retry.
func TestPutTxRetriesWhileGitHoldsTheRefLock(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, repoDir, putTxDoc("seed", 1))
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
	_, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx))
	if !errors.Is(err, domain.ErrHeadChanged) || !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Fatalf("expected ErrHeadChanged wrapping the ref error, got %v", err)
	}
	if !consumerRetryPattern.MatchString(err.Error()) {
		t.Fatalf("error %q no longer matches the pattern existing consumers retry on", err)
	}
	if counter.total() != casMaxRetries {
		t.Fatalf("expected %d CAS attempts, got %d", casMaxRetries, counter.total())
	}

	// A lock released while the writer backs off is just a retry.
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = os.Remove(lockPath)
	}()
	if _, err := store.PutTx(ctx, buildTxWrite(t, repoDir, stream, tx)); err != nil {
		t.Fatalf("PutTx after the lock was released: %v", err)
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
	tree, err := loadMainTree(repo)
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
// stream names, as store reads it (LoadHeadTx); a read error fails the test.
// Unlike charHead, which gives that transaction's hash, it gives where the
// blob is, so a test can compare it with the state entry.
//
// Time: O(r) | Space: O(r), where r is the cost of one LoadHeadTx.
func streamHeadPath(t *testing.T, store *Store, repoDir, stream string) string {
	t.Helper()
	head, err := store.LoadHeadTx(context.Background(), repoDir, stream)
	if err != nil {
		t.Fatalf("LoadHeadTx(%s): %v", stream, err)
	}
	return head.Path
}

// TestPutAndDeleteStoreOneBlobForStreamAndState checks the state entry of a
// put/delete is the stream tx blob itself (one blob, half the write I/O),
// while a patch keeps a materialized merge snapshot.
func TestPutAndDeleteStoreOneBlobForStreamAndState(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "dedupe")
	state := domain.StatePath(domain.StreamLayoutSharded, "users", "dedupe")
	stateTxPath := path.Join(state, domain.TxDirName, domain.TxCompactFile)
	put := newTestPutService(store, domain.HistoryModeAppend)

	sameBlob := func(step string) {
		t.Helper()
		streamBlob := mainTreeEntryHash(t, repoDir, streamHeadPath(t, store, repoDir, stream))
		if stateBlob := mainTreeEntryHash(t, repoDir, stateTxPath); stateBlob != streamBlob {
			t.Fatalf("%s: state blob %s differs from stream blob %s", step, stateBlob, streamBlob)
		}
	}

	if _, err := put.Put(ctx, repoDir, "users", "dedupe", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	sameBlob("first put")
	// The second put carries a ParentHash; it is now kept in the state copy.
	second, err := put.Put(ctx, repoDir, "users", "dedupe", []byte(`{"v":2}`))
	if err != nil {
		t.Fatal(err)
	}
	sameBlob("put with parent")
	got, err := newTestGetService(store).Get(ctx, repoDir, "users", "dedupe")
	if err != nil || got.TxHash != second.TxHash || string(got.Payload) != `{"v":2}` {
		t.Fatalf("state read: payload=%s txHash=%s (want %s) err=%v", got.Payload, got.TxHash, second.TxHash, err)
	}

	patched, err := newTestPatchService(store, store, domain.HistoryModeAppend).Patch(ctx, repoDir, "users", "dedupe",
		[]byte(`[{"op":"replace","path":"/v","value":3}]`))
	if err != nil {
		t.Fatal(err)
	}
	streamBlob := mainTreeEntryHash(t, repoDir, streamHeadPath(t, store, repoDir, stream))
	if stateBlob := mainTreeEntryHash(t, repoDir, stateTxPath); stateBlob == streamBlob {
		t.Fatal("patch state should be a materialized snapshot, not the patch tx")
	}
	got, err = newTestGetService(store).Get(ctx, repoDir, "users", "dedupe")
	if err != nil || got.Op != domain.TxOpMerge || string(got.Payload) != `{"v":3}` || got.TxHash == patched.TxHash {
		t.Fatalf("patched state: %+v err=%v", got, err)
	}

	del := doc.NewDeleteService(store, store, txv3.Encoder{}, txv3.Decoder{}, hash.SHA256{},
		platform.RealClock{}, ident.NewULIDGenerator(), domain.StreamLayoutSharded, domain.HistoryModeAppend)
	if _, err := del.Delete(ctx, repoDir, "users", "dedupe"); err != nil {
		t.Fatal(err)
	}
	sameBlob("delete")
	if _, err := newTestGetService(store).Get(ctx, repoDir, "users", "dedupe"); !errors.Is(err, doc.ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}
}
