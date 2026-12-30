package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestAcquireRepoReusesHandleAndSerializes checks the handle cache: two
// spellings of one path (with and without a trailing separator), each
// resolved as a driver resolves it (charAbs: the cache keys on the path it
// is given), get the same handle, and 16 writers that write through one
// store at once all succeed, because the handle puts them in line instead of
// letting them race on main until they run out of compare-and-swap attempts.
func TestAcquireRepoReusesHandleAndSerializes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	first, release, err := testRuntime.acquireRepo(repoDir)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	release()
	second, release2, err := testRuntime.acquireRepo(charAbs(t, repoDir+"/"))
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	release2()
	if first != second {
		t.Fatal("expected the cached handle to be reused for the same path")
	}

	// Concurrent writers in one process are serialized by the handle and must
	// all succeed without exhausting the CAS loop.
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tx := domain.Transaction{
				TxID:       fmt.Sprintf("01HCACHE%02d", i),
				Timestamp:  int64(i + 1),
				Collection: "cache",
				DocID:      fmt.Sprintf("doc%02d", i),
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"v":1}`),
			}
			txBytes, err := txv3.Encode(tx)
			if err != nil {
				errs <- err
				return
			}
			_, err = store.PutTx(ctx, chain.TxWrite{
				StreamPath: domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID),
				TxBytes:    txBytes,
				TxHash:     hash.SHA256{}.SumHex(txBytes),
				Tx:         tx,
			})
			errs <- err
		}(i)
	}
	testutil.WaitGroup(t, "the writers of one process", &wg)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent PutTx: %v", err)
		}
	}

	streams, err := store.ListDocStreams(ctx)
	if err != nil {
		t.Fatalf("ListDocStreams: %v", err)
	}
	if len(streams) != 16 {
		t.Fatalf("expected 16 streams, got %d", len(streams))
	}
}

// TestAcquireRepoSeesExternalRepack checks that a warm cached handle sees a
// repack another process made: once `git repack -a -d` and `git
// prune-packed` moved the loose objects into a pack the handle has not
// indexed, the next read still returns the transaction, because acquireRepo
// reloads the pack indexes when the pack files changed. Long-lived processes
// keep their handles across a user's git gc.
func TestAcquireRepoSeesExternalRepack(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	_, _, txBytes := writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HREPACK1", Timestamp: 1, Collection: "c", DocID: "d1",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	// Warm the cache, then repack from another process: loose objects move
	// into a new pack the cached handle has not indexed yet.
	if _, err := store.LoadHeadTx(ctx, domain.StreamPath(domain.StreamLayoutSharded, "c", "d1")); err != nil {
		t.Fatalf("LoadHeadTx: %v", err)
	}
	if out, err := exec.Command("git", "-C", repoDir, "repack", "-a", "-d", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git repack: %v: %s", err, out)
	}
	if out, err := exec.Command("git", "-C", repoDir, "prune-packed").CombinedOutput(); err != nil {
		t.Fatalf("git prune-packed: %v: %s", err, out)
	}
	blob, err := store.LoadHeadTx(ctx, domain.StreamPath(domain.StreamLayoutSharded, "c", "d1"))
	if err != nil {
		t.Fatalf("LoadHeadTx after repack: %v", err)
	}
	if string(blob.Bytes) != string(txBytes) {
		t.Fatal("unexpected bytes after repack")
	}
}

// TestCachedHandleSurvivesRepackMidOperation covers the window acquireRepo
// cannot see: the handle is already acquired (pack indexes loaded) when
// another process repacks and deletes the loose copies.
func TestCachedHandleSurvivesRepackMidOperation(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	// One packed object so go-git loads (and caches) the pack indexes.
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HMIDOP01", Timestamp: 1, Collection: "c", DocID: "d1",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	if out, err := exec.Command("git", "-C", repoDir, "repack", "-a", "-d", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git repack: %v: %s", err, out)
	}
	// A second write leaves new loose objects that the warm handle reads.
	_, _, txBytes := writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HMIDOP02", Timestamp: 2, Collection: "c", DocID: "d2",
		Op: domain.TxOpPut, Snapshot: []byte(`{"b":2}`),
	})

	repo, release, err := testRuntime.acquireRepo(repoDir)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	_, tree, err := loadMain(repo) // loads pack indexes into the handle
	if err != nil {
		t.Fatalf("loadMain: %v", err)
	}
	streamPath := domain.StreamPath(domain.StreamLayoutSharded, "c", "d2")
	head, err := readTreeFile(tree, normalizeTreePath(streamPath)+"/HEAD")
	if err != nil {
		t.Fatalf("read HEAD: %v", err)
	}

	// Another process packs everything and removes the loose copies while the
	// handle is held.
	if out, err := exec.Command("git", "-C", repoDir, "repack", "-a", "-d", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git repack: %v: %s", err, out)
	}
	if out, err := exec.Command("git", "-C", repoDir, "prune-packed").CombinedOutput(); err != nil {
		t.Fatalf("git prune-packed: %v: %s", err, out)
	}

	got, err := readTreeFile(tree, normalizeTreePath(streamPath)+"/"+strings.TrimSpace(string(head)))
	if err != nil {
		t.Fatalf("read tx after concurrent repack: %v", err)
	}
	if string(got) != string(txBytes) {
		t.Fatal("unexpected tx bytes after concurrent repack")
	}
}

// TestAcquireRepoNamesAMissingRepositoryOnce: acquireRepo wrapped the error of
// objstore.OpenStableRepo in the prefix that error already had, so every read and
// write on a path that is not a repository said "open git repo: open git
// repo: repository does not exist".
func TestAcquireRepoNamesAMissingRepositoryOnce(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	for _, disabled := range []bool{false, true} {
		previous := testRuntime.hooks.uncached
		testRuntime.hooks.uncached = disabled
		_, _, err := testRuntime.acquireRepo(missing)
		testRuntime.hooks.uncached = previous
		if !errors.Is(err, git.ErrRepositoryNotExists) {
			t.Fatalf("cache disabled=%v: got %v, want git.ErrRepositoryNotExists", disabled, err)
		}
		if got, want := err.Error(), "open git repo: repository does not exist"; got != want {
			t.Fatalf("cache disabled=%v: message %q, want %q", disabled, got, want)
		}
	}
}
