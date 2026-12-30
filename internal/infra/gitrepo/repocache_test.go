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
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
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

// TestHandleWaitEndsWithItsContext checks that an operation that waits for
// the handle of a repository gives up when its context ends: while another
// operation holds the handle, a read with a deadline returns the context's
// error, where it used to wait for the handle whatever the deadline said;
// and the handle serves the next read as before.
func TestHandleWaitEndsWithItsContext(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	state := domain.StatePath(domain.StreamLayoutSharded, "users", "a")
	_, release, err := rt.acquireRepo(repo)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	reads := map[string]func() error{
		"LoadHeadTx":    func() error { _, err := store.LoadHeadTx(ctx, state); return err },
		"LoadStreamTxs": func() error { _, err := store.LoadStreamTxs(ctx, state); return err },
		"ListDocStreams": func() error {
			_, err := store.ListDocStreams(ctx)
			return err
		},
		"ScanStreams": func() error {
			_, err := store.ScanStreams(ctx, integrityapp.ScanOptions{}, func(integrityapp.StreamData) error { return nil })
			return err
		},
		"LoadStatus": func() error { _, err := store.LoadStatus(ctx); return err },
	}
	failed := make(chan error, len(reads))
	for name, read := range reads {
		go func() {
			if err := read(); !errors.Is(err, context.DeadlineExceeded) {
				failed <- fmt.Errorf("%s while the handle is held: %w; want the deadline of its context", name, err)
				return
			}
			failed <- nil
		}()
	}
	for range reads {
		if err := testutil.Receive(t, "a read that waits for a held handle", failed); err != nil {
			t.Error(err)
		}
	}
	release()

	if blob, err := store.LoadHeadTx(context.Background(), state); err != nil || len(blob.Bytes) == 0 {
		t.Fatalf("LoadHeadTx after the handle was released = %d bytes, %v", len(blob.Bytes), err)
	}
	key, _ := repoCacheKey(repo)
	if waiting := rt.handles.byPath[key].waiters.Load(); waiting != 0 {
		t.Fatalf("%d operations still count as waiting for the handle", waiting)
	}
}

// TestHandleServesOneOperationAtATime is the handle under load: readers
// with and without deadlines, an operation that yields and one that empties
// the handle take it in turn, and the counter only its holder touches shows
// that no two ever held it at once; nobody is left waiting. Run under
// -race, it is the check of take, release and yield beside each other.
func TestHandleServesOneOperationAtATime(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	_, repo := charRepoWithDocs(t, rt, "a")
	const workers, rounds = 8, 200
	inside, taken := 0, 0 // guarded by the handle
	var all sync.WaitGroup
	for w := range workers {
		all.Add(1)
		go func() {
			defer all.Done()
			for i := range rounds {
				ctx, cancel := context.WithCancel(context.Background())
				if (w+i)%5 == 0 {
					cancel() // an operation whose context ended takes the handle only when it is free
				}
				h, err := rt.take(ctx, repo)
				cancel()
				if err != nil {
					continue
				}
				inside++
				if inside != 1 {
					t.Errorf("%d operations hold the handle at once", inside)
				}
				taken++
				if w == 0 {
					inside--
					h.yield()
					inside++
				}
				inside--
				h.release()
				if w == 1 && i%50 == 0 {
					rt.invalidateRepo(repo)
				}
			}
		}()
	}
	testutil.WaitGroup(t, "the operations that share one handle", &all)
	h, err := rt.take(context.Background(), repo)
	if err != nil {
		t.Fatal(err)
	}
	defer h.release()
	if taken < workers*rounds*3/5 || h.waiters.Load() != 0 {
		t.Fatalf("%d operations took the handle and %d still wait; every one with a live context takes it", taken, h.waiters.Load())
	}
}

// TestHandleCacheIsBounded checks what a process that works on many
// repositories keeps: past maxCachedHandles, the handles nobody took for
// handleIdleGrace are closed and dropped when another repository is opened,
// and opened again when they are next used, where every handle used to stay
// cached, with its pack files open, until the process ended. A handle that
// was taken lately, or is held, stays, however many there are.
func TestHandleCacheIsBounded(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	ctx := context.Background()
	root := t.TempDir()
	repos := make([]string, maxCachedHandles+3)
	open := func(i int) {
		t.Helper()
		if _, err := rt.NewStore(repos[i], StoreOptions{}).ListDocStreams(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for i := range repos {
		repos[i] = filepath.Join(root, fmt.Sprintf("r%02d", i))
		if err := rt.NewStore(repos[i], StoreOptions{}).Init(ctx); err != nil {
			t.Fatal(err)
		}
	}
	cached := func(i int) *repoHandle {
		key, _ := repoCacheKey(repos[i])
		rt.handles.Lock()
		defer rt.handles.Unlock()
		return rt.handles.byPath[key]
	}
	count := func() int {
		rt.handles.Lock()
		defer rt.handles.Unlock()
		return len(rt.handles.byPath)
	}
	// age makes every cached handle look as dropIdleHandles would find it
	// handleIdleGrace after it last looked: seen then, with the takes it
	// has now.
	age := func() {
		rt.handles.Lock()
		defer rt.handles.Unlock()
		for _, h := range rt.handles.byPath {
			h.seen, h.seenAt = h.takes, time.Now().Add(-handleIdleGrace)
		}
	}

	last := len(repos) - 1
	for i := range repos[:last] {
		open(i)
	}
	if n := count(); n != last {
		t.Fatalf("%d handles cached after %d repositories were used within the grace, want all of them", n, last)
	}
	idle, held := cached(1), cached(0)
	if err := held.mu.LockContext(ctx); err != nil { // in use: never dropped, however old
		t.Fatal(err)
	}
	age()
	open(2) // taken since: not idle
	open(last)
	held.mu.Unlock()
	if n := count(); n != 3 || cached(0) != held || cached(2) == nil || cached(last) == nil {
		t.Fatalf("%d handles cached after the idle ones were dropped; want the one in use, the one taken since and the one just opened", n)
	}
	if cached(1) != nil || idle.repo != nil {
		t.Fatalf("an idle handle is still cached: %v, or still open: %v", cached(1) != nil, idle.repo != nil)
	}

	// A dropped repository is opened again.
	store := rt.NewStore(repos[1], StoreOptions{Durability: domain.DurabilityRelaxed})
	written := charPut(t, store, "a", 1)
	if got := charHead(t, store, "a"); got != written || cached(1) == nil {
		t.Fatalf("after a write to a dropped repository: head %q, want %q; its handle is cached: %v", got, written, cached(1) != nil)
	}
}

// TestScanLetsOtherOperationsInBetweenStreams checks that a scan of the
// streams no longer keeps the handle from its first stream to its last: a
// read that arrives while the scan works on one stream is served before the
// scan goes on to the next, where it used to wait for the whole scan. On
// Windows the scan keeps the handle, and the read is served after it.
func TestScanLetsOtherOperationsInBetweenStreams(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a", "b", "c")
	ctx := context.Background()
	state := domain.StatePath(domain.StreamLayoutSharded, "users", "a")
	key, _ := repoCacheKey(repo)

	read := make(chan error, 1)
	seen, servedAt := 0, -1
	_, err := store.ScanStreams(ctx, integrityapp.ScanOptions{}, func(integrityapp.StreamData) error {
		seen++
		switch {
		case seen == 1:
			go func() {
				_, err := store.LoadHeadTx(ctx, state)
				read <- err
			}()
			// The read counts as waiting before the scan goes on.
			testutil.WaitFor(t, "the read to wait for the handle the scan holds", func() bool {
				return rt.handles.byPath[key].waiters.Load() == 1
			})
		case seen == 2 && !handleAcrossGit:
			if err := testutil.Receive(t, "the read the scan let in after its first stream", read); err != nil {
				return err
			}
			servedAt = seen
		}
		return nil
	})
	if err != nil || seen != 3 {
		t.Fatalf("ScanStreams visited %d streams: %v", seen, err)
	}
	if handleAcrossGit {
		if err := testutil.Receive(t, "the read after the scan", read); err != nil {
			t.Fatal(err)
		}
		return
	}
	if servedAt != 2 {
		t.Fatalf("the read was served at stream %d of the scan, want before the second", servedAt)
	}
}
