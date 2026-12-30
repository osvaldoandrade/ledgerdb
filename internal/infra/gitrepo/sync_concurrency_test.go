package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// The tests of this file check that a writer racing fetch/sync in the same
// repository never loses an acknowledged write. The first two tests land a
// write from an independent handle (another process) exactly between the
// fetch/sync decision and its compare-and-swap of main; the stress tests let
// the operations race freely.

// TestFetchFastForwardRacingLocalWrite lands a local write, through an
// independent handle, at the moment Fetch is about to fast-forward main (the
// runtime's beforeMainMove hook): the fast-forward must not drop the write,
// which still reads afterwards, and a later sync carries it to the other
// clone.
func TestFetchFastForwardRacingLocalWrite(t *testing.T) {
	rt := syncTestRequireGit(t)
	simulateIndependentProcesses(t, rt)
	ctx := context.Background()
	_, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}

	var raced string
	rt.hooks.beforeMainMove = func() {
		if raced == "" {
			raced = syncTestPut(t, a, "users", "raced", `{"v":1}`)
		}
	}
	t.Cleanup(func() { rt.hooks.beforeMainMove = nil })

	if err := a.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if raced == "" {
		t.Fatal("fetch did not try to fast-forward")
	}
	if got := charHead(t, a, "raced"); got != raced {
		t.Fatalf("write that raced the fast-forward was lost (head %q)", got)
	}

	rt.hooks.beforeMainMove = nil
	if _, err := a.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync a: %v", err)
	}
	if !syncTestVerifyChains(t, b.repoPath).txs[raced] {
		if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
			t.Fatalf("sync b: %v", err)
		}
	}
	if !syncTestVerifyChains(t, b.repoPath).txs[raced] {
		t.Fatal("raced write did not reach the other clone")
	}
}

// TestSyncReplayRacingLocalWrite lands a local write, through an independent
// handle, just before a sync moves main to its replayed history: the sync
// must notice that main moved, take another pass (Attempts ≥ 2) and publish
// both the replayed and the raced transaction.
func TestSyncReplayRacingLocalWrite(t *testing.T) {
	rt := syncTestRequireGit(t)
	simulateIndependentProcesses(t, rt)
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, StoreOptions{}, domain.HistoryModeAppend)
	syncTestPut(t, b, "users", "from-b", `{"v":1}`)
	if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
		t.Fatalf("sync b: %v", err)
	}
	first := syncTestPut(t, a, "users", "first", `{"v":1}`)

	var raced string
	rt.hooks.beforeMainMove = func() {
		if raced == "" {
			raced = syncTestPut(t, a, "users", "raced", `{"v":1}`)
		}
	}
	t.Cleanup(func() { rt.hooks.beforeMainMove = nil })

	result, err := a.Sync(ctx, domain.SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if raced == "" || result.Attempts < 2 {
		t.Fatalf("expected the racing write to force another pass, got %+v", result)
	}
	report := syncTestVerifyChains(t, remote)
	for _, tx := range []string{first, raced} {
		if !report.txs[tx] {
			t.Fatalf("tx %s missing on the remote", tx)
		}
	}
}

// TestSyncConcurrentWritersKeepEveryAcknowledgedWrite runs the stress inside
// one process (the Go SDK, `serve`): the cached handle serializes writers
// with fetch and sync.
func TestSyncConcurrentWritersKeepEveryAcknowledgedWrite(t *testing.T) {
	rt := syncTestRequireGit(t)
	runConcurrentSyncScenario(t, rt, StoreOptions{})
}

// TestSyncConcurrentIndependentProcessesKeepEveryAcknowledgedWrite runs the
// stress with independent handles per goroutine, which is how separate CLI
// processes race on refs/heads/main.
func TestSyncConcurrentIndependentProcessesKeepEveryAcknowledgedWrite(t *testing.T) {
	rt := syncTestRequireGit(t)
	requireLockfileRefProtocol(t)
	simulateIndependentProcesses(t, rt)
	runConcurrentSyncScenario(t, rt, StoreOptions{})
}

// requireLockfileRefProtocol skips the free-running cross-process stress
// unless PutTx moves main with git's lockfile protocol, the one fetch and
// sync use (objstore.UpdateRef; PutTx goes through its first steps,
// objstore.BeginRefUpdate). Independent processes exclude each other on main only
// when all of them take that lock; otherwise a write can land inside the
// instant in which another process replaces the ref file. The protocol also
// writes a reflog, which is how it is detected here, on a probe repository.
// PutTx has used it since it stopped moving main with go-git's in-place
// compare-and-swap, so the skip does not fire at this commit; the reflog of
// main a write leaves is pinned by
// TestCharacterizationWriteLeavesExactRepository.
//
// Time: O(1) | Space: O(1): one repository and one write.
func requireLockfileRefProtocol(t *testing.T) {
	t.Helper()
	store := syncTestRepo(t, testRuntime, StoreOptions{}, "")
	syncTestPut(t, store, "probe", "p1", `{"v":1}`)
	if _, err := os.Stat(filepath.Join(store.repoPath, "logs", "refs", "heads", "main")); err != nil {
		t.Skip("PutTx does not move refs/heads/main with updateRefCAS; free-running cross-process stress needs a shared ref lock")
	}
}

// syncAckedWrites records every write a scenario had acknowledged: label by
// tx hash, the label naming the repository and the document for the failure
// message. Safe for concurrent use: add takes mu.
type syncAckedWrites struct {
	mu  sync.Mutex
	txs map[string]string
}

// add records the acknowledged write tx under label, holding a.mu.
func (a *syncAckedWrites) add(tx, label string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.txs[tx] = label
}

// syncTestWriteAcked writes tx through store, into the repository it is
// bound to, and retries writes that lost a race on the stream head:
// those were never acknowledged, so retrying them is what a client does. It
// gives up after 21 attempts, or at once on any other error, and returns
// the last result. Safe to call from any goroutine, like syncTestWriteTx.
//
// Time: O(a·w) | Space: O(w), where a ≤ 21 is the number of attempts and w
// the cost of one syncTestWriteTx.
func syncTestWriteAcked(store *Store, tx domain.Transaction) (string, error) {
	for attempt := 0; ; attempt++ {
		hash, err := syncTestWriteTx(store, tx)
		if err == nil || attempt == 20 || !errors.Is(err, domain.ErrHeadChanged) {
			return hash, err
		}
	}
}

// syncTestRetryable reports errors a concurrent sync may legitimately give
// up with; nothing is lost and the next sync continues.
func syncTestRetryable(err error) bool {
	return errors.Is(err, domain.ErrRemoteChanged) ||
		errors.Is(err, storage.ErrReferenceHasChanged) ||
		errors.Is(err, domain.ErrRepoBusy)
}

// runConcurrentSyncScenario runs rounds, with stores of opts writing in the
// append mode, in which b publishes first, so a is behind, and then a write
// on a, a Fetch of a (which wants to fast-forward it) and a Sync of a start
// together. Whatever order they land in, no acknowledged write may be lost:
// after final syncs the three repositories converge, the remote holds every
// acknowledged transaction in valid chains, and git fsck finds every object.
// It owns the three goroutines of a round and waits for them before it
// checks their errors; a sync that gives up with a retryable error is
// allowed.
//
// Time: O(n·s) | Space: O(H), where n is the number of rounds (6), s the
// cost of a round's writes, fetch and syncs, and H the size of the history
// the final checks read.
func runConcurrentSyncScenario(t *testing.T, rt *Runtime, opts StoreOptions) {
	ctx := context.Background()
	remote, a, b := syncTestSeededPair(t, rt, opts, domain.HistoryModeAppend)

	const rounds = 6
	acked := &syncAckedWrites{txs: map[string]string{}}
	for round := 0; round < rounds; round++ {
		bDoc := fmt.Sprintf("b-%d", round)
		bTx, err := syncTestWriteAcked(b, domain.Transaction{
			Collection: "users", DocID: bDoc, Op: domain.TxOpPut,
			Snapshot: []byte(fmt.Sprintf(`{"round":%d}`, round)),
		})
		if err != nil {
			t.Fatalf("round %d: write on b: %v", round, err)
		}
		acked.add(bTx, "b:"+bDoc)
		if _, err := b.Sync(ctx, domain.SyncOptions{}); err != nil {
			t.Fatalf("round %d: sync b: %v", round, err)
		}

		start := make(chan struct{})
		errs := make(chan error, 3)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			// Land the write anywhere from before the fetch completes to
			// after the fast-forward.
			time.Sleep(time.Duration(rand.IntN(80)) * time.Millisecond)
			for _, docID := range []string{fmt.Sprintf("a-%d", round), "a-hot"} {
				tx, err := syncTestWriteAcked(a, domain.Transaction{
					Collection: "users", DocID: docID, Op: domain.TxOpPut,
					Snapshot: []byte(fmt.Sprintf(`{"round":%d}`, round)),
				})
				if err != nil {
					errs <- fmt.Errorf("write %s on a: %w", docID, err)
					return
				}
				acked.add(tx, "a:"+docID)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			if err := a.Fetch(ctx); err != nil {
				errs <- fmt.Errorf("fetch a: %w", err)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			if _, err := a.Sync(ctx, domain.SyncOptions{}); err != nil && !syncTestRetryable(err) {
				errs <- fmt.Errorf("sync a: %w", err)
			}
		}()
		close(start)
		testutil.WaitGroup(t, "the write, the fetch and the sync of the round", &wg)
		close(errs)
		for err := range errs {
			t.Fatalf("round %d: %v", round, err)
		}
	}

	for _, repo := range []*Store{a, b, a} {
		if _, err := repo.Sync(ctx, domain.SyncOptions{}); err != nil {
			t.Fatalf("final sync of %s: %v", repo.repoPath, err)
		}
	}
	tip := syncTestMain(t, remote)
	if syncTestMain(t, a.repoPath) != tip || syncTestMain(t, b.repoPath) != tip {
		t.Fatalf("repositories did not converge: a=%s b=%s remote=%s", syncTestMain(t, a.repoPath), syncTestMain(t, b.repoPath), tip)
	}

	onRemote := syncTestVerifyChains(t, remote)
	for tx, label := range acked.txs {
		if !onRemote.txs[tx] {
			t.Errorf("acknowledged write %s (%s) is missing on the remote", label, tx)
		}
	}
	if got := len(onRemote.chains["users/a-hot"]); got != rounds {
		t.Errorf("a-hot chain has %d txs, want %d", got, rounds)
	}
	for _, repo := range []string{remote, a.repoPath, b.repoPath} {
		if out, err := gitCommand(rt, "-C", repo, "fsck", "--connectivity-only").CombinedOutput(); err != nil {
			t.Errorf("git fsck %s: %v\n%s", repo, err, out)
		}
	}

	// Ref moves made by sync/fetch are in a's reflog; log how often each path
	// ran so a run where nothing raced is visible.
	if reflog, err := os.ReadFile(filepath.Join(a.repoPath, "logs", "refs", "heads", "main")); err == nil {
		t.Logf("a: %d fetch fast-forwards, %d sync fast-forwards, %d replays",
			strings.Count(string(reflog), "ledgerdb fetch: fast-forward"),
			strings.Count(string(reflog), "ledgerdb sync: fast-forward"),
			strings.Count(string(reflog), "ledgerdb sync: replay"))
	}
}

// syncPackTestRepo builds packs holding commits a ledger repository does not have
// yet and publishes them file by file, the way fetches write them; store is
// bound to repo. It belongs to one test and is used from the test's
// goroutine.
type syncPackTestRepo struct {
	t       *testing.T
	store   *Store
	repo    string
	packDir string
	staging string
}

// newSyncPackTestRepo creates a repository holding one document (users/u1)
// and a staging directory for packs; it skips the test when git is missing.
// The store belongs to a runtime of the test's own, whose git has the
// settings of the sync tests (syncTestGitEnv): the repository has no remote,
// so no git starts outside that runtime and gitCommand, and the test may be
// parallel.
//
// Time: O(1) | Space: O(1): one repository and one write.
func newSyncPackTestRepo(t *testing.T) *syncPackTestRepo {
	t.Helper()
	testutil.RequireGitOnPath(t)
	rt := newTestRuntime(t, syncTestGitEnv...)
	store := syncTestRepo(t, rt, StoreOptions{}, "")
	repo := store.repoPath
	syncTestPut(t, store, "users", "u1", `{"v":1}`)
	packDir := filepath.Join(repo, "objects", "pack")
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		t.Fatal(err)
	}
	return &syncPackTestRepo{t: t, store: store, repo: repo, packDir: packDir, staging: t.TempDir()}
}

// newPack returns the name of a staged pack and the commit it holds: the
// history of a new repository with one put of users/docID, packed by git
// pack-objects into the staging directory. The donor repository and git run
// with the runtime of the store. A failure fails the test.
//
// Time: O(1) | Space: O(1): one repository, one write and one git process
// over a history of one commit.
func (p *syncPackTestRepo) newPack(docID string) (string, string) {
	p.t.Helper()
	donor := syncTestRepo(p.t, p.store.rt, p.store.options, "")
	syncTestPut(p.t, donor, "users", docID, `{"v":2}`)
	tip := syncTestMain(p.t, donor.repoPath).String()
	cmd := gitCommand(p.store.rt, "-C", donor.repoPath, "pack-objects", "--revs", filepath.Join(p.staging, "pack"))
	cmd.Stdin = strings.NewReader(tip + "\n")
	out, err := cmd.Output()
	if err != nil {
		p.t.Fatalf("git pack-objects: %v", err)
	}
	return "pack-" + strings.TrimSpace(string(out)), tip
}

// publish copies the staged file name+ext (".idx" or ".pack") into
// objects/pack of the repository, one step of what a fetch does; a failure
// fails the test.
//
// Time: O(s) | Space: O(s), where s is the size of the file.
func (p *syncPackTestRepo) publish(name, ext string) {
	p.t.Helper()
	data, err := os.ReadFile(filepath.Join(p.staging, name+ext))
	if err != nil {
		p.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.packDir, name+ext), data, 0o644); err != nil {
		p.t.Fatal(err)
	}
}

// readCommit looks commit hash up through the cached handle of the store
// (CommitsInRange up to it) and returns the error, nil when it was found.
//
// Time: O(h) | Space: O(h), where h is the number of commits up to hash.
func (p *syncPackTestRepo) readCommit(hash string) error {
	_, err := p.store.CommitsInRange(context.Background(), "", hash)
	return err
}

// TestCachedHandleSeesPackPublishedAfterItsIndex guards the fetch→integrate
// path: go-git writes pack-X.idx before renaming pack-X.pack into place, and
// indexes packs by their .pack files. A cached handle refreshed between the
// two steps must still pick the pack up once the .pack appears; otherwise
// commits fetched by Fetch/Sync stay invisible to every later read in the
// process ("object not found").
func TestCachedHandleSeesPackPublishedAfterItsIndex(t *testing.T) {
	t.Parallel()
	p := newSyncPackTestRepo(t)
	name, tip := p.newPack("u2")

	// The index lands first; a lookup now builds go-git's pack index
	// without the pack (it is not visible yet).
	p.publish(name, ".idx")
	if err := p.readCommit(tip); err == nil {
		t.Fatal("commit visible before its pack was published")
	}
	p.publish(name, ".pack")
	if err := p.readCommit(tip); err != nil {
		t.Fatalf("cached handle never saw the published pack: %v", err)
	}
}

// TestCachedHandleRecoversFromIndexRewrittenDuringReindex: two fetches of the
// same objects produce the same pack name and go-git rewrites the existing
// .idx in place. A reindex that reads it half-written leaves go-git with a
// partial index; the handle must reindex once the rewrite completes even
// though no pack name changed.
func TestCachedHandleRecoversFromIndexRewrittenDuringReindex(t *testing.T) {
	t.Parallel()
	p := newSyncPackTestRepo(t)
	first, firstTip := p.newPack("u2")
	p.publish(first, ".idx")
	p.publish(first, ".pack")
	if err := p.readCommit(firstTip); err != nil {
		t.Fatalf("first pack: %v", err)
	}

	// A rewrite of the first index is in progress while a second pack shows
	// up and triggers a reindex.
	if err := os.Truncate(filepath.Join(p.packDir, first+".idx"), 0); err != nil {
		t.Fatal(err)
	}
	second, secondTip := p.newPack("u3")
	p.publish(second, ".idx")
	p.publish(second, ".pack")
	_ = p.readCommit(firstTip)

	// The rewrite completes: both packs must be readable again. Nothing is
	// waited for in between: the complete index differs from the truncated
	// one in its size, which the stamp of the handle covers, whether or not
	// the clock of the file system has moved on.
	p.publish(first, ".idx")
	for _, tip := range []string{firstTip, secondTip} {
		if err := p.readCommit(tip); err != nil {
			t.Fatalf("cached handle kept a partial pack index: %v", err)
		}
	}
}
