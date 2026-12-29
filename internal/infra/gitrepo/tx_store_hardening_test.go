package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// gitIsolatedEnv keeps the developer's global and system git configuration
// out of a git process: GIT_CONFIG_GLOBAL is the null device and
// GIT_CONFIG_NOSYSTEM is set. Read-only.
var gitIsolatedEnv = []string{"GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1"}

// requireGit skips tests that shell out to the git CLI and isolates them from
// the developer's global/system git configuration. It returns the runtime
// the test works with.
//
// Guarantees: every git that runtime starts, and every git the test runs
// itself with gitCommand, reads neither ~/.gitconfig nor the system file
// (gitIsolatedEnv), so a developer's init.defaultRefFormat, signing or
// template settings cannot change what git writes. The environment of the
// test process is not touched, so the test may call t.Parallel.
// Requires: the test makes its stores, maintainers and clones from the
// runtime returned (those of testRuntime run git in the environment of the
// process), and no git process of the test starts any other way. A test
// that reaches a local remote through go-git, which starts git's
// upload-pack and receive-pack itself, calls requireGitInEnv.
// Why apart from requireGitOnPath: folding the two together would change
// the environment of the tests that use the other one.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH,
// which exec.LookPath searches.
func requireGit(tb testing.TB) *Runtime {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
	return newTestRuntime(tb, gitIsolatedEnv...)
}

// requireGitInEnv is requireGit for the tests in which a git process starts
// outside the runner (go-git's own upload-pack and receive-pack for a local
// remote): it sets gitIsolatedEnv in the environment of the test process
// (processGitEnv), where every git process of the test reads it, whoever
// starts it, and returns a runtime of the test's own.
//
// Requires: a test that does not call t.Parallel (tb.Setenv panics there).
//
// Time: O(p) | Space: O(1), as for requireGit.
func requireGitInEnv(tb testing.TB) *Runtime {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
	processGitEnv(tb, gitIsolatedEnv...)
	return newTestRuntime(tb)
}

// requireGitOnPath skips the test when the git binary is not on PATH, and
// changes nothing else: unlike requireGit it leaves the environment alone,
// so the git these tests run reads the developer's configuration as it
// always did.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH,
// which exec.LookPath searches.
func requireGitOnPath(tb testing.TB) {
	tb.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		tb.Skip("git binary not available")
	}
}

// gitFsck fails the test when git reports a broken or corrupt repository.
//
// It runs `git -C repoDir fsck --no-dangling` followed by args (--full,
// --strict, --connectivity-only, ...), as gitCommand runs git for rt:
// dangling objects, which writes and compactions leave until gc prunes
// them, are not reported.
// Requires: git on PATH (the caller ran requireGit or requireGitOnPath).
// Fails the test with t.Fatalf, showing git's output, when git exits with an
// error.
//
// Time: O(R) | Space: O(1), plus git's, where R is the size of the objects
// git checks: every object with --full, the reachable ones otherwise.
func gitFsck(tb testing.TB, rt *Runtime, repoDir string, args ...string) {
	tb.Helper()
	cmdArgs := append([]string{"-C", repoDir, "fsck", "--no-dangling"}, args...)
	out, err := gitCommand(rt, cmdArgs...).CombinedOutput()
	if err != nil {
		tb.Fatalf("git fsck %v failed: %v\n%s", args, err, out)
	}
}

// countMainCommits returns the number of commits on the first-parent chain
// of refs/heads/main, read through the handle rt caches, so it sees what
// every store of rt wrote. Each write of the ledger adds one commit there,
// so it counts writes.
//
// Requires: main exists; the test fails with t.Fatalf otherwise, or when a
// commit cannot be read.
//
// Time: O(p·log p + c) | Space: O(p), where p is the number of files in
// objects/pack (acquireRepo lists them) and c the number of commits.
func countMainCommits(tb testing.TB, rt *Runtime, repoDir string) int {
	tb.Helper()
	repo, release, err := rt.acquireRepo(repoDir)
	if err != nil {
		tb.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	ref, err := repo.Reference(plumbing.ReferenceName(mainRefName), true)
	if err != nil {
		tb.Fatalf("read main: %v", err)
	}
	count := 0
	for hash := ref.Hash(); !hash.IsZero(); {
		commit, err := repo.CommitObject(hash)
		if err != nil {
			tb.Fatalf("read commit %s: %v", hash, err)
		}
		count++
		hash = plumbing.ZeroHash
		if len(commit.ParentHashes) > 0 {
			hash = commit.ParentHashes[0]
		}
	}
	return count
}

// TestPutTxConcurrentFirstWritesLoseNothing reproduces the first-write race:
// with no refs/heads/main every writer used to set the ref without any
// compare-and-swap, so concurrent first writes silently replaced each other.
//
// Eight writers, each as a process of its own (simulateIndependentProcesses),
// write a new document each into a repository without main: a writer may
// lose with domain.ErrHeadChanged, but every acknowledged write must stay
// readable, and main must hold exactly one commit per acknowledged write.
func TestPutTxConcurrentFirstWritesLoseNothing(t *testing.T) {
	simulateIndependentProcesses(t, testRuntime)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}

	const writers = 8
	type outcome struct {
		stream string
		hash   string
		err    error
	}
	outcomes := make([]outcome, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tx := domain.Transaction{
				TxID:       fmt.Sprintf("01HFIRST%d", i),
				Timestamp:  int64(i + 1),
				Collection: "users",
				DocID:      fmt.Sprintf("doc%d", i),
				Op:         domain.TxOpPut,
				Snapshot:   []byte(fmt.Sprintf(`{"n":%d}`, i)),
			}
			stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
			write := buildTxWrite(t, stream, tx)
			<-start
			_, err := store.PutTx(ctx, write)
			outcomes[i] = outcome{stream: stream, hash: write.TxHash, err: err}
		}(i)
	}
	close(start)
	wg.Wait()

	acknowledged := 0
	for i, o := range outcomes {
		if o.err != nil {
			if !errors.Is(o.err, domain.ErrHeadChanged) {
				t.Fatalf("writer %d: unexpected error: %v", i, o.err)
			}
			continue
		}
		acknowledged++
		head, err := store.LoadStreamHead(ctx, o.stream)
		if err != nil {
			t.Fatalf("LoadStreamHead: %v", err)
		}
		if head != o.hash {
			t.Errorf("writer %d: acknowledged write lost (head %q, want %q)", i, head, o.hash)
		}
	}
	if acknowledged == 0 {
		t.Fatal("expected at least one acknowledged write")
	}
	// Exactly one commit wins each CAS round: the history is a single chain
	// with one commit per acknowledged write.
	if got := countMainCommits(t, testRuntime, repoDir); got != acknowledged {
		t.Fatalf("expected %d commits on main, got %d", acknowledged, got)
	}
}

// TestPutTxGCDuringWriteKeepsObjects reproduces the gc race: `git gc
// --prune=now` used to run without coordination, deleting the loose objects of
// an in-flight write right before the write pointed refs/heads/main at them.
//
// The write is parked right before it moves main (the beforeRefUpdate hook)
// while gc starts: gc must wait for the writer's shared lock, and once the
// write resumes both succeed, the repository is connected and the new
// document reads back.
func TestPutTxGCDuringWriteKeepsObjects(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HGCBASE", Timestamp: 1, Collection: "users", DocID: "base",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})

	reached := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	rt.hooks.beforeRefUpdate = func() {
		once.Do(func() {
			close(reached)
			<-resume
		})
	}
	t.Cleanup(func() { rt.hooks.beforeRefUpdate = nil })

	tx := domain.Transaction{
		TxID: "01HGCWRITE", Timestamp: 2, Collection: "users", DocID: "inflight",
		Op: domain.TxOpPut, Snapshot: []byte(`{"b":2}`),
	}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	write := buildTxWrite(t, stream, tx)
	writeDone := make(chan error, 1)
	go func() {
		_, err := store.PutTx(ctx, write)
		writeDone <- err
	}()

	select {
	case <-reached:
	case err := <-writeDone:
		t.Fatalf("write finished before the hook: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("write never reached the ref update")
	}

	gcDone := make(chan error, 1)
	go func() { gcDone <- store.RunGC(ctx, "now") }()
	// An uncoordinated gc finishes (and prunes) while the writer is parked;
	// with the repository lock it must wait for the writer instead.
	select {
	case err := <-gcDone:
		gcDone <- err
	case <-time.After(750 * time.Millisecond):
	}
	close(resume)

	if err := <-writeDone; err != nil {
		t.Fatalf("PutTx returned error: %v", err)
	}
	if err := <-gcDone; err != nil {
		t.Fatalf("RunGC returned error: %v", err)
	}
	gitFsck(t, rt, repoDir, "--connectivity-only")
	head, err := store.LoadStreamHead(ctx, stream)
	if err != nil || head != write.TxHash {
		t.Fatalf("in-flight write not readable after gc: head=%q err=%v", head, err)
	}
}

// TestPutTxGCStressNeverBreaksConnectivity runs gc with --prune=now in a loop
// while writers commit, then checks that nothing reachable is missing.
//
// Three writers, each as a process of its own, make 15 writes each; a write
// may lose with domain.ErrHeadChanged, but no write and no gc may fail
// otherwise. Skipped under -short.
func TestPutTxGCStressNeverBreaksConnectivity(t *testing.T) {
	if testing.Short() {
		t.Skip("gc stress skipped under -short")
	}
	t.Parallel()
	rt := requireGit(t)
	simulateIndependentProcesses(t, rt)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}

	stop := make(chan struct{})
	gcErr := make(chan error, 1)
	go func() {
		defer close(gcErr)
		for {
			// Pause between runs: the repository lock is not fair, and a gc
			// loop without gaps would starve the writers (not a real pattern).
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			if err := store.RunGC(ctx, "now"); err != nil {
				gcErr <- err
				return
			}
		}
	}()

	const writers, writes = 3, 15
	var wg sync.WaitGroup
	errs := make(chan error, writers*writes)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < writes; i++ {
				tx := domain.Transaction{
					TxID: fmt.Sprintf("01HGCS%d-%d", w, i), Timestamp: int64(w*1000 + i + 1),
					Collection: "stress", DocID: fmt.Sprintf("w%d-%d", w, i),
					Op: domain.TxOpPut, Snapshot: []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, w, i)),
				}
				stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
				if _, err := store.PutTx(ctx, buildTxWrite(t, stream, tx)); err != nil &&
					!errors.Is(err, domain.ErrHeadChanged) {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	if err, ok := <-gcErr; ok && err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	close(errs)
	for err := range errs {
		t.Fatalf("PutTx: %v", err)
	}
	gitFsck(t, rt, repoDir, "--connectivity-only")
}

// barrierWriteStore parks every PutTx until `parties` writers arrived, so
// concurrent read-modify-write cycles are forced to interleave.
//
// It stands for the doc.WriteStore of the use cases; every other method is
// the wrapped store's. Each writer has read the document before it reaches
// the barrier, so all of them write on the same head.
// Concurrency: safe for concurrent use: mu guards arrived, and release is
// closed once, by the writer that arrives last. Fewer than parties writers
// wait until their context ends.
type barrierWriteStore struct {
	*Store
	mu      sync.Mutex
	arrived int
	parties int
	release chan struct{}
}

// newBarrierWriteStore returns a barrierWriteStore over store that lets its
// writers through once parties of them called PutTx.
func newBarrierWriteStore(store *Store, parties int) *barrierWriteStore {
	return &barrierWriteStore{Store: store, parties: parties, release: make(chan struct{})}
}

// PutTx waits at the barrier, then writes through the wrapped store.
//
// Errors: ctx.Err() when ctx ends before the barrier opens; the store's
// errors otherwise.
// Concurrency: takes b.mu to count the arrival, never while it waits.
//
// Time: O(1) | Space: O(1), plus the wait and the cost of Store.PutTx.
func (b *barrierWriteStore) PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error) {
	b.mu.Lock()
	b.arrived++
	if b.arrived == b.parties {
		close(b.release)
	}
	b.mu.Unlock()
	select {
	case <-b.release:
	case <-ctx.Done():
		return chain.PutResult{}, ctx.Err()
	}
	return b.Store.PutTx(ctx, write)
}

// newTestPatchService returns the patch use case bound to the repository at
// repoPath, wired with the real codecs (canonical JSON, TxV3, JSON Patch,
// SHA-256), the wall clock and a ULID generator of its own, in the sharded
// layout and the given history mode, which its writes carry to the store,
// over the given stores, which are bound to the same repository: what the
// CLI runs, with stores a test may wrap.
//
// Concurrency: the service is safe for concurrent use whenever its stores
// are (its codecs, the clock and the ULID generator are).
func newTestPatchService(repoPath string, write doc.WriteStore, read doc.ReadStore, mode domain.HistoryMode) *doc.PatchService {
	codecs := chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{},
		Patcher: jsonpatch.Patcher{}, Hasher: hash.SHA256{}, Clock: platform.RealClock{}, IDs: ident.NewULIDGenerator(),
	}
	return doc.NewPatchService(repoPath, doc.Ports{Read: read, Write: write}, codecs, domain.StreamLayoutSharded, mode, doc.Options{})
}

// newTestPutService returns the put use case bound to repoPath and wired
// like newTestPatchService, over write. It is safe for concurrent use, like
// newTestPatchService.
func newTestPutService(repoPath string, write doc.WriteStore, mode domain.HistoryMode) *doc.PutService {
	codecs := chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Hasher: hash.SHA256{},
		Clock: platform.RealClock{}, IDs: ident.NewULIDGenerator(),
	}
	return doc.NewPutService(repoPath, doc.Ports{Write: write}, codecs, domain.StreamLayoutSharded, mode, doc.Options{})
}

// newTestDeleteService returns the delete use case bound to repoPath and
// wired like newTestPatchService, over write and read. It is safe for
// concurrent use, like newTestPatchService.
func newTestDeleteService(repoPath string, write doc.WriteStore, read doc.ReadStore, mode domain.HistoryMode) *doc.DeleteService {
	codecs := chain.Codecs{
		Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{}, Hasher: hash.SHA256{},
		Clock: platform.RealClock{}, IDs: ident.NewULIDGenerator(),
	}
	return doc.NewDeleteService(repoPath, doc.Ports{Read: read, Write: write}, codecs, domain.StreamLayoutSharded, mode)
}

// newTestGetService returns the get use case bound to repoPath with the real
// decoders over read, in the sharded layout. Its codecs keep no state, so it
// is safe for concurrent use whenever read is (a Store is).
func newTestGetService(repoPath string, read doc.ReadStore) *doc.GetService {
	codecs := chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}}
	return doc.NewGetService(repoPath, doc.Ports{Read: read}, codecs, domain.StreamLayoutSharded)
}

// TestAmendConcurrentPatchesOneGetsHeadChanged reproduces the amend-mode lost
// update: two patches based on the same head both used to succeed, the second
// silently discarding the first.
func TestAmendConcurrentPatchesOneGetsHeadChanged(t *testing.T) {
	for _, independent := range []bool{false, true} {
		t.Run(fmt.Sprintf("independentProcesses=%v", independent), func(t *testing.T) {
			if independent {
				simulateIndependentProcesses(t, testRuntime)
			}
			ctx := context.Background()
			repoDir := t.TempDir()
			// Every write is in the amend mode: the services below carry it
			// to the store in each write.
			store := NewStore(repoDir)
			if err := store.Init(ctx); err != nil {
				t.Fatalf("Init returned error: %v", err)
			}
			if _, err := newTestPutService(repoDir, store, domain.HistoryModeAmend).Put(ctx, "users", "u1", []byte(`{"a":0,"b":0}`)); err != nil {
				t.Fatalf("Put returned error: %v", err)
			}

			barrier := newBarrierWriteStore(store, 2)
			patches := []string{
				`[{"op":"replace","path":"/a","value":1}]`,
				`[{"op":"replace","path":"/b","value":2}]`,
			}
			errs := make([]error, len(patches))
			var wg sync.WaitGroup
			for i, patch := range patches {
				wg.Add(1)
				go func(i int, patch string) {
					defer wg.Done()
					// One service per writer: like separate CLI invocations.
					patcher := newTestPatchService(repoDir, barrier, store, domain.HistoryModeAmend)
					_, errs[i] = patcher.Patch(ctx, "users", "u1", []byte(patch))
				}(i, patch)
			}
			wg.Wait()

			winner := -1
			for i, err := range errs {
				switch {
				case err == nil:
					if winner != -1 {
						t.Fatalf("both concurrent patches succeeded: lost update")
					}
					winner = i
				case errors.Is(err, domain.ErrHeadChanged):
				default:
					t.Fatalf("patch %d: unexpected error: %v", i, err)
				}
			}
			if winner == -1 {
				t.Fatal("expected one patch to succeed")
			}
			got, err := newTestGetService(repoDir, store).Get(ctx, "users", "u1")
			if err != nil {
				t.Fatalf("Get returned error: %v", err)
			}
			want := []string{`{"a":1,"b":0}`, `{"a":0,"b":2}`}[winner]
			if string(got.Payload) != want {
				t.Fatalf("document = %s, want %s", got.Payload, want)
			}
		})
	}
}

// TestPutTxRefusesToRestartHistoryOverEmptyRef covers repositories damaged by
// the old non-atomic ref write: an empty refs/heads/main must not be mistaken
// for a fresh repository (that would orphan the whole history).
func TestPutTxRefusesToRestartHistoryOverEmptyRef(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HTORN1", Timestamp: 1, Collection: "users", DocID: "kept",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	refPath := filepath.Join(repoDir, "refs", "heads", "main")
	if err := os.WriteFile(refPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	tx := domain.Transaction{
		TxID: "01HTORN2", Timestamp: 2, Collection: "users", DocID: "new",
		Op: domain.TxOpPut, Snapshot: []byte(`{"b":1}`),
	}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	_, err := store.PutTx(ctx, buildTxWrite(t, stream, tx))
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected an error about the empty ref, got %v", err)
	}
	if data, _ := os.ReadFile(refPath); len(data) != 0 {
		t.Fatalf("empty ref was overwritten with %q", data)
	}
}
