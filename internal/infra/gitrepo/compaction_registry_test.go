package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// returnsWithin reports whether wait returns within limit; it leaves the
// goroutine of a wait that did not behind, for the test to release.
func returnsWithin(limit time.Duration, wait func()) bool {
	done := make(chan struct{})
	go func() {
		wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(limit):
		return false
	}
}

// compactionRepo returns a repository of rt with enough small packs to be one
// write short of a compaction, the store that wrote it (relaxed durability)
// and its path.
func compactionRepo(t *testing.T, rt *Runtime) (*Store, string) {
	t.Helper()
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, context.Background(), store, objstore.CompactTriggerPacks-1, "seed")
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n != objstore.CompactTriggerPacks-1 {
		t.Fatalf("%d packs after %d writes without a compaction", n, objstore.CompactTriggerPacks-1)
	}
	return store, repo
}

// holdRemovals makes the compaction of rt stop at the first pack file it
// deletes until the function returned is called (it may be called twice),
// and returns a channel that is closed when a compaction got there.
func holdRemovals(t *testing.T, rt *Runtime) (reached <-chan struct{}, release func()) {
	t.Helper()
	held, let := make(chan struct{}), make(chan struct{})
	var first, once sync.Once
	rt.hooks.removePackFile = func(string) error {
		first.Do(func() { close(held) })
		<-let
		return nil
	}
	release = func() { once.Do(func() { close(let) }) }
	t.Cleanup(release)
	return held, release
}

// TestWaitsForCompactionsWhileWritesScheduleThem is the misuse the review
// reported: writes of a process in background mode schedule compactions,
// each from an empty registry, while another goroutine waits for them
// (Client.Close of the SDK, Runtime.Close). The registry counted its
// goroutines with a sync.WaitGroup, which forbids an Add from zero while a
// Wait runs: four writers and one waiter gave "sync: WaitGroup is reused
// before previous Wait has returned", a panic of the host process. Every
// wait must return, and nothing may run when the last one has.
func TestWaitsForCompactionsWhileWritesScheduleThem(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	const schedulers, rounds = 4, 2000
	var scheduling sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < schedulers; i++ {
		scheduling.Add(1)
		go func() {
			defer scheduling.Done()
			for j := 0; j < rounds; j++ {
				rt.scheduleCompaction(repo, repo, false)
			}
		}()
	}
	var waiting sync.WaitGroup
	for _, wait := range []func(){rt.WaitBackgroundCompaction, store.WaitCompaction, rt.WaitBackgroundCompaction} {
		waiting.Add(1)
		go func() {
			defer waiting.Done()
			for {
				select {
				case <-stop:
					return
				default:
					wait()
				}
			}
		}()
	}
	testutil.WaitGroup(t, "the goroutines that schedule compactions", &scheduling)
	close(stop)
	testutil.WaitGroup(t, "the goroutines that wait for the compactions", &waiting)
	rt.WaitBackgroundCompaction()
	rt.compactions.Lock()
	running := len(rt.compactions.running)
	rt.compactions.Unlock()
	if running != 0 {
		t.Fatalf("%d compactions still registered after the wait", running)
	}
}

// TestWaitCompactionWaitsForItsRepositoryOnly holds the compaction of one
// repository in the middle and checks who waits for it: a store of that
// repository and the runtime do, a store of another repository of the same
// runtime does not. Client.Close of the SDK used to wait for the
// compactions of every client of the process, which the writes of the
// others keep scheduling.
func TestWaitCompactionWaitsForItsRepositoryOnly(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	busy, busyRepo := compactionRepo(t, rt)
	other := rt.NewStore(t.TempDir(), StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := other.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	reached, release := holdRemovals(t, rt)
	rt.SetBackgroundCompaction(true)
	// One write, the one that makes the compaction due: on Windows a
	// compaction deletes under the handle of its repository, so nothing
	// more can be written to it while this one is held.
	writeDocs(t, context.Background(), busy, 1, "more")
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("no compaction started for the repository that is due")
	}

	if !returnsWithin(10*time.Second, other.WaitCompaction) {
		t.Fatal("a store waited for the compaction of another repository")
	}
	// A second store of the same path has the same key.
	same := rt.NewStore(busyRepo, StoreOptions{})
	for name, wait := range map[string]func(){"its store": busy.WaitCompaction, "a second store of it": same.WaitCompaction, "the runtime": rt.WaitBackgroundCompaction} {
		if returnsWithin(200*time.Millisecond, wait) {
			t.Fatalf("%s did not wait for the compaction in flight", name)
		}
	}
	release()
	if !returnsWithin(30*time.Second, func() { busy.WaitCompaction(); rt.WaitBackgroundCompaction() }) {
		t.Fatal("the waits did not return once the compaction ended")
	}
	if n := len(gittest.PackFilesIn(t, busyRepo, "pack-*.pack")); n >= objstore.CompactTriggerPacks {
		t.Fatalf("%d packs: the compaction that was held did not merge", n)
	}
}

// TestCloseStopsCompactionsAndTheRuntimeCompactsAgain checks the context the
// runtime owns: Close cancels the one its compaction goroutines run under,
// and the next goroutine gets a new one, so that a runtime that was closed
// still compacts. A merge under a context that has ended stops, removes its
// temporary file and leaves every pack.
func TestCloseStopsCompactionsAndTheRuntimeCompactsAgain(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := compactionRepo(t, rt)
	ctx := context.Background()

	rt.compactions.Lock()
	running := rt.compactionContext()
	rt.compactions.Unlock()
	rt.Close()
	if running.Err() == nil {
		t.Fatal("Close did not cancel the context of the compactions")
	}

	packs, err := objstore.ListPacks(filepath.Join(repo, "objects", "pack"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := objstore.MergePacks(running, repo, packs, false, rt.durability); !errors.Is(err, context.Canceled) {
		t.Fatalf("a merge under a cancelled context: %v, want context.Canceled", err)
	}
	if left := gittest.StagedTempFiles(t, repo); len(left) != 0 || len(gittest.PackFilesIn(t, repo, "pack-*.pack")) != len(packs) {
		t.Fatalf("a cancelled merge left %v and %d packs of %d", left, len(gittest.PackFilesIn(t, repo, "pack-*.pack")), len(packs))
	}
	// A compaction that is due and that its context ends is not a failure
	// to report. The write that makes it due finds the compaction lock
	// taken, so its own compaction does not run first.
	var reported atomic.Int64
	rt.options.CompactionFailed = func(string, error) { reported.Add(1) }
	busy, ok, err := objstore.TryCompactionLock(repo)
	if err != nil || !ok {
		t.Fatalf("tryCompactionLock: %v, %v", ok, err)
	}
	writeDocs(t, ctx, store, 1, "due")
	_ = busy.Release()
	rt.compact(running, repo, repo, false)
	if n := reported.Load(); n != 0 || len(gittest.PackFilesIn(t, repo, "pack-*.pack")) != objstore.CompactTriggerPacks {
		t.Fatalf("a compaction its context ended was reported %d times and left %d packs, want none and %d",
			n, len(gittest.PackFilesIn(t, repo, "pack-*.pack")), objstore.CompactTriggerPacks)
	}

	rt.SetBackgroundCompaction(true)
	writeDocs(t, ctx, store, 2, "after")
	rt.WaitBackgroundCompaction()
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n >= objstore.CompactTriggerPacks {
		t.Fatalf("%d packs after Close and more writes: the runtime no longer compacts", n)
	}
}

// TestBackgroundMergeSyncsWhenAWriteItAnswersSynced checks whose durability
// a background merge follows. The goroutine of a repository used to keep
// the answer of the write that started it for all its rounds: started by a
// relaxed write, it merged without a flush the packs of the full-durability
// writes that came while it ran, and deleted them. A round now flushes
// when any write that asked for it synced: the merged pack is ordered by a
// barrier before the sources go.
func TestBackgroundMergeSyncsWhenAWriteItAnswersSynced(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a compaction deletes under the handle of its repository on Windows: the writes this test makes while one is held would wait for it")
	}
	t.Parallel()
	rt := newTestRuntime(t)
	relaxed, repoPath := compactionRepo(t, rt)
	// The handle names the git directory with its links resolved.
	repo, err := filepath.EvalSymlinks(repoPath)
	if err != nil {
		t.Fatal(err)
	}
	log := flushLog{dry: true}
	log.install(rt)
	reached, release := holdRemovals(t, rt)
	rt.SetBackgroundCompaction(true)
	ctx := context.Background()

	// A relaxed write starts the goroutine, which is held while it deletes.
	writeDocs(t, ctx, relaxed, 2, "relaxed")
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("no compaction started")
	}
	if merged := mergeBarriers(log.take(repo)); len(merged) != 0 {
		t.Fatalf("a merge that only relaxed writes asked for flushed: %q", merged)
	}
	// While it is held: enough relaxed writes for another merge, and one
	// write that syncs.
	writeDocs(t, ctx, relaxed, objstore.CompactTriggerPacks, "more")
	writeDocs(t, ctx, rt.NewStore(repoPath, StoreOptions{Durability: domain.DurabilityOrdered}), 1, "ordered")
	log.take(repo)
	release()
	rt.WaitBackgroundCompaction()

	if merged := mergeBarriers(log.take(repo)); len(merged) == 0 {
		t.Fatal("the merge that followed a synced write did not order its pack before deleting the sources")
	}
}

// mergeBarriers returns the barriers of events (flushLog.take) that a merge
// issued through its finished pack: a write orders its pack through a
// temporary index, never through a pack in place.
func mergeBarriers(events []string) []string {
	inPlace := regexp.MustCompile(`^barrier \./objects/pack/pack-[0-9a-f*]+\.pack$`)
	var merged []string
	for _, event := range events {
		if inPlace.MatchString(event) {
			merged = append(merged, event)
		}
	}
	return merged
}

// TestFailedCompactionIsReportedOnceAndNotTriedAgain corrupts one small pack
// of a repository that is due for a compaction. The merge fails on it, as
// it must (TestMergePacksRejectsCorruptEntries), and used to fail again at
// every write, inline in a one-shot process, without anybody learning of it:
// the error was dropped. Now the owner of the runtime is told, once; the
// packs that did not merge are noted in the compaction lock file, and while
// they are all still there no write tries them again, in this runtime or in
// another one (another process). Once the pack is whole again the next
// write merges, and the note is gone.
func TestFailedCompactionIsReportedOnceAndNotTriedAgain(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := compactionRepo(t, rt)
	ctx := context.Background()
	type report struct {
		repo string
		err  error
	}
	var mu sync.Mutex
	var reports []report
	rt.options.CompactionFailed = func(repoPath string, err error) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, report{repoPath, err})
	}
	reported := func() []report {
		mu.Lock()
		defer mu.Unlock()
		return append([]report(nil), reports...)
	}

	// One byte flipped inside the first entry of one pack (not its trailer).
	packs, err := objstore.ListPacks(filepath.Join(repo, "objects", "pack"))
	if err != nil {
		t.Fatal(err)
	}
	bad := packs[0].Base + ".pack"
	whole, err := os.ReadFile(bad)
	if err != nil {
		t.Fatal(err)
	}
	broken := append([]byte(nil), whole...)
	broken[16] ^= 0xff
	rewrite := func(content []byte) {
		t.Helper()
		_ = os.Chmod(bad, 0o644)
		if err := os.WriteFile(bad, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rewrite(broken)

	// The write that makes the compaction due succeeds, and the failure of
	// its compaction is reported.
	writeDocs(t, ctx, store, 1, "due")
	got := reported()
	if len(got) != 1 || got[0].repo != repo || got[0].err == nil || !strings.Contains(got[0].err.Error(), "CRC") {
		t.Fatalf("reports after the first failed compaction: %+v; want one, of a CRC failure, for %s", got, repo)
	}
	note := charReadFile(t, repo, objstore.CompactLockFile)
	if !strings.Contains(note, filepath.Base(packs[0].Base)+" ") || strings.Count(note, "\n") < objstore.CompactTriggerPacks {
		t.Fatalf("the compaction lock file does not note the packs that failed: %q", note)
	}
	if left := gittest.StagedTempFiles(t, repo); len(left) != 0 {
		t.Fatalf("the failed merge left files behind: %v", left)
	}

	// More writes, through this runtime and through another one: the packs
	// that failed are all still there, so nothing is merged, nothing fails
	// and nothing is reported again.
	before := len(gittest.PackFilesIn(t, repo, "pack-*.pack"))
	writeDocs(t, ctx, store, 3, "later")
	elsewhere := newTestRuntime(t)
	elsewhere.options.CompactionFailed = rt.options.CompactionFailed
	writeDocs(t, ctx, elsewhere.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed}), 2, "elsewhere")
	if n := len(reported()); n != 1 {
		t.Fatalf("the failure was reported %d times, want once", n)
	}
	if after := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); after != before+5 {
		t.Fatalf("%d packs after five more writes on %d: a merge ran on packs known to fail", after, before)
	}

	// The pack is whole again (its time changes): the set that failed is no
	// longer there as it was, and the next write merges.
	rewrite(whole)
	writeDocs(t, ctx, store, 1, "repaired")
	if n := len(reported()); n != 1 {
		t.Fatalf("a compaction of the repaired packs was reported as failed: %+v", reported())
	}
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n >= objstore.CompactTriggerPacks {
		t.Fatalf("%d packs: the repaired packs did not merge", n)
	}
	if note := charReadFile(t, repo, objstore.CompactLockFile); note != "" {
		t.Fatalf("the compaction lock file still holds %q after a merge that succeeded", note)
	}
	gitFsckIfAvailable(t, rt, repo)
}

// gitFsckIfAvailable runs gitFsck when git is on PATH.
func gitFsckIfAvailable(t *testing.T, rt *Runtime, repo string) {
	t.Helper()
	if rt.git.Look() == nil {
		gitFsck(t, rt, repo, "--full")
	}
}

// TestFailureOfTheMergedPackIsNotNoted checks the other kind of failure: a
// merge that fails for what it writes (here a flush that fails), not for
// what it read, is reported and tried again by the next write, as it always
// was: the packs are fine, and a note would stop their compaction for good.
func TestFailureOfTheMergedPackIsNotNoted(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	(&flushLog{dry: true}).install(rt)
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityOrdered})
	ctx := context.Background()
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, objstore.CompactTriggerPacks-1, "seed")
	var reported atomic.Int64
	rt.options.CompactionFailed = func(string, error) { reported.Add(1) }
	failed := errors.New("the device said no")
	working := rt.durability.Barrier
	rt.durability.Barrier = func(path string) error {
		// The last barrier of a merge goes through its pack in place; a
		// write orders its pack through a temporary index.
		if strings.HasSuffix(path, ".pack") {
			return failed
		}
		return working(path)
	}

	writeDocs(t, ctx, store, 2, "due")
	if n := reported.Load(); n != 2 {
		t.Fatalf("two writes whose compaction could not flush reported %d failures, want 2: it is tried at each", n)
	}
	if note := charReadFile(t, repo, objstore.CompactLockFile); note != "" {
		t.Fatalf("a failure of the merged pack was noted as a failure of the sources: %q", note)
	}
	if left := gittest.StagedTempFiles(t, repo); len(left) != 0 {
		t.Fatalf("the failed merges left files behind: %v", left)
	}
	rt.durability.Barrier = working
	writeDocs(t, ctx, store, 1, "space again")
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n >= objstore.CompactTriggerPacks || reported.Load() != 2 {
		t.Fatalf("%d packs and %d reports once the flush works again", n, reported.Load())
	}
}
