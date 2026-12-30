package ledgerdbsdk

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// watchLoopConfig is what a test gives the loop of a watch: its schedule,
// the poll interval and the cap of the backoff after failures, and what it
// reports, as IndexConfig.EmitResults and OnlyChanges say. A zero maxBackoff
// caps the backoff at the interval. StartIndexWatch takes the same from the
// configuration of its client, with watchMaxBackoff as the cap.
type watchLoopConfig struct {
	interval    time.Duration
	maxBackoff  time.Duration
	emit        bool
	onlyChanges bool
}

// loop returns the loop StartIndexWatch would hand its watch for cfg, around
// sync: the use case's (indexapp.WatchLoop), which watchState.run runs.
func (cfg watchLoopConfig) loop(sync func(context.Context) (indexapp.SyncResult, error)) indexapp.WatchLoop {
	return indexapp.WatchLoop{Interval: cfg.interval, MaxBackoff: cmp.Or(cfg.maxBackoff, cfg.interval), Sync: sync}
}

// scriptedWatchSync scripts the outcome of each sync call, for the loop of a
// watch (watchState.run) to run without a repository or a sidecar:
// results[i] is the error of call i (nil, or past the end, for a success),
// and changed makes every success report changes.
//
// Concurrency: the loop calls sync on its goroutine while the test reads
// count on its own; mu guards calls. results and changed are set before the
// loop starts and only read afterwards.
type scriptedWatchSync struct {
	mu      sync.Mutex
	calls   int
	results []error // nil entry = success
	changed bool
}

// sync is the sync function of the loop under test: the context's error
// once ctx has ended, else the error scripted for this call, else a result
// with changes when changed is set and an empty one otherwise. Takes mu.
func (f *scriptedWatchSync) sync(ctx context.Context) (indexapp.SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return indexapp.SyncResult{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	call := f.calls
	f.calls++
	if call < len(f.results) && f.results[call] != nil {
		return indexapp.SyncResult{}, f.results[call]
	}
	if !f.changed {
		return indexapp.SyncResult{}, nil
	}
	return indexapp.SyncResult{Commits: 1, TxsApplied: 2, DocsUpserted: 1, Collections: 1, LastCommit: "c"}, nil
}

// count returns the number of sync calls made before the context ended.
// Takes mu.
func (f *scriptedWatchSync) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// startScriptedWatchLoop runs the loop of a watch (watchState.run) with cfg
// and sync on a goroutine of its own, as StartIndexWatch does, and returns
// the watch's state and the cancel of its context. When the test ends the
// loop is canceled and its end awaited (watchReceive, so a loop that does
// not end fails the test), so it never outlives the test; a test may cancel
// it earlier and wait on done itself.
func startScriptedWatchLoop(t *testing.T, cfg watchLoopConfig, sync func(context.Context) (indexapp.SyncResult, error)) (*watchState, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := newWatchState(cancel)
	go w.run(ctx, cfg.loop(sync), cfg.emit, cfg.onlyChanges)
	t.Cleanup(func() {
		cancel()
		watchReceive(t, "the end of the watch loop", w.done)
	})
	return w, cancel
}

// TestWatchLoopSurvivesTransientErrors checks that transient failures do not
// end the watch: they are reported without blocking and the loop recovers
// once the sync succeeds again, reporting a result. A watch that stopped at
// the first unreachable remote would leave the sidecar behind for good.
func TestWatchLoopSurvivesTransientErrors(t *testing.T) {
	boom := errors.New("remote unreachable")
	fake := &scriptedWatchSync{results: []error{boom, boom, boom}, changed: true}
	w, _ := startScriptedWatchLoop(t, watchLoopConfig{interval: time.Millisecond, maxBackoff: 5 * time.Millisecond, emit: true}, fake.sync)

	select {
	case err := <-w.errs:
		if !errors.Is(err, boom) {
			t.Fatalf("expected the sync error, got %v", err)
		}
	case <-time.After(watchTestTimeout):
		t.Fatal("no error reported")
	}
	select {
	case result, ok := <-w.results:
		if !ok || result.Commits == 0 || result.LastCommit != "c" {
			t.Fatalf("expected a result after recovery, got %+v (open=%v)", result, ok)
		}
	case <-time.After(watchTestTimeout):
		t.Fatal("loop did not recover after transient errors")
	}
	if fake.count() < 4 {
		t.Fatalf("expected the loop to keep syncing, got %d calls", fake.count())
	}
}

// TestWatchLoopNeverBlocksOnUnreadErrors checks that errors nobody reads do
// not block the loop either: it keeps syncing while every sync fails, stops
// promptly when canceled, keeps at most one unread error and closes the
// channel.
func TestWatchLoopNeverBlocksOnUnreadErrors(t *testing.T) {
	boom := errors.New("always failing")
	failures := make([]error, 1000)
	for i := range failures {
		failures[i] = boom
	}
	fake := &scriptedWatchSync{results: failures}
	w, cancel := startScriptedWatchLoop(t, watchLoopConfig{interval: time.Microsecond, maxBackoff: time.Microsecond}, fake.sync)

	deadline := time.Now().Add(watchTestTimeout)
	for fake.count() < 20 {
		if time.Now().After(deadline) {
			t.Fatalf("loop stalled after %d syncs with unread errors", fake.count())
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := watchReturnsWithin(t, "loop shutdown", func() error { <-w.done; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, ok := watchReceive(t, "a pending error, or the end of the errors", w.errs); ok {
		// One pending error may remain buffered; the channel must still close.
		if _, ok := watchReceive(t, "the end of the errors", w.errs); ok {
			t.Fatal("expected at most one pending error")
		}
	}
}

// TestWatchLoopCoalescesUnreadResults checks that results nobody reads are
// merged into the one pending result instead of blocking the loop: counters
// add up across syncs, LastCommit is the newest and Collections the largest
// per-sync count, as WatchResults documents.
func TestWatchLoopCoalescesUnreadResults(t *testing.T) {
	fake := &scriptedWatchSync{changed: true}
	w, cancel := startScriptedWatchLoop(t, watchLoopConfig{interval: time.Microsecond, emit: true}, fake.sync)

	deadline := time.Now().Add(watchTestTimeout)
	for fake.count() < 10 {
		if time.Now().After(deadline) {
			t.Fatalf("loop stalled after %d syncs with unread results", fake.count())
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	watchReceive(t, "the end of the loop", w.done)
	merged, ok := watchReceive(t, "the pending merged result", w.results)
	if !ok {
		t.Fatal("expected a pending merged result")
	}
	if merged.Commits < 2 || merged.TxsApplied != 2*merged.Commits || merged.LastCommit != "c" || merged.Collections != 1 {
		t.Fatalf("expected results merged across syncs, got %+v", merged)
	}
	if _, ok := watchReceive(t, "the end of the results", w.results); ok {
		t.Fatal("expected exactly one pending result")
	}
}

// TestWatchLoopOnlyChangesSkipsEmptySyncs checks that with OnlyChanges a
// watch whose syncs change nothing reports no result at all.
func TestWatchLoopOnlyChangesSkipsEmptySyncs(t *testing.T) {
	fake := &scriptedWatchSync{}
	w, cancel := startScriptedWatchLoop(t, watchLoopConfig{interval: time.Microsecond, emit: true, onlyChanges: true}, fake.sync)
	deadline := time.Now().Add(watchTestTimeout)
	for fake.count() < 5 {
		if time.Now().After(deadline) {
			t.Fatal("loop stalled")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	watchReceive(t, "the end of the loop", w.done)
	if result, ok := watchReceive(t, "the end of the results", w.results); ok {
		t.Fatalf("expected no result for syncs without changes, got %+v", result)
	}
}

// TestWatchLoopDoesNotReportCancellation checks that a sync interrupted by
// the cancellation of the watch is not reported on WatchErrors: stopping a
// watch is not a failure worth reporting.
func TestWatchLoopDoesNotReportCancellation(t *testing.T) {
	var started atomic.Bool
	release := make(chan struct{})
	blocking := func(ctx context.Context) (indexapp.SyncResult, error) {
		started.Store(true)
		select {
		case <-ctx.Done():
			return indexapp.SyncResult{}, ctx.Err()
		case <-release:
			return indexapp.SyncResult{}, nil
		}
	}
	w, cancel := startScriptedWatchLoop(t, watchLoopConfig{interval: time.Millisecond}, blocking)
	testutil.WaitFor(t, "the first sync of the loop", started.Load)
	cancel()
	watchReceive(t, "the end of the loop", w.done)
	if err, ok := watchReceive(t, "the end of the errors", w.errs); ok {
		t.Fatalf("expected no reported error, got %v", err)
	}
	close(release)
}

// watchWaits runs the loop of a watch with cfg on the fake clock of a
// synctest bubble, around a sync that succeeds once and then fails every
// time, and returns how long the loop waited after each of its first
// failures+1 syncs: waits[0] follows the success and waits[n] the n-th
// failure in a row. The schedule has no jitter, and the clock only moves
// when the loop waits, so every wait is exact. The loop ends inside the
// bubble: the sync after the last wait cancels it.
//
// Time: O(f) | Space: O(f), where f is failures; no real time passes.
func watchWaits(t *testing.T, cfg watchLoopConfig, failures int) []time.Duration {
	t.Helper()
	var began []time.Time // when each sync began: written by the loop, read once it has ended
	synctest.Test(t, func(*testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		w := newWatchState(cancel)
		go w.run(ctx, cfg.loop(func(ctx context.Context) (indexapp.SyncResult, error) {
			began = append(began, time.Now())
			switch call := len(began) - 1; {
			case call == 0:
				return indexapp.SyncResult{}, nil
			case call <= failures:
				return indexapp.SyncResult{}, errors.New("remote unreachable")
			}
			cancel()
			return indexapp.SyncResult{}, ctx.Err()
		}), cfg.emit, cfg.onlyChanges)
		<-w.done
	})
	waits := make([]time.Duration, failures+1)
	for i := range waits {
		waits[i] = began[i+1].Sub(began[i])
	}
	return waits
}

// TestWatchRetryDelay pins the backoff of the watch after failures: the poll
// interval after none or one, doubled per further failure up to the cap
// (maxBackoff, here a minute), the cap for any larger count, and the
// interval itself when it is longer than the cap. The waits are those of
// the loop a watch runs, the use case's, measured on a fake clock
// (watchWaits): the SDK has no backoff of its own to ask.
func TestWatchRetryDelay(t *testing.T) {
	cfg := watchLoopConfig{interval: time.Second, maxBackoff: time.Minute}
	want := []time.Duration{time.Second, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	waits := watchWaits(t, cfg, 10_000)
	for failures, expected := range want {
		if got := waits[failures]; got != expected {
			t.Fatalf("retryDelay(%d) = %s, want %s", failures, got, expected)
		}
	}
	if got := waits[10_000]; got != time.Minute {
		t.Fatalf("expected the cap for huge failure counts, got %s", got)
	}

	slow := watchLoopConfig{interval: 5 * time.Minute, maxBackoff: time.Minute}
	if got := watchWaits(t, slow, 3)[3]; got != 5*time.Minute {
		t.Fatalf("backoff must never retry faster than the poll interval, got %s", got)
	}
}
