package ledgerdbsdk

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// scriptedWatchSync scripts the outcome of each sync call.
type scriptedWatchSync struct {
	mu      sync.Mutex
	calls   int
	results []error // nil entry = success
	changed bool
}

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

func (f *scriptedWatchSync) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func startScriptedWatchLoop(t *testing.T, cfg watchLoopConfig, sync func(context.Context) (indexapp.SyncResult, error)) (*watchState, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := newWatchState(cancel)
	go runWatchLoop(ctx, cfg, sync, w)
	t.Cleanup(func() {
		cancel()
		<-w.done
	})
	return w, cancel
}

// Transient failures must not end the watch: they are reported without
// blocking and the loop recovers once the sync succeeds again.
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

// Errors nobody reads must not block the loop either.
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
	if _, ok := <-w.errs; ok {
		// One pending error may remain buffered; the channel must still close.
		if _, ok := <-w.errs; ok {
			t.Fatal("expected at most one pending error")
		}
	}
}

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
	<-w.done
	merged, ok := <-w.results
	if !ok {
		t.Fatal("expected a pending merged result")
	}
	if merged.Commits < 2 || merged.TxsApplied != 2*merged.Commits || merged.LastCommit != "c" || merged.Collections != 1 {
		t.Fatalf("expected results merged across syncs, got %+v", merged)
	}
	if _, ok := <-w.results; ok {
		t.Fatal("expected exactly one pending result")
	}
}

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
	<-w.done
	if result, ok := <-w.results; ok {
		t.Fatalf("expected no result for syncs without changes, got %+v", result)
	}
}

// A sync interrupted by cancellation is not a failure worth reporting.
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
	for !started.Load() {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-w.done
	if err, ok := <-w.errs; ok {
		t.Fatalf("expected no reported error, got %v", err)
	}
	close(release)
}

func TestWatchRetryDelay(t *testing.T) {
	cfg := watchLoopConfig{interval: time.Second, maxBackoff: time.Minute}
	want := []time.Duration{time.Second, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for failures, expected := range want {
		if got := cfg.retryDelay(failures); got != expected {
			t.Fatalf("retryDelay(%d) = %s, want %s", failures, got, expected)
		}
	}
	if got := cfg.retryDelay(10_000); got != time.Minute {
		t.Fatalf("expected the cap for huge failure counts, got %s", got)
	}

	slow := watchLoopConfig{interval: 5 * time.Minute, maxBackoff: time.Minute}
	if got := slow.retryDelay(3); got != 5*time.Minute {
		t.Fatalf("backoff must never retry faster than the poll interval, got %s", got)
	}
}
