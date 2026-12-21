package index

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// scriptedSync returns the scripted outcomes in order and cancels the
// context once the script is exhausted, which ends the loop cleanly.
type scriptedSync struct {
	outcomes []error
	calls    int
	cancel   context.CancelFunc
}

func (s *scriptedSync) sync(ctx context.Context) (SyncResult, error) {
	if s.calls >= len(s.outcomes) {
		s.cancel()
		return SyncResult{}, context.Canceled
	}
	err := s.outcomes[s.calls]
	s.calls++
	if err != nil {
		return SyncResult{}, err
	}
	return SyncResult{TxsApplied: s.calls}, nil
}

// newTestLoop records waits instead of sleeping.
func newTestLoop(interval time.Duration, waits *[]time.Duration) *WatchLoop {
	return &WatchLoop{
		Interval: interval,
		sleep: func(ctx context.Context, d time.Duration) bool {
			*waits = append(*waits, d)
			return ctx.Err() == nil
		},
	}
}

func TestWatchLoopKeepsRunningAfterErrorsWithBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boom := errors.New("database is locked")
	script := &scriptedSync{outcomes: []error{nil, boom, boom, boom, nil, boom, nil}, cancel: cancel}
	var waits []time.Duration
	var failures []WatchFailure
	var results []SyncResult
	loop := newTestLoop(time.Second, &waits)
	loop.Sync = script.sync
	loop.OnError = func(f WatchFailure) { failures = append(failures, f) }
	loop.OnResult = func(r SyncResult) error {
		results = append(results, r)
		return nil
	}

	if err := loop.Run(ctx); err != nil {
		t.Fatalf("errors must not stop the watcher, got %v", err)
	}
	if script.calls != 7 || len(results) != 3 {
		t.Fatalf("expected every scripted iteration to run, calls=%d results=%d", script.calls, len(results))
	}
	// Backoff starts at the interval and doubles per consecutive failure; a
	// success resets it.
	wantWaits := []time.Duration{time.Second, time.Second, 2 * time.Second, 4 * time.Second, time.Second, time.Second, time.Second}
	if !reflect.DeepEqual(waits, wantWaits) {
		t.Fatalf("unexpected waits: got %v want %v", waits, wantWaits)
	}
	var consecutive []int
	for _, failure := range failures {
		if !errors.Is(failure.Err, boom) {
			t.Fatalf("unexpected failure error %v", failure.Err)
		}
		consecutive = append(consecutive, failure.ConsecutiveErrors)
	}
	if !reflect.DeepEqual(consecutive, []int{1, 2, 3, 1}) {
		t.Fatalf("unexpected consecutive error counts %v", consecutive)
	}
	if failures[2].RetryIn != 4*time.Second {
		t.Fatalf("expected the reported retry delay to match the wait, got %v", failures[2].RetryIn)
	}
}

func TestWatchLoopBackoffIsCapped(t *testing.T) {
	loop := &WatchLoop{Interval: 5 * time.Second}
	got := []time.Duration{}
	for n := 1; n <= 6; n++ {
		got = append(got, loop.backoff(n))
	}
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected backoff: got %v want %v", got, want)
	}

	// The cap never shortens the delay below the polling interval.
	slow := &WatchLoop{Interval: 5 * time.Minute}
	if d := slow.backoff(3); d != 5*time.Minute {
		t.Fatalf("expected the interval to bound the cap, got %v", d)
	}
}

func TestWatchLoopExitsAfterConsecutiveErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	script := &scriptedSync{outcomes: []error{ErrCommitNotFound, nil, ErrCommitNotFound, ErrCommitNotFound, ErrCommitNotFound}, cancel: cancel}
	var waits []time.Duration
	loop := newTestLoop(time.Second, &waits)
	loop.Sync = script.sync
	loop.ExitAfterErrors = 3

	err := loop.Run(ctx)
	if !errors.Is(err, ErrWatchGaveUp) || !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("expected a give-up error wrapping the last failure, got %v", err)
	}
	if script.calls != 5 {
		t.Fatalf("the success must reset the counter: expected 5 calls, got %d", script.calls)
	}
}

func TestWatchLoopContextCancelExitsCleanly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	loop := &WatchLoop{
		Interval: time.Hour,
		Sync: func(ctx context.Context) (SyncResult, error) {
			return SyncResult{}, nil
		},
		OnResult: func(SyncResult) error {
			cancel()
			return nil
		},
	}
	done := make(chan error, 1)
	go func() { done <- loop.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cancel must exit with nil, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch loop did not stop on cancel")
	}

	// A sync interrupted by the cancellation is not an error either.
	ctx2, cancel2 := context.WithCancel(context.Background())
	interrupted := &WatchLoop{
		Interval: time.Second,
		Sync: func(ctx context.Context) (SyncResult, error) {
			cancel2()
			return SyncResult{}, ctx.Err()
		},
		OnError: func(WatchFailure) { t.Fatal("a cancellation must not be reported as a failure") },
	}
	if err := interrupted.Run(ctx2); err != nil {
		t.Fatalf("expected nil after an interrupted sync, got %v", err)
	}
}

func TestWatchLoopOnceReturnsTheSyncOutcome(t *testing.T) {
	boom := errors.New("boom")
	failing := &WatchLoop{
		Once: true,
		Sync: func(ctx context.Context) (SyncResult, error) { return SyncResult{}, boom },
		OnError: func(WatchFailure) {
			t.Fatal("--once reports its error as the command result, not as a retry")
		},
	}
	if err := failing.Run(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the sync error, got %v", err)
	}

	printed := 0
	succeeding := &WatchLoop{
		Once: true,
		Sync: func(ctx context.Context) (SyncResult, error) { return SyncResult{Commits: 1}, nil },
		OnResult: func(SyncResult) error {
			printed++
			return nil
		},
	}
	if err := succeeding.Run(context.Background()); err != nil || printed != 1 {
		t.Fatalf("expected one result and nil, got err=%v printed=%d", err, printed)
	}
}

func TestWatchLoopStopsWhenOutputFails(t *testing.T) {
	broken := errors.New("broken pipe")
	loop := &WatchLoop{
		Interval: time.Second,
		Sync:     func(ctx context.Context) (SyncResult, error) { return SyncResult{}, nil },
		OnResult: func(SyncResult) error { return broken },
	}
	if err := loop.Run(context.Background()); !errors.Is(err, broken) {
		t.Fatalf("expected the output error, got %v", err)
	}
}

func TestWatchLoopAddsJitter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	script := &scriptedSync{outcomes: []error{nil, errors.New("x")}, cancel: cancel}
	var waits []time.Duration
	loop := newTestLoop(time.Second, &waits)
	loop.Jitter = 500 * time.Millisecond
	loop.randInt64N = func(n int64) int64 { return n - 1 }
	loop.Sync = script.sync

	if err := loop.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	want := []time.Duration{time.Second + 500*time.Millisecond - 1, time.Second + 500*time.Millisecond - 1}
	if !reflect.DeepEqual(waits, want) {
		t.Fatalf("unexpected waits with jitter: %v", waits)
	}
}
