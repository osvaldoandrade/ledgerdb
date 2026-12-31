package index

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// Characterization tests of the watch loop (watch.go): the delays it waits,
// what it reports and when it stops. `index watch` is a long-running process
// that a supervisor restarts, so its retry rhythm and its exit conditions are
// behaviour operators see.

// TestCharWatchLoopRequiresASyncFunction pins the only configuration error
// of the loop and its text. It is returned before anything runs.
func TestCharWatchLoopRequiresASyncFunction(t *testing.T) {
	called := false
	loop := &WatchLoop{
		Interval: time.Second,
		OnResult: func(SyncResult) error { called = true; return nil },
		OnError:  func(WatchFailure) { called = true },
	}
	err := loop.Run(context.Background())
	if err == nil || err.Error() != "index watch: sync function is required" || called {
		t.Fatalf("Run without Sync = %v (callbacks called: %v)", err, called)
	}
}

// TestCharWatchLoopBackoffTable pins the delay after the n-th consecutive
// failure: the interval, doubled per further failure, capped at MaxBackoff
// (one minute when unset or negative) but never below the interval; an unset
// or negative interval counts as one second. The table also covers a count
// large enough to overflow a naive shift. A refactor that rewrites the loop
// as a formula could be off by one doubling or lose a cap.
func TestCharWatchLoopBackoffTable(t *testing.T) {
	if DefaultWatchMaxBackoff != time.Minute {
		t.Fatalf("DefaultWatchMaxBackoff = %v", DefaultWatchMaxBackoff)
	}
	s := time.Second
	cases := []struct {
		name     string
		loop     WatchLoop
		failures []int
		want     []time.Duration
	}{
		{"one second", WatchLoop{Interval: s}, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 1000}, []time.Duration{s, s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s, 60 * s}},
		{"default watch interval", WatchLoop{Interval: 5 * s}, []int{1, 2, 3, 4, 5}, []time.Duration{5 * s, 10 * s, 20 * s, 40 * s, 60 * s}},
		{"no interval", WatchLoop{}, []int{1, 2, 7}, []time.Duration{s, 2 * s, 60 * s}},
		{"negative interval", WatchLoop{Interval: -s}, []int{1, 3}, []time.Duration{s, 4 * s}},
		{"own cap", WatchLoop{Interval: 3 * s, MaxBackoff: 10 * s}, []int{1, 2, 3, 4}, []time.Duration{3 * s, 6 * s, 10 * s, 10 * s}},
		{"cap below the interval", WatchLoop{Interval: 30 * s, MaxBackoff: s}, []int{1, 2, 3}, []time.Duration{30 * s, 30 * s, 30 * s}},
		{"negative cap", WatchLoop{Interval: 40 * s, MaxBackoff: -s}, []int{1, 2}, []time.Duration{40 * s, 60 * s}},
		{"interval above the default cap", WatchLoop{Interval: 5 * time.Minute}, []int{1, 4}, []time.Duration{5 * time.Minute, 5 * time.Minute}},
		{"sub-second", WatchLoop{Interval: 250 * time.Millisecond, MaxBackoff: s}, []int{1, 2, 3, 4}, []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, s, s}},
	}
	for _, tc := range cases {
		got := make([]time.Duration, 0, len(tc.failures))
		for _, n := range tc.failures {
			got = append(got, tc.loop.backoff(n))
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: backoff after %v failures = %v, want %v", tc.name, tc.failures, got, tc.want)
		}
	}
}

// TestCharWatchLoopEventOrder pins the order of what the loop does around a
// failure and a success: a failure is reported through OnError with its
// count and the delay about to be waited, then the loop waits exactly that
// delay; a success is reported through OnResult, then the loop waits the
// plain interval; and the count restarts after a success. The CLI prints
// "retrying in ..." from RetryIn, so the reported delay and the real one
// must stay the same number.
func TestCharWatchLoopEventOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boom := errors.New("database is locked")
	script := &scriptedSync{outcomes: []error{boom, boom, nil, boom}, cancel: cancel}

	var log []string
	loop := &WatchLoop{
		Interval: 2 * time.Second,
		Sync: func(ctx context.Context) (SyncResult, error) {
			log = append(log, "sync")
			return script.sync(ctx)
		},
		OnResult: func(result SyncResult) error {
			log = append(log, fmt.Sprintf("result txs=%d", result.TxsApplied))
			return nil
		},
		OnError: func(failure WatchFailure) {
			log = append(log, fmt.Sprintf("error %v n=%d retry=%v", failure.Err, failure.ConsecutiveErrors, failure.RetryIn))
		},
		Sleeper: &fakes.Sleeper{Wait: func(ctx context.Context, d time.Duration) error {
			log = append(log, fmt.Sprintf("wait %v", d))
			return ctx.Err()
		}},
	}
	if err := loop.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []string{
		"sync", "error database is locked n=1 retry=2s", "wait 2s",
		"sync", "error database is locked n=2 retry=4s", "wait 4s",
		"sync", "result txs=3", "wait 2s",
		"sync", "error database is locked n=1 retry=2s", "wait 2s",
		"sync", // the script is over: it cancels the context and the loop ends
	}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("events:\n got %q\nwant %q", log, want)
	}
}

// TestCharWatchLoopGiveUp pins how --exit-after-errors ends the loop: on the
// N-th consecutive failure Run returns at once, without reporting that
// failure through OnError and without waiting, and the error reads
// "index watch gave up after N consecutive errors: <last error>" with both
// ErrWatchGaveUp and the last error in the chain, so a caller can tell a
// give-up apart and the CLI still classifies the last error for its exit
// code. The CLI prints the text.
func TestCharWatchLoopGiveUp(t *testing.T) {
	if ErrWatchGaveUp.Error() != "index watch gave up" {
		t.Fatalf("ErrWatchGaveUp = %q", ErrWatchGaveUp)
	}
	for _, tc := range []struct {
		exitAfter  int
		wantErr    string
		wantErrors []int
		wantWaits  []time.Duration
	}{
		{1, "index watch gave up after 1 consecutive errors: last indexed commit not found in repo", nil, nil},
		{3, "index watch gave up after 3 consecutive errors: last indexed commit not found in repo", []int{1, 2}, []time.Duration{time.Second, 2 * time.Second}},
	} {
		var reported []int
		var waits []time.Duration
		calls := 0
		loop := newTestLoop(time.Second, &waits)
		loop.ExitAfterErrors = tc.exitAfter
		loop.Sync = func(context.Context) (SyncResult, error) {
			calls++
			return SyncResult{}, ErrCommitNotFound
		}
		loop.OnError = func(failure WatchFailure) { reported = append(reported, failure.ConsecutiveErrors) }

		err := loop.Run(context.Background())
		if err == nil || err.Error() != tc.wantErr || !errors.Is(err, ErrWatchGaveUp) || !errors.Is(err, ErrCommitNotFound) {
			t.Fatalf("exit after %d: Run = %v, want %q", tc.exitAfter, err, tc.wantErr)
		}
		if calls != tc.exitAfter || !reflect.DeepEqual(reported, tc.wantErrors) || !reflect.DeepEqual(waits, tc.wantWaits) {
			t.Fatalf("exit after %d: calls=%d reported=%v waits=%v", tc.exitAfter, calls, reported, waits)
		}
	}

	// A negative limit means no limit, like zero.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	script := &scriptedSync{outcomes: []error{ErrCommitNotFound, ErrCommitNotFound, ErrCommitNotFound}, cancel: cancel}
	var waits []time.Duration
	loop := newTestLoop(time.Second, &waits)
	loop.ExitAfterErrors = -1
	loop.Sync = script.sync
	if err := loop.Run(ctx); err != nil || script.calls != 3 {
		t.Fatalf("negative limit: Run = %v after %d calls", err, script.calls)
	}
}

// TestCharWatchLoopDropsWhatAnInterruptedSyncReturned pins the first check
// after every iteration: once the context is cancelled, Run returns nil and
// reports nothing, neither the error nor the result of the iteration that
// was running, not even with Once. A sync that finished at the moment of the
// signal is therefore not printed. A refactor that reorders the checks would
// print a result, or turn a clean shutdown into a failure with exit code 1.
func TestCharWatchLoopDropsWhatAnInterruptedSyncReturned(t *testing.T) {
	for _, tc := range []struct {
		name    string
		once    bool
		outcome error
	}{
		{"a result", false, nil},
		{"an error", false, errors.New("boom")},
		{"a result with once", true, nil},
		{"an error with once", true, errors.New("boom")},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		reported := false
		calls := 0
		loop := &WatchLoop{
			Interval: time.Second,
			Once:     tc.once,
			Sync: func(context.Context) (SyncResult, error) {
				if calls++; calls > 1 {
					t.Fatalf("%s: the loop synced again after the cancellation", tc.name)
				}
				cancel()
				return SyncResult{TxsApplied: 5}, tc.outcome
			},
			OnResult: func(SyncResult) error { reported = true; return nil },
			OnError:  func(WatchFailure) { reported = true },
			Sleeper:  &fakes.Sleeper{Wait: func(context.Context, time.Duration) error { reported = true; return nil }},
		}
		if err := loop.Run(ctx); err != nil || reported {
			t.Errorf("%s: Run = %v, reported or waited = %v; want a silent nil", tc.name, err, reported)
		}
	}
}

// TestCharWatchLoopEndsWhenAWaitIsInterrupted pins the other place where a
// cancellation ends the loop: during the wait between iterations, after a
// success as well as after a failure. Run returns nil and does not sync
// again.
func TestCharWatchLoopEndsWhenAWaitIsInterrupted(t *testing.T) {
	for _, outcome := range []error{nil, errors.New("boom")} {
		calls := 0
		loop := &WatchLoop{
			Interval: time.Second,
			Sync: func(context.Context) (SyncResult, error) {
				calls++
				return SyncResult{}, outcome
			},
			Sleeper: &fakes.Sleeper{Wait: func(context.Context, time.Duration) error { return context.Canceled }},
		}
		if err := loop.Run(context.Background()); err != nil || calls != 1 {
			t.Errorf("outcome %v: Run = %v after %d sync(s), want nil after 1", outcome, err, calls)
		}
	}
}

// TestCharWatchLoopWaitsOnARealTimer pins the production wait, which the
// other tests replace: without the test hook the loop sleeps on a timer for
// the interval and then syncs again. The interval here is one millisecond, so
// the test is as fast as three iterations.
func TestCharWatchLoopWaitsOnARealTimer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls, results := 0, 0
	started := time.Now()
	loop := &WatchLoop{
		Interval: time.Millisecond,
		Sync: func(context.Context) (SyncResult, error) {
			calls++
			if calls == 3 {
				cancel() // ends the loop right after this sync
			}
			return SyncResult{}, nil
		},
		OnResult: func(SyncResult) error {
			results++
			return nil
		},
	}
	if err := loop.Run(ctx); err != nil || calls != 3 || results != 2 {
		t.Fatalf("Run = %v after %d sync(s) and %d result(s), want nil after 3 and 2", err, calls, results)
	}
	// A timer never fires early: two full waits passed before the third sync.
	if waited := time.Since(started); waited < 2*time.Millisecond {
		t.Fatalf("three iterations took %v, less than two intervals", waited)
	}
}

// TestCharWatchLoopJitter pins how --jitter changes a wait: a random
// duration in [0, Jitter) is added to the interval and to the backoff alike,
// drawn once per wait with the jitter in nanoseconds as the bound; zero or
// negative jitter draws nothing. The default source is checked through its
// bounds only. A refactor could apply the jitter to one of the two waits
// only, or scale it.
func TestCharWatchLoopJitter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	script := &scriptedSync{outcomes: []error{nil, errors.New("x"), errors.New("x")}, cancel: cancel}
	var waits []time.Duration
	var bounds []int64
	var retries []time.Duration
	loop := newTestLoop(10*time.Second, &waits)
	loop.Jitter = 3 * time.Second
	loop.Sleeper.(*fakes.Sleeper).Draw = func(n int64) int64 {
		bounds = append(bounds, n)
		return int64(len(bounds)) * int64(time.Millisecond)
	}
	loop.Sync = script.sync
	loop.OnError = func(failure WatchFailure) { retries = append(retries, failure.RetryIn) }
	if err := loop.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	ms := time.Millisecond
	wantWaits := []time.Duration{10*time.Second + ms, 10*time.Second + 2*ms, 20*time.Second + 3*ms}
	if !reflect.DeepEqual(waits, wantWaits) || !reflect.DeepEqual(retries, wantWaits[1:]) {
		t.Fatalf("waits = %v, reported retries = %v, want %v", waits, retries, wantWaits)
	}
	if !reflect.DeepEqual(bounds, []int64{3e9, 3e9, 3e9}) {
		t.Fatalf("the random source was asked for %v, want the jitter in nanoseconds per wait", bounds)
	}

	for _, jitter := range []time.Duration{0, -time.Second} {
		quiet := &WatchLoop{Interval: time.Second, Jitter: jitter, Sleeper: &fakes.Sleeper{Draw: func(int64) int64 {
			t.Fatalf("jitter %v drew a random number", jitter)
			return 0
		}}}
		if got := quiet.jitter(); got != 0 {
			t.Fatalf("jitter %v added %v", jitter, got)
		}
	}

	random := &WatchLoop{Jitter: 50 * time.Millisecond}
	for range 200 {
		if got := random.jitter(); got < 0 || got >= 50*time.Millisecond {
			t.Fatalf("default jitter %v is outside [0, 50ms)", got)
		}
	}
}

// TestCharWatchLoopOnceRunsExactlyOneIteration pins --once in the cases the
// existing tests leave open: it never waits, it works without callbacks, a
// failure is returned as it is (not wrapped, not counted against
// ExitAfterErrors) and is not passed to OnResult, and an error of OnResult
// is returned as it is too.
func TestCharWatchLoopOnceRunsExactlyOneIteration(t *testing.T) {
	boom := errors.New("boom")
	broken := errors.New("broken pipe")
	for _, tc := range []struct {
		name      string
		syncErr   error
		resultErr error
		want      error
	}{
		{"success", nil, nil, nil},
		{"failure", boom, nil, boom},
		{"output failure", nil, broken, broken},
	} {
		calls, results := 0, 0
		loop := &WatchLoop{
			Once:            true,
			ExitAfterErrors: 1,
			Sync: func(context.Context) (SyncResult, error) {
				calls++
				return SyncResult{}, tc.syncErr
			},
			OnResult: func(SyncResult) error {
				results++
				return tc.resultErr
			},
			Sleeper: &fakes.Sleeper{Wait: func(context.Context, time.Duration) error {
				t.Errorf("%s: --once waited", tc.name)
				return nil
			}},
		}
		err := loop.Run(context.Background())
		wantResults := 1
		if tc.syncErr != nil {
			wantResults = 0
		}
		if err != tc.want || calls != 1 || results != wantResults {
			t.Errorf("%s: Run = %v after %d sync(s) and %d result(s)", tc.name, err, calls, results)
		}
	}

	bare := &WatchLoop{Once: true, Sync: func(context.Context) (SyncResult, error) { return SyncResult{}, nil }}
	if err := bare.Run(context.Background()); err != nil {
		t.Fatalf("once without callbacks: %v", err)
	}
}
