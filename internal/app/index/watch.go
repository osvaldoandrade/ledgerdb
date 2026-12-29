package index

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// DefaultWatchMaxBackoff caps the delay between retries after consecutive
// sync errors when WatchLoop.MaxBackoff is not set.
const DefaultWatchMaxBackoff = time.Minute

// WatchFailure describes a failed sync iteration that the loop will retry:
// its error, how many iterations in a row have failed, and the delay the
// loop is about to wait, which the CLI prints as "retrying in ...".
type WatchFailure struct {
	Err               error
	ConsecutiveErrors int
	RetryIn           time.Duration
}

// WatchLoop keeps an index in sync by running Sync repeatedly.
//
// A long-running watcher must survive transient failures (a busy database, a
// remote that is briefly unreachable, a repository mid-gc), so a failed
// iteration is reported through OnError and retried with exponential backoff
// that starts at Interval and is capped at MaxBackoff. The loop only stops
// when the context is canceled (returning nil), when a single iteration was
// requested with Once (returning its error), when OnResult fails, or after
// ExitAfterErrors consecutive failures so a supervisor can restart it.
//
// Concurrency: Run calls Sync, OnResult and OnError one at a time, in its
// own goroutine. A WatchLoop runs one loop at a time and must not be changed
// while Run runs.
type WatchLoop struct {
	// Interval is the wait after a success and the first wait after a
	// failure; zero or negative counts as one second for the backoff.
	Interval time.Duration
	// Jitter, when positive, adds a random delay in [0, Jitter) to every
	// wait, so that watchers started together do not sync together.
	Jitter time.Duration
	// Once runs a single iteration and returns its outcome.
	Once bool
	// ExitAfterErrors stops the loop after that many consecutive failures;
	// zero retries forever.
	ExitAfterErrors int
	// MaxBackoff caps the retry delay (DefaultWatchMaxBackoff when zero). It
	// never shortens the delay below Interval.
	MaxBackoff time.Duration

	// Sync runs one iteration; it is required.
	Sync func(ctx context.Context) (SyncResult, error)
	// OnResult, when set, receives the result of every successful
	// iteration; its error stops the loop.
	OnResult func(result SyncResult) error
	// OnError, when set, hears about every failed iteration the loop
	// retries.
	OnError func(failure WatchFailure)

	// sleep and randInt64N are replaced by tests.
	sleep      func(ctx context.Context, d time.Duration) bool
	randInt64N func(n int64) int64
}

// Validate checks the schedule a driver took from its user, before Run, so
// that every driver refuses the same values.
//
// Errors, in this order: ErrInvalidInterval, itself, for an Interval that is
// not positive, unless Once is set (a single iteration waits for nothing);
// ErrInvalidJitter, itself, for a negative Jitter.
// Concurrency: reads w only; see WatchLoop.
// Why Run does not call it: Run reads an Interval that is not positive as
// one second of backoff and a Jitter that is not positive as none, which a
// loop built in code relies on; a driver whose user typed the value refuses
// it instead of correcting it.
func (w *WatchLoop) Validate() error {
	switch {
	case !w.Once && w.Interval <= 0:
		return ErrInvalidInterval
	case w.Jitter < 0:
		return ErrInvalidJitter
	}
	return nil
}

// Run executes the loop until one of the stop conditions documented on
// WatchLoop is met. Each iteration's outcome is one row of a decision:
// the context ended, a failure with Once, a failure, a success.
//
// Guarantees: once ctx is cancelled, Run returns nil without reporting the
// outcome of the iteration that was running, so a signal never turns into
// a failure; a failure is reported through OnError with the delay that is
// then waited, exactly; a success resets the count of consecutive failures.
// Errors: "index watch: sync function is required" when Sync is nil, before
// anything runs; with Once, the iteration's error as it is; OnResult's
// error as it is; "index watch gave up after <n> consecutive errors: <last
// error>", with ErrWatchGaveUp and the last error both in its chain, at the
// ExitAfterErrors-th consecutive failure, without reporting or waiting.
// Concurrency: see WatchLoop.
//
// Time: O(i) | Space: O(1), besides what the callbacks cost, where i is the
// number of iterations.
func (w *WatchLoop) Run(ctx context.Context) error {
	if w.Sync == nil {
		return errors.New("index watch: sync function is required")
	}
	for consecutive := 0; ; {
		result, err := w.Sync(ctx)
		switch {
		case ctx.Err() != nil:
			// Cancellation (signal, shutdown) is a clean exit, whatever the
			// interrupted iteration returned.
			return nil
		case err != nil && w.Once:
			return err
		case err != nil:
			consecutive++
			if w.ExitAfterErrors > 0 && consecutive >= w.ExitAfterErrors {
				return fmt.Errorf("%w after %d consecutive errors: %w", ErrWatchGaveUp, consecutive, err)
			}
			delay := w.backoff(consecutive) + w.jitter()
			if w.OnError != nil {
				w.OnError(WatchFailure{Err: err, ConsecutiveErrors: consecutive, RetryIn: delay})
			}
			if !w.wait(ctx, delay) {
				return nil
			}
		default:
			consecutive = 0
			if w.OnResult != nil {
				if err := w.OnResult(result); err != nil {
					return err
				}
			}
			if w.Once || !w.wait(ctx, w.Interval+w.jitter()) {
				return nil
			}
		}
	}
}

// backoff returns Interval doubled for every consecutive failure after the
// first, capped at max(MaxBackoff, Interval). An unset or negative Interval
// counts as one second and an unset or negative MaxBackoff as
// DefaultWatchMaxBackoff: max clamps a negative value to zero, and cmp.Or
// replaces a zero with the default.
//
// Requires: the cap is below half the largest Duration (146 years), or the
// last doubling overflows.
// Why a loop and not a shift: the loop stops at the cap, so a count of
// failures that grows without bound never sizes a shift.
// Concurrency: reads w only; see WatchLoop.
//
// Time: O(log(L/B)) | Space: O(1), where B is the base delay and L the cap.
func (w *WatchLoop) backoff(consecutive int) time.Duration {
	base := cmp.Or(max(w.Interval, 0), time.Second)
	limit := max(cmp.Or(max(w.MaxBackoff, 0), DefaultWatchMaxBackoff), base)
	delay := base
	for i := 1; i < consecutive && delay < limit; i++ {
		delay *= 2
	}
	return min(delay, limit)
}

// jitter returns a random delay in [0, Jitter), drawn once per call with
// the jitter in nanoseconds as the bound, or zero, without drawing, when
// Jitter is not positive.
//
// Concurrency: the default source (math/rand/v2) is safe for concurrent use.
func (w *WatchLoop) jitter() time.Duration {
	if w.Jitter <= 0 {
		return 0
	}
	random := w.randInt64N
	if random == nil {
		random = rand.Int64N
	}
	return time.Duration(random(int64(w.Jitter)))
}

// wait sleeps for d and reports whether the loop should go on: false when
// ctx ends first.
//
// Concurrency: blocks the calling goroutine; the timer is stopped on return,
// whichever way the wait ends.
//
// Time: O(1) | Space: O(1), besides the wait itself.
func (w *WatchLoop) wait(ctx context.Context, d time.Duration) bool {
	if w.sleep != nil {
		return w.sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
