package index

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// DefaultWatchMaxBackoff caps the delay between retries after consecutive
// sync errors.
const DefaultWatchMaxBackoff = time.Minute

// WatchFailure describes a failed sync iteration that the loop will retry.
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
type WatchLoop struct {
	Interval time.Duration
	Jitter   time.Duration
	Once     bool
	// ExitAfterErrors stops the loop after that many consecutive failures;
	// zero retries forever.
	ExitAfterErrors int
	// MaxBackoff caps the retry delay (DefaultWatchMaxBackoff when zero). It
	// never shortens the delay below Interval.
	MaxBackoff time.Duration

	Sync     func(ctx context.Context) (SyncResult, error)
	OnResult func(result SyncResult) error
	OnError  func(failure WatchFailure)

	// sleep and randInt64N are replaced by tests.
	sleep      func(ctx context.Context, d time.Duration) bool
	randInt64N func(n int64) int64
}

// ErrWatchGaveUp wraps the last error when ExitAfterErrors is reached.
var ErrWatchGaveUp = errors.New("index watch gave up")

// Run executes the loop until one of the stop conditions documented on
// WatchLoop is met.
func (w *WatchLoop) Run(ctx context.Context) error {
	if w.Sync == nil {
		return errors.New("index watch: sync function is required")
	}
	consecutive := 0
	for {
		result, err := w.Sync(ctx)
		if ctx.Err() != nil {
			// Cancellation (signal, shutdown) is a clean exit, whatever the
			// interrupted iteration returned.
			return nil
		}
		if err != nil {
			if w.Once {
				return err
			}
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
			continue
		}

		consecutive = 0
		if w.OnResult != nil {
			if err := w.OnResult(result); err != nil {
				return err
			}
		}
		if w.Once {
			return nil
		}
		if !w.wait(ctx, w.Interval+w.jitter()) {
			return nil
		}
	}
}

// backoff returns Interval doubled for every consecutive failure after the
// first, capped at max(MaxBackoff, Interval).
func (w *WatchLoop) backoff(consecutive int) time.Duration {
	base := w.Interval
	if base <= 0 {
		base = time.Second
	}
	limit := w.MaxBackoff
	if limit <= 0 {
		limit = DefaultWatchMaxBackoff
	}
	if limit < base {
		limit = base
	}
	delay := base
	for i := 1; i < consecutive && delay < limit; i++ {
		delay *= 2
	}
	return min(delay, limit)
}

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
