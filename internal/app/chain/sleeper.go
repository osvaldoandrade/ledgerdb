package chain

import (
	"context"
	"math/rand/v2"
	"time"
)

// Sleeper is the port a use case waits through: the wait between two
// attempts of a sync or of a watch, and the random share of it that keeps
// writers and watchers from retrying in step. It is to waiting what Clock
// is to reading the time: the one seam, so that a test scripts the waits of
// a use case and reads them back instead of sleeping.
//
// Concurrency: safe from any goroutine.
type Sleeper interface {
	// Sleep blocks for d, or until ctx ends: nil after the whole wait, the
	// context's error when it ended first. A d that is not positive is no
	// wait.
	Sleep(ctx context.Context, d time.Duration) error
	// Jitter returns a random integer in [0, n), uniformly.
	//
	// Requires: n > 0.
	Jitter(n int64) int64
}

// Timer is the Sleeper of a process: a timer of the runtime and its default
// random source.
//
// Concurrency: the zero value is ready and holds nothing; math/rand/v2's
// default source is safe for concurrent use.
// Why here and not in an adapter: a timer and a random source reach nothing
// outside the process, so there is no second implementation an adapter
// would be one of; and a value a driver builds as a literal
// (index.WatchLoop) waits on it when it is handed no Sleeper. It is the one
// place of the use cases that names a timer or a random source, and the
// architecture test allows this file by name.
type Timer struct{}

// Sleep implements Sleeper on a timer, stopped on return whichever way the
// wait ends.
//
// Concurrency: blocks the calling goroutine only.
func (Timer) Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Jitter implements Sleeper with math/rand/v2: no value of it is a secret.
func (Timer) Jitter(n int64) int64 { return rand.Int64N(n) }
