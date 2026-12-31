package chain_test

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// TestTimerSleepsOrEndsWithItsContext checks the Sleeper of a process: a
// wait that runs its course returns nil, no sooner than asked; one whose
// context ends first returns the context's error, at once; a wait that is
// not positive is no wait; and a draw stays below its bound.
func TestTimerSleepsOrEndsWithItsContext(t *testing.T) {
	t.Parallel()
	var sleeper chain.Sleeper = chain.Timer{}
	start := time.Now()
	if err := sleeper.Sleep(context.Background(), 5*time.Millisecond); err != nil || time.Since(start) < 5*time.Millisecond {
		t.Fatalf("Sleep = %v after %v, want nil after 5ms or more", err, time.Since(start))
	}
	if err := sleeper.Sleep(context.Background(), -time.Second); err != nil {
		t.Fatalf("a negative wait = %v, want nil at once", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start = time.Now()
	if err := sleeper.Sleep(ctx, time.Hour); err != context.Canceled || time.Since(start) > time.Minute {
		t.Fatalf("Sleep with a cancelled context = %v after %v, want context.Canceled at once", err, time.Since(start))
	}
	for range 200 {
		if n := sleeper.Jitter(7); n < 0 || n >= 7 {
			t.Fatalf("Jitter(7) = %d, outside [0, 7)", n)
		}
	}
}
