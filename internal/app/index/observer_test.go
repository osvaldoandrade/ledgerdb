package index

import "testing"

// Tests of the observer fan-out (observer.go). The test of classifyErr,
// which turns the error of a sync into the reason Observer.OnSyncError
// receives, is in service_test.go, next to the function.

// TestCombinedObserverFansOut checks that every callback reaches every
// observer given exactly once, the nil one between them skipped: `index
// watch` feeds the metrics and the audit log from one SyncService.
func TestCombinedObserverFansOut(t *testing.T) {
	a := &countingObserver{}
	b := &countingObserver{}
	observer := NewCombinedObserver(a, nil, b)
	if observer == nil {
		t.Fatal("expected combined observer")
	}
	observer.OnTxApplied(TxEvent{Collection: "c"})
	observer.OnSyncError("c", "r")
	observer.OnSyncDuration(0.1)
	observer.OnSyncSuccess(SyncResult{Commits: 2})

	for _, observer := range []*countingObserver{a, b} {
		if observer.txEvents != 1 || observer.errs != 1 || observer.durations != 1 || observer.successes != 1 {
			t.Fatalf("observer not invoked once: %+v", observer)
		}
	}
}

// TestNewCombinedObserverReturnsNilWhenEmpty checks that nothing but nils
// combines into no observer at all, so the service is built without one.
func TestNewCombinedObserverReturnsNilWhenEmpty(t *testing.T) {
	if observer := NewCombinedObserver(nil, nil); observer != nil {
		t.Fatalf("expected nil for all-nil inputs, got %T", observer)
	}
}

// TestNewCombinedObserverUnwrapsSingle checks that a single observer comes
// back as it is, not wrapped, so its callbacks cost no extra dispatch.
func TestNewCombinedObserverUnwrapsSingle(t *testing.T) {
	only := &countingObserver{}
	if observer := NewCombinedObserver(only, nil); observer != only {
		t.Fatalf("expected single observer to be returned unwrapped")
	}
}

// countingObserver counts the callbacks of each kind. A nil
// *countingObserver also stands in for a typed nil adapter in
// TestCharNewCombinedObserverSmallInputs. Not safe for concurrent use.
type countingObserver struct {
	txEvents  int
	errs      int
	durations int
	successes int
}

// OnTxApplied counts an applied transaction.
func (c *countingObserver) OnTxApplied(TxEvent) { c.txEvents++ }

// OnSyncError counts a failed sync.
func (c *countingObserver) OnSyncError(string, string) { c.errs++ }

// OnSyncDuration counts a reported duration.
func (c *countingObserver) OnSyncDuration(float64) { c.durations++ }

// OnSyncSuccess counts a successful sync.
func (c *countingObserver) OnSyncSuccess(SyncResult) { c.successes++ }
