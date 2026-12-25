package index

import (
	"context"
	"errors"
	"testing"
)

// Tests of the observer fan-out (observer.go), and of classifyErr, which
// turns the error of a sync into the reason Observer.OnSyncError receives.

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

func TestNewCombinedObserverReturnsNilWhenEmpty(t *testing.T) {
	if observer := NewCombinedObserver(nil, nil); observer != nil {
		t.Fatalf("expected nil for all-nil inputs, got %T", observer)
	}
}

func TestNewCombinedObserverUnwrapsSingle(t *testing.T) {
	only := &countingObserver{}
	if observer := NewCombinedObserver(only, nil); observer != only {
		t.Fatalf("expected single observer to be returned unwrapped")
	}
}

func TestClassifyErr(t *testing.T) {
	cases := map[error]string{
		nil:                       "",
		context.Canceled:          "canceled",
		ErrCommitNotFound:         "commit_not_found",
		ErrFetchUnavailable:       "fetch_unavailable",
		ErrMissingDocument:        "missing_document",
		ErrPatchUnsupported:       "patch_unsupported",
		ErrStateUnavailable:       "state_unavailable",
		ErrMergeCommitUnsupported: "merge_unsupported",
		errors.New("boom"):        "other",
	}
	for err, want := range cases {
		if got := classifyErr(err); got != want {
			t.Fatalf("classifyErr(%v) = %q, want %q", err, got, want)
		}
	}
}

type countingObserver struct {
	txEvents  int
	errs      int
	durations int
	successes int
}

func (c *countingObserver) OnTxApplied(TxEvent)        { c.txEvents++ }
func (c *countingObserver) OnSyncError(string, string) { c.errs++ }
func (c *countingObserver) OnSyncDuration(float64)     { c.durations++ }
func (c *countingObserver) OnSyncSuccess(SyncResult)   { c.successes++ }
