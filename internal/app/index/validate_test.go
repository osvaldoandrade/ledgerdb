package index

import (
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestSyncResultChanged checks what counts as a change of the sidecar, the
// rule a watch that reports only changes follows in the CLI and in the SDK:
// a commit, a transaction, a document written or deleted, each alone; a
// rebuild or a fetch that applied nothing, and the other counters, do not.
func TestSyncResultChanged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result SyncResult
		want   bool
	}{
		{"nothing", SyncResult{}, false},
		{"a commit", SyncResult{Commits: 1}, true},
		{"a transaction", SyncResult{TxsApplied: 1}, true},
		{"a document written", SyncResult{DocsUpserted: 1}, true},
		{"a document deleted", SyncResult{DocsDeleted: 1}, true},
		{"a rebuild and a fetch that applied nothing", SyncResult{Reset: true, Fetched: true}, false},
		{"the counters that are not changes", SyncResult{Collections: 3, LastCommit: "c", Batches: 2, UniqueViolations: 4}, false},
	} {
		if got := tc.result.Changed(); got != tc.want {
			t.Errorf("%s: Changed() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestSyncOptionsValidate checks the rule of --batch-commits, which the
// drivers no longer write themselves: a batch below one is
// ErrInvalidBatchCommits itself, and nothing else is refused, neither the
// zero batch of documents (the default) nor a mode that is not one (it
// syncs history).
func TestSyncOptionsValidate(t *testing.T) {
	for _, batch := range []int{0, -1, -200} {
		if err := (SyncOptions{BatchCommits: batch, Mode: ModeState, StateBatchSize: 10}).Validate(); err != ErrInvalidBatchCommits {
			t.Errorf("BatchCommits %d: Validate() = %v, want ErrInvalidBatchCommits itself", batch, err)
		}
	}
	for _, opts := range []SyncOptions{
		{BatchCommits: 1},
		{BatchCommits: 200, Fetch: true, AllowReset: true, Mode: ModeHistory},
		{BatchCommits: 1, StateBatchSize: 0},
		{BatchCommits: 1, StateBatchSize: -5},
		{BatchCommits: 1, Mode: "bogus"},
	} {
		if err := opts.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v, want nil", opts, err)
		}
	}
}

// TestWatchLoopValidate checks the rules of --interval and --jitter, which
// the CLI and the SDK ask the loop for: an interval that is not positive is
// ErrInvalidInterval itself, unless a single iteration was asked for; a
// negative jitter is ErrInvalidJitter itself; the interval is judged first;
// and the other fields have no rule.
func TestWatchLoopValidate(t *testing.T) {
	for _, tc := range []struct {
		name string
		loop WatchLoop
		want error
	}{
		{"the zero loop", WatchLoop{}, ErrInvalidInterval},
		{"a negative interval", WatchLoop{Interval: -time.Second}, ErrInvalidInterval},
		{"no interval, once", WatchLoop{Once: true}, nil},
		{"a negative interval, once", WatchLoop{Interval: -time.Second, Once: true}, nil},
		{"a negative jitter", WatchLoop{Interval: time.Second, Jitter: -1}, ErrInvalidJitter},
		{"a negative jitter, once", WatchLoop{Once: true, Jitter: -1}, ErrInvalidJitter},
		{"both wrong: the interval first", WatchLoop{Jitter: -1}, ErrInvalidInterval},
		{"a positive interval", WatchLoop{Interval: time.Nanosecond}, nil},
		{"an interval and a jitter", WatchLoop{Interval: time.Second, Jitter: time.Second}, nil},
		{"fields without a rule", WatchLoop{Interval: time.Second, ExitAfterErrors: -3, MaxBackoff: -time.Second}, nil},
	} {
		if err := tc.loop.Validate(); err != tc.want {
			t.Errorf("%s: Validate() = %v, want %v itself", tc.name, err, tc.want)
		}
	}
}

// TestResetAllowed checks the one rule that lets a sync rebuild the sidecar
// without being asked: the amend mode, exactly; append, and a mode that is
// not one, do not.
func TestResetAllowed(t *testing.T) {
	for mode, want := range map[domain.HistoryMode]bool{
		domain.HistoryModeAmend:  true,
		domain.HistoryModeAppend: false,
		"":                       false,
		"Amend":                  false,
	} {
		if got := ResetAllowed(mode); got != want {
			t.Errorf("ResetAllowed(%q) = %v, want %v", mode, got, want)
		}
	}
}
