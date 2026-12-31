package index

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The tests of WriteThroughPolicy compare it with serveWriteThrough, the
// rules of the write-through of `ledgerdb serve` as serve held them itself,
// written as one function that keeps its own state: throughStep drives the
// policy the way its driver does (writeThrough of serve,
// internal/cli/serve_sidecar.go), and the tests compare the two, on the
// script serve's own test runs, on a table with a row per branch and on
// random sequences of requests.

// throughStart is the instant the clocks of these tests start at; nothing
// writes it.
var throughStart = time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)

// errThroughSync is the failure of a scripted sync.
var errThroughSync = errors.New("open sqlite index: file is not a database")

// serveWriteThrough is the reference the policy is compared with: the state
// of the write-through of serve and its decision in one function, as serve
// held them before the policy existed. The head of main and the sync come
// as arguments instead of ports.
//
// Concurrency: owned by one test.
type serveWriteThrough struct {
	now         func() time.Time
	indexedHead string
	behind      struct {
		failures int
		head     string
		message  string
		retryAt  time.Time
	}
}

// through is what the write-through of one request did: whether it ran a
// sync, and what the response of the request says of the sidecar ("" for
// nothing, "ok <commit>" for a success, else the text of the failure).
type through struct {
	synced bool
	said   string
}

// writeThrough is the write-through of one request of the reference: head
// is main after the request, wrote says the request wrote what an index
// reads, and sync runs the sync.
func (s *serveWriteThrough) writeThrough(head string, wrote bool, sync func() (SyncResult, error)) through {
	const writeThroughBackoff = time.Second
	moved := head != "" && head != s.indexedHead
	if !moved && !wrote {
		return through{}
	}
	if s.behind.failures > 0 && head == s.behind.head && s.now().Before(s.behind.retryAt) && !wrote {
		return through{said: s.behind.message}
	}
	result, err := sync()
	if err == nil {
		s.indexedHead = result.LastCommit
		s.behind.failures, s.behind.retryAt = 0, time.Time{}
		return through{synced: true, said: "ok " + result.LastCommit}
	}
	s.behind.failures++
	s.behind.head, s.behind.message = head, err.Error()
	// Six doublings pass the cap, so no number of failures overflows the wait.
	wait := min(writeThroughBackoff<<min(s.behind.failures-1, 6), DefaultWatchMaxBackoff)
	s.behind.retryAt = s.now().Add(wait)
	return through{synced: true, said: err.Error()}
}

// throughNow returns the reading of clock as the function serveWriteThrough
// keeps for its clock. Not clock.Now: fakes.Clock.Now has a value receiver,
// so that method value would read a copy of the clock made here, stopped at
// this instant.
func throughNow(clock *fakes.Clock) func() time.Time {
	return func() time.Time { return clock.At }
}

// throughStep is the write-through of one request of a driver of p: Due
// with the head and whether the request wrote, then, when a sync is due,
// the sync and Ran with its outcome.
func throughStep(p *WriteThroughPolicy, head string, wrote bool, sync func() (SyncResult, error)) through {
	due, failed := p.Due(head, wrote)
	switch {
	case due:
	case failed != nil:
		return through{said: failed.Error()}
	default:
		return through{}
	}
	result, err := sync()
	p.Ran(head, result, err)
	if err != nil {
		return through{synced: true, said: err.Error()}
	}
	return through{synced: true, said: "ok " + result.LastCommit}
}

// TestWriteThroughPolicyConstants pins the two bounds of the backoff at the
// values serve held (a second, doubling up to the cap of index watch).
func TestWriteThroughPolicyConstants(t *testing.T) {
	if WriteThroughMinBackoff != time.Second || DefaultWatchMaxBackoff != time.Minute {
		t.Fatalf("backoff from %v to %v, want 1s to 1m0s", WriteThroughMinBackoff, DefaultWatchMaxBackoff)
	}
}

// TestWriteThroughPolicyServeScript runs, on the policy, the script of
// serve's own test of the backoff (TestServeWriteThroughBacksOffAfterAFailure,
// internal/cli) with its assertions: once a sync failed, a request that
// changed nothing does not run the same sync again before the wait is over,
// and still reports the failure; the wait starts at one second and doubles;
// a write, or a main that moved, is tried at once; the wait never passes
// the cap of index watch; a success ends the backoff, and a read with the
// sidecar at main asks for nothing.
func TestWriteThroughPolicyServeScript(t *testing.T) {
	clock := &fakes.Clock{At: throughStart}
	p := &WriteThroughPolicy{Clock: clock}
	head, syncs := "c1", 0
	var syncErr error
	request := func(wrote bool) through {
		return throughStep(p, head, wrote, func() (SyncResult, error) {
			syncs++
			return SyncResult{LastCommit: head}, syncErr
		})
	}
	failed := func(what string, got through, want int) {
		t.Helper()
		if got.said != errThroughSync.Error() || syncs != want {
			t.Fatalf("%s: said %q after %d sync(s); want the failure reported after %d sync(s)", what, got.said, syncs, want)
		}
	}

	syncErr = errThroughSync
	failed("the first read behind main", request(false), 1)
	failed("a read during the backoff", request(false), 1)
	clock.At = clock.At.Add(WriteThroughMinBackoff - time.Millisecond)
	failed("a read just before the backoff ends", request(false), 1)
	clock.At = clock.At.Add(time.Millisecond)
	failed("a read once the backoff is over", request(false), 2)
	clock.At = clock.At.Add(2*WriteThroughMinBackoff - time.Millisecond)
	failed("a read before the doubled backoff ends", request(false), 2)

	failed("a write during the backoff", request(true), 3)
	head = "c2"
	failed("a read after main moved", request(false), 4)

	for range 12 {
		clock.At = p.NotBefore
		request(false)
	}
	if wait := p.NotBefore.Sub(clock.At); wait != DefaultWatchMaxBackoff {
		t.Errorf("the backoff after many failures is %v, want the cap %v", wait, DefaultWatchMaxBackoff)
	}

	syncErr = nil
	clock.At = p.NotBefore
	if ok := request(false); ok.said != "ok c2" || p.Failures != 0 || !p.NotBefore.IsZero() || p.Indexed != "c2" {
		t.Fatalf("a sync that succeeds: said %q and left %+v; want a success that ends the backoff", ok.said, p)
	}
	if again := request(false); again != (through{}) {
		t.Errorf("a read with the sidecar at main again: %+v, want nothing", again)
	}
}

// TestWriteThroughPolicyDecisions has a row per branch of serve's decision:
// the state the request finds, the head it leaves and whether it wrote,
// what the sync returns, and what the write-through must do and leave. Each
// row is checked on the policy and on serveWriteThrough, so the table also
// says what serve did.
func TestWriteThroughPolicyDecisions(t *testing.T) {
	inBackoff := throughStart.Add(time.Second)
	cases := []struct {
		name string
		// the state before the request, at throughStart
		indexed   string
		failures  int
		behind    string
		notBefore time.Time
		// the request
		head    string
		wrote   bool
		reached string // the commit a clean sync reaches
		syncErr error
		// what it does and leaves
		want          through
		wantIndexed   string
		wantFailures  int
		wantBehind    string
		wantNotBefore time.Time
	}{
		{name: "main has no commit and nothing was written: nothing to do",
			want: through{}},
		{name: "main cannot be read after a sidecar was indexed: nothing to do", indexed: "c1",
			want: through{}, wantIndexed: "c1"},
		{name: "the sidecar is at main: nothing to do", indexed: "c1", head: "c1",
			want: through{}, wantIndexed: "c1"},
		{name: "main moved: a sync", indexed: "c1", head: "c2", reached: "c2",
			want: through{synced: true, said: "ok c2"}, wantIndexed: "c2"},
		{name: "the first commit of main: a sync", head: "c1", reached: "c1",
			want: through{synced: true, said: "ok c1"}, wantIndexed: "c1"},
		{name: "a write with the sidecar at main: a sync", indexed: "c1", head: "c1", wrote: true, reached: "c1",
			want: through{synced: true, said: "ok c1"}, wantIndexed: "c1"},
		{name: "a write to a main without a commit: a sync", wrote: true,
			want: through{synced: true, said: "ok "}},
		{name: "a sync reaches another commit than the head it was asked for", indexed: "c1", head: "c2", reached: "c3",
			want: through{synced: true, said: "ok c3"}, wantIndexed: "c3"},
		{name: "inside the backoff a read repeats the failure", indexed: "c1", failures: 1, behind: "c2", notBefore: inBackoff, head: "c2",
			want: through{said: errThroughSync.Error()}, wantIndexed: "c1", wantFailures: 1, wantBehind: "c2", wantNotBefore: inBackoff},
		{name: "inside the backoff a write syncs", indexed: "c1", failures: 1, behind: "c2", notBefore: inBackoff, head: "c2", wrote: true, reached: "c2",
			want: through{synced: true, said: "ok c2"}, wantIndexed: "c2", wantBehind: "c2"},
		{name: "inside the backoff a main that moved syncs", indexed: "c1", failures: 1, behind: "c2", notBefore: inBackoff, head: "c3", reached: "c3",
			want: through{synced: true, said: "ok c3"}, wantIndexed: "c3", wantBehind: "c2"},
		{name: "inside the backoff a main back where the sidecar is asks nothing", indexed: "c1", failures: 1, behind: "c2", notBefore: inBackoff, head: "c1",
			want: through{}, wantIndexed: "c1", wantFailures: 1, wantBehind: "c2", wantNotBefore: inBackoff},
		{name: "the backoff ends at its instant, not after it", indexed: "c1", failures: 1, behind: "c2", notBefore: throughStart, head: "c2", reached: "c2",
			want: through{synced: true, said: "ok c2"}, wantIndexed: "c2", wantBehind: "c2"},
		{name: "a success clears the failures", indexed: "c1", failures: 4, behind: "c2", notBefore: throughStart.Add(-time.Hour), head: "c2", reached: "c2",
			want: through{synced: true, said: "ok c2"}, wantIndexed: "c2", wantBehind: "c2"},
		{name: "the first failure waits a second and keeps what was indexed", indexed: "c1", head: "c2", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantIndexed: "c1", wantFailures: 1, wantBehind: "c2", wantNotBefore: throughStart.Add(time.Second)},
		{name: "the second failure in a row waits two", indexed: "c1", failures: 1, behind: "c2", notBefore: throughStart, head: "c2", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantIndexed: "c1", wantFailures: 2, wantBehind: "c2", wantNotBefore: throughStart.Add(2 * time.Second)},
		{name: "a failure for another head moves the head the backoff is for", indexed: "c1", failures: 1, behind: "c2", notBefore: inBackoff, head: "c3", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantIndexed: "c1", wantFailures: 2, wantBehind: "c3", wantNotBefore: throughStart.Add(2 * time.Second)},
		{name: "the sixth waits thirty-two", failures: 5, head: "c2", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantFailures: 6, wantBehind: "c2", wantNotBefore: throughStart.Add(32 * time.Second)},
		{name: "the seventh is capped at a minute", failures: 6, head: "c2", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantFailures: 7, wantBehind: "c2", wantNotBefore: throughStart.Add(time.Minute)},
		{name: "any number of failures stays at a minute", failures: 1 << 20, head: "c2", syncErr: errThroughSync,
			want: through{synced: true, said: errThroughSync.Error()}, wantFailures: 1<<20 + 1, wantBehind: "c2", wantNotBefore: throughStart.Add(time.Minute)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sync := func() (SyncResult, error) { return SyncResult{LastCommit: tc.reached}, tc.syncErr }
			clock := &fakes.Clock{At: throughStart}
			p := &WriteThroughPolicy{Clock: clock, Indexed: tc.indexed, Failures: tc.failures, Behind: tc.behind, NotBefore: tc.notBefore}
			if tc.failures > 0 {
				p.Err = errThroughSync
			}
			if got := throughStep(p, tc.head, tc.wrote, sync); got != tc.want {
				t.Fatalf("policy: %+v, want %+v", got, tc.want)
			}
			if p.Indexed != tc.wantIndexed || p.Failures != tc.wantFailures || p.Behind != tc.wantBehind || !p.NotBefore.Equal(tc.wantNotBefore) {
				t.Fatalf("policy: indexed %q failures %d behind %q not before %v; want %q, %d, %q, %v",
					p.Indexed, p.Failures, p.Behind, p.NotBefore, tc.wantIndexed, tc.wantFailures, tc.wantBehind, tc.wantNotBefore)
			}

			serve := &serveWriteThrough{now: throughNow(clock), indexedHead: tc.indexed}
			serve.behind.failures, serve.behind.head, serve.behind.retryAt = tc.failures, tc.behind, tc.notBefore
			if tc.failures > 0 {
				serve.behind.message = errThroughSync.Error()
			}
			if got := serve.writeThrough(tc.head, tc.wrote, sync); got != tc.want {
				t.Fatalf("serve: %+v, want %+v", got, tc.want)
			}
			if serve.indexedHead != tc.wantIndexed || serve.behind.failures != tc.wantFailures || serve.behind.head != tc.wantBehind || !serve.behind.retryAt.Equal(tc.wantNotBefore) {
				t.Fatalf("serve: indexed %q failures %d behind %q retry at %v; want %q, %d, %q, %v",
					serve.indexedHead, serve.behind.failures, serve.behind.head, serve.behind.retryAt, tc.wantIndexed, tc.wantFailures, tc.wantBehind, tc.wantNotBefore)
			}
		})
	}
}

// TestWriteThroughPolicyReadsTheClockOnlyInsideABackoff checks that the
// policy answers without its clock while no sync has failed: a request
// whose sidecar is at main, and one that syncs with success, cost no
// reading of the time.
func TestWriteThroughPolicyReadsTheClockOnlyInsideABackoff(t *testing.T) {
	p := &WriteThroughPolicy{} // no clock: reading it would panic
	for _, wrote := range []bool{false, true} {
		due, failed := p.Due("c1", wrote)
		if !due || failed != nil {
			t.Fatalf("a main ahead of the sidecar (wrote %v): due %v, failed %v; want a sync", wrote, due, failed)
		}
		if wait := p.Ran("c1", SyncResult{LastCommit: "c1"}, nil); wait != 0 || p.Indexed != "c1" {
			t.Fatalf("a clean sync: wait %v, indexed %q; want none, at c1", wait, p.Indexed)
		}
		if due, failed := p.Due("c1", false); due || failed != nil {
			t.Fatalf("the sidecar at main: due %v, failed %v; want nothing", due, failed)
		}
	}
}

// TestWriteThroughPolicyMatchesServeOnRandomRequests drives the policy and
// serveWriteThrough through the same random sequences of requests (time
// passing or standing still, a main that stays, moves, goes back or cannot
// be read, requests that wrote or not, syncs that fail and succeed) and
// requires the same decision and the same state after every request. The
// sequences come from fixed seeds, so a failure names a sequence that fails
// again.
//
// Time: O(s·n) | Space: O(1), where s is the number of seeds and n the
// number of requests of a sequence.
func TestWriteThroughPolicyMatchesServeOnRandomRequests(t *testing.T) {
	steps := []time.Duration{0, 0, time.Millisecond, 500 * time.Millisecond, time.Second, 5 * time.Second, time.Minute}
	heads := []string{"", "c1", "c2", "c3"}
	for seed := uint64(1); seed <= 200; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0))
		clock := &fakes.Clock{At: throughStart}
		p := &WriteThroughPolicy{Clock: clock}
		serve := &serveWriteThrough{now: throughNow(clock)}
		head := ""
		for i := range 300 {
			clock.At = clock.At.Add(steps[rng.IntN(len(steps))])
			if rng.IntN(4) == 0 {
				head = heads[rng.IntN(len(heads))]
			}
			wrote := rng.IntN(5) == 0
			var syncErr error
			if rng.IntN(2) == 0 {
				syncErr = fmt.Errorf("sync %d of seed %d failed", i, seed)
			}
			reached := head
			sync := func() (SyncResult, error) { return SyncResult{LastCommit: reached}, syncErr }

			got, want := throughStep(p, head, wrote, sync), serve.writeThrough(head, wrote, sync)
			state := fmt.Sprintf("indexed %q failures %d behind %q not before %v", p.Indexed, p.Failures, p.Behind, p.NotBefore)
			wantState := fmt.Sprintf("indexed %q failures %d behind %q not before %v", serve.indexedHead, serve.behind.failures, serve.behind.head, serve.behind.retryAt)
			if got != want || state != wantState {
				t.Fatalf("seed %d, request %d (head %q, wrote %v): policy %+v (%s), serve %+v (%s)", seed, i, head, wrote, got, state, want, wantState)
			}
		}
	}
}
