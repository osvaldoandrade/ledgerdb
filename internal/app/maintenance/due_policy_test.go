package maintenance

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The tests of DuePolicy compare it with serveScheduler, the same rules of
// idle maintenance written as one function that keeps its own state:
// duePeriod drives the policy the way its driver does (maybeMaintain of
// `ledgerdb serve`, internal/cli/cmd_serve.go), and the tests compare the
// two, on the script serve's own test runs, on a table with a row per branch
// and on random sequences of idle periods.

// dueStart is the instant the clocks of these tests start at; nothing
// writes it.
var dueStart = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

// errDueRun is the failure of a scripted maintenance run.
var errDueRun = errors.New("repository is busy")

// serveScheduler is the reference the policy is compared with: the
// scheduling state of idle maintenance and its decision in one function.
// The count of pending objects and the run come as arguments instead of
// ports, and what a driver logs is returned.
//
// Concurrency: owned by one test.
type serveScheduler struct {
	autoMaintain        bool
	looseThreshold      int64
	now                 func() time.Time
	pendingAfterLastRun int64
	failures            int
	nextAttempt         time.Time
}

// period is what one idle period did: whether the objects were counted,
// whether maintenance ran, and the wait a failed run announced.
type period struct {
	counted, ran bool
	backoff      time.Duration
}

// maybeMaintain is one idle period of the reference: pending and countErr
// are what counting the objects returned, run runs maintenance.
func (s *serveScheduler) maybeMaintain(pending int64, countErr error, run func() (RunResult, error)) period {
	const (
		autoMaintenanceMinBackoff = time.Minute
		autoMaintenanceMaxBackoff = time.Hour
	)
	if !s.autoMaintain || s.now().Before(s.nextAttempt) {
		return period{}
	}
	if countErr != nil {
		return period{counted: true}
	}
	s.pendingAfterLastRun = min(s.pendingAfterLastRun, pending) // lower once another process packed
	if pending < s.looseThreshold || pending-s.pendingAfterLastRun < s.looseThreshold {
		return period{counted: true}
	}
	result, err := run()
	if err != nil {
		s.failures++
		backoff := min(autoMaintenanceMinBackoff<<min(s.failures-1, 6), autoMaintenanceMaxBackoff)
		s.nextAttempt = s.now().Add(backoff)
		return period{counted: true, ran: true, backoff: backoff}
	}
	s.failures = 0
	s.nextAttempt = time.Time{}
	s.pendingAfterLastRun = result.After.PendingObjects
	return period{counted: true, ran: true}
}

// dueNow returns the reading of clock as the function serveScheduler keeps
// for its clock. Not clock.Now: fakes.Clock.Now has a value receiver, so
// that method value would read a copy of the clock made here, stopped at
// this instant.
func dueNow(clock *fakes.Clock) func() time.Time {
	return func() time.Time { return clock.At }
}

// duePeriod is one idle period of a driver of p: Ready before the count,
// Due with it, Ran with the outcome of the run. A count that fails skips
// the period without telling the policy.
func duePeriod(p *DuePolicy, pending int64, countErr error, run func() (RunResult, error)) period {
	if !p.Ready() {
		return period{}
	}
	if countErr != nil {
		return period{counted: true}
	}
	if !p.Due(domain.ObjectStats{PendingObjects: pending}) {
		return period{counted: true}
	}
	return period{counted: true, ran: true, backoff: p.Ran(run())}
}

// TestDuePolicyConstants pins the two bounds of the backoff at the values
// serveScheduler states (autoMaintenanceMinBackoff,
// autoMaintenanceMaxBackoff).
func TestDuePolicyConstants(t *testing.T) {
	if DueMinBackoff != time.Minute || DueMaxBackoff != time.Hour {
		t.Fatalf("backoff from %v to %v, want 1m0s to 1h0m0s", DueMinBackoff, DueMaxBackoff)
	}
}

// TestDuePolicyServeScript runs, on the policy, the script of serve's own
// scheduling test (TestServeMaintenanceScheduling, internal/cli) with its
// assertions: nothing below the threshold, a run at it, none again until
// the count grows by a threshold over what the last run left; a failure
// backs off, doubling up to the cap, and a success resets the backoff; a
// lower count (another process packed) lowers the baseline; a policy that
// is not enabled runs nothing.
func TestDuePolicyServeScript(t *testing.T) {
	clock := &fakes.Clock{At: dueStart}
	pending := int64(0)
	runs := 0
	var nextErr error
	p := &DuePolicy{Enabled: true, Threshold: 100, Clock: clock}
	idle := func() {
		duePeriod(p, pending, nil, func() (RunResult, error) {
			runs++
			if nextErr != nil {
				return RunResult{}, nextErr
			}
			// A geometric repack keeps small packs; unreachable objects
			// younger than the grace period stay loose.
			return RunResult{After: domain.ObjectStats{PendingObjects: 60}}, nil
		})
	}

	pending = 99
	idle()
	if runs != 0 {
		t.Fatal("below the threshold nothing runs")
	}
	pending = 100
	idle()
	if runs != 1 {
		t.Fatal("at the threshold maintenance runs")
	}
	pending = 150
	idle()
	if runs != 1 {
		t.Fatal("leftover loose objects must not retrigger maintenance until the count grows by a threshold")
	}
	pending = 160
	nextErr = errDueRun
	idle()
	if runs != 2 || !p.NotBefore.Equal(clock.At.Add(DueMinBackoff)) {
		t.Fatalf("a failure must back off, runs=%d next=%v", runs, p.NotBefore)
	}
	idle()
	if runs != 2 {
		t.Fatal("no attempt during the backoff")
	}
	clock.At = clock.At.Add(DueMinBackoff)
	idle()
	if runs != 3 || !p.NotBefore.Equal(clock.At.Add(2*DueMinBackoff)) {
		t.Fatalf("the backoff must double, runs=%d next=%v", runs, p.NotBefore)
	}
	for range 10 {
		clock.At = p.NotBefore
		idle()
	}
	if got := p.NotBefore.Sub(clock.At); got != DueMaxBackoff {
		t.Fatalf("the backoff must be capped, got %v", got)
	}
	clock.At = p.NotBefore
	nextErr = nil
	idle()
	if p.Failures != 0 || !p.NotBefore.IsZero() || p.Baseline != 60 {
		t.Fatalf("success must reset the backoff: %+v", p)
	}
	pending = 10
	idle()
	if p.Baseline != 10 {
		t.Fatal("an external repack must lower the baseline")
	}
	p.Enabled = false
	pending = 1000
	runsBefore := runs
	idle()
	if runs != runsBefore {
		t.Fatal("a policy that is not enabled must run nothing")
	}
}

// TestDuePolicyDecisions has a row per branch of serve's decision: the
// state the period starts in, what the count and the run return, and what
// the period must do and leave. Each row is checked on the policy and on
// serveScheduler, so the table also says what serve does.
func TestDuePolicyDecisions(t *testing.T) {
	inBackoff := dueStart.Add(time.Minute)
	cases := []struct {
		name string
		// the state before the period, at dueStart
		disabled  bool
		baseline  int64
		failures  int
		notBefore time.Time
		// the period
		pending  int64
		countErr error
		after    int64 // pending count a clean run leaves
		runErr   error
		// what it does and leaves
		want          period
		wantBaseline  int64
		wantFailures  int
		wantNotBefore time.Time
	}{
		{name: "not enabled: nothing is counted, whatever is pending", disabled: true, pending: 1 << 40,
			want: period{}},
		{name: "inside the backoff: nothing is counted", failures: 1, notBefore: inBackoff, pending: 1000,
			want: period{}, wantFailures: 1, wantNotBefore: inBackoff},
		{name: "the backoff ends at its instant, not after it", failures: 1, notBefore: dueStart, pending: 100, after: 7,
			want: period{counted: true, ran: true}, wantBaseline: 7},
		{name: "a backoff that ended in the past", failures: 3, notBefore: dueStart.Add(-time.Second), pending: 100, after: 7,
			want: period{counted: true, ran: true}, wantBaseline: 7},
		{name: "the count fails: the period is skipped and the state stays", baseline: 40, pending: 5, countErr: errors.New("read objects: boom"),
			want: period{counted: true}, wantBaseline: 40},
		{name: "one object below the threshold", pending: 99,
			want: period{counted: true}},
		{name: "at the threshold", pending: 100, after: 60,
			want: period{counted: true, ran: true}, wantBaseline: 60},
		{name: "above the threshold but grown by less than it", baseline: 60, pending: 159,
			want: period{counted: true}, wantBaseline: 60},
		{name: "grown by exactly the threshold", baseline: 60, pending: 160, after: 61,
			want: period{counted: true, ran: true}, wantBaseline: 61},
		{name: "a count below the baseline lowers it", baseline: 60, pending: 10,
			want: period{counted: true}, wantBaseline: 10},
		{name: "a count that lowers the baseline has not grown over it", baseline: 500, pending: 100,
			want: period{counted: true}, wantBaseline: 100},
		{name: "growth is counted from the lowered baseline", baseline: 100, pending: 200, after: 0,
			want: period{counted: true, ran: true}, wantBaseline: 0},
		{name: "a clean run leaves more than it found", baseline: 0, pending: 100, after: 250,
			want: period{counted: true, ran: true}, wantBaseline: 250},
		{name: "a clean run clears the failures", failures: 4, notBefore: dueStart.Add(-time.Hour), pending: 100, after: 3,
			want: period{counted: true, ran: true}, wantBaseline: 3},
		{name: "the first failure waits a minute and keeps the baseline", baseline: 20, pending: 120, runErr: errDueRun,
			want: period{counted: true, ran: true, backoff: time.Minute}, wantBaseline: 20, wantFailures: 1, wantNotBefore: dueStart.Add(time.Minute)},
		{name: "the second failure in a row waits two", failures: 1, notBefore: dueStart, pending: 100, runErr: errDueRun,
			want: period{counted: true, ran: true, backoff: 2 * time.Minute}, wantFailures: 2, wantNotBefore: dueStart.Add(2 * time.Minute)},
		{name: "the sixth waits thirty-two", failures: 5, pending: 100, runErr: errDueRun,
			want: period{counted: true, ran: true, backoff: 32 * time.Minute}, wantFailures: 6, wantNotBefore: dueStart.Add(32 * time.Minute)},
		{name: "the seventh is capped at an hour", failures: 6, pending: 100, runErr: errDueRun,
			want: period{counted: true, ran: true, backoff: time.Hour}, wantFailures: 7, wantNotBefore: dueStart.Add(time.Hour)},
		{name: "any number of failures stays at an hour", failures: 1 << 20, pending: 100, runErr: errDueRun,
			want: period{counted: true, ran: true, backoff: time.Hour}, wantFailures: 1<<20 + 1, wantNotBefore: dueStart.Add(time.Hour)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := func() (RunResult, error) {
				return RunResult{After: domain.ObjectStats{PendingObjects: tc.after}}, tc.runErr
			}
			clock := &fakes.Clock{At: dueStart}
			p := &DuePolicy{Enabled: !tc.disabled, Threshold: 100, Clock: clock, Baseline: tc.baseline, Failures: tc.failures, NotBefore: tc.notBefore}
			if got := duePeriod(p, tc.pending, tc.countErr, run); got != tc.want {
				t.Fatalf("policy: period %+v, want %+v", got, tc.want)
			}
			if p.Baseline != tc.wantBaseline || p.Failures != tc.wantFailures || !p.NotBefore.Equal(tc.wantNotBefore) {
				t.Fatalf("policy: baseline %d failures %d not before %v; want %d, %d, %v", p.Baseline, p.Failures, p.NotBefore, tc.wantBaseline, tc.wantFailures, tc.wantNotBefore)
			}

			serve := &serveScheduler{autoMaintain: !tc.disabled, looseThreshold: 100, now: dueNow(clock), pendingAfterLastRun: tc.baseline, failures: tc.failures, nextAttempt: tc.notBefore}
			if got := serve.maybeMaintain(tc.pending, tc.countErr, run); got != tc.want {
				t.Fatalf("serve: period %+v, want %+v", got, tc.want)
			}
			if serve.pendingAfterLastRun != tc.wantBaseline || serve.failures != tc.wantFailures || !serve.nextAttempt.Equal(tc.wantNotBefore) {
				t.Fatalf("serve: baseline %d failures %d next attempt %v; want %d, %d, %v", serve.pendingAfterLastRun, serve.failures, serve.nextAttempt, tc.wantBaseline, tc.wantFailures, tc.wantNotBefore)
			}
		})
	}
}

// TestDuePolicyNotEnabledNeverReadsTheClock checks that a policy that is
// not enabled answers without its clock: a driver may build one without a
// clock when maintenance is switched off.
func TestDuePolicyNotEnabledNeverReadsTheClock(t *testing.T) {
	if (&DuePolicy{Threshold: 1}).Ready() {
		t.Fatal("a policy that is not enabled is never ready")
	}
}

// TestDuePolicyMatchesServeOnRandomPeriods drives the policy and
// serveScheduler through the same random sequences of idle periods
// (time passing or standing still, counts that rise, fall and fail, runs
// that fail and succeed, the policy switched off and on) and requires the
// same decision and the same state after every period. The sequences come
// from fixed seeds, so a failure names a sequence that fails again.
//
// Time: O(s·n) | Space: O(1), where s is the number of seeds and n the
// number of periods of a sequence.
func TestDuePolicyMatchesServeOnRandomPeriods(t *testing.T) {
	steps := []time.Duration{0, 0, time.Second, 30 * time.Second, time.Minute, 5 * time.Minute, time.Hour}
	for seed := uint64(1); seed <= 200; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0))
		clock := &fakes.Clock{At: dueStart}
		threshold := int64(1 + rng.IntN(200))
		p := &DuePolicy{Enabled: true, Threshold: threshold, Clock: clock}
		serve := &serveScheduler{autoMaintain: true, looseThreshold: threshold, now: dueNow(clock)}
		for i := range 300 {
			clock.At = clock.At.Add(steps[rng.IntN(len(steps))])
			if rng.IntN(40) == 0 {
				p.Enabled = !p.Enabled
				serve.autoMaintain = p.Enabled
			}
			pending := rng.Int64N(4 * threshold)
			var countErr, runErr error
			if rng.IntN(10) == 0 {
				countErr = errors.New("count failed")
			}
			if rng.IntN(3) == 0 {
				runErr = errDueRun
			}
			after := rng.Int64N(2 * threshold)
			run := func() (RunResult, error) {
				return RunResult{After: domain.ObjectStats{PendingObjects: after}}, runErr
			}

			got, want := duePeriod(p, pending, countErr, run), serve.maybeMaintain(pending, countErr, run)
			state := fmt.Sprintf("baseline %d failures %d not before %v", p.Baseline, p.Failures, p.NotBefore)
			wantState := fmt.Sprintf("baseline %d failures %d not before %v", serve.pendingAfterLastRun, serve.failures, serve.nextAttempt)
			if got != want || state != wantState {
				t.Fatalf("seed %d, period %d (pending %d, threshold %d):\npolicy %+v, %s\n serve %+v, %s", seed, i, pending, threshold, got, state, want, wantState)
			}
		}
	}
}

// TestDuePolicyBackoffSequence pins the wait after each failed run in a
// row: one minute, doubled by every further failure and capped at one hour,
// whatever the number of failures (a count that keeps growing must not
// overflow the doubling), and the instant before which no run is attempted.
func TestDuePolicyBackoffSequence(t *testing.T) {
	clock := &fakes.Clock{At: dueStart}
	p := DuePolicy{Enabled: true, Threshold: 1, Clock: clock}
	m := time.Minute
	want := []time.Duration{m, 2 * m, 4 * m, 8 * m, 16 * m, 32 * m, 60 * m, 60 * m, 60 * m}
	for i := 0; i < 200; i++ {
		wait := p.Ran(RunResult{}, errDueRun)
		wantWait := 60 * m
		if i < len(want) {
			wantWait = want[i]
		}
		if wait != wantWait || p.Failures != i+1 || !p.NotBefore.Equal(dueStart.Add(wantWait)) {
			t.Fatalf("failure %d: wait %v until %v, want %v until %v", i+1, wait, p.NotBefore, wantWait, dueStart.Add(wantWait))
		}
	}
	if wait := p.Ran(RunResult{}, nil); wait != 0 || p.Failures != 0 || !p.NotBefore.IsZero() {
		t.Fatalf("a clean run left wait %v, %d failures, not before %v", wait, p.Failures, p.NotBefore)
	}
}
