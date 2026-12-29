package maintenance

import (
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The wait after a failed idle run: DueMinBackoff after the first failure,
// doubled by every further failure in a row, never more than DueMaxBackoff.
const (
	DueMinBackoff = time.Minute
	DueMaxBackoff = time.Hour
	// dueMaxDoublings is the number of doublings after which the wait has
	// passed DueMaxBackoff (one minute doubled six times is 64 minutes). The
	// doubling stops there, so that no number of failures overflows it.
	dueMaxDoublings = 6
)

// DuePolicy decides when a process that stays resident on a repository and
// sits idle (`ledgerdb serve`) runs maintenance on it: when the objects
// written since the last run pile up, and not again right after a run that
// failed.
//
// A driver asks it in three steps, once per idle period and in this order:
// Ready, before it counts the objects of the repository, so that a period
// the policy skips costs no walk of the object directory; Due, with the
// count; Ran, with the outcome of the run Due asked for. A count that
// cannot be read skips the period without telling the policy.
//
// Invariants: only Due and Ran change Baseline, Failures and NotBefore; a
// driver sets Enabled, Threshold and Clock once and reads the rest to log.
// Failures is zero exactly when NotBefore is the zero time. Baseline never
// exceeds the pending count of the last Due or the last clean run,
// whichever came last.
// Concurrency: not safe for concurrent use; it belongs to the goroutine
// that runs the idle periods of one repository.
// Why a plain struct with its state in the open: the state is three values
// a driver logs and a test compares, and getters for them would only add
// names.
// Why growth, and not the count alone, makes a run due: a geometric repack
// keeps small packs, and unreachable objects younger than the prune grace
// period stay loose, so the count a run leaves is rarely zero; a count that
// stays above Threshold would otherwise make every idle period run again.
// Why it is not called yet outside its tests: `ledgerdb serve` still holds
// these rules itself (maybeMaintain, internal/cli); the tests reproduce
// each of its decisions, so that it can call the policy instead.
type DuePolicy struct {
	// Enabled turns the policy on. When false no period is ever ready.
	Enabled bool
	// Threshold is the number of pending objects (domain.ObjectStats.
	// PendingObjects: loose, or outside the largest pack) that makes a run
	// due, and by which the count must have grown over Baseline. A driver
	// keeps it above zero.
	Threshold int64
	// Clock times the backoff after a failed run.
	Clock chain.Clock

	// Baseline is the pending count the last clean run left, lowered to any
	// smaller count seen since (another process packed the repository).
	// Zero before the first clean run.
	Baseline int64
	// Failures counts the failed runs in a row.
	Failures int
	// NotBefore is the time before which no run is attempted; the zero time
	// outside a backoff.
	NotBefore time.Time
}

// Ready reports whether this idle period may run maintenance at all: the
// policy is enabled and the backoff of the last failed run, if any, is over
// (at NotBefore itself it is over).
//
// Concurrency: see DuePolicy; it reads the clock once and changes nothing.
func (p *DuePolicy) Ready() bool {
	return p.Enabled && !p.Clock.Now().Before(p.NotBefore)
}

// Due reports whether a run is due for a repository whose objects count
// stats: at least Threshold objects are pending, and at least Threshold more
// than Baseline. It first lowers Baseline to the pending count when that is
// smaller, so that the objects written after another process packed the
// repository count from there.
//
// Requires: Ready returned true for this period.
// Concurrency: see DuePolicy.
func (p *DuePolicy) Due(stats domain.ObjectStats) bool {
	pending := stats.PendingObjects
	p.Baseline = min(p.Baseline, pending)
	return pending >= p.Threshold && pending-p.Baseline >= p.Threshold
}

// Ran records the outcome of the run Due asked for, result and err as
// RunService.Run returned them, and returns the wait before the next
// attempt: zero after a clean run.
//
// Guarantees: a failure counts in Failures and moves NotBefore to the
// clock's time plus the wait, which is DueMinBackoff doubled by every
// failure before it in a row, at most DueMaxBackoff, so that a missing git
// binary or a busy repository does not cost every idle period; Baseline
// stays. A clean run clears Failures and NotBefore and makes the pending
// count it left (result.After) the Baseline.
// Concurrency: see DuePolicy; it reads the clock once, after a failure.
// Why the backoff starts when the run ended, not when it began: a run that
// fails slowly (a lock it waited for) is not retried the moment it returns.
func (p *DuePolicy) Ran(result RunResult, err error) time.Duration {
	if err == nil {
		p.Failures, p.NotBefore, p.Baseline = 0, time.Time{}, result.After.PendingObjects
		return 0
	}
	p.Failures++
	wait := min(DueMinBackoff<<min(p.Failures-1, dueMaxDoublings), DueMaxBackoff)
	p.NotBefore = p.Clock.Now().Add(wait)
	return wait
}
