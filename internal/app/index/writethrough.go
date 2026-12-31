package index

import (
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// WriteThroughMinBackoff is the wait after the first failed sync of a
// write-through; every further failure in a row doubles it, up to
// DefaultWatchMaxBackoff, the cap of `index watch`.
const WriteThroughMinBackoff = time.Second

// WriteThroughPolicy decides when a process that stays resident on a
// repository (`ledgerdb serve --index-db`) brings its sidecar to main after
// a request (the write-through), and not again right after a sync that
// failed.
//
// A driver asks it in two steps, once per request and in this order: Due,
// with the head of main after the request and whether the request wrote
// what an index reads; Ran, with the outcome of the sync Due asked for.
//
// Invariants: only Ran changes Indexed, Failures, Behind, Err and
// NotBefore; a driver sets Clock once and reads the rest to log. Failures
// is zero exactly while the last sync succeeded, or none ran; Behind, Err
// and NotBefore mean something only while it is not.
// Concurrency: not safe for concurrent use; it belongs to the goroutine
// that answers the requests of one repository.
// Why a plain struct with its state in the open: as
// maintenance.DuePolicy, the other policy of a resident process; the state
// is what a driver reports and a test compares.
// Why a backoff: a sidecar that cannot be opened would otherwise cost every
// request, reads included, a sync that fails the same way.
// Its driver is `ledgerdb serve`: writeThrough (internal/cli) asks it after
// every request and holds none of these rules itself.
type WriteThroughPolicy struct {
	// Clock times the backoff after a failed sync.
	Clock chain.Clock

	// Indexed is the commit of main the last successful sync reached; ""
	// before the first. Any other head (written by a request or by another
	// process) makes a sync due.
	Indexed string
	// Failures counts the failed syncs in a row.
	Failures int
	// Behind is the head of main the last failed sync was tried for, and
	// Err its error, which a request that changed nothing gets again
	// instead of the same sync until NotBefore.
	Behind    string
	Err       error
	NotBefore time.Time
}

// Due says what the request that left main at head asks of the sidecar:
// a sync (sync is true), the failure of the last sync again (failed is its
// error), or nothing (neither). wrote says that the request ran, on the
// repository, a command that changes what an index reads, whatever main
// did.
//
// Requires: head is "" for a main without a commit, and for one that
// cannot be read: there is then no commit to bring the sidecar to.
// Guarantees: a request that wrote always syncs. One that did not syncs
// when main is at a commit other than Indexed (moved by this request,
// missed by an earlier failed sync, or moved by another process), unless
// the last sync failed for this very head and its backoff is not over (at
// NotBefore itself it is over): the request then changed nothing a new
// sync could see, and is answered with that failure.
// Concurrency: see WriteThroughPolicy; it reads the clock at most once,
// inside a backoff, and changes nothing.
func (p *WriteThroughPolicy) Due(head string, wrote bool) (sync bool, failed error) {
	if wrote {
		return true, nil
	}
	if head == "" || head == p.Indexed {
		return false, nil
	}
	if p.Failures > 0 && head == p.Behind && p.Clock.Now().Before(p.NotBefore) {
		return false, p.Err
	}
	return true, nil
}

// Ran records the outcome of the sync Due asked for, result and err as
// SyncService.Sync returned them, for a main that was at head, and returns
// the wait before a request that changes nothing runs the same sync again:
// zero after a success.
//
// Requires: head is the head Due was asked with.
// Guarantees: a success makes result.LastCommit the commit Indexed and
// clears Failures and NotBefore. A failure counts in Failures, keeps head
// and err as Behind and Err, and moves NotBefore to the clock's time plus
// the wait, which is WriteThroughMinBackoff doubled by every failure before
// it in a row, at most DefaultWatchMaxBackoff (domain.Backoff, whose
// doubling stops at the cap, so no number of failures overflows it);
// Indexed stays.
// Concurrency: see WriteThroughPolicy; it reads the clock once, after a
// failure.
// Why the backoff starts when the sync ended, not when it began: a sync
// that fails slowly is not run again the moment it returns.
func (p *WriteThroughPolicy) Ran(head string, result SyncResult, err error) time.Duration {
	if err == nil {
		p.Indexed, p.Failures, p.NotBefore = result.LastCommit, 0, time.Time{}
		return 0
	}
	p.Failures++
	p.Behind, p.Err = head, err
	wait := domain.Backoff(WriteThroughMinBackoff, DefaultWatchMaxBackoff, p.Failures-1)
	p.NotBefore = p.Clock.Now().Add(wait)
	return wait
}
