package index

// CombinedObserver fans out Observer callbacks to multiple observers. The
// order of notification matches the order observers were supplied.
//
// It exists because a SyncService has one observer (Options.Observer) while
// `index watch` feeds two: the metrics and the audit log.
//
// Invariants: built by NewCombinedObserver, it holds at least two observers,
// none of them an untyped nil, and the list never changes afterwards.
// Concurrency: it has no lock and no state besides that list, so it is as
// safe for concurrent use as the observers it holds.
// Why one after the other, in the caller's goroutine: Observer callbacks must
// not block, so calling them in turn is cheap, needs no goroutine and keeps
// the effects predictable: an observer that panics or blocks affects the
// ones after it, never the ones before.
type CombinedObserver struct {
	observers []Observer
}

// NewCombinedObserver returns an Observer that fans out to all non-nil
// supplied observers. When no observers are supplied it returns nil, so the
// service is built without an observer.
//
// Guarantees: nil when nothing is left after dropping the untyped nils; the
// one observer left, unwrapped, so that its callbacks cost no extra dispatch;
// otherwise a *CombinedObserver over the rest, in the order given. Only
// untyped nils are dropped: a nil pointer stored in an Observer is kept, and
// its first callback may panic, so a caller that holds optional observers in
// typed variables leaves the nil ones out itself, as `index watch` does.
// Concurrency: no shared state; safe to call from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(observers).
func NewCombinedObserver(observers ...Observer) Observer {
	filtered := make([]Observer, 0, len(observers))
	for _, observer := range observers {
		if observer != nil {
			filtered = append(filtered, observer)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	if len(filtered) == 1 {
		return filtered[0]
	}
	return &CombinedObserver{observers: filtered}
}

// OnTxApplied hands one applied transaction to every observer, in order.
// Concurrency: see CombinedObserver.
//
// Time: O(n) | Space: O(1), where n is the number of observers, besides what
// their callbacks cost.
func (c *CombinedObserver) OnTxApplied(event TxEvent) {
	for _, observer := range c.observers {
		observer.OnTxApplied(event)
	}
}

// OnSyncError hands one failed sync, with its collection and reason, to
// every observer, in order. Concurrency: see CombinedObserver.
//
// Time: O(n) | Space: O(1), with n as in OnTxApplied.
func (c *CombinedObserver) OnSyncError(collection, reason string) {
	for _, observer := range c.observers {
		observer.OnSyncError(collection, reason)
	}
}

// OnSyncDuration hands the wall time of one sync to every observer, in
// order. Concurrency: see CombinedObserver.
//
// Time: O(n) | Space: O(1), with n as in OnTxApplied.
func (c *CombinedObserver) OnSyncDuration(seconds float64) {
	for _, observer := range c.observers {
		observer.OnSyncDuration(seconds)
	}
}

// OnSyncSuccess hands the result of one successful sync to every observer,
// in order. Concurrency: see CombinedObserver.
//
// Time: O(n) | Space: O(1), with n as in OnTxApplied.
func (c *CombinedObserver) OnSyncSuccess(result SyncResult) {
	for _, observer := range c.observers {
		observer.OnSyncSuccess(result)
	}
}
