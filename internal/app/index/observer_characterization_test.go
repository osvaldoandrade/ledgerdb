package index

import (
	"fmt"
	"reflect"
	"testing"
)

// Characterization tests of the observer fan-out (observer.go). They pin the
// order in which the observers of `index watch` (the metrics and the audit
// log, adapters of internal/infra/telemetry) hear each callback, and what the
// constructor returns for small inputs, so that the way they are combined
// does not change.

// charLoggedObserver appends every callback, with its arguments, to a log
// shared with other observers, so the log shows the order in which the
// fan-out reached them. A value of it is stateless; the log is not safe for
// concurrent use, which the fan-out never needs: it calls in turn.
type charLoggedObserver struct {
	name string
	log  *[]string
}

// OnTxApplied logs "<name> tx <event>".
func (o charLoggedObserver) OnTxApplied(event TxEvent) {
	*o.log = append(*o.log, fmt.Sprintf("%s tx %+v", o.name, event))
}

// OnSyncError logs "<name> error <collection> <reason>", both quoted.
func (o charLoggedObserver) OnSyncError(collection, reason string) {
	*o.log = append(*o.log, fmt.Sprintf("%s error %q %q", o.name, collection, reason))
}

// OnSyncDuration logs "<name> duration <seconds>".
func (o charLoggedObserver) OnSyncDuration(seconds float64) {
	*o.log = append(*o.log, fmt.Sprintf("%s duration %v", o.name, seconds))
}

// OnSyncSuccess logs "<name> success <result>".
func (o charLoggedObserver) OnSyncSuccess(result SyncResult) {
	*o.log = append(*o.log, fmt.Sprintf("%s success %+v", o.name, result))
}

// TestCharCombinedObserverNotifiesInOrder pins the fan-out: every callback
// reaches every observer, in the order they were given, with the arguments
// unchanged, and nil entries are skipped wherever they are. The watch
// command puts the metrics before the audit log; an observer that panics or
// blocks therefore affects the ones after it, not the ones before. A
// refactor that iterates a map or notifies concurrently would change the
// order.
func TestCharCombinedObserverNotifiesInOrder(t *testing.T) {
	var log []string
	a, b, c := charLoggedObserver{"a", &log}, charLoggedObserver{"b", &log}, charLoggedObserver{"c", &log}
	observer := NewCombinedObserver(nil, a, nil, b, c, nil)
	if _, ok := observer.(*CombinedObserver); !ok {
		t.Fatalf("three observers combine into %T, want *CombinedObserver", observer)
	}

	event := TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"}
	result := SyncResult{Reset: true, Fetched: true, Commits: 1, TxsApplied: 2, DocsUpserted: 3, DocsDeleted: 4, Collections: 5, LastCommit: "c1", Batches: 6, UniqueViolations: 7}
	observer.OnTxApplied(event)
	observer.OnSyncError("users", "missing_document")
	observer.OnSyncDuration(0.25)
	observer.OnSyncSuccess(result)

	want := []string{
		"a tx {TxID:t1 Collection:users DocID:u1 Op:put}",
		"b tx {TxID:t1 Collection:users DocID:u1 Op:put}",
		"c tx {TxID:t1 Collection:users DocID:u1 Op:put}",
		`a error "users" "missing_document"`,
		`b error "users" "missing_document"`,
		`c error "users" "missing_document"`,
		"a duration 0.25",
		"b duration 0.25",
		"c duration 0.25",
		"a success {Reset:true Fetched:true Commits:1 TxsApplied:2 DocsUpserted:3 DocsDeleted:4 Collections:5 LastCommit:c1 Batches:6 UniqueViolations:7}",
		"b success {Reset:true Fetched:true Commits:1 TxsApplied:2 DocsUpserted:3 DocsDeleted:4 Collections:5 LastCommit:c1 Batches:6 UniqueViolations:7}",
		"c success {Reset:true Fetched:true Commits:1 TxsApplied:2 DocsUpserted:3 DocsDeleted:4 Collections:5 LastCommit:c1 Batches:6 UniqueViolations:7}",
	}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("callbacks:\n got %q\nwant %q", log, want)
	}
}

// TestCharNewCombinedObserverSmallInputs pins what the constructor returns
// when there is nothing to combine: nil for no observers (the caller then
// skips SetObserver), and the observer itself, not a wrapper, when exactly
// one is left after dropping nils. It also pins the trap the watch command
// documents: only untyped nils are dropped, so a nil pointer stored in the
// interface, such as a nil *telemetry.AuditLogger, is kept and returned; for
// that reason the CLI's Deps (internal/wire) hand back a plain nil, never a
// typed one, and the command adds an observer only once it exists.
// *countingObserver stands in for the adapter, which a test of this package
// cannot import: the adapter imports this package. A refactor that
// "simplifies" the filter would either wrap single observers or hide that
// trap differently.
func TestCharNewCombinedObserverSmallInputs(t *testing.T) {
	if observer := NewCombinedObserver(); observer != nil {
		t.Fatalf("no observers = %T, want nil", observer)
	}
	if observer := NewCombinedObserver(nil); observer != nil {
		t.Fatalf("one nil = %T, want nil", observer)
	}

	var log []string
	only := charLoggedObserver{"only", &log}
	if observer := NewCombinedObserver(nil, only, nil); observer != Observer(only) {
		t.Fatalf("a single observer came back as %T", observer)
	}

	var typedNil *countingObserver
	observer := NewCombinedObserver(typedNil)
	if got, ok := observer.(*countingObserver); !ok || got != nil {
		t.Fatalf("a typed nil observer = %#v, want it returned as it is", observer)
	}
	combined, ok := NewCombinedObserver(typedNil, only).(*CombinedObserver)
	if !ok || len(combined.observers) != 2 {
		t.Fatalf("a typed nil must count as an observer, got %#v", combined)
	}
}
