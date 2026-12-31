package index

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of SyncService. The git adapter (internal/infra/gitrepo)
// implements the fetcher, the commit source and the spec reader, each bound
// to the repository whose sidecar the service syncs, so none takes a
// repository path; the SQLite adapter (internal/infra/sqliteindex) the
// store; internal/infra/telemetry the observers. The codecs are the ones
// the composition root builds once per process, and the clock the one that
// times a sync. An implementation must be safe for the concurrent use its caller makes of
// the service; the codecs are pure. Every port's error reaches the caller of
// Sync as it is, unless the method that calls it says otherwise.

// Fetcher brings the commits of the remote into its local repository before
// a sync that asks for it (SyncOptions.Fetch).
type Fetcher interface {
	Fetch(ctx context.Context) error
}

// StateBatchFunc consumes one state batch. Returning an error stops the
// stream and is returned by StateTxsSince.
type StateBatchFunc func(batch StateBatch) error

// CommitSource reads the transactions of the main branch of the repository
// it is bound to.
type CommitSource interface {
	// ListCommitHashes returns the hashes of the commits of main after
	// sinceHash, oldest first: all of them when sinceHash is empty, none when
	// main does not exist. It fails with ErrCommitNotFound when sinceHash is
	// not in the history of main.
	ListCommitHashes(ctx context.Context, sinceHash string) ([]string, error)
	// CommitTxs returns the transaction files of the documents root that the
	// commit added or changed (all of them for a commit without parent), in
	// any order. A commit with more than one parent fails with
	// ErrMergeCommitUnsupported.
	CommitTxs(ctx context.Context, commitHash string) ([]chain.TxBlob, error)
	// StateTxsSince streams the state transactions that changed between state
	// and the head of main in batches bounded by limits, so memory does not
	// grow with the size of the state. When main exists fn is called at least
	// once and the final call has Last set; when main does not exist fn is
	// not called and the zero result is returned. Setup errors such as
	// ErrCommitNotFound and ErrStateUnavailable are returned before the first
	// call. fn must not call back into the source.
	StateTxsSince(ctx context.Context, state State, limits BatchLimits, fn StateBatchFunc) (StateTxsResult, error)
}

// SpecReader loads the materialization specs for a collection from
// the directory of the repository it is bound to, where they are files that
// no commit holds. Implementations should return (nil, nil) when no spec is
// declared.
type SpecReader interface {
	ReadCollectionIndexes(ctx context.Context, collection string) ([]domain.IndexSpec, error)
}

// Store is the sidecar outside a transaction.
type Store interface {
	// GetState returns the commit and the state tree the rows correspond
	// to; both empty for a new sidecar.
	GetState(ctx context.Context) (State, error)
	// Begin opens a SQLite transaction. Nothing written through it is
	// visible to other readers before its Commit.
	Begin(ctx context.Context) (StoreTx, error)
	// Reset empties the sidecar in one transaction: every collection table,
	// the recorded duplicates and the recorded state.
	Reset(ctx context.Context) error
	// UniqueViolationCount returns how many duplicate keys are currently
	// recorded for unique index specs.
	UniqueViolationCount(ctx context.Context) (int, error)
}

// StoreTx is one open SQLite transaction of the sidecar. It is used by one
// goroutine at a time and ends with exactly one Commit or Rollback.
type StoreTx interface {
	// EnsureCollection creates the table of collection when the sidecar has
	// none and returns the table's name, which the service does not need.
	EnsureCollection(ctx context.Context, collection string) (string, error)
	// EnsureIndexes materializes specs as plain (non-unique) indexes. Unique
	// specs are reported through RefreshUniqueViolations instead of being
	// enforced, so a duplicate never blocks the sync.
	EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error
	// GetDoc returns the row of the document as this transaction sees it,
	// its own writes included, and whether there is one.
	GetDoc(ctx context.Context, collection, docID string) (DocRecord, bool, error)
	// UpsertDoc writes the row of record.DocID, replacing any earlier one.
	UpsertDoc(ctx context.Context, collection string, record DocRecord) error
	// RefreshUniqueViolations makes the recorded duplicate keys of the given
	// unique specs (non-deleted rows, keys without NULL components) exact
	// again, replacing resolved entries. scope says what the caller knows
	// changed: every key (Full), or the documents it wrote since the last
	// refresh of the collection in this sync (see ViolationScope). The
	// documents of an incremental refresh are checked against the duplicates
	// a full one of the same specs recorded, in this transaction or in an
	// earlier one of the sync.
	RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope ViolationScope) error
	// SetState makes the transaction conditional on the recorded state: it
	// records next as the commit and the state tree the rows correspond to
	// when the sidecar still records expected, and fails with
	// ErrStateChanged, wrapped or not, when it records anything else, which
	// means that another sync committed since expected was read. The caller
	// then rolls the transaction back. expected and next may be equal: the
	// call then only checks.
	SetState(ctx context.Context, expected, next State) error
	Commit() error
	Rollback() error
}

// TxEvent describes a single transaction applied during a sync. It is emitted
// to the Observer of the service's Options.
type TxEvent struct {
	TxID       string
	Collection string
	DocID      string
	Op         string // the operation's name: put, patch, merge or delete
}

// Observer receives lifecycle callbacks from a SyncService. Implementations
// must not block — callbacks fire inside the sync loop, in the goroutine of
// the Sync call.
type Observer interface {
	// OnTxApplied fires once per transaction, only after the SQLite
	// transaction that applied it committed.
	OnTxApplied(event TxEvent)
	// OnSyncError fires once per failed sync, after OnSyncDuration, with an
	// empty collection and the reason of classifyErr.
	OnSyncError(collection, reason string)
	// OnSyncDuration fires once per sync, with its wall time as the
	// service's clock measures it (never negative; 0 without a clock),
	// before OnSyncError or OnSyncSuccess.
	OnSyncDuration(seconds float64)
	// OnSyncSuccess fires after a sync finished and the index caught up with
	// the head it observed.
	OnSyncSuccess(result SyncResult)
}

// Ports are the ports a SyncService cannot work without, bound to the
// repository whose sidecar it syncs: the fetcher, the commit source and the
// sidecar.
//
// Why named fields: three ports of one constructor read better by name.
type Ports struct {
	// Fetcher may be nil: SyncOptions.Fetch then fails with
	// ErrFetchUnavailable.
	Fetcher       Fetcher
	Commits       CommitSource
	Store         Store
	Canonicalizer chain.Canonicalizer
	Decoder       chain.Decoder
	// Patcher may be nil: a patch then fails with ErrPatchUnsupported.
	Patcher chain.Patcher
	// Clock times a sync for the observer; nil: the observer gets syncs of
	// 0 seconds.
	Clock chain.Clock
}

// Options are the optional ports of a SyncService.
type Options struct {
	// Observer receives the lifecycle callbacks of every sync; nil reports
	// nothing. NewCombinedObserver joins several.
	Observer Observer
	// IndexSpecs reads the secondary indexes a collection declares, which
	// the sync materializes and whose duplicate keys it re-checks; nil
	// emits no index and re-checks nothing.
	IndexSpecs SpecReader
}
