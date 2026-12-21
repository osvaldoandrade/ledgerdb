package index

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type Fetcher interface {
	Fetch(ctx context.Context, repoPath string) error
}

// StateBatchFunc consumes one state batch. Returning an error stops the
// stream and is returned by StateTxsSince.
type StateBatchFunc func(batch StateBatch) error

type CommitSource interface {
	ListCommitHashes(ctx context.Context, repoPath, sinceHash string) ([]string, error)
	CommitTxs(ctx context.Context, repoPath, commitHash string) ([]CommitTx, error)
	CommitStateTxs(ctx context.Context, repoPath, commitHash string) ([]CommitTx, error)
	// StateTxsSince streams the state transactions that changed between state
	// and the head of main in batches bounded by limits, so memory does not
	// grow with the size of the state. When main exists fn is called at least
	// once and the final call has Last set; when main does not exist fn is
	// not called and the zero result is returned. Setup errors such as
	// ErrCommitNotFound and ErrStateUnavailable are returned before the first
	// call. fn must not call back into the source.
	StateTxsSince(ctx context.Context, repoPath string, state State, limits BatchLimits, fn StateBatchFunc) (StateTxsResult, error)
}

// IndexSpecReader loads the materialization specs for a collection from
// the repository working tree. Implementations should return (nil, nil)
// when no spec is declared.
type IndexSpecReader interface {
	ReadCollectionIndexes(ctx context.Context, repoPath, collection string) ([]domain.IndexSpec, error)
}

type Store interface {
	GetState(ctx context.Context) (State, error)
	Begin(ctx context.Context) (StoreTx, error)
	Reset(ctx context.Context) error
	// UniqueViolationCount returns how many duplicate keys are currently
	// recorded for unique index specs.
	UniqueViolationCount(ctx context.Context) (int, error)
}

type StoreTx interface {
	EnsureCollection(ctx context.Context, collection string) (string, error)
	// EnsureIndexes materializes specs as plain (non-unique) indexes. Unique
	// specs are reported through RefreshUniqueViolations instead of being
	// enforced, so a duplicate never blocks the sync.
	EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error
	GetDoc(ctx context.Context, collection, docID string) (DocRecord, bool, error)
	UpsertDoc(ctx context.Context, collection string, record DocRecord) error
	// RefreshUniqueViolations recomputes the duplicate keys of the given
	// unique specs (non-deleted rows, keys without NULL components) and
	// records them, replacing resolved entries.
	RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope ViolationScope) error
	SetState(ctx context.Context, state State) error
	Commit() error
	Rollback() error
}

type Canonicalizer interface {
	Canonicalize(ctx context.Context, input []byte) ([]byte, error)
}

type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

type Hasher interface {
	SumHex(data []byte) string
}

// TxEvent describes a single transaction applied during a sync. It is emitted
// to Observers attached via SyncService.SetObserver.
type TxEvent struct {
	TxID       string
	Collection string
	DocID      string
	Op         string
}

// Observer receives lifecycle callbacks from a SyncService. Implementations
// must not block — callbacks fire inside the sync loop.
type Observer interface {
	// OnTxApplied fires once per transaction, only after the SQLite
	// transaction that applied it committed.
	OnTxApplied(event TxEvent)
	OnSyncError(collection, reason string)
	OnSyncDuration(seconds float64)
	// OnSyncSuccess fires after a sync finished and the index caught up with
	// the head it observed.
	OnSyncSuccess(result SyncResult)
}
