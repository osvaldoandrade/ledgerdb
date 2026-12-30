package index

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// State is what ledger_index_state records: the commit of main the rows of
// the sidecar correspond to and, after a state sync, the state tree of that
// commit. Both are empty for a new or reset sidecar; a history sync records
// an empty state tree.
type State struct {
	LastCommit    string
	LastStateTree string
}

// CommitTx is one transaction file read from the repository: its path in the
// tree and its bytes (TxV3), which the sidecar row names by their hash.
type CommitTx struct {
	Path  string
	Bytes []byte
}

// StateTxsResult identifies the snapshot a state sync read from. Both hashes
// are empty when the repository has no main branch yet.
type StateTxsResult struct {
	HeadHash  string
	StateHash string
}

// StateBatch is one bounded slice of the state transactions that changed
// between the indexed state and the head of main. Every batch of one
// StateTxsSince call comes from the same pinned snapshot (HeadHash and
// StateHash), so the index can apply batches in separate transactions and
// still converge to that exact snapshot. Last marks the final batch; its Txs
// may be empty. Txs are only valid during the callback.
type StateBatch struct {
	HeadHash  string
	StateHash string
	Txs       []CommitTx
	Last      bool
}

// Defaults for BatchLimits. 2000 documents keeps a transaction short for
// typical documents, and the byte cap bounds memory when documents are large
// (production workloads have documents above 1 MiB).
const (
	DefaultStateBatchSize  = 2000
	DefaultStateBatchBytes = 32 << 20
)

// BatchLimits bounds a single state batch. A batch closes when it holds
// MaxTxs transactions or at least MaxBytes of transaction bytes; one
// transaction larger than MaxBytes still forms a batch of its own.
type BatchLimits struct {
	MaxTxs   int
	MaxBytes int64
}

// Normalize fills unset limits, zero or negative, with the defaults.
func (l BatchLimits) Normalize() BatchLimits {
	if l.MaxTxs <= 0 {
		l.MaxTxs = DefaultStateBatchSize
	}
	if l.MaxBytes <= 0 {
		l.MaxBytes = DefaultStateBatchBytes
	}
	return l
}

// ViolationScope selects which keys StoreTx.RefreshUniqueViolations
// re-evaluates.
type ViolationScope struct {
	// Full asks for the duplicates of every key of the collection: the
	// violations of index names that are no longer unique specs are dropped
	// and every key is scanned again, unless the store can vouch that what
	// it recorded is already exact for these specs (see Recorded).
	Full bool
	// DocIDs lists the documents written since the previous refresh. Their
	// current keys and the keys already recorded as violations are
	// re-evaluated, which is enough to keep the recorded set exact because a
	// key can only start or stop colliding when one of its documents changes.
	// Ignored when Full is set.
	DocIDs []string
	// Recorded is the state the caller read the sidecar at, the one its
	// transaction is conditional on (the expected state of its SetState). A
	// store that made the duplicates of the collection exact for these very
	// specs in a transaction that left the sidecar at Recorded, and rebuilt
	// no index of the collection since, answers a Full refresh without
	// scanning: nothing was written in between, or SetState fails and the
	// transaction is rolled back. The zero State claims nothing, and the
	// store scans. Ignored without Full.
	Recorded State
}

// Mode selects where a sync reads from (see the package comment). Its values
// are those of the `--mode` flag of the CLI.
type Mode string

// The modes. A Mode that is neither syncs as ModeHistory (see NormalizeMode).
const (
	ModeHistory Mode = "history"
	ModeState   Mode = "state"
)

// IsValid reports whether mode is one of the two modes, spelled exactly as
// they are (case included).
func (mode Mode) IsValid() bool {
	return mode == ModeHistory || mode == ModeState
}

// ParseMode turns the value of the `--mode` flag into a Mode: the value
// trimmed, then spelled exactly as one of the modes.
//
// Errors: one for a blank value; one that names the value as given,
// untrimmed, for any other value that is not a mode. Neither wraps a
// sentinel: the CLI reports both as validation errors (exit 2).
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(value) (only an error allocates).
func ParseMode(value string) (Mode, error) {
	parsed := Mode(strings.TrimSpace(value))
	if parsed == "" {
		return "", errors.New("index mode is required")
	}
	if !parsed.IsValid() {
		return "", fmt.Errorf("invalid index mode: %s", value)
	}
	return parsed, nil
}

// NormalizeMode returns mode when it is valid and ModeHistory otherwise: the
// mode a sync runs for a SyncOptions.Mode that is unset or unknown.
func NormalizeMode(mode Mode) Mode {
	if mode.IsValid() {
		return mode
	}
	return ModeHistory
}

// DocRecord is one row of a collection table of the sidecar: the document's
// id and current payload (canonical JSON; nil once deleted), and the
// transaction that wrote it, by hash, id, operation name, schema version and
// timestamp (Unix nanoseconds). A deleted document keeps its row, with
// Deleted set. External readers query these rows.
type DocRecord struct {
	DocID         string
	Payload       []byte
	TxHash        string
	TxID          string
	Op            string
	SchemaVersion string
	UpdatedAt     int64
	Deleted       bool
}

// SyncOptions tells Sync what to do.
type SyncOptions struct {
	// Fetch fetches from the remote before the sync (needs a Fetcher).
	Fetch bool
	// AllowReset lets a sync whose recorded commit is no longer in the
	// history of main rebuild the sidecar from scratch instead of failing
	// with ErrCommitNotFound.
	AllowReset bool
	// ResetReplayed lets a history sync rebuild the sidecar when the commit
	// it recorded left the history of main and the repository still holds
	// it: the commit was rewritten, not lost, which is how a sync with
	// origin leaves the local commits it replayed on top of origin's
	// (package remote). A recorded commit the repository no longer holds
	// still fails with ErrCommitNotFound: the sidecar is another
	// repository's, or the history it was built from is gone. Ignored by a
	// state sync, which diffs state trees whatever the commits between
	// them.
	//
	// Why a rebuild and not a replay from the commit where the two
	// histories part: the rows hold the transactions of the commits that
	// left main. Replayed from there, a patch among them would be applied a
	// second time to the row that already holds it, and a document whose
	// local change the sync with origin set aside would keep it under the
	// remote transactions. An emptied sidecar takes every transaction of
	// main once and no other.
	ResetReplayed bool
	// BatchCommits is the number of commits a history sync applies per
	// SQLite transaction; zero or negative means one.
	BatchCommits int
	// Mode selects the source (NormalizeMode applies).
	Mode Mode
	// StateBatchSize caps the documents applied per SQLite transaction in
	// state mode. Zero means DefaultStateBatchSize.
	StateBatchSize int
}

// Validate checks the options a driver took from its user, before a sync
// runs with them, so that every driver refuses the same values.
//
// Errors: ErrInvalidBatchCommits, itself, for a BatchCommits below one.
// Concurrency: pure; safe from any goroutine.
// Why Sync does not call it: Sync reads a BatchCommits that is not positive
// as one, which the zero SyncOptions relies on; a driver whose user typed
// the number refuses it instead of correcting it. StateBatchSize and Mode
// have no rule here: zero is the default batch, and a Mode that is not one
// syncs history (NormalizeMode).
func (o SyncOptions) Validate() error {
	if o.BatchCommits < 1 {
		return ErrInvalidBatchCommits
	}
	return nil
}

// ResetAllowed reports whether a sync of a repository in mode may rebuild
// the sidecar on its own (SyncOptions.AllowReset): in amend mode only.
//
// Concurrency: pure; safe from any goroutine.
// Why amend: every commit is a root there, so the commit the sidecar
// recorded leaves the history of main with the next write, and a sync that
// could not rebuild would fail after every write. In append mode a recorded
// commit that vanished means the history was rewritten, which a sync
// reports (ErrCommitNotFound) unless its caller asked for the rebuild, or
// allowed it for a commit that was only rewritten
// (SyncOptions.ResetReplayed).
func ResetAllowed(mode domain.HistoryMode) bool {
	return mode == domain.HistoryModeAmend
}

// SyncResult reports what one sync did. TxsApplied, DocsUpserted,
// DocsDeleted and Batches count only the SQLite transactions that
// committed, so a failed sync reports the progress it kept.
type SyncResult struct {
	// Reset: the sidecar was emptied and rebuilt (SyncOptions.AllowReset,
	// SyncOptions.ResetReplayed).
	Reset bool
	// Fetched: the sync fetched from the remote first.
	Fetched bool
	// Commits counts the commits a history sync listed to replay, also when
	// it failed before the last; a state sync counts one when the head
	// moved, however far.
	Commits      int
	TxsApplied   int
	DocsUpserted int
	DocsDeleted  int
	// Collections counts the collections the sync met; a failed history
	// sync reports zero.
	Collections int
	// LastCommit is the commit the sidecar corresponds to after the sync;
	// after a failure, the last commit a history sync committed, if any.
	LastCommit string
	// Batches counts the SQLite transactions that committed changes.
	Batches int
	// UniqueViolations is the number of duplicate keys recorded for unique
	// index specs after the sync (see ledger_index_violations).
	UniqueViolations int
}

// Changed reports whether the sync applied anything to the sidecar: a
// commit, a transaction, a document written or deleted. A watch that
// reports only changes reports the syncs it is true for.
//
// Why Reset and Fetched do not count: a rebuild that found nothing to apply
// and a fetch that brought nothing left the rows as they were.
func (r SyncResult) Changed() bool {
	return r.Commits > 0 || r.TxsApplied > 0 || r.DocsUpserted > 0 || r.DocsDeleted > 0
}
