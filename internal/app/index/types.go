package index

import (
	"errors"
	"fmt"
	"strings"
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
	// Full re-scans every key of the collection and drops the violations of
	// index names that are no longer unique specs.
	Full bool
	// DocIDs lists the documents written since the previous refresh. Their
	// current keys and the keys already recorded as violations are
	// re-evaluated, which is enough to keep the recorded set exact because a
	// key can only start or stop colliding when one of its documents changes.
	// Ignored when Full is set.
	DocIDs []string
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
// Errors: "index mode is required" for a blank value; "invalid index mode:
// <value>", with the value as given, untrimmed, for any other. Neither wraps
// a sentinel: the CLI reports both as usage errors.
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
	// BatchCommits is the number of commits a history sync applies per
	// SQLite transaction; zero or negative means one.
	BatchCommits int
	// Mode selects the source (NormalizeMode applies).
	Mode Mode
	// StateBatchSize caps the documents applied per SQLite transaction in
	// state mode. Zero means DefaultStateBatchSize.
	StateBatchSize int
}

// SyncResult reports what one sync did. TxsApplied, DocsUpserted,
// DocsDeleted and Batches count only the SQLite transactions that
// committed, so a failed sync reports the progress it kept.
type SyncResult struct {
	// Reset: the sidecar was emptied and rebuilt (SyncOptions.AllowReset).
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
