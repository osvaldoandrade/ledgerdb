package index

import (
	"fmt"
	"strings"
)

type State struct {
	LastCommit    string
	LastStateTree string
}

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

// Normalize fills unset limits with the defaults.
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

type Mode string

const (
	ModeHistory Mode = "history"
	ModeState   Mode = "state"
)

func (mode Mode) IsValid() bool {
	return mode == ModeHistory || mode == ModeState
}

func ParseMode(value string) (Mode, error) {
	parsed := Mode(strings.TrimSpace(value))
	if parsed == "" {
		return "", fmt.Errorf("index mode is required")
	}
	if !parsed.IsValid() {
		return "", fmt.Errorf("invalid index mode: %s", value)
	}
	return parsed, nil
}

func NormalizeMode(mode Mode) Mode {
	if mode.IsValid() {
		return mode
	}
	return ModeHistory
}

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

type SyncOptions struct {
	Fetch        bool
	AllowReset   bool
	BatchCommits int
	Mode         Mode
	// StateBatchSize caps the documents applied per SQLite transaction in
	// state mode. Zero means DefaultStateBatchSize.
	StateBatchSize int
}

type SyncResult struct {
	Reset        bool
	Fetched      bool
	Commits      int
	TxsApplied   int
	DocsUpserted int
	DocsDeleted  int
	Collections  int
	LastCommit   string
	// Batches counts the SQLite transactions that committed changes.
	Batches int
	// UniqueViolations is the number of duplicate keys recorded for unique
	// index specs after the sync (see ledger_index_violations).
	UniqueViolations int
}
