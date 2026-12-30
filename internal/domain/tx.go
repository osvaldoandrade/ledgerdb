package domain

import (
	"errors"
	"time"
)

// TxOp is the operation a transaction applies to its document.
//
// Invariants: the numbers are those of the Op enum of the TxV3 protobuf
// message (PUT = 1 to MERGE = 4, 0 unknown), so they cannot be reordered;
// only TxOpPut to TxOpMerge are valid.
// Concurrency: an integer value; safe to share.
type TxOp int

// The operations. TxOpPut stores a whole document; TxOpPatch applies an RFC
// 6902 patch to the previous version; TxOpDelete leaves a tombstone;
// TxOpMerge carries a whole document, as written for a patch to state/ (and
// to the stream in the amend mode) and by `maintenance snapshot`, or a patch,
// which readers apply and no writer of this module produces.
const (
	TxOpUnknown TxOp = iota
	TxOpPut
	TxOpPatch
	TxOpDelete
	TxOpMerge
)

// The errors of Transaction.Validate, one per rule. Validate returns them
// unwrapped; the CLI prints their texts and maps them to its invalid-input
// exit code. The document use cases return three of them, unwrapped too, for
// a caller's argument that breaks the same rule: ErrCollectionRequired for a
// blank collection, ErrDocIDRequired for a blank document id and
// ErrMissingPayload for a put without a document or a patch without
// operations.
var (
	ErrTxIDRequired       = errors.New("tx id is required")
	ErrTimestampRequired  = errors.New("timestamp is required")
	ErrCollectionRequired = errors.New("collection is required")
	ErrDocIDRequired      = errors.New("doc id is required")
	ErrInvalidOp          = errors.New("invalid tx op")
	ErrMissingPayload     = errors.New("payload is required")
	ErrUnexpectedPayload  = errors.New("payload is not allowed")
	ErrMultiplePayloads   = errors.New("multiple payloads provided")
)

// Transaction is one write to one document, the unit LedgerDB stores and
// chains: the TxV3 codec (internal/infra/txv3) encodes it as a TxV3 message,
// and the git adapter stores one file per transaction.
//
// Invariants: Timestamp is in Unix nanoseconds. A transaction carries at
// most one payload: Snapshot, the whole document as canonical JSON, or
// Patch, an RFC 6902 patch; Validate states which operation needs which.
// ParentHash is the hex SHA-256 of the encoded previous transaction of the
// stream, empty for the first one and in the amend mode; it is what makes a
// stream a hash chain. SchemaVersion names the collection schema the
// document was validated against, empty when none.
// Concurrency: a plain value; copies share the payload arrays, which no
// reader modifies.
type Transaction struct {
	TxID          string
	Timestamp     int64
	Collection    string
	DocID         string
	Op            TxOp
	Snapshot      []byte
	Patch         []byte
	ParentHash    string
	SchemaVersion string
}

// IsValid reports whether op is one of the four operations.
//
// Concurrency: pure; safe from any goroutine.
func (op TxOp) IsValid() bool {
	return op >= TxOpPut && op <= TxOpMerge
}

// String returns the name of the operation, "unknown" for any value that is
// not valid, whatever its sign or size.
//
// Invariants: the names are data, not labels. The git adapter puts them in
// the name of every transaction file (<timestamp>_<op>.txpb), the index
// stores them in the sidecar, and the CLI and the SDK print them, so they
// stay byte for byte.
// Concurrency: pure; safe from any goroutine.
// Why a table inside the function: a lookup is as fast as the switch it
// replaces, and a local array is no package state that anything could
// change.
func (op TxOp) String() string {
	if !op.IsValid() {
		return "unknown"
	}
	return [...]string{TxOpPut: "put", TxOpPatch: "patch", TxOpDelete: "delete", TxOpMerge: "merge"}[op]
}

// Validate checks the rules every stored transaction obeys, in a fixed
// order: the id, the timestamp, the collection, the document id, the
// operation, at most one payload, then the payload the operation needs (a
// snapshot for a put, a patch for a patch, none for a delete, either one for
// a merge).
//
// Guarantees: the first broken rule decides the error, so the same input
// always gets the same one. Only presence is checked: a payload is present
// when it has at least one byte, strings are not trimmed, a negative
// timestamp passes, and the collection is not held to IsValidCollectionName.
// Errors: ErrTxIDRequired, ErrTimestampRequired, ErrCollectionRequired,
// ErrDocIDRequired, ErrInvalidOp, ErrMultiplePayloads, ErrMissingPayload or
// ErrUnexpectedPayload, the sentinel itself, never wrapped.
// Concurrency: pure; safe from any goroutine.
// Why presence only: the encoder runs it before every write and readers that
// verify history run it on every transaction, so it must accept everything
// earlier releases wrote.
func (t Transaction) Validate() error {
	if t.TxID == "" {
		return ErrTxIDRequired
	}
	if t.Timestamp == 0 {
		return ErrTimestampRequired
	}
	if t.Collection == "" {
		return ErrCollectionRequired
	}
	if t.DocID == "" {
		return ErrDocIDRequired
	}
	if !t.Op.IsValid() {
		return ErrInvalidOp
	}
	snapshot, patch := len(t.Snapshot) > 0, len(t.Patch) > 0
	switch {
	case snapshot && patch:
		return ErrMultiplePayloads
	case t.Op == TxOpPut && !snapshot,
		t.Op == TxOpPatch && !patch,
		t.Op == TxOpMerge && !snapshot && !patch:
		return ErrMissingPayload
	case t.Op == TxOpDelete && (snapshot || patch):
		return ErrUnexpectedPayload
	}
	return nil
}

// NextTx completes tx, the next transaction of a document's stream as the
// write describes it (its collection and document id, operation, schema
// version and payload), with what every write of a stream sets the same
// way: id, the time now in Unix nanoseconds, and head, the content hash of
// the stream's newest transaction ("" for a stream that does not exist
// yet), as its parent.
//
// Guarantees: the parent is head in the append mode and none in the amend
// mode, which keeps only the newest transaction of a stream, so there is
// nothing to chain to; any mode but exactly HistoryModeAmend is append, as
// NormalizeHistoryMode reads it. Every other field of tx comes back as it
// was given.
// Concurrency: pure; safe from any goroutine.
// Why the id and the time are arguments: they come from the id generator and
// the clock of the use case, ports this package does not call, so that the
// rule stays a pure function that every writer of a stream (the document
// writes, the snapshots, the resolutions of a sync) shares.
func NextTx(tx Transaction, id string, now time.Time, head string, mode HistoryMode) Transaction {
	tx.TxID, tx.Timestamp, tx.ParentHash = id, now.UnixNano(), head
	if mode == HistoryModeAmend {
		tx.ParentHash = ""
	}
	return tx
}
