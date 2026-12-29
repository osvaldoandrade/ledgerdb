package doc

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

// GetResult is the current state of a document.
//
// TxHash is the sha256 of the tx blob the payload was read from. For a
// document whose last change was a put or a delete the state entry is
// byte-identical to the stream head, so TxHash equals the stream tx hash
// returned by the write. After a patch the state holds a materialized merge
// snapshot, whose hash differs from the patch tx in the stream; TxID is the
// same, and Op is the merge's. When the document is rebuilt from the stream
// instead, the three fields describe the stream head.
type GetResult struct {
	// Payload is the document's JSON.
	Payload []byte
	TxHash  string
	TxID    string
	Op      domain.TxOp
}

// LogEntry is one transaction of a document's history, as `doc log` lists
// it.
type LogEntry struct {
	TxID string
	// TxHash is the hex SHA-256 of the transaction's encoded bytes.
	TxHash string
	// ParentHash is the TxHash of the previous transaction; empty for the
	// first one, and for every transaction written in amend mode.
	ParentHash string
	// Timestamp is the time of the write, in nanoseconds since the Unix
	// epoch.
	Timestamp int64
	Op        domain.TxOp
}

// RevertOptions names the transaction a revert restores: exactly one of
// TxID and TxHash, either of which may carry surrounding white space.
type RevertOptions struct {
	TxID   string
	TxHash string
}
