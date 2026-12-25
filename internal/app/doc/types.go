package doc

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

// PutResult is what a write returns: the commit that holds it, and the hash
// and id of the transaction it appended to the stream. Clients compare
// TxHash with the hashes `doc log` lists.
type PutResult struct {
	// CommitHash is the git commit of the write, as the store reports it.
	CommitHash string
	// TxHash is the hex SHA-256 of the stream transaction's encoded bytes.
	TxHash string
	// TxID is the transaction id (a ULID).
	TxID string
}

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

// ExpectNoStream is the ExpectedStreamHead value that requires the stream not
// to exist yet (the write creates the document).
const ExpectNoStream = "<none>"

// TxWrite is one write handed to WriteStore.PutTx: a transaction appended to
// a document's stream and, in the same commit, the transaction its state
// entry holds from then on.
//
// Invariants (as the services build it): TxHash is the hex SHA-256 of
// TxBytes and TxBytes encodes Tx; the same holds for the three State*
// fields. Paths are tree paths ('/'-separated) relative to the repository
// root.
type TxWrite struct {
	// RepoPath is the absolute path of the repository.
	RepoPath string
	// StreamPath is the tree path of the document's stream.
	StreamPath string
	TxBytes    []byte
	TxHash     string
	Tx         domain.Transaction
	// ExpectedStreamHead is the stream head hash the writer read before
	// building Tx (ExpectNoStream when the stream did not exist). When set,
	// PutTx fails with domain.ErrHeadChanged if the stream moved meanwhile, in
	// every history mode; it is what prevents lost updates in amend mode,
	// where txs carry no ParentHash. Empty disables the check (append mode
	// still compares Tx.ParentHash).
	ExpectedStreamHead string
	// The state entry is the latest snapshot of the document. Writers pass
	// the stream tx bytes unchanged for puts, deletes and amend-mode patches
	// so git stores a single blob for both paths. An empty StatePath or
	// StateTxBytes leaves the state entry as it is.
	StatePath    string
	StateTxBytes []byte
	StateTxHash  string
	StateTx      domain.Transaction
}

// TxBlob is one stored transaction file: its tree path and its encoded
// bytes.
type TxBlob struct {
	Path  string
	Bytes []byte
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
