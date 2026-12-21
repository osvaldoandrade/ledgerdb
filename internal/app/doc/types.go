package doc

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

type PutResult struct {
	CommitHash string
	TxHash     string
	TxID       string
}

// GetResult is the current state of a document.
//
// TxHash is the sha256 of the tx blob the payload was read from. For a
// document whose last change was a put or a delete the state entry is
// byte-identical to the stream head, so TxHash equals the stream tx hash
// returned by the write. After a patch the state holds a materialized merge
// snapshot, whose hash differs from the patch tx in the stream.
type GetResult struct {
	Payload []byte
	TxHash  string
	TxID    string
	Op      domain.TxOp
}

// ExpectNoStream is the ExpectedStreamHead value that requires the stream not
// to exist yet (the write creates the document).
const ExpectNoStream = "<none>"

type TxWrite struct {
	RepoPath   string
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
	// the stream tx bytes unchanged for puts and deletes so git stores a
	// single blob for both paths.
	StatePath    string
	StateTxBytes []byte
	StateTxHash  string
	StateTx      domain.Transaction
}

type TxBlob struct {
	Path  string
	Bytes []byte
}

type LogEntry struct {
	TxID       string
	TxHash     string
	ParentHash string
	Timestamp  int64
	Op         domain.TxOp
}

type RevertOptions struct {
	TxID   string
	TxHash string
}
