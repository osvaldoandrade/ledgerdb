package inspect

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

// BlobResult is what InspectBlob reports about one blob.
//
// Invariants: ObjectHash is the object id as the caller typed it, trimmed;
// TxHash is the lower-case hex SHA-256 of the blob bytes; Tx is the decoded
// transaction.
// Concurrency: a plain value, read-only once returned; safe to share.
type BlobResult struct {
	ObjectHash string
	TxHash     string
	Tx         domain.Transaction
}
