package domain

import (
	"crypto/sha256"
	"encoding/hex"
)

// TxHash returns the content hash of a transaction: the SHA-256 of its
// encoded bytes as 64 lower-case hex digits. It is the name a transaction
// has in its stream: the next transaction of the document carries it as
// ParentHash, which is what links the chain.
//
// Invariants: the algorithm and the form of the text never change, since the
// chain of every document already written depends on them. Nothing is added
// to the bytes before they are hashed, and a nil slice hashes like an empty
// one.
// Concurrency: pure; safe from any goroutine.
// Why here: the hasher port of the use cases (internal/infra/hash) and the
// git adapter, which hashes the transactions it reads back, must agree on
// it without importing each other.
//
// Time: O(n) | Space: O(1), where n is len(data).
func TxHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
