// Package hash names transactions: the hash of a transaction is the SHA-256
// of its TxV3 bytes as lower-case hex, and the next transaction of the
// document carries it as its parent hash, which links the chain.
//
// Invariants: the algorithm and the form of the text (64 lower-case hex
// digits, nothing added before or after) never change, since the chain of
// every document already written depends on them; the characterization
// tests pin them with published test vectors.
//
// Concurrency: the package holds no state; SHA256 is safe for concurrent
// use.
package hash

import "github.com/osvaldoandrade/ledgerdb/internal/domain"

// SHA256 implements the hasher ports of the use cases (doc.Hasher,
// chain.Hasher, index.Hasher and their kin).
//
// Concurrency: the zero value is ready and holds nothing; every call hashes
// from a fresh state, so one value may serve a whole run and any number of
// goroutines.
type SHA256 struct{}

// SumHex returns the SHA-256 of data as 64 lower-case hex digits; a nil
// slice hashes like an empty one, and data is left untouched.
//
// Concurrency: no shared state; safe from any goroutine.
// Why domain.TxHash: the git adapter hashes the transactions it reads back
// with the same function, so the two cannot drift apart.
//
// Time: O(n) | Space: O(1), where n is len(data).
func (SHA256) SumHex(data []byte) string {
	return domain.TxHash(data)
}
