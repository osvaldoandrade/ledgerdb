// Package txv3 is the codec of TxV3, the stored form of a transaction: the
// protobuf message ledgerdb.v3.Transaction of tx.proto. Encoder.Encode turns
// a domain.Transaction into the bytes LedgerDB writes to a document's stream
// and state entry; Decoder.Decode turns them back.
//
// Invariants: the bytes are part of the storage contract. A transaction's
// hash is the SHA-256 of its TxV3 bytes, and the next transaction of the
// document carries that hash as its ParentHash, so the field numbers and
// types of tx.proto, and the bytes Encode writes for a given transaction,
// never change: the golden and characterization tests pin them, and a
// differential fuzz test holds Encode to protobuf-go's deterministic output.
// tx.pb.go is generated from tx.proto by protoc-gen-go and is never edited by
// hand.
//
// The two directions are deliberately unequal: Encode writes only what
// domain.Transaction.Validate accepts, Decode reads whatever is stored and
// checks only the operation, so a reader can open a damaged or foreign
// transaction and judge it itself. Encode writes the fields itself
// (protowire), in a fixed order; Decode parses with protobuf-go.
//
// Errors: Encode returns Validate's sentinels as they are; Decode wraps
// protobuf's errors. See each function.
//
// Concurrency: nothing in the package holds state; every function and value
// is safe for concurrent use.
package txv3
