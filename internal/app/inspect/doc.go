// Package inspect is the use case behind `ledgerdb inspect blob`: read one
// git blob by object id, decode it as a TxV3 transaction and report it with
// the hash that parent links use for it.
//
// Invariants: it reads the one blob and nothing else, changes nothing, and
// does not follow the document's chain, so it works on a blob that no stream
// reaches any more.
// Concurrency: a Service holds only its bound repository path and its ports;
// it is safe for concurrent use when they are.
// Why: a stored transaction is a protobuf message inside a git object, which
// git itself cannot show; this is the way to read one while debugging.
package inspect
