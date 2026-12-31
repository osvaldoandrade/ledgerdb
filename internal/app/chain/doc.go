// Package chain is the kernel the use cases of documents share: the
// stored-transaction vocabulary (stream.go: the files of a stream, the write
// of its next transaction and the ports that read streams), the codecs that
// make and read transactions (codecs.go), the issues of the use cases that
// check every stream (issue.go), and the per-document transaction chain
// logic of the read path, maintenance, integrity verification and history
// truncation.
//
// A stream's transactions form a singly linked list: the head is the tx the
// stream HEAD file points to and every tx names its parent by the sha256 of
// the parent's encoded bytes, back to a root without parent. Because links are
// content hashes, a chain is proven by content alone, whatever the tx files are
// called. Replay only needs the suffix of the chain that starts at the newest
// self-contained transaction (a PUT, a MERGE carrying a snapshot, or a DELETE):
// nothing older can change the document, which is what makes snapshots bound
// the cost of a read.
//
// A chain is built in one of two ways. Follow links blobs as a lazy walk
// delivers them, newest first, and stops as soon as the chain is resolved;
// Index decodes every blob of the stream and links from any head. Load tries
// the first and falls back to the second, and both give the same entries.
// Rehydrate and Replay then turn a chain into the document.
//
// Invariants: the package does no I/O of its own. It reaches storage through
// StreamStore and the codecs through Decoder and Patcher, the ports it
// declares, and hashes with domain.TxHash, the one hash of a transaction;
// every error text it builds is pinned by the characterization tests,
// because issue reports and the CLI print them.
// Concurrency: the functions keep no state; a Follow or an Index belongs to
// one goroutine at a time.
// Why the vocabulary lives here: the document, maintenance, integrity and
// truncate use cases all read streams and link their chains, and none of
// them may depend on another use case for the types it shares with the git
// adapter.
package chain
