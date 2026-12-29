// Package doc holds the use cases of one document: write it (PutService,
// PatchService, DeleteService, RevertService) and read it (GetService,
// LogService).
//
// A document lives in two places of the repository tree, both named after
// its collection and id (domain.StreamPath, domain.StatePath). Its stream
// keeps its transactions: each one names its parent by the SHA-256 of the
// parent's encoded bytes, and the stream's HEAD names the newest. Its state
// entry keeps one transaction that carries the whole current document, so a
// read costs one blob. Each write of this package updates both in one
// commit. A read takes the state entry and replays the stream only when the
// state entry cannot answer (a repository written before state entries
// existed, or a damaged one); package chain links and replays the
// transactions.
//
// History modes: in append mode a write adds a transaction chained to the
// head it read; in amend mode the stream keeps only its newest transaction,
// which names no parent. The write carries its mode (chain.TxWrite), and
// the store derives the file, the parent commit and the parent check from
// it. In both, a write is conditional on the head it read
// (chain.TxWrite.ExpectedStreamHead), so of two writers that read the same
// head the second fails with domain.ErrHeadChanged instead of losing the
// first one's update.
//
// The package does no I/O itself. The repository is reached through the
// stores of ports.go and the optional schema validator of schema.go; the
// codecs (canonical JSON, TxV3, JSON Patch, SHA-256), the clock and the id
// generator through a chain.Codecs. The composition roots fill them with
// the adapters of internal/infra, tests with fakes. Every constructor takes,
// in this order, the repository the service is bound to, its Ports, the
// codecs, the stream layout, the history mode of a write and the Options of
// a write that validates. A service is bound to one repository: its
// constructor takes the path the driver resolved once, its stores are bound
// to the same repository, and no method or port takes a repository path.
//
// Errors: the sentinels of errors.go and cursor.go, and those of the domain
// that errors.go lists, can be matched with errors.Is. The CLI prints their
// texts and maps them to exit codes, and the SDK re-exports some of them, so
// their texts never change.
//
// Concurrency: a service is complete once its constructor returns and only
// reads the ports it was built with, so it is safe for concurrent use
// whenever its ports are.
package doc
