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
// which names no parent. In both, a write is conditional on the head it read
// (TxWrite.ExpectedStreamHead), so of two writers that read the same head
// the second fails with domain.ErrHeadChanged instead of losing the first
// one's update.
//
// The package does no I/O itself. The repository, the codecs (canonical
// JSON, TxV3, JSON Patch, SHA-256), the clock, the id generator and the
// schema validator are reached through the ports of ports.go and schema.go,
// which the composition roots fill with the adapters of internal/infra;
// tests fill them with fakes. A service is bound to one repository: its
// constructor takes the path the driver resolved once, its stores are bound
// to the same repository, and no method or port takes a repository path.
//
// Errors: the sentinels of errors.go and cursor.go can be matched with
// errors.Is. The CLI prints their texts and maps them to exit codes, and the
// SDK re-exports some of them, so their texts never change.
//
// Concurrency: a service only reads the ports it was built with, so it is
// safe for concurrent use whenever its ports are. WithSchemaValidator is
// part of building a service: call it before the service is shared.
package doc
