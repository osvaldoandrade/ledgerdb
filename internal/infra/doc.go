// Package infra holds no code: its subpackages are LedgerDB's driven
// adapters, which implement the ports the use cases of internal/app declare
// over git, SQLite, files, the network and the libraries of the stored
// formats, and this comment says how they fit together.
//
// The adapters, by what they reach:
//   - git: gitrepo, the store behind most use cases (documents, history,
//     synchronisation, maintenance, backup), over go-git and the git binary,
//     whose Runtime holds what one process shares between its stores; and
//     packread, the pack file reader gitrepo reads objects through.
//   - the SQLite sidecar: sqliteindex, the query index the index use case
//     fills, with its maintenance, its health probe and its query plans.
//   - the formats and algorithms of a read or a write: txv3, the codec of a
//     stored transaction; canonicaljson, the byte form a document is hashed
//     in; jsonpatch, RFC 6902 patches; hash, the SHA-256 that names a
//     transaction; ident, the ULIDs that identify one; schema, JSON Schema
//     validation.
//   - files outside git's data: filesystem (migration files) and backupfile
//     (backup archives and what a restore stages).
//   - operators: telemetry, the metrics and the audit log of `index watch`.
//
// The clock, the logger and the file primitives the adapters share are
// driven adapters too, kept in internal/platform because they serve the
// whole process and no single port; the CLI imports neither that package nor
// any of these.
//
// How they relate to the use cases: a use case package declares every port
// it calls as a small interface, its own or one of those internal/app/chain
// declares for all of them (the codecs, the clock, the id generator, the
// readers of a stream), and does all its I/O through them. An adapter
// satisfies those interfaces structurally, importing a use case package only
// for the types in their signatures, and a use case never imports an
// adapter. A composition root, the only kind of package that names both,
// builds the adapters and hands them to the use cases' constructors; tests
// hand fakes to the same ports instead. An adapter imports the domain, the
// use case packages whose ports it implements, other adapters and other
// modules, never a driving adapter or a composition root.
//
// Invariants: a failure that callers tell apart matches, with errors.Is, a
// domain or use case sentinel; the adapter wraps its own error for that and
// leaves the text a caller sees unchanged. State a whole process shares
// lives in a value a composition root creates once per process
// (gitrepo.Runtime, schema.Cache), never in a mutable package variable.
//
// Concurrency: each adapter documents its own.
package infra
