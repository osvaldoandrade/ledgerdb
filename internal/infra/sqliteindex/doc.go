// Package sqliteindex is the SQLite sidecar of a LedgerDB repository: a query
// index that the index use case (internal/app/index) fills from the ledger,
// and that other programs read directly (desktop consumers, sqlite3, the
// SDK's queries).
//
// The file is a contract with those readers, versioned by SchemaVersion:
//   - ledger_index_state: one row, id 1, with the last indexed commit and
//     state tree.
//   - collection_registry: the table of each collection.
//   - collection_<name>: one row per document (payload, tx hash and id, op,
//     schema version, updated_at in Unix nanoseconds, deleted 0 or 1), and
//     one plain index idx_collection_<name>_<spec> per index spec.
//   - ledger_index_meta: key and value pairs, schema_version among them.
//   - ledger_index_violations: the duplicate keys of unique index specs.
//
// SQLite keeps each CREATE statement verbatim in sqlite_master, so the text
// of this package's DDL, indentation and line breaks included, is part of
// every sidecar file: consumers fingerprint an empty sidecar by its bytes,
// and a characterization test compares sqlite_master with a golden text. The
// DDL strings, the pragma settings, the table and index names and the order
// in which they are created never change.
//
// Store opens a sidecar, creating or migrating its schema, and is the
// indexapp.Store port; its transactions are the indexapp.StoreTx port.
// SnapshotTo copies a live sidecar into a standalone file for backups.
// ExplainQueryPlan shows the plan SQLite chooses for a query, on a read-only
// connection that never creates or writes the file (explain.go).
//
// Errors: ErrSchemaTooNew when a newer release wrote the sidecar;
// domain.ErrInvalidSQL, wrapped in front of SQLite's message, when
// ExplainQueryPlan gets SQL that SQLite cannot run. The other errors say
// what was being done and, when the driver failed, wrap its error, which
// keeps sql.ErrTxDone and context errors matchable; the CLI prints their
// texts, so they never change.
//
// Concurrency: a Store holds one connection, so its calls and its
// transactions are serialized: while a transaction is open, every other call
// of the same Store waits for it, or for its own context. Other processes
// share the file through WAL: readers never block the writer, and writers
// queue for up to five seconds.
package sqliteindex
