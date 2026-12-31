// Package sqliteindex is the SQLite sidecar of a LedgerDB repository: a query
// index that the index use case (internal/app/index) fills from the ledger,
// and that other programs read directly (desktop consumers, sqlite3, the
// SDK's queries).
//
// The file is a contract with those readers, versioned by SchemaVersion:
//   - ledger_index_state: one row, id 1, with the last indexed commit and
//     state tree.
//   - collection_registry: the table of each collection.
//   - collection_<name>: the table of a collection, one row per document
//     (payload, tx hash and id, op, schema version, updated_at in Unix
//     nanoseconds, deleted 0 or 1), and one plain index
//     idx_<table>_<spec> per index spec. A new collection or index whose
//     name another object of the file already has, ignoring ASCII case as
//     SQLite does, takes that name followed by "_" and eight hex digits;
//     the registry records every collection's table, and readers that meet
//     such collections look their tables up there.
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
// The files: open.go opens a sidecar (Store, through OpenWithOptions, which
// creates or migrates its schema) or an existing SQLite file without
// touching its schema (OpenExisting, which every other connection to a
// sidecar uses); schema.go holds the DDL and the migration; store.go the
// Store's own calls, ReadDoc among them, which the SDK reads a row through,
// and the two things it keeps between calls, the statements of ReadDoc
// (readerCache) and what it knows of the recorded duplicates (vouching);
// query.go its Query, through which the SDK reads its pages, and which
// makes a Store, with ReadDoc, the port of those reads (query.Index);
// tx.go its transactions, the indexapp.StoreTx port, with the collection
// tables; indexes.go and violations.go the index specs and their duplicate
// keys; snapshot.go copies a live sidecar into a standalone file for
// backups; sidecar.go holds Sidecar, which maintains and probes a sidecar
// that exists for the maintenance run and doctor, and says whether there is
// one at all, and explain.go its
// ExplainQueryPlan, which shows the plan SQLite chooses for a query, of one
// statement, on a query-only connection.
//
// Errors: ErrPathRequired for a blank sidecar path; ErrSchemaTooNew when a
// newer release wrote the sidecar; domain.ErrInvalidSQL, wrapped, when
// ExplainQueryPlan gets SQL that SQLite cannot run, in front of SQLite's
// message, or more than one statement.
// The other errors say what was being done and, when the driver failed, wrap
// its error, which keeps sql.ErrTxDone and context errors matchable; the CLI
// prints their texts, so they never change. A missing sidecar is not an
// error for Sidecar: Maintain reports it skipped and IndexHead reports it
// absent.
//
// Concurrency: a Store holds one connection, so its calls and its
// transactions are serialized: while a transaction is open, every other call
// of the same Store waits for it, or for its own context. A Sidecar has no
// state: each of its calls opens a connection of its own. Other processes
// share the file through WAL: readers never block the writer, and every
// connection waits up to five seconds for the locks of the others. Two syncs
// of one file, through one Store or two, take turns transaction by
// transaction, and each transaction is conditional on the state its sync
// read (storeTx.SetState): the one that finds another state recorded writes
// nothing and fails with indexapp.ErrStateChanged, and its sync starts
// again.
//
// What a Store keeps between transactions, besides its connection: the
// statements ReadDoc prepared, the text of the row statements of each table,
// and which duplicates of unique specs it left exact at which recorded
// state, so that the next sync of an unchanged collection does not scan
// every key again (vouching, storeTx.vouchedFor). None of it is in the
// file: a Store opened later scans once and then remembers in its turn.
package sqliteindex
