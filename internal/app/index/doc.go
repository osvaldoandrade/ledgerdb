// Package index keeps the SQLite sidecar of a LedgerDB repository up to date
// with the head of its main branch: SyncService brings it up to date once,
// WatchLoop syncs again and again for `index watch`, and CombinedObserver
// hands the events of a sync to more than one observer.
//
// The sidecar holds a table per collection with one row per document (its
// current payload and the transaction that wrote it), the indexes declared
// for each collection, the duplicate keys of its unique indexes, and
// ledger_index_state: the commit, and in state mode the state tree, that the
// rows correspond to. A sync reads from that state onwards, in one of two
// modes:
//
//   - history (ModeHistory) replays the transactions of every commit since
//     the recorded one, in order, a batch of commits per SQLite transaction;
//   - state (ModeState) applies the difference between the recorded state
//     tree and the state tree of the head, in bounded batches, a SQLite
//     transaction per batch. It costs the documents that changed, not the
//     commits, and falls back to history when the head has no state tree.
//
// Either way the rows and the recorded state move in the same SQLite
// transaction, so an interrupted sync leaves a sidecar the next sync can
// continue from. Unique indexes are reported, not enforced: a duplicate key
// is recorded in ledger_index_violations and never fails a sync.
//
// The package does no I/O itself. The repository (internal/infra/gitrepo,
// bound to one repository), the sidecar (internal/infra/sqliteindex) and the
// observers (internal/infra/telemetry) are reached through the ports of
// ports.go, the codecs and the clock that times a sync (internal/platform)
// through a chain.Codecs; the composition roots, the CLI's and the SDK's,
// fill them, the tests with fakes.
//
// Errors: the sentinels of errors.go can be matched with errors.Is. The CLI
// prints their texts and maps them to exit codes, and a failed sync reports
// one of them to the metrics as the reason label of
// ledgerdb_sync_errors_total (see classifyErr), so their texts and their
// reasons never change.
//
// Concurrency: a SyncService is complete once NewSyncService returns and only
// reads the ports it was built with, so it is safe for concurrent use
// whenever they are. Two syncs of one sidecar are not coordinated here: the
// sidecar's adapter decides what may run at once.
// A WatchLoop runs in the goroutine that calls Run.
package index
