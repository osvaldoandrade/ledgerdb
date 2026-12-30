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
// Either way every SQLite transaction of a sync is conditional on the state
// the sync read: it moves the rows and the recorded state together, and
// fails, with nothing written, when another sync moved the state first. A
// history sync and a state sync that fits one transaction record the commit
// their rows correspond to; a state sync that spans several records, until
// its last one, the state tree it diffs from and no commit, because its rows
// are then ahead of any commit it could name. So an interrupted sync leaves a
// sidecar the next sync continues from, in either mode, without applying a
// transaction twice. A history sync whose recorded commit left the history
// of main rebuilds the sidecar from the first commit when its caller allows
// it (SyncOptions.AllowReset, SyncOptions.ResetReplayed) and fails
// otherwise. Unique indexes are reported, not enforced: a duplicate key is
// recorded in ledger_index_violations and never fails a sync.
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
// whenever they are. Two syncs of one sidecar may overlap, in one process (a
// watch and a manual sync of the SDK) or in two (`index watch` and `index
// sync`): the sidecar's adapter runs one transaction at a time, and the
// sync whose transaction finds the state moved starts again from the state
// then recorded (ErrStateChanged, syncAttempts). What is left to two state
// syncs that overlap while each spans several transactions: both leave the
// same state tree recorded between their transactions, so neither sees the
// other until one of them finishes; the other then diffs again from the
// tree it started from and rewrites its rows from the head, unless its
// process ends first, which leaves the rows it wrote from the older head
// until their documents change again or the sidecar is rebuilt.
// A WatchLoop runs in the goroutine that calls Run.
package index
