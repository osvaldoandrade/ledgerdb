// Package ledgerdbsdk is the Go SDK of LedgerDB, for programs that embed it.
// A Client opens a repository and reads and writes its documents in process,
// through the use cases the ledgerdb CLI runs; it keeps the SQLite sidecar of
// the repository in sync, once or with a watch, and queries it; and it
// syncs, maintains and diagnoses the repository.
//
// The package is a composition root: it builds the use cases of its clients
// with the constructors it shares with the CLI (internal/wire/core), so a
// client writes exactly what the CLI writes, and names itself the two
// adapters it configures, the git store and the SQLite sidecar; and it never
// imports the CLI or the CLI's composition root (internal/wire), so a
// program that embeds it links neither cobra nor Prometheus. What a call
// decides is decided by a use case: a method of a Client checks that the
// client is open, calls the use case, and converts between the exported
// types of this package and the use case's.
//
// The files: client.go makes and closes a client and reads the format of
// its repository; process.go holds what the clients of a process share;
// config.go the settings; documents.go the reads and writes of documents
// and the exchanges with origin, and sync.go the sync; index.go the sidecar,
// its queries and its watch; maintenance.go the maintenance run and the
// health report; errors.go the sentinels.
//
// Invariants: every client of a process works on the git runtime of the
// process (see host), so clients of one repository share its handle, its
// pack compaction and its fetch lock. New resolves the repository path once,
// and every store and use case of the client is bound to the absolute path
// it resolved, so two spellings of one path share one handle too. A client
// writes in the format of its repository, which New reads and which never
// changes afterwards; a client made where no repository was yet reads it
// the first time one of its operations finds the repository (see
// Client.bind).
// Errors: the Err* variables of errors.go are the sentinels a caller can
// match with errors.Is; any other error carries the text of the use case or
// adapter that failed, as the CLI prints it.
// Concurrency: a Client may be used from any number of goroutines. Its
// settings never change after New, its document calls build their use cases
// per call, and its sidecar and its watch are guarded by locks of their own.
// Concurrent writes are safe: the git adapter serializes the writers of a
// process, and the writers of different processes compare and swap main.
package ledgerdbsdk
