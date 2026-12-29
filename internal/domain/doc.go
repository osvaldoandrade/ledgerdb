// Package domain is the innermost ring of LedgerDB: the vocabulary every
// other layer shares and the rules that hold whatever stores or drives it.
//
// It holds the transaction, the unit of every write (tx.go); the address of
// a document, derived from its collection and key (hds.go); the repository
// settings that shape that address and the history (config.go, manifest.go,
// status.go); the names LedgerDB gives to files and collections (storage.go,
// names.go); what a collection declares besides its schema (index.go,
// collection_policy.go); the user-facing contracts of synchronisation and
// durability (sync.go, durability.go); what maintenance counts and records
// (maintenance.go); and the errors callers classify (errors.go, tx.go).
//
// Invariants: the package imports only the standard library and does no
// I/O, so every function is a pure function of its arguments. Many values
// are part of the format on disk or of what users type and read: file names,
// layout and history mode strings, operation names, the document hash, error
// texts. Repositories written by earlier releases depend on them, so they
// stay byte for byte; the characterization tests pin them.
//
// Concurrency: no function keeps state between calls, and the package-level
// variables are sentinel errors that are never reassigned, so everything here
// is safe to use from any number of goroutines at once.
//
// Why a ring of its own: the adapters (the git store, the SQLite sidecar) and
// the drivers (the CLI, the Go SDK) must agree on these values without
// importing each other. Keeping them here lets every layer depend inwards
// only.
package domain
