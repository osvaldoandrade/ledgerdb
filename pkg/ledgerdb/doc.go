// Package ledgerdb is the public entry of the ledgerdb CLI: cmd/ledgerdb, and
// any program that embeds the CLI, call Execute. It is a composition root:
// Execute makes the dependencies of the commands with internal/wire and
// hands them to internal/cli. Programs that use LedgerDB as a library use
// pkg/ledgerdbsdk instead.
//
// Errors: none crosses Execute; the CLI prints them and returns their exit
// code.
// Concurrency: one Execute at a time per process (see Execute).
package ledgerdb
