// Package ledgerdb is the public entry of the ledgerdb CLI: cmd/ledgerdb, and
// any program that embeds the CLI, call Execute. It is a composition root:
// Execute makes the dependencies of the commands with internal/wire and
// hands them to internal/cli. Programs that use LedgerDB as a library use
// pkg/ledgerdbsdk instead.
package ledgerdb
