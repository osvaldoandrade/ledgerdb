package core

import "github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"

// Sidecar is an open SQLite sidecar: the store the index sync fills and the
// database the SDK queries. An alias, so that a composition root that may not
// import the sidecar adapter can still name it.
type Sidecar = sqliteindex.Store

// OpenSidecar opens the sidecar at path, creating it and bringing its schema
// up to date, with relaxed SQLite durability when fast (see
// sqliteindex.OpenWithOptions).
//
// Errors: those of sqliteindex.OpenWithOptions, as they are.
// Concurrency: safe from any goroutine; each call opens a handle of its own.
//
// Time: O(1) | Space: O(1) for an up-to-date sidecar; a migration costs
// what sqliteindex documents.
func OpenSidecar(path string, fast bool) (*Sidecar, error) {
	return sqliteindex.OpenWithOptions(path, sqliteindex.OpenOptions{Fast: fast})
}

// SidecarTable returns the name of the sidecar table of collection, quoted
// for SQL, as the SDK reads a document from it.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is the length of the name.
func SidecarTable(collection string) string {
	return sqliteindex.QuoteIdent(sqliteindex.TableNameForCollection(collection))
}
