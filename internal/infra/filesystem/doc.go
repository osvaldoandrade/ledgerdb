// Package filesystem holds the adapters that give use cases the files a
// LedgerDB repository keeps outside git's data: SchemaSource
// (collection.SchemaSource) resolves and reads the JSON Schema file
// `collection apply` is given, and MigrationFiles (migrate.MigrationFiles)
// lists and reads the files of the migrations directory of the repository
// it names and hands a migration's schema to the collection applier through
// a temporary file.
//
// Invariants: a file comes back exactly as it is on disk. Judging it (is it
// JSON, is its name a migration's) is the use cases' work, so that the
// adapters cannot change which files are accepted.
//
// Errors: the operating system's, wrapped only where an adapter adds a step
// of its own ("resolve schema path: ...", "read schema: ...", "create temp
// schema: ..."); see each method.
//
// Concurrency: the types hold nothing that changes once built (a
// MigrationFiles its RepoPath), so they are safe for concurrent use; their
// zero values are ready to use.
package filesystem
