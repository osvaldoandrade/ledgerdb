// Package filesystem holds the adapters that give use cases the files a
// LedgerDB repository keeps outside git's data: SchemaSource
// (collection.SchemaSource) reads the JSON Schema file `collection apply` is
// given, and MigrationFiles (migrate.MigrationFiles) lists and reads the
// files of a repository's migrations directory and hands a migration's
// schema to the collection applier through a temporary file.
//
// Invariants: a file comes back exactly as it is on disk. Judging it (is it
// JSON, is its name a migration's) is the use cases' work, so that the
// adapters cannot change which files are accepted.
//
// Errors: the operating system's, wrapped only where an adapter adds a step
// of its own ("read schema: ...", "create temp schema: ..."); see each
// method.
//
// Concurrency: the types hold no state; their zero values are ready to use
// and safe for concurrent use.
package filesystem
