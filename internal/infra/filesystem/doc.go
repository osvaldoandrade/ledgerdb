// Package filesystem holds the adapter that gives the migration use case
// the files a LedgerDB repository keeps outside git's data: MigrationFiles
// (migrate.MigrationFiles) lists and reads the files of the migrations
// directory of the repository it names.
//
// Invariants: a file comes back exactly as it is on disk. Judging it (is it
// JSON, is its name a migration's) is the use cases' work, so that the
// adapter cannot change which files are accepted.
//
// Errors: the operating system's, wrapped only where the adapter adds a step
// of its own ("create temp schema: ..."); see each method.
//
// Concurrency: a MigrationFiles holds nothing that changes once built (its
// RepoPath), so it is safe for concurrent use; its zero value is ready to
// use.
package filesystem
