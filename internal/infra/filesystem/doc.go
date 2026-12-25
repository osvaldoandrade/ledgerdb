// Package filesystem holds the adapters that give use cases the files a
// LedgerDB repository keeps outside git's data: SchemaSource reads the JSON
// Schema file `collection apply` is given, and MigrationFiles lists and reads
// the files of a repository's migrations directory and hands a migration's
// schema to the collection applier through a temporary file.
//
// The types hold no state: their zero values are ready to use, and safe for
// concurrent use. Errors are the operating system's, wrapped only where an
// adapter adds a step of its own.
package filesystem
