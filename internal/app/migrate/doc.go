// Package migrate hosts ordered schema migration use cases.
//
// A migration is a file NNNN_slug.json in the repository's migrations
// directory that holds a collection, its JSON Schema and its indexes;
// applying it is a `collection apply` of that collection, and the manifest
// (db.yaml) records the names of the applied ones. The package decides which
// files are migrations and in which order they apply, which are pending, and
// what is recorded after each one.
//
// The package does no I/O itself: the migration files are reached through
// MigrationFiles (internal/infra/filesystem implements it), the manifest and
// the collection use case through ManifestStore and CollectionApplier, given
// to NewService as named Ports. A Service is bound to one repository
// through its ports, which the composition root binds to the path the
// driver resolved once: the service holds no path, and no method or port
// takes one.
//
// Errors: the sentinels below can be matched with errors.Is. The CLI prints
// their texts and reports them as invalid input, so the texts never change.
//
// Concurrency: a Service holds only its ports and never changes them, so it is safe for concurrent use whenever its ports are; two
// applies on one repository are not coordinated here, and take no lock. An
// apply changes of the manifest only the list of applied migrations, and
// reads the manifest again right before each write (Service.record), so
// what another process wrote there since the apply began (a repair, the
// migration another apply recorded) is kept; only a write that lands in the
// instant between that read and the write is still lost.
package migrate
