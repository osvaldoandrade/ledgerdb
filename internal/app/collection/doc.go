// Package collection hosts collection schema use cases: `collection apply`
// writes a collection's JSON Schema and index specs (Service.Apply), its
// `--enforce-schema` flag switches the validation of written documents
// (PolicyService.SetSchemaEnforcement), and ParseIndexSpecs,
// DecodeIndexesJSON and NormalizeIndexSpecs read and normalize the index
// specs that the CLI, the collection files and the migrations carry.
//
// A collection's definition lives in collections/<name>/ in the repository
// directory, outside the git history; the store writes it. The package does
// no I/O itself: the schema comes as bytes (the CLI reads the file --schema
// names, a migration carries it inline), and the schema validator and the
// stores are reached through the ports of ports.go, which the composition
// roots fill with the adapters of internal/infra. A service is bound to one
// repository, the path the driver resolved once, and so are its stores.
//
// Errors: the sentinels of errors.go can be matched with errors.Is. The CLI
// prints their texts and reports them as invalid input, so the texts never
// change.
//
// Concurrency: a service holds only its bound path and its ports and never
// changes them, so it is safe for concurrent use whenever they are; two
// applies to one collection are not coordinated here.
package collection
