// Package schema is LedgerDB's JSON Schema adapter, over the vendored copy
// of santhosh-tekuri/jsonschema v5 (internal/thirdparty/jsonschema).
// JSONSchemaValidator (collection.SchemaValidator) checks that the schema
// `collection apply` is given compiles. DocumentValidator
// (doc.SchemaValidator) validates every document written to a collection
// that enforces its schema and names the schema that accepted it; Cache
// keeps what the document validators of a process compile, so each schema
// content is compiled once per process.
//
// Invariants: both validators compile a schema the same way, so a schema
// that can be applied can be enforced. The version a transaction records,
// "sha256:" and the first 16 hex digits of the SHA-256 of the stored schema
// bytes, is part of the stored format and never changes. The error texts
// are what the CLI prints; the characterization tests pin them, the
// versions, and how often a schema is compiled.
//
// Deliberate compatibility, kept as it is: the library names every schema
// "schema.json" and resolves that name against the working directory of the
// process. A relative "$ref" is therefore a file path relative to that
// directory, read from disk when the schema compiles and unrelated to the
// repository, and a compile error shows a file URL there. A "$ref" whose
// scheme has no loader (only file has one) fails to compile, so nothing is
// ever fetched over the network.
//
// Concurrency: every type is safe for concurrent use (DocumentValidator when
// its source is); the only state is the Cache a composition root creates,
// one per process.
package schema
