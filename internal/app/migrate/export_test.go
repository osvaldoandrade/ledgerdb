package migrate

// DiscoverMigrations lets the external tests, which build the service with
// the real file adapter, check the descriptors discoverMigrations returns.
// This file belongs to package migrate but is compiled only with its tests,
// so the exported name never reaches the package's API (the export_test.go
// idiom). Read-only: assigned once at initialisation and never written; it
// holds a function and no state, so the tests share it safely.
var DiscoverMigrations = discoverMigrations

// SplitMigrationName lets the external tests compare the rule of a
// migration's file name with the regular expression it replaced.
var SplitMigrationName = splitMigrationName
