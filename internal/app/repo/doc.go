// Package repo holds the use cases of a repository's lifecycle: create one
// (InitService), clone one (CloneService) and write its manifest, db.yaml,
// when it is missing, damaged or wrong (RepairManifestService). Reporting
// its state is no use case: `status` prints what the store reads.
//
// The package does no I/O itself: the git adapter implements the ports of
// ports.go. InitService and RepairManifestService are bound
// to one repository, the path the driver resolved once, and so are their
// stores; each checks that the path is not blank (domain.RequireRepoPath)
// before it calls a port. CloneService is not bound: its target is an
// argument, which it trims and hands to the cloner unresolved, since
// resolving it is I/O. Every service returns the ports' errors as they are,
// because the CLI prints their texts and matches them with errors.Is.
//
// Concurrency: a service holds only its bound path and its ports and never
// changes them, so it is safe for concurrent use whenever they are; what may
// run at once on one repository is decided by the adapters.
package repo
