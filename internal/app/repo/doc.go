// Package repo holds the use cases of a repository's lifecycle: create one
// (InitService), clone one (CloneService), report its state (StatusService)
// and write its manifest, db.yaml, when it is missing, damaged or wrong
// (RepairManifestService).
//
// The package does no I/O itself: the git adapter implements the ports of
// ports.go. Every service trims the repository path it is given and makes it
// absolute before it calls a port, and returns the ports' errors as they
// are, because the CLI prints their texts and matches them with errors.Is.
//
// Concurrency: a service holds only its ports and never changes them, so it
// is safe for concurrent use whenever they are; what may run at once on one
// repository is decided by the adapters.
package repo
