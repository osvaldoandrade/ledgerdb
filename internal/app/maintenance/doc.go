// Package maintenance holds the use cases that keep a LedgerDB repository
// cheap to read and small on disk: snapshot compaction of document streams
// (SnapshotService), `git gc` (GCService) and the routine maintenance run
// (RunService: pack refs, expire reflogs, repack, prune, an optional fsck and
// the compaction of the SQLite sidecar), with the record of each run that
// `doctor` reads afterwards.
//
// The package does no I/O itself. Git, the sidecar, the codecs and the clock
// are reached through the ports of ports.go and ports_run.go, which the
// composition roots fill with the adapters of internal/infra; the tests fill
// them with fakes. Every service is bound to one repository, the path its
// constructor takes first, which the driver resolved; its git ports are
// bound to the same repository, so none of their methods takes a repository
// path, and a blank path is refused (domain.ErrRepoPathRequired) when the
// service runs.
//
// Concurrency: a service holds only its repository path and the ports it was
// built with and never changes them, so it is safe for concurrent use
// whenever its ports are. What may run at once on one repository is decided
// by the repository lock the adapters take: a snapshot writes through the
// store, which holds the lock shared like every writer; gc and the
// maintenance run hold it exclusively.
package maintenance
