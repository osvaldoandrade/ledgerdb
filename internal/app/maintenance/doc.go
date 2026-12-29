// Package maintenance holds the use cases that keep a LedgerDB repository
// cheap to read and small on disk: snapshot compaction of document streams
// (SnapshotService), `git gc` (GCService) and the routine maintenance run
// (RunService: pack refs, expire reflogs, repack, prune, an optional fsck and
// the compaction of the SQLite sidecar), with the record of each run that
// `doctor` reads afterwards.
//
// The package does no I/O itself. Git, the sidecar and the clock are reached
// through the ports of ports.go and ports_run.go and, for the steps of the
// maintenance run, the small ports declared next to each step in
// run_service.go; the codecs and the id generator of a snapshot through a
// chain.Codecs; the composition roots fill them with the adapters of
// internal/infra, the tests with fakes. Every
// constructor takes the repository the service is bound to first, which the
// driver resolved, then its port or its named ports, then the codecs and the
// history mode of a snapshot; its git ports are bound to the same
// repository, so none of their methods takes a repository path, and a blank
// path is refused (domain.ErrRepoPathRequired) when the service runs. What a
// run counts and records (domain.ObjectStats, domain.MaintenanceRecord) and
// the issues of a snapshot (chain.Issue) belong to the vocabulary other
// packages share.
//
// Concurrency: a service holds only its repository path and the ports it was
// built with and never changes them, so it is safe for concurrent use
// whenever its ports are. What may run at once on one repository is decided
// by the repository lock the adapters take: a snapshot writes through the
// store, which holds the lock shared like every writer; gc and the
// maintenance run hold it exclusively.
package maintenance
