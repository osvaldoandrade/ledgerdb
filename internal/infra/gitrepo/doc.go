// Package gitrepo is the git adapter of LedgerDB: it keeps the documents of
// a repository in a git repository and implements the ports the use cases
// declare for it. A Store serves the use cases that read and write a
// repository (documents, collections, the index, integrity, statistics,
// sync, backup, truncate, gc); a Maintainer runs the steps of `maintenance
// run` (repack, prune, connectivity check); an Inspector collects the facts
// of `doctor`. All of them come from one Runtime, and each is bound to one
// repository path, which its methods do not take. The operations whose
// repository is their argument (Clone, RestoreBundle, ForgetRepo, format
// detection and the manifest resolution) are the runtime's.
//
// # Repository paths
//
// The adapter resolves no repository path: it opens, locks and runs git on
// the path it is given, and keys its handles and locks on that spelling. The
// driver (the CLI's pre-run, each serve request, the SDK's New) resolves the
// path once, absolute and clean, and the composition root binds its stores
// to it, so that one repository has one spelling in a process. A blank path
// is passed on as it is and behaves as it always did: the handle cache
// refuses it ("open git repo: empty path"), as do maintenance, the doctor's
// inspection and ReadMainHead ("repository path is required"); what touches
// the git directory before the cache (the lock a truncate takes first, the
// network operations) reads the empty path as the working directory, as the
// system does. Clone alone resolves its target, which no driver resolved.
//
// # What it stores where
//
// A repository path names a bare git repository, or a checkout whose git
// directory is .git (resolveGitDir). Every git file goes to the git
// directory:
//   - refs/heads/main is the ledger. Each write is one commit on it, by
//     "ledgerdb <ledgerdb@local>" with the message "ledgerdb tx <tx id>",
//     whose tree holds every document twice: its stream under documents/ and
//     its current state under state/ (domain.StreamPath, domain.StatePath).
//     Each is a directory with a HEAD file that names the newest transaction
//     ("tx/<name>\n") and a tx/ directory of TxV3 files: one
//     "<unix nanoseconds>_<op>.txpb" per transaction in the append history
//     mode, a single current.txpb in the amend mode and in every state entry.
//   - refs/ledgerdb/ holds bookkeeping refs outside the branches: the commits
//     integrity verified (ledger_refs.go) and the remote tips a sync conflict
//     saved. refs/remotes/origin/main tracks the remote; a truncate leaves
//     refs/heads/ledgerdb-backup-pretruncate-<utc> and
//     refs/heads/ledgerdb-truncated-<utc>.
//   - logs/ is git's reflog: every ref move of this package appends a line,
//     as git does (refupdate.go).
//   - objects/pack holds the objects. Each write stores its new objects in
//     one pack of its own (packwrite.go), compaction merges the small packs
//     (packcompact.go) and maintenance repacks them with git. Objects git
//     wrote itself (signed commits, fetches, older releases) may be loose.
//   - ledgerdb.lock (the repository lock, repolock.go), ledgerdb-compact.lock
//     (the compaction lock) and ledgerdb-maintenance.json (the record of the
//     last maintenance run) are LedgerDB's own files, outside git history:
//     `git clone` carries none of them.
//
// The repository path itself, which a checkout keeps apart from .git, holds
// db.yaml, the manifest, and collections/<name>/, the schema and the indexes
// of each collection.
//
// # Durability
//
// A ref moves with git's lockfile protocol (refupdate.go): "<ref>.lock" is
// created exclusively, the current value compared with the expected one, the
// new value written to the lock, the lock renamed over the ref and a reflog
// line appended. The move is atomic and interoperates with git processes, at
// every durability.
//
// A write orders its objects before the ref that publishes them, so that no
// crash exposes a ref to missing data (durability.go). Under
// domain.DurabilityFull and DurabilityOrdered: the ref lock is taken and its
// new value written out first; the write's pack and index are written to
// temporary files and written out; one barrier orders all of it; the files
// are renamed into place and the pack directory written out; then the lock is
// renamed over the ref. Full ends with one flush of the device cache on the
// ref's directory, so an acknowledged write survives a power loss; ordered
// writes the directory out instead, which keeps the order but may lose the
// latest writes. DurabilityRelaxed skips every flush: the ref still moves
// atomically, but a power loss may lose the latest writes or leave the ref
// pointing at objects that never reached the disk. On darwin a
// writeout is fsync(2), the barrier F_BARRIERFSYNC and the device flush
// F_FULLFSYNC; elsewhere every fsync already flushes the device and the
// barrier does nothing.
//
// # Concurrency
//
// Within a process, the stores of one Runtime share one handle per
// repository path, as bound (repocache.go). go-git's storage is not safe for
// concurrent use, so a local operation holds the handle's mutex from
// acquireRepo to release, and the operations of one runtime on one
// repository run one at a time; two runtimes behave like two processes.
// Network operations (fetch, push, clone) open handles of their own, so that
// no network wait holds the mutex.
//
// Across processes, the repository lock orders writers and maintenance:
// writers hold it shared, maintenance (gc, repack, prune, restore, truncate)
// exclusively, so that maintenance never deletes the objects of a write that
// has not published its ref. Writers race on refs/heads/main through the
// compare-and-swap of the ref update, and the loser rebuilds its commit on
// the new main and tries again (tx_store.go). Compaction holds the
// repository lock shared and the compaction lock exclusively, and never
// waits for either. A process takes the repository lock before the handle,
// never the other way round, so that its own maintenance cannot deadlock
// with its writers.
//
// Readers take no lock but the handle: they resolve refs/heads/main once and
// read the immutable objects it names. A reader whose pack another process
// deleted (compaction, repack) reloads the list of packs and looks again.
// On Windows, where an open file cannot be renamed or deleted, file
// operations retry while another handle holds the file (fsretry.go).
package gitrepo
