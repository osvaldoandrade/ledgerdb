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
// # The packages of the adapter
//
// This package is the document store on top, and the state of the process.
// What needs neither that state nor a document is in four packages below
// it, each of one concern, none of which imports this one, and which import
// each other only as the arrows say:
//
//	gitrepo ──► remote ──► gitexec
//	   │           └─────► objstore
//	   ├──► maint ───────► objstore
//	   ├──► objstore
//	   └──► gitexec
//
// What each of the four is for:
//   - gitexec starts the git program: the binary, its environment, the
//     ceiling of its discovery.
//   - objstore is the object and ref storage: packs written and merged, the
//     flush protocol of a write, refs moved by compare-and-swap, the
//     repository lock, a repository opened for go-git.
//   - remote talks to origin: tokens, push, fetch and the clone through
//     git, without a handle of the cache, so no network wait holds one.
//   - maint is the file work of maintenance: object counts, orphan packs,
//     the record of the last run.
//
// The Runtime stays whole here because its core, the cache of repository
// handles, is what every local operation of a process shares and is put in
// line by; the registry of background compactions and the hooks of the
// tests hang on it. Each package below gets the part of the runtime it
// needs, and says so in its own comment: gitexec owns the git program the
// runtime holds; remote owns the fetch locks and is lent the git program
// and the flush primitives; objstore and maint keep nothing and are handed
// the flush primitives, or the deletion of a pack file, with each call.
//
// What stays with the store although a reader might look for it below:
// the mechanics of a sync (sync*.go) replay and resolve documents with the
// tree editor and the commit writer of a document write, under the handle;
// gc, the doctor's inspection and the statistics hold the handle too, and
// ask the store for the format and the history.
//
// # The git program
//
// Every git process is started by gitexec, in the directory of its
// repository and under a ceiling, in an environment that cannot point git
// elsewhere; see that package. The five commands of maintenance (pack-refs,
// reflog expire, repack, prune, fsck) named the git directory until they
// needed git's ownership check. They are started like the others now, with
// one thing kept: a git handed a git directory took a repository go-git
// created for a checkout of its own directory, not for a bare one, and is
// told to take it so still (asNamedGitDir), so that maintenance leaves the
// files it left. The binary and the environment git starts from belong to
// the Runtime, which is where a test gives git a configuration of its own.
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
// directory is .git (objstore.ResolveGitDir). Every git file goes to the git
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
//     integrity verified (ledger_refs.go) and, under conflicts/, the local
//     tip a sync that met conflicts kept (sync_integrate.go).
//     refs/remotes/origin/main tracks the remote; a truncate leaves
//     refs/heads/ledgerdb-backup-pretruncate-<utc> and
//     refs/heads/ledgerdb-truncated-<utc>.
//   - logs/ is git's reflog: every ref move of the adapter appends a line,
//     as git does (objstore).
//   - objects/pack holds the objects. Each write stores its new objects in
//     one pack of its own, compaction merges the small packs (objstore; when
//     one runs is packcompact.go's here) and maintenance repacks them with
//     git. Objects written another way may be loose: what git wrote itself
//     (signed commits, the plan commit of a truncate, a fetch through git),
//     what a sync replayed through go-git, and what older releases wrote.
//   - ledgerdb.lock (the repository lock), ledgerdb-compact.lock (the
//     compaction lock, which is empty but after a merge that failed: it
//     then names the packs that did not merge), ledgerdb-reflock.lock (the
//     lock that serializes the takeover of a stale ref lock) and
//     ledgerdb-maintenance.json (the record of the last maintenance run)
//     are LedgerDB's own files, outside git history: `git clone` carries
//     none of them.
//
// The repository path itself, which a checkout keeps apart from .git, holds
// db.yaml, the manifest, and collections/<name>/, the schema, the indexes
// and the policy of each collection. Each of these files, like the
// maintenance record, is written whole (a temporary file renamed over it),
// so that neither a reader nor a crash of the process finds half of one:
// the policy, the record and a repaired or cloned db.yaml as a new file
// with a fixed mode (platform.WriteFileAtomic), and db.yaml, the schema and
// the indexes, which used to be written in place, with what the file there
// has (platform.OverwriteFilesAtomic: its mode, the symbolic link in its
// place). A flush is what such a write costs, so each file is flushed as
// its purpose asks and no more (persist.go). The configuration a command
// writes (db.yaml as init and the migrations write it, the schema and the
// indexes) follows the durability of the store, with the protocol of a
// document write: under full it survives a power loss once the command has
// returned, for one flush of the device a call, whether the call writes
// one file or two; under ordered a power loss leaves each file old or new,
// never empty or torn; under relaxed nothing is flushed. A file that
// already holds its bytes is not written, and a call that changes nothing
// flushes nothing, at every level. The policy is flushed before its rename
// at every level, and its directory after it under full. The record and a
// repaired or cloned db.yaml are flushed before the rename and, best
// effort, their directory after it, at every level.
//
// # Durability
//
// The protocol is objstore's, where it is written out: a ref moves by
// compare-and-swap through git's lockfile, atomically at every durability,
// and a write orders its objects before the ref that publishes them. What
// each operation of this package asks of it:
//   - a document write (PutTx) follows the durability of its store: under
//     full its pack, its ref and the device are flushed before it returns,
//     and a final flush that fails is reported as committed with its
//     durability unknown; under ordered the order is kept without the
//     device flush; under relaxed nothing is flushed. A signed commit, a
//     loose object git writes, is written out with the pack. The packs a
//     compaction merges for a write are flushed as that write was.
//   - a sync: the packs a fetch wrote are flushed to the device at every
//     durability, and so is the fast-forward of main into them; a replay is
//     a write of its store and follows its durability; the conflicts ref
//     and the tracking ref a push records are not a store's write: the
//     first is flushed whole, the second not at all (it repeats what origin
//     holds).
//   - the refs integrity moves (refs/ledgerdb/*) and the two branches of a
//     truncate are flushed whole, whatever the durability of the store; the
//     plan commit of a truncate is written out, with its directories,
//     before its branch points at it.
//   - what go-git and the git program write on their own is not flushed
//     here: a clone, at any durability, and the repository a restore
//     fetches from its bundle.
//
// # Concurrency
//
// Within a process, the stores of one Runtime share one handle per
// repository path, as bound (repocache.go). go-git's storage is not safe for
// concurrent use, so a local operation holds the handle's mutex from
// acquireRepo to release, and the operations of one runtime on one
// repository run one at a time; two runtimes behave like two processes.
// Network operations (fetch, push, clone) open handles of their own (package
// remote), so that no network wait holds the mutex.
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
// operations retry while another handle holds the file
// (platform.RetrySharing).
package gitrepo
