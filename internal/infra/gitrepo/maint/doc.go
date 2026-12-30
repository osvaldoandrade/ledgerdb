// Package maint is the file work of maintenance in the git adapter of
// LedgerDB (internal/infra/gitrepo): what `maintenance run` and `doctor`
// read and delete in a git directory without the git program and without a
// repository handle.
//
//   - objectstats.go counts the loose objects and the packs, as `git
//     count-objects` does, with what maintenance would consolidate;
//   - orphans.go deletes the pack files and indexes that lost their
//     counterpart;
//   - record.go reads and writes ledgerdb-maintenance.json, the record of
//     the last run.
//
// The steps that run git (pack-refs, reflog expire, repack, prune, fsck),
// the choice of the repack for the installed git and the lock a run holds
// are the Maintainer's, in package gitrepo: they need the git program of
// the runtime and the handle of the repository.
//
// # What it needs of the runtime
//
// Nothing it keeps: the package has no state, and every function works on
// the git directory it is given. Two things of the runtime (gitrepo.Runtime)
// reach it as arguments, from the Maintainer that calls: how a pack file is
// deleted (RemoveOrphanPacks takes the function, so that the deletion goes
// through the hook the runtime's tests fail it with), and how the record is
// flushed (WriteRecord takes a platform.Persist).
//
// # Concurrency
//
// The functions read, and delete, files other processes may be writing.
// Counting is safe beside anything and approximate beside a write. Deleting
// orphans runs under the exclusive repository lock, like every deletion of
// maintenance, and an age floor protects the writers that take no lock. The
// record is replaced by rename: a reader sees the old one or the new one.
package maint
