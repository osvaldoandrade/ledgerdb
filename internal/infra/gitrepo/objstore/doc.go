// Package objstore is the object and ref storage of the git adapter of
// LedgerDB (internal/infra/gitrepo): how objects and refs get into a git
// directory, and stay whole there, whatever crashes or runs beside. It is
// the mechanisms, without the process around them:
//
//   - packs: a write stages its objects in a Batch and publishes them
//     together as one pack and its index (durability.go, packwrite.go);
//     small packs are merged into one (packcompact.go);
//   - refs: a ref moves by compare-and-swap with git's lockfile protocol
//     and a reflog line, and is read from its file or from packed-refs
//     (refupdate.go); a swap that was lost matches the domain's error
//     (referr.go);
//   - flushes: the primitives of the platform (Ops, PlatformOps) and the
//     order a write gives them (see Durability below); the same table
//     carries the deflate states the packs of its runtime share;
//   - locks: the repository lock that orders writers and maintenance across
//     processes, and the lock files of compaction and of the takeover of a
//     stale ref lock (repolock.go and its platform files);
//   - opening: a go-git repository whose listing of objects/pack stays
//     whole while a writer publishes a pack (open.go).
//
// # What it needs of the runtime
//
// Nothing it keeps. The package has no state: every function works on the
// git directory, the lock or the storer it is given, and the ones that
// flush or write a pack take what the process shares as an argument (Ops):
// the flush primitives, and the pool of the deflate states its packs are
// compressed with. The runtime of the adapter (gitrepo.Runtime) holds the
// table its writes use and passes it to each call, which is where a test
// replaces a primitive to observe the protocol.
//
// It knows no handle of a repository. The cache of handles, the registry
// that decides when and on which goroutine a compaction runs, the deletion
// of the packs a merge replaced (which must close a handle first on
// Windows) and the hooks of the tests are the runtime's; this package gives
// it the steps: MergeDuePacks for what a compaction does under its locks,
// the Batch and the RefTxn of a write, UpdateRef for every other ref.
//
// # Durability
//
// A ref moves with git's lockfile protocol: "<ref>.lock" is created
// exclusively, the current value compared with the expected one, the new
// value written to the lock, the lock renamed over the ref and a reflog
// line appended. The move is atomic and interoperates with git processes,
// at every durability. A lock a crashed writer left is taken over once it
// is 30 seconds old (domain.StaleRefLockAge), by one writer at a time,
// which removes that lock and no other; a writer that was only slow asks,
// right before it renames its lock over the ref, whether the lock is still
// its own, notices that it is gone and starts again.
//
// A write orders its objects before the ref that publishes them, so that no
// crash exposes a ref to missing data. Under domain.DurabilityFull and
// DurabilityOrdered: the ref lock is taken and its new value written out
// first (BeginRefUpdate); the write's pack and index are written to
// temporary files and written out; one barrier orders all of it; the files
// are renamed into place and the pack directory written out
// (Batch.Publish); then the lock is renamed over the ref (RefTxn.Commit).
// Full ends with one flush of the device cache on the ref's directory, so
// an acknowledged write survives a power loss, and a write whose final
// flush fails is not acknowledged: its error is ErrDurabilityUnknown, which
// says that it is committed and that its durability is not known. Ordered
// writes the directory out instead, which keeps the order but may lose the
// latest writes. DurabilityRelaxed skips every flush: the ref still moves
// atomically, but a power loss may lose the latest writes or leave the ref
// pointing at objects that never reached the disk. A merge of packs is
// flushed as the write that asked for it was: synced, the merged pack is
// written out and ordered before any pack it replaces is deleted. Whatever
// its durability, a merge copies nothing it did not verify: the index of
// each source against its own checksum and its pack, each entry against
// its CRC-32, and each object a delta resolves to against its id.
//
// On darwin a writeout is fsync(2), the barrier F_BARRIERFSYNC and the
// device flush F_FULLFSYNC; elsewhere every fsync already flushes the
// device and the barrier does nothing.
//
// # Concurrency
//
// Nothing here is shared between calls but the files themselves, and the
// protocols above are what orders the processes that write them: the
// repository lock (shared by writers and compaction, exclusive for
// maintenance, truncate and gc), the compaction lock, the lock
// file of each ref and the lock that puts the takeovers of stale ref locks
// in line. A Batch and a RefTxn belong to the one write that made them. On
// Windows, where an open file cannot be renamed or deleted, the file
// operations of a ref update and of a pack publish retry while another
// handle holds the file (platform.RetrySharing).
package objstore
