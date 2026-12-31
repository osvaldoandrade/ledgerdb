// Package integrity holds the use case that proves the document streams of
// a LedgerDB repository intact: VerifyService checks every stream, or only
// the streams changed since a commit, and reports what it finds as issues
// instead of failing.
//
// A stream is valid when its HEAD names a transaction, every transaction
// decodes and passes validation, the transactions link from the head back to
// a root by their content hashes, with no two files of one content, no
// cycle, no missing parent and no transaction the chain does not reach, and
// every transaction is of the document the stream is filed under: the
// stream's directory is DOC_<hash of the transaction's collection and
// document id>, below documents/<collection>/, so that a read by key never
// serves another document's history. A deep verify also replays every
// patch, even those a later snapshot hides from readers, and compares the
// document at the head with the stream's state/ entry. Restore
// (internal/app/dr) runs a deep verify on the repository it builds, unless
// its caller skips it (dr.RestoreOptions.SkipVerify).
//
// An incremental verify reads only the streams whose subtree changed since
// the commit recorded in refs/ledgerdb/verified (refs/ledgerdb/verified-deep
// for a deep one), and moves that ref to the verified commit when it finds no
// issue; a verify since a given commit selects streams the same way and
// records nothing. The store compares the two commits while it scans, and
// keeps the ref.
//
// The package does no I/O itself: git is reached through the Store of
// ports.go, which the composition roots fill with the git adapter
// (internal/infra/gitrepo), and the codecs (the decoder, and the patcher of
// a deep verify) through the ports NewVerifyService takes; the
// issues it reports are the chain.Issue that maintenance reports too. A
// VerifyService is bound to one repository, the path NewVerifyService takes
// first, which the driver resolved (for a restore, the composition root
// binds one to each target); its store is bound to the same repository.
//
// Concurrency: a VerifyService holds only its repository path and the ports
// it was built with and never changes them, so it is safe for concurrent use
// whenever its ports are. Each Verify call owns a pool of worker goroutines
// that decode, hash and replay streams while the scan reads the next ones;
// the pool has ended when Verify returns, and a worker that panics ends the
// call with an error (ErrWorkerPanic), not the process. Every function that
// is not a method reads only its arguments, so any goroutine may call it.
package integrity
