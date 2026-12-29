// Package truncate plans the truncation of the history of a LedgerDB
// repository older than a threshold, and has the plan recorded beside main
// without removing anything (`ledgerdb truncate`).
//
// Per stream, a plan keeps the transactions from the oldest one at or after
// the threshold to the head, and at least the head; it counts the older ones
// as dropped, and names the first kept one as the new base when it carries
// the whole document. A plan is bound to the commit of main it was computed
// on: the executor records its threshold and its totals on a branch of its
// own, on top of that commit, and keeps a safety branch at main, for an
// operator or a future history compaction to act on; when main moved while
// the plan was computed, nothing is recorded and the truncate is run again.
//
// The package does no I/O itself: the streams are listed and read through
// the stream ports of package chain, the plan is recorded through the
// Executor of ports.go, and the transactions are decoded and linked with the
// codecs of a chain.Codecs; the composition roots fill them with the git
// adapter (internal/infra/gitrepo) and the codecs of internal/infra. A
// Service is bound to one repository, the path NewService takes first,
// which the driver resolved; its ports are bound to the same repository, and
// a blank path is refused (domain.ErrRepoPathRequired) when the service
// runs.
//
// Errors: the sentinels of types.go can be matched with errors.Is; the CLI
// maps each one to an exit code and prints its text, so both are behaviour.
//
// Concurrency: a Service holds only the path and the ports it was built with
// and never changes them, so it is safe for concurrent use whenever its
// ports are. The package starts no goroutine, and every function that is not
// a method reads only its arguments and the package's read-only tables.
package truncate
