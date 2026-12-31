// Package remote holds the use cases that keep a repository in step with
// its origin: publish local main (Service.Push), integrate both sides
// without discarding a commit (Service.Sync), and run a write between a
// fetch and a sync (Service.WriteThenSync). A fetch alone is no use case:
// its command calls the repository.
//
// A sync is a number of passes. Each fetches origin's main, integrates it
// into local main and pushes the result as a fast-forward; a pass that
// loses a race, to a local writer that moved main or to a writer that moved
// origin before the push, runs again after a random wait. The integration
// is decided here, by how the two histories stand (Relation): nothing, a
// fast-forward, a push alone, or a replay of the local commits on top of
// origin's main. A replay goes unit by unit (Unit: one document, or one
// path outside the document layout): a unit only the local side changed is
// replayed, a unit origin's main already holds as the commit left it is
// skipped, and a unit both sides changed is a conflict (the rule of take).
// Conflicts are settled by the policy of the sync: fail stops, theirs keeps
// origin's version, and ours writes the local final state of each
// conflicting document as one more transaction on top of origin's, built
// with domain.NextTx like every other write, so the stream keeps one hash
// chain.
//
// The package does no I/O itself and knows nothing of git objects. The
// repository is reached through Repository and, while local main is held
// for an integration, through Integration; the git adapter
// (internal/infra/gitrepo) implements both, bound to one repository. The
// codecs that read and make transactions, the clock and the id generator
// are those of the process (Ports), so a resolution takes its id and its
// time where a document write takes them; the wait before a pass that lost
// a race goes through a chain.Sleeper. Tests replace all of them with
// fakes.
//
// What a sync writes (commits, trees, the conflicts ref, the lines of the
// reflog) is the adapter's, and part of the format on disk; what it decides
// is this package's.
//
// Errors: the sentinels of the domain a caller matches with errors.Is
// (domain.ErrSyncConflict, domain.ErrRemoteChanged, domain.ErrRefChanged,
// domain.ErrRepoBusy, domain.ErrInvalidConflictPolicy), a
// *domain.SyncConflictError for the conflicts of a sync, and an
// *UnpublishedError for a write that is committed while the sync after it
// failed. The CLI prints their texts and maps them to exit codes, and the
// SDK wraps some of them, so their texts never change.
//
// Concurrency: a Service is complete once NewService returns and only reads
// what it was built with, so it is safe for concurrent use whenever its
// ports are; the adapter says what it locks.
package remote
