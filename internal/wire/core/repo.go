package core

import (
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Repo is a git store of a process bound to one repository, together with
// the path of that repository and the process it came from: what the use
// cases of one SDK client, or of one CLI invocation, are built on, each
// bound to the same repository and built with the codecs of the process.
//
// Invariants: made by Process.Repo; a value of four words, cheap to copy,
// whose copies share one store. Store works on repoPath, and so does every
// use case r builds.
// Concurrency: safe for use from any goroutine; each use case it builds is a
// new value.
// Why value receivers: a root builds a use case in one expression
// (p.Repo(...).PutService(...)), without a variable to take the address of.
type Repo struct {
	// Store is the git adapter of the use cases, bound to the repository.
	// Its owner gives it to the use cases only that root builds (the CLI's)
	// and calls it directly for what has no use case: the status of the
	// repository and git gc (the CLI), a fetch of origin and the wait for
	// the pack compaction of the repository (the SDK's Client.Fetch and
	// Client.Close). Sync and push go through RemoteService.
	Store *gitrepo.Store
	// repoPath is the repository of Store, as its driver resolved it; every
	// use case r builds is bound to it.
	repoPath string
	// p is the process the store came from: its codecs build every use case,
	// its schema cache keeps what the writes compile.
	p *Process
}

// Repo returns a store of p bound to the repository at repoPath, with
// options: commit signing and the durability of its writes, which the store
// validates when it writes. The history mode is not one of them: every write
// carries the mode of the use case that built it.
//
// Requires: repoPath is the path the driver resolved (absolute and clean, so
// that two clients or invocations of one repository share its handle), or a
// blank one, which the use cases reject with domain.ErrRepoPathRequired
// where they check their arguments.
func (p *Process) Repo(repoPath string, options gitrepo.StoreOptions) Repo {
	return Repo{Store: p.Git.NewStore(repoPath, options), repoPath: repoPath, p: p}
}

// GetService returns the read of a document, in a repository with layout.
func (r Repo) GetService(layout domain.StreamLayout) *docapp.GetService {
	return docapp.NewGetService(r.repoPath, docapp.GetPorts{Read: r.Store, Decoder: r.p.Codecs.Decoder, Patcher: r.p.Codecs.Patcher}, layout)
}

// LogService returns the history of a document, in a repository with layout.
func (r Repo) LogService(layout domain.StreamLayout) *docapp.LogService {
	return docapp.NewLogService(r.repoPath, docapp.LogPorts{Read: r.Store, Decoder: r.p.Codecs.Decoder}, layout)
}

// PutService returns the write of a whole document, in a repository with
// layout and mode, whose collections validate what they enforce.
func (r Repo) PutService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.PutService {
	return docapp.NewPutService(r.repoPath, docapp.PutPorts{Write: r.Store, Canonicalizer: r.p.Codecs.Canonicalizer, Encoder: r.p.Codecs.Encoder, Clock: r.p.Codecs.Clock, IDs: r.p.Codecs.IDs}, layout, mode, docapp.Options{Schema: r.validator()})
}

// PatchService returns the JSON Patch of a document, in a repository with
// layout and mode, whose collections validate what they enforce.
func (r Repo) PatchService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.PatchService {
	return docapp.NewPatchService(r.repoPath, docapp.PatchPorts{Read: r.Store, Write: r.Store, Canonicalizer: r.p.Codecs.Canonicalizer, Encoder: r.p.Codecs.Encoder, Decoder: r.p.Codecs.Decoder, Patcher: r.p.Codecs.Patcher, Clock: r.p.Codecs.Clock, IDs: r.p.Codecs.IDs}, layout, mode, docapp.Options{Schema: r.validator()})
}

// DeleteService returns the deletion of a document (a tombstone), in a
// repository with layout and mode.
func (r Repo) DeleteService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.DeleteService {
	return docapp.NewDeleteService(r.repoPath, docapp.DeletePorts{Read: r.Store, Write: r.Store, Decoder: r.p.Codecs.Decoder, Encoder: r.p.Codecs.Encoder, Clock: r.p.Codecs.Clock, IDs: r.p.Codecs.IDs}, layout, mode)
}

// RevertService returns the revert of a document to an earlier transaction,
// in a repository with layout and mode, whose collections validate what they
// enforce.
func (r Repo) RevertService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.RevertService {
	return docapp.NewRevertService(r.repoPath, docapp.RevertPorts{Read: r.Store, Write: r.Store, Canonicalizer: r.p.Codecs.Canonicalizer, Encoder: r.p.Codecs.Encoder, Decoder: r.p.Codecs.Decoder, Patcher: r.p.Codecs.Patcher, Clock: r.p.Codecs.Clock, IDs: r.p.Codecs.IDs}, layout, mode, docapp.Options{Schema: r.validator()})
}

// validator returns the schema validator of the writes of r: it reads the
// policy and the schema of a collection from the store, and keeps what it
// compiles in the cache of the process. Put, patch and revert share it.
func (r Repo) validator() *schema.DocumentValidator {
	return schema.NewDocumentValidator(r.Store, &r.p.schemas)
}

// IndexSyncService returns the sync of sidecar from the repository: the
// store fetches, lists the commits and transactions and reads the index
// specs the collections declare, the sidecar takes the rows, the codecs of
// the process decode and replay them, the monotonic clock times the sync
// for observer, and observer hears about every sync (nil: nothing is
// reported; the CLI's watch passes its metrics and audit log, the SDK
// none).
//
// Guarantees: both roots sync alike: a sync of the SDK materializes the
// declared secondary indexes and re-checks the duplicate keys of the unique
// ones, as a sync of the CLI does, so the count of violations it returns is
// the current one.
// Requires: observer is nil or holds a value, never a typed nil pointer,
// which the sync would call.
// Why no repository path: the sync takes none (it checks none); it reaches
// the repository only through the store, which is bound to it.
// Why the monotonic clock: the sync's clock only times syncs for the
// observer, and a duration must not follow changes of the wall clock.
func (r Repo) IndexSyncService(sidecar indexapp.Store, observer indexapp.Observer) *indexapp.SyncService {
	return indexapp.NewSyncService(indexapp.Ports{Fetcher: r.Store, Commits: r.Store, Store: sidecar, Canonicalizer: r.p.Codecs.Canonicalizer, Decoder: r.p.Codecs.Decoder, Patcher: r.p.Codecs.Patcher, Clock: platform.MonotonicClock{}}, indexapp.Options{Observer: observer, IndexSpecs: r.Store})
}
