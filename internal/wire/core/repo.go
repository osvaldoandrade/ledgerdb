package core

import (
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// StoreOptions are the settings of a git store: commit signing, the history
// mode of its writes and their durability, which the store validates when
// it writes. An alias, so that a composition root that may not import the
// git adapter can still name them.
type StoreOptions = gitrepo.StoreOptions

// Repo is a git store of a process bound to one repository, together with
// the path of that repository and the schema cache of the process: what the
// use cases of one SDK client, or of one CLI invocation, are built on, each
// bound to the same repository.
//
// Invariants: made by Process.Repo; a value, cheap to copy, whose copies
// share one store. Store works on repoPath, and so does every use case r
// builds. Its methods take a pointer, so that the binary carries one copy of
// each, but never keep it.
// Concurrency: safe for use from any goroutine; each use case it builds is a
// new value.
type Repo struct {
	// Store is the git adapter of the use cases, bound to the repository.
	// Its owner calls it directly for what has no use case: fetch, sync and
	// push.
	Store *gitrepo.Store
	// repoPath is the repository of Store, as its driver resolved it; every
	// use case r builds is bound to it.
	repoPath string
	// schemas is the schema cache of the process the store came from.
	schemas *schema.Cache
}

// Repo returns a store of p bound to the repository at repoPath, with
// options, and the schema cache of p.
//
// Requires: repoPath is the path the driver resolved (absolute and clean, so
// that two clients or invocations of one repository share its handle), or a
// blank one, which the use cases reject with domain.ErrRepoPathRequired
// where they check their arguments.
//
// Time: O(1) | Space: O(1).
func (p *Process) Repo(repoPath string, options StoreOptions) Repo {
	return Repo{Store: p.Git.NewStore(repoPath, options), repoPath: repoPath, schemas: p.schemas}
}

// GetService returns the read of a document, in a repository with layout.
//
// Time: O(1) | Space: O(1).
func (r *Repo) GetService(layout domain.StreamLayout) *docapp.GetService {
	return docapp.NewGetService(r.repoPath, r.Store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, layout)
}

// LogService returns the history of a document, in a repository with layout.
//
// Time: O(1) | Space: O(1).
func (r *Repo) LogService(layout domain.StreamLayout) *docapp.LogService {
	return docapp.NewLogService(r.repoPath, r.Store, txv3.Decoder{}, hash.SHA256{}, layout)
}

// PutService returns the write of a whole document, in a repository with
// layout and mode, whose collections validate what they enforce.
//
// Time: O(1) | Space: O(1).
func (r *Repo) PutService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.PutService {
	return docapp.NewPutService(r.repoPath, r.Store, canonicaljson.Canonicalizer{}, txv3.Encoder{}, hash.SHA256{},
		platform.RealClock{}, ident.NewULIDGenerator(), layout, mode).WithSchemaValidator(r.validator())
}

// PatchService returns the JSON Patch of a document, in a repository with
// layout and mode, whose collections validate what they enforce.
//
// Time: O(1) | Space: O(1).
func (r *Repo) PatchService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.PatchService {
	return docapp.NewPatchService(r.repoPath, r.Store, r.Store, canonicaljson.Canonicalizer{}, txv3.Encoder{}, txv3.Decoder{},
		jsonpatch.Patcher{}, hash.SHA256{}, platform.RealClock{}, ident.NewULIDGenerator(), layout, mode).
		WithSchemaValidator(r.validator())
}

// DeleteService returns the deletion of a document (a tombstone), in a
// repository with layout and mode.
//
// Time: O(1) | Space: O(1).
func (r *Repo) DeleteService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.DeleteService {
	return docapp.NewDeleteService(r.repoPath, r.Store, r.Store, txv3.Encoder{}, txv3.Decoder{}, hash.SHA256{},
		platform.RealClock{}, ident.NewULIDGenerator(), layout, mode)
}

// RevertService returns the revert of a document to an earlier transaction,
// in a repository with layout and mode, whose collections validate what they
// enforce.
//
// Time: O(1) | Space: O(1).
func (r *Repo) RevertService(layout domain.StreamLayout, mode domain.HistoryMode) *docapp.RevertService {
	return docapp.NewRevertService(r.repoPath, r.Store, r.Store, canonicaljson.Canonicalizer{}, txv3.Encoder{}, txv3.Decoder{},
		jsonpatch.Patcher{}, hash.SHA256{}, platform.RealClock{}, ident.NewULIDGenerator(), layout, mode).
		WithSchemaValidator(r.validator())
}

// validator returns the schema validator of the writes of r: it reads the
// policy and the schema of a collection from the store, and keeps what it
// compiles in the cache of the process. Put, patch and revert share it.
//
// Time: O(1) | Space: O(1).
func (r *Repo) validator() *schema.DocumentValidator {
	return schema.NewDocumentValidator(r.Store, r.schemas)
}

// IndexSyncService returns the sync of sidecar from the repository: the
// store fetches and lists the commits and transactions, the sidecar takes
// the rows, and the wall clock times the sync for its observer. It reads no
// index spec; the CLI adds a reader for them
// (SyncService.WithIndexSpecReader), the SDK does not.
// Why no repository path: the sync takes none (it checks none); it reaches
// the repository only through the store, which is bound to it.
// Why the monotonic clock: the sync's clock only times syncs for the
// observer, and a duration must not follow changes of the wall clock.
//
// Time: O(1) | Space: O(1).
func (r *Repo) IndexSyncService(sidecar indexapp.Store) *indexapp.SyncService {
	return indexapp.NewSyncService(r.Store, r.Store, sidecar, canonicaljson.Canonicalizer{}, txv3.Decoder{},
		jsonpatch.Patcher{}, hash.SHA256{}, platform.MonotonicClock{})
}
