// Package core builds the use cases and adapters that the two composition
// roots of LedgerDB share: the CLI's (internal/wire) and the Go SDK's
// (pkg/ledgerdbsdk). Each wires a use case the same way only because both
// build it here.
//
// A Process holds what one process shares between its stores, maintainers,
// inspectors, schema validators and use cases: the git runtime, the cache of
// compiled schemas, and the codecs, the wall clock and the one id generator
// every use case is built with. A Repo is a store of a process bound to one
// repository, with the settings of one SDK client or one CLI invocation, and
// builds the document use cases and the index sync on it, bound to the same
// repository.
//
// Invariants: everything is built on the git runtime of its Process, so two
// clients or invocations of one process share repository handles,
// compaction and fetch locks, as one process must (see gitrepo.Runtime).
// Everything that works on a repository is bound to the path its driver
// resolved once (the CLI in the pre-run of a command, the SDK in New) and
// takes it as it is: the git adapter keys its handles and locks on it, so
// the driver hands every builder of one repository the same string.
// Errors: building cannot fail; the use cases return their own errors.
// Concurrency: a Process and a Repo may be used from any goroutine; the
// use cases they build are as safe as their own documentation says.
// Why a package of its own: internal/wire implements the dependencies of the
// CLI, so it imports the CLI and its command-line framework (cobra), and the
// metrics server of the telemetry adapter. A program that embeds the SDK
// imports this package and the adapters it names itself, so it links none
// of them.
// Why no alias of an adapter type: a composition root may import the
// adapters, so each root names gitrepo.StoreOptions, gitrepo.ManifestSource
// and sqliteindex.Store where it needs them.
package core

import (
	"log/slog"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Process is what the stores, maintainers, inspectors, schema validators and
// use cases of one process share: the git runtime (repository handles,
// background compaction, fetch locks, the version of git), the cache of
// compiled schemas, and the codecs, the wall clock and the id generator.
//
// Invariants: NewProcess, or InitProcess in place, makes one per process
// (the CLI per invocation it executes, shared by the requests of serve; the
// SDK one for its whole process); every store of the process comes from
// Repo, and every use case is built with Codecs, whose IDs is ids unless a
// test replaced it (wire.WithIDs). A Process is used through its pointer
// only, and never copied: ids holds a lock, and Codecs.IDs points to it.
// Concurrency: safe for use from any number of goroutines.
type Process struct {
	// Git is the git runtime of the process. Its owner calls its switches
	// and its methods that build no use case: background compaction for a
	// resident process, the manifest of a repository, and, in tests, the
	// closing of pack files between operations.
	Git *gitrepo.Runtime
	// Codecs are the codecs, the wall clock and the id generator of every
	// use case of the process: built once here, so that the roots do not
	// list them at every constructor, and so that every write of the
	// process takes its ids from one generator. Never written once the
	// process is in use: the options of a root replace members before.
	Codecs chain.Codecs
	// schemas keeps the JSON Schemas the writes of every Repo of the process
	// compiled, so that a collection's schema compiles once per process.
	schemas *schema.Cache
	// ids is the id generator of Codecs: one per process, safe for
	// concurrent use, held by value so that it costs no allocation of its
	// own, and reading no randomness before the first write.
	ids ident.ULIDGenerator
}

// NewProcess returns a process with a new git runtime, which behaves as the
// git adapter does with nothing switched (see gitrepo.NewRuntime) and logs
// the pack compactions that fail (logCompactionFailure), an empty schema
// cache, and its codecs: canonical JSON, TxV3, JSON Patch, SHA-256, the wall
// clock and its id generator.
//
// Time: O(1) | Space: O(1).
func NewProcess() *Process {
	p := new(Process)
	InitProcess(p)
	return p
}

// InitProcess makes *p the process NewProcess returns, in place, for an
// owner that holds the Process inside a value of its own: the CLI's root
// embeds it, so the two cost one allocation.
//
// Requires: p points to a zero Process at the address it keeps for its
// whole life, which nothing uses yet: Codecs.IDs points into it.
// Concurrency: the caller's alone until it returns.
//
// Time: O(1) | Space: O(1).
func InitProcess(p *Process) {
	p.Git = gitrepo.NewRuntime(gitrepo.RuntimeOptions{CompactionFailed: logCompactionFailure})
	p.schemas = schema.NewCache()
	p.Codecs = chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{},
		Encoder:       txv3.Encoder{},
		Decoder:       txv3.Decoder{},
		Patcher:       jsonpatch.Patcher{},
		Hasher:        hash.SHA256{},
		Clock:         platform.RealClock{},
		IDs:           &p.ids,
	}
}

// Close stops the background compactions of the process, waits for them to
// end, and closes the pack files its repository handles keep open; the
// process stays usable. An owner that ends before its process calls it, so
// that no file stays open: Windows cannot delete a repository whose files a
// process holds.
//
// Concurrency: see gitrepo.Runtime.Close.
//
// Time: O(h + f) | Space: O(h), where h is the number of cached repository
// handles and f the number of files they keep open.
func (p *Process) Close() {
	p.Git.Close()
}

// logCompactionFailure is the hook both roots give their git runtime: it
// logs, as a warning of the default logger, a merge of the packs of a
// repository that failed. A write never fails for it and never reports it,
// so without the line nobody would learn that the packs of the repository
// no longer merge and that every lookup searches more of them. The runtime
// calls it once per failure, not once per write (see
// gitrepo.RuntimeOptions.CompactionFailed).
//
// Concurrency: called from the goroutine of the compaction; slog is safe
// for concurrent use.
// Why the default logger: the CLI configures it per invocation, on stderr,
// and a program that embeds the SDK gives it the handler it wants.
//
// Time: O(e) | Space: O(e), where e is the length of the error: one record.
func logCompactionFailure(repoPath string, err error) {
	slog.Warn("pack compaction failed", "repo", repoPath, "error", err)
}

// RunService returns the maintenance run (`ledgerdb maintenance run`,
// Client.Maintain) of the repository at repoPath, which works on it through
// a maintainer of the runtime of p bound to it, and on the sidecar through
// sqliteindex.Sidecar, which never creates one.
//
// Requires: repoPath is the path the driver resolved, or a blank one, which
// the run rejects with domain.ErrRepoPathRequired.
//
// Time: O(1) | Space: O(1).
func (p *Process) RunService(repoPath string) *maintenanceapp.RunService {
	return maintenanceapp.NewRunService(repoPath, maintenanceapp.RunPorts{Repo: p.Git.NewMaintainer(repoPath), Sidecar: sqliteindex.Sidecar{}, Clock: p.Codecs.Clock})
}

// DoctorService returns the health report (`ledgerdb doctor`,
// Client.Doctor) of the repository at repoPath, which inspects it through an
// inspector of the runtime of p bound to it, and the sidecar through
// sqliteindex.Sidecar, which never creates one.
//
// Requires: as RunService.
//
// Time: O(1) | Space: O(1).
func (p *Process) DoctorService(repoPath string) *doctorapp.Service {
	return doctorapp.NewService(repoPath, doctorapp.Ports{Inspector: p.Git.NewInspector(repoPath), Sidecar: sqliteindex.Sidecar{}, Clock: p.Codecs.Clock})
}
