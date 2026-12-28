// Package core builds the use cases and adapters that the two composition
// roots of LedgerDB share: the CLI's (internal/wire) and the Go SDK's
// (pkg/ledgerdbsdk). Each wires a use case the same way only because both
// build it here.
//
// A Process holds what one process shares between its stores, maintainers,
// inspectors and schema validators: the git runtime and the cache of compiled
// schemas. A Repo is a store of a process bound to one repository, with the
// settings of one SDK client or one CLI invocation, and builds the document
// use cases on it, bound to the same repository. OpenSidecar opens the SQLite
// sidecar both index syncs fill.
//
// Invariants: everything is built on the git runtime of its Process, so two
// clients or invocations of one process share repository handles,
// compaction and fetch locks, as one process must (see gitrepo.Runtime).
// Everything that works on a repository is bound to the path its driver
// resolved once (the CLI in the pre-run of a command, the SDK in New) and
// takes it as it is: the git adapter keys its handles and locks on it, so
// the driver hands every builder of one repository the same string.
// Errors: building cannot fail, except OpenSidecar; the use cases return
// their own errors.
// Concurrency: a Process and a Repo may be used from any goroutine; the
// use cases they build are as safe as their own documentation says.
// Why a package of its own: internal/wire implements the dependencies of the
// CLI, so it imports the CLI and the telemetry adapter, whose dependency,
// Prometheus, registers its collectors when a program starts. A program that
// embeds the SDK imports only this package, so it links neither cobra nor
// Prometheus, as before the composition roots existed.
package core

import (
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Process is what the stores, maintainers, inspectors and schema validators
// of one process share: the git runtime (repository handles, background
// compaction, fetch locks, the version of git) and the cache of compiled
// schemas.
//
// Invariants: NewProcess makes one per process (the CLI per invocation it
// executes, shared by the requests of serve; the SDK one for its whole
// process); every store of the process comes from Repo.
// Concurrency: safe for use from any number of goroutines.
type Process struct {
	// Git is the git runtime of the process. Its owner calls its switches
	// and its methods that build no use case: background compaction for a
	// resident process, the manifest of a repository, and, in tests, the
	// closing of pack files between operations.
	Git *gitrepo.Runtime
	// schemas keeps the JSON Schemas the writes of every Repo of the process
	// compiled, so that a collection's schema compiles once per process.
	schemas *schema.Cache
}

// NewProcess returns a process with a new git runtime, which behaves as the
// git adapter does with nothing switched (see gitrepo.NewRuntime), and an
// empty schema cache.
//
// Time: O(1) | Space: O(1).
func NewProcess() *Process {
	return &Process{Git: gitrepo.NewRuntime(), schemas: schema.NewCache()}
}

// Close waits for the background compactions of the process and closes the
// pack files its repository handles keep open; the process stays usable. An
// owner that ends before its process calls it, so that no file stays open:
// Windows cannot delete a repository whose files a process holds.
//
// Concurrency: see gitrepo.Runtime.Close.
//
// Time: O(h + f) | Space: O(h), where h is the number of cached repository
// handles and f the number of files they keep open.
func (p *Process) Close() {
	p.Git.Close()
}

// RunService returns the maintenance run (`ledgerdb maintenance run`,
// Client.Maintain) of the repository at repoPath, which works on it through
// a maintainer of the runtime of p bound to it, and on the sidecar through
// sqlitemaint.
//
// Requires: repoPath is the path the driver resolved, or a blank one, which
// the run rejects with domain.ErrRepoPathRequired.
//
// Time: O(1) | Space: O(1).
func (p *Process) RunService(repoPath string) *maintenanceapp.RunService {
	return maintenanceapp.NewRunService(repoPath, p.Git.NewMaintainer(repoPath), sqlitemaint.New(), platform.RealClock{})
}

// DoctorService returns the health report (`ledgerdb doctor`,
// Client.Doctor) of the repository at repoPath, which inspects it through an
// inspector of the runtime of p bound to it, and the sidecar through
// sqlitemaint.
//
// Requires: as RunService.
//
// Time: O(1) | Space: O(1).
func (p *Process) DoctorService(repoPath string) *doctorapp.Service {
	return doctorapp.NewService(repoPath, p.Git.NewInspector(repoPath), sqlitemaint.New(), platform.RealClock{})
}

// ManifestSource tells where the manifest of a repository came from (see
// gitrepo.Runtime.ResolveManifest): an alias, so that a composition root that
// may not import the git adapter can still name it.
type ManifestSource = gitrepo.ManifestSource

// The sources of a manifest that bind the format of an SDK client: db.yaml,
// and the format detected from the documents because db.yaml is missing.
// The third source, the defaults, binds nothing, so no root needs its name.
const (
	ManifestFile     = gitrepo.ManifestSourceFile
	ManifestDetected = gitrepo.ManifestSourceDetected
)
