// Package wire is the composition root of the ledgerdb CLI: the only package
// that names both the CLI (internal/cli) and the driven adapters
// (internal/infra). It builds, by hand, every use case and adapter the
// commands need, and implements each family interface of cli.Deps on them.
// pkg/ledgerdb.Execute makes a Process, hands its Deps to cli.Execute and
// closes it when the invocation ends.
//
// The use cases the SDK builds too come from internal/wire/core, so both
// roots wire them the same way; what only the CLI needs (repositories,
// collections, backups, telemetry, query plans) is built here.
//
// Invariants: every store, maintainer and inspector of a Process comes from
// its one git runtime, so the commands of an invocation, the lines of a REPL
// and the requests of serve, which all run on the Deps of one Process, share
// repository handles, compaction, fetch locks and the schema cache. Each is
// bound to cfg.RepoPath, the repository the pre-run of the command resolved,
// which it takes as it is, and so is every use case built on it.
// Errors: a method returns the errors of the adapter or use case it calls as
// they are, so the CLI classifies them by the domain sentinels they match.
// Concurrency: every method of a Process may be called from any goroutine at
// once: it builds a new value from the state of the process, which is safe
// for concurrent use (see gitrepo.Runtime), or calls an adapter that says
// what it locks. Commands use it from their own goroutine.
package wire

import (
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// Process is the composition root of one CLI process: the process of the
// shared constructors (its git runtime and schema cache), with the methods
// that implement every family of cli.Deps on it. Its methods take the
// cli.Config of an invocation and each builds one thing.
//
// Invariants: made by NewProcess; Close releases its files.
// Concurrency: see the package comment.
// Why a type over core.Process rather than a struct that embeds it: the
// methods of the CLI sit on the very pointer of the shared process, which
// the interfaces of Deps hold as it is, so no value is allocated and no
// promoted method is wrapped.
type Process core.Process

// NewProcess returns the composition root of a new process (see
// core.NewProcess). Its owner closes it once the invocations that use it
// ended.
//
// Time: O(1) | Space: O(1).
func NewProcess() *Process {
	return (*Process)(core.NewProcess())
}

// shared returns p as the process of the shared constructors; the
// conversion costs nothing.
func (p *Process) shared() *core.Process {
	return (*core.Process)(p)
}

// Close waits for the background compactions of the process and closes the
// files its repository handles keep open (see core.Process.Close). The
// process stays usable: a handle reopens its files on its next operation.
//
// Concurrency: safe from any goroutine; an operation in flight keeps its
// files until it ends (see gitrepo.Runtime.Close).
//
// Time: O(h + f) | Space: O(h), where h is the number of cached repository
// handles and f the number of files they keep open.
func (p *Process) Close() {
	p.shared().Close()
}

// Deps returns the dependencies of the commands, every family implemented by
// p.
//
// Time: O(1) | Space: O(1).
func (p *Process) Deps() cli.Deps {
	return cli.Deps{
		Repo:        p,
		Docs:        p,
		Collections: p,
		Index:       p,
		Maintenance: p,
		Remote:      p,
		Recovery:    p,
		Inspect:     p,
		Resident:    p,
	}
}

// repo returns a store of p bound to the repository of cfg, with the
// settings of cfg (storeOptions).
//
// Time: O(1) | Space: O(1).
func (p *Process) repo(cfg cli.Config) core.Repo {
	return p.shared().Repo(cfg.RepoPath, storeOptions(cfg))
}

// storeOptions returns the settings of a store of cfg: its signing and
// durability, which the store validates when it writes. The stream layout
// and the history mode are not settings of the store: each use case takes
// them, and a write carries its mode to the store. The stores of the
// repository of cfg (repo) and of a restored one (RestoreService) take them.
//
// Concurrency: pure; safe from any goroutine.
func storeOptions(cfg cli.Config) core.StoreOptions {
	return core.StoreOptions{
		SignCommits: cfg.SignCommits,
		SignKey:     cfg.SignKey,
		Durability:  cfg.Durability,
	}
}
