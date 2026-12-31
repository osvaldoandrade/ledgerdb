// Package wire is the composition root of the ledgerdb CLI: the only package
// that names both the CLI (internal/cli) and the driven adapters
// (internal/infra). It builds, by hand, every use case and adapter the
// commands need, and fills cli.Deps with them. pkg/ledgerdb.Execute makes a
// Process, hands its Deps to cli.Execute and closes it when the invocation
// ends.
//
// The use cases the SDK builds too come from internal/wire/core, so both
// roots wire them the same way; what only the CLI needs (repositories,
// collections, backups, telemetry, query plans) is built here. The package
// only constructs and connects: every translation between an adapter and a
// use case lives in the adapter, and every rule in a use case.
//
// A family of cli.Deps is the Process itself, whose method for a command
// binds what a constructor takes to the cli.Config of the invocation (the
// repository, its store options, its layout and history mode), or an
// adapter that needs no binding, handed over as it is: the git runtime of
// the process for the pack compaction serve switches, and the shared
// process for the logger of the invocation. A method returns the use case
// it built, or, where a test of the CLI runs the command on a fake one, or
// where the command calls the adapter itself (status, maintenance gc, query
// explain), the interface the command declares. Why a method per command,
// and not the repository of an invocation handed over once: boxing that
// value would cost every command an allocation, and an interface of the CLI
// that a fake may implement cannot be the return type of a constructor
// that both roots share.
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
