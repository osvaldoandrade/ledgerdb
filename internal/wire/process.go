// Package wire is the composition root of the ledgerdb CLI: the only package
// that names both the CLI (internal/cli) and the driven adapters
// (internal/infra). It builds, by hand, every use case and adapter the
// commands need, and implements each family interface of cli.Deps on them.
// pkg/ledgerdb.Execute makes a Process, hands its Deps to cli.Execute and
// closes it when the invocation ends.
//
// The use cases the SDK builds too come from internal/wire/core, so both
// roots wire them the same way; what only the CLI needs (repositories,
// collections, backups, telemetry, query plans) is built here. The package
// only constructs and connects: every translation between an adapter and a
// use case lives in the adapter, and every rule in a use case.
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
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// Process is the composition root of one CLI process: the process of the
// shared constructors (its git runtime, its codecs and its schema cache),
// with the methods that implement every family of cli.Deps on it. Its
// methods take the cli.Config of an invocation and each builds one thing.
//
// Invariants: made by NewProcess, which initializes the embedded process in
// place (core.InitProcess); its Close (core.Process.Close) releases the
// files of the process, which stays usable. A Process is used through its
// pointer only, as the process it embeds.
// Concurrency: see the package comment.
// Why a struct that embeds the shared process: Close, Git and Codecs are its
// own without a forwarder or a conversion, and the methods of the CLI stay
// apart from the constructors the SDK shares.
// Why embedded by value, with pointer receivers: one allocation holds both
// (a pointer to the shared process would cost every CLI process a second
// one), the families of Deps hold the one *Process, and the binary carries
// one copy of each method (value receivers would add a wrapper for each,
// about 36 KiB of binary).
type Process struct {
	core.Process
}

// Option replaces one of the two things a test needs to choose in a new
// process: its clock and its id generator. The zero Option replaces
// nothing.
//
// Why two plain fields and not a function of the process: NewProcess then
// applies its options without a call and an option costs no allocation. A
// process that passes none, as the ledgerdb binary does, pays for them one
// test of an empty list, and one call: with the loop, NewProcess is past
// what the compiler inlines into its caller (224 bytes of code that were
// inside pkg/ledgerdb.Execute before). The constructors of the options are
// linked into no binary that does not call them.
type Option struct {
	clock chain.Clock
	ids   chain.IDGenerator
}

// WithClock makes clock the clock of every use case of the process, in
// place of the wall clock: the timestamp of a write and so the name of its
// transaction file, the times of a maintenance run, of a health report, of
// a backup and of a new manifest. It is for tests, which then choose those
// times.
//
// Guarantees: it reaches the use cases only: the git adapter stamps its
// commits, names the branches of a truncate and ages its locks by the wall
// clock itself, and the index sync times itself with the monotonic clock.
// Requires: clock is not nil and is safe for use from the goroutines of the
// process.
func WithClock(clock chain.Clock) Option { return Option{clock: clock} }

// WithIDs makes ids the generator of every transaction id of the process,
// in place of its ULID generator. It is for tests, which then know the id
// of each write.
//
// Requires: ids is not nil, is safe for use from the goroutines of the
// process, and never gives two writes of one stream the same id.
func WithIDs(ids chain.IDGenerator) Option { return Option{ids: ids} }

// NewProcess returns the composition root of a new process (see
// core.NewProcess), with what opts replace, the last one winning. Its owner
// closes it once the invocations that use it ended.
//
// Time: O(o) | Space: O(1), where o is len(opts): none for the binary.
func NewProcess(opts ...Option) *Process {
	p := new(Process)
	core.InitProcess(&p.Process)
	for _, o := range opts {
		if o.clock != nil {
			p.Codecs.Clock = o.clock
		}
		if o.ids != nil {
			p.Codecs.IDs = o.ids
		}
	}
	return p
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
		Logging:     p,
	}
}

// repo returns a store of p bound to the repository of cfg, with the
// settings of cfg (storeOptions).
//
// Time: O(1) | Space: O(1).
func (p *Process) repo(cfg cli.Config) core.Repo {
	return p.Repo(cfg.RepoPath, storeOptions(cfg))
}

// storeOptions returns the settings of a store of cfg: its signing and
// durability, which the store validates when it writes. The stream layout
// and the history mode are not settings of the store: each use case takes
// them, and a write carries its mode to the store. The stores of the
// repository of cfg (repo) and of a restored one (RestoreService) take them.
//
// Concurrency: pure; safe from any goroutine.
func storeOptions(cfg cli.Config) gitrepo.StoreOptions {
	return gitrepo.StoreOptions{
		SignCommits: cfg.SignCommits,
		SignKey:     cfg.SignKey,
		Durability:  cfg.Durability,
	}
}
