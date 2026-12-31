package wire

import (
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// Process is the composition root of one CLI process: the process of the
// shared constructors (its git runtime, its codecs and its schema cache),
// with the methods that implement the families of cli.Deps on it. Its
// methods take the cli.Config of an invocation and each builds one thing.
//
// Invariants: made by NewProcess, which initializes Core in place
// (core.InitProcess); closing Core (core.Process.Close) releases the files
// of the process, which stays usable. A Process is used through its pointer
// only, as the process it holds.
// Concurrency: see the package comment.
// Why the shared process is a named field: a method of the root that builds
// what the shared process builds too, from other arguments (RunService,
// DoctorService), then hides no method of another signature, and a caller
// reads on which of the two it calls.
// Why held by value, with pointer receivers: one allocation holds both (a
// pointer to the shared process would cost every CLI process a second one),
// the families of Deps hold the one *Process, and the binary carries one
// copy of each method.
type Process struct {
	// Core is the process of the constructors the SDK shares: the git
	// runtime, the codecs, the schema cache and the logger of what no
	// command reports. Its owner closes it (Core.Close).
	Core core.Process
}

// Option replaces one of the two things a test needs to choose in a new
// process: its clock and its id generator. The zero Option replaces
// nothing.
//
// Why two plain fields and not a function of the process: NewProcess then
// applies its options without a call and an option costs no allocation. A
// process that passes none, as the ledgerdb binary does, pays for them one
// test of an empty list, and one call: with the loop, NewProcess is past
// what the compiler inlines into its caller, pkg/ledgerdb.Execute (224 bytes
// of code it would hold without the loop). The constructors of the options
// are linked into no binary that does not call them.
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
// Guarantees: it reaches the use cases and what the root builds for them:
// the due policy of a resident process waits by it, and a sidecar the root
// opens stamps the duplicate keys it finds with it. The git adapter names
// the branches of a truncate and ages its locks by the wall clock itself,
// and the index sync times itself with the monotonic clock.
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
	core.InitProcess(&p.Core)
	for _, o := range opts {
		if o.clock != nil {
			p.Core.Codecs.Clock = o.clock
		}
		if o.ids != nil {
			p.Core.Codecs.IDs = o.ids
		}
	}
	return p
}

// Deps returns the dependencies of the commands: the families p implements,
// and the two adapters it hands over as they are: its git runtime, whose
// pack compaction serve switches, and its shared process, which takes the
// logger of the invocation.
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
		Compaction:  p.Core.Git,
		Log:         &p.Core,
	}
}

// repo returns a store of p bound to the repository of cfg, with the
// settings of cfg (storeOptions).
func (p *Process) repo(cfg cli.Config) core.Repo {
	return p.Core.Repo(cfg.RepoPath, storeOptions(cfg))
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
