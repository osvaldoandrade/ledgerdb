package truncate

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// Executor records a truncate plan for the repository it is bound to; the
// git adapter implements it.
type Executor interface {
	// MainHead returns the commit main points to, "" when there is no
	// main: in a repository without commits, and where there is no
	// repository, which the listing that follows reports. The service asks
	// before it reads the first stream, and hands the answer back with the
	// plan: it is the commit the plan is computed on.
	MainHead(ctx context.Context) (string, error)
	// Truncate records plan, computed on the commit base, and says where.
	// It must not remove data: it keeps a safety branch at main and records
	// the plan on a separate branch, on top of base, leaving main and its
	// history untouched. It records nothing when main is no longer at base,
	// and fails with an error that matches domain.ErrRefChanged: the plan
	// counts the transactions of another commit. An empty base binds the
	// plan to no commit. The execution comes beside
	// domain.ErrDurabilityUnknown too: the plan is recorded, and only the
	// flush that makes the record durable failed.
	Truncate(ctx context.Context, plan TruncatePlan, base string) (TruncateExecution, error)
}

// Ports are the ports of a Service, bound to its repository: the streams it
// plans for, the store it reads their transactions through, and the executor
// that records the plan.
//
// Why named fields: one git store implements all three, so positional
// arguments could be swapped and still compile.
type Ports struct {
	// Streams lists the streams a truncate plans for, in its order.
	Streams chain.StreamLister
	// Read reads every transaction of a stream: a truncate reasons about the
	// whole history, so it needs no walk.
	Read chain.StreamReader
	// Executor records the plan; a dry run does not call it.
	Executor Executor
}
