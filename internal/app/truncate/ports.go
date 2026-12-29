package truncate

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// Executor records a truncate plan for the repository it is bound to; the
// git adapter implements it.
type Executor interface {
	// Truncate records plan and says where. It must not remove data: it
	// keeps a safety branch at the current main and records the plan on a
	// separate branch, leaving main and its history untouched.
	Truncate(ctx context.Context, plan TruncatePlan, opts TruncateOptions) (TruncateExecution, error)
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
