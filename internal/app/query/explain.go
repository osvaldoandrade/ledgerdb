// Package query is the use case behind `ledgerdb query explain`: show how
// SQLite would run a query on the sidecar of a repository, so that a user
// can check that the query uses the indexes its collection declares.
//
// It holds the one vocabulary of a query plan, PlanRow, which the sidecar
// adapter (internal/infra/sqliteindex) fills and the CLI prints, so that no
// composition root translates between two copies of it.
//
// Invariants: it reads the plan and nothing else; the query is never run,
// nor is anything behind its first statement, and the sidecar is neither
// created nor written (the port guarantees it).
// Errors: those of ExplainService.Explain, the Explainer's among them.
// Concurrency: an ExplainService holds only its port; it is safe for
// concurrent use when the port is.
package query

import (
	"context"
	"errors"
	"strings"
)

// ErrQueryRequired reports a blank query. Explain returns it, itself, before
// the sidecar is opened; the CLI reports it as invalid input (exit 2), and
// prints its text.
var ErrQueryRequired = errors.New("sql query is required")

// PlanRow is one step of the plan SQLite chose for a query: the step's id,
// the id of the step it belongs to (0 at the top level) and what it does
// ("SEARCH tasks USING INDEX ...").
//
// Invariants: the JSON names are those `query explain --json` prints, one
// object per step; they never change.
type PlanRow struct {
	ID     int    `json:"id"`
	Parent int    `json:"parent"`
	Detail string `json:"detail"`
}

// Explainer asks a sidecar for the plan of a query; the sidecar adapter
// implements it.
type Explainer interface {
	// ExplainQueryPlan returns the plan SQLite chooses for query on the
	// sidecar at dbPath, in the order SQLite gives its steps, nil for a plan
	// without steps. It runs nothing but the explanation, creates no file
	// and writes none: a query that holds more than one statement is
	// refused before the sidecar is opened, since SQLite would explain the
	// first and run the others. Errors: domain.ErrInvalidSQL, wrapped, when
	// SQLite rejects the query or the query holds more than one statement;
	// any other error when the sidecar cannot be read.
	ExplainQueryPlan(ctx context.Context, dbPath, query string) ([]PlanRow, error)
}

// ExplainService explains queries on a sidecar for `ledgerdb query explain`.
//
// Invariants: built by NewExplainService; it holds its port and nothing
// else, so one service explains queries on any sidecar.
// Concurrency: safe for concurrent use when its port is; it adds no lock.
type ExplainService struct {
	explainer Explainer
}

// NewExplainService returns an ExplainService over explainer.
//
// Requires: explainer is not nil; it is not checked here, so a nil port
// panics at the first Explain of a query that is not blank.
func NewExplainService(explainer Explainer) *ExplainService {
	return &ExplainService{explainer: explainer}
}

// Explain returns the plan of query on the sidecar at dbPath (see
// Explainer.ExplainQueryPlan).
//
// Guarantees: a blank query is refused before the port is called, so the
// sidecar is not opened for it; dbPath and query reach the port as given.
// Errors: ErrQueryRequired, itself, for a query that is empty or only white
// space; the explainer's errors as they are, a blank dbPath among them.
// Concurrency: as safe as the port; it keeps no state.
//
// Time: O(n) | Space: O(1) here, plus the port's cost, where n is the length
// of query.
func (s *ExplainService) Explain(ctx context.Context, dbPath, query string) ([]PlanRow, error) {
	if strings.TrimSpace(query) == "" {
		return nil, ErrQueryRequired
	}
	return s.explainer.ExplainQueryPlan(ctx, dbPath, query)
}
