// Package query holds the reads of the SQLite sidecar of a repository: the
// use cases of the Go SDK on an open sidecar, a query read page by page
// (Page, with its cursor) and the row of one document (Doc), both through
// the one port Index that the sidecar adapter implements (page.go,
// page_ports.go); and the vocabulary of `ledgerdb query explain`, which the
// driver and the adapter share: the plan SQLite chooses for a query
// (PlanRow), printed so that a user can check that the query uses the
// indexes its collection declares, and the mistake of a query that is blank
// (ErrQueryRequired).
//
// The sidecar adapter (internal/infra/sqliteindex) fills the plan and the
// CLI prints it, so no composition root translates between two copies of
// it. The command refuses a blank query itself and asks the adapter for the
// plan through an interface of its own: a use case between the two would
// only hand the call on.
//
// Errors: ErrQueryRequired, which the CLI reports as invalid input (exit 2)
// with its text; ErrMissingOrderBy and *CursorError for a page (see Page).
// Concurrency: the package holds values and no state.
package query
