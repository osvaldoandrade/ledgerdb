// Package query holds the vocabulary of a query on the SQLite sidecar of a
// repository that the driver and the sidecar adapter share: the plan SQLite
// chooses for a query (PlanRow), which `ledgerdb query explain` prints so
// that a user can check that the query uses the indexes its collection
// declares, and the mistake of a query that is blank (ErrQueryRequired).
//
// The sidecar adapter (internal/infra/sqliteindex) fills the plan and the
// CLI prints it, so no composition root translates between two copies of
// it. The command refuses a blank query itself and asks the adapter for the
// plan through an interface of its own: a use case between the two would
// only hand the call on.
//
// Errors: ErrQueryRequired, which the CLI reports as invalid input (exit 2)
// with its text.
// Concurrency: the package holds values and no state.
package query
