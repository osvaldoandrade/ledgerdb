package query

import "errors"

// ErrQueryRequired reports a blank query. `query explain` returns it,
// itself, before the sidecar is opened; the CLI reports it as invalid input
// (exit 2), and prints its text.
var ErrQueryRequired = errors.New("sql query is required")

// PlanRow is one step of the plan SQLite chose for a query: the step's id,
// the id of the step it belongs to (0 at the top level) and what it does
// ("SEARCH tasks USING INDEX ...").
//
// Invariants: the JSON names are those `query explain --json` prints, one
// object per step. The CLI encodes a struct of its own with the same names,
// so no encoder reads these tags; a test pins them.
type PlanRow struct {
	ID     int    `json:"id"`
	Parent int    `json:"parent"`
	Detail string `json:"detail"`
}
