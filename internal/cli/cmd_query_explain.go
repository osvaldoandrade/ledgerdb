package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	"github.com/spf13/cobra"
)

// QueryExplainer is what `query explain` reads the plan of a query through:
// the sidecar adapter, which the composition root hands over as it is.
type QueryExplainer interface {
	// ExplainQueryPlan returns the plan SQLite chooses for query on the
	// sidecar at dbPath, in the order SQLite gives its steps, nil for a
	// plan without steps. It runs nothing but the explanation, creates no
	// file and writes none: a query that holds more than one statement is
	// refused before the sidecar is opened, since SQLite would explain the
	// first and run the others. Errors: domain.ErrInvalidSQL, wrapped, when
	// SQLite rejects the query or the query holds more than one statement;
	// any other error when the sidecar cannot be read.
	ExplainQueryPlan(ctx context.Context, dbPath, query string) ([]queryapp.PlanRow, error)
}

// newQueryExplainCmd builds `query explain`, which shows how SQLite would
// run a query on the sidecar (QueryExplainer.ExplainQueryPlan, on a
// query-only connection) as a tree (writeExplainResult).
//
// Guarantees: a blank query is refused before the adapter is called, so the
// sidecar is not opened for it; the path of the sidecar (resolveSidecarPath)
// and the query reach the adapter as given.
// Errors: queryapp.ErrQueryRequired, itself, for a query that is empty or
// only white space; the adapter's, as they are: domain.ErrInvalidSQL,
// wrapped, for SQL SQLite rejects or more than one statement, any other
// for a sidecar that cannot be read.
// Concurrency: see RootOptions.
// Why no use case: one would check the blank query and forward the call,
// which is all the command does.
//
// Time: O(1) | Space: O(1) to build. RunE: O(s·d) | O(s), where s is the
// number of steps of the plan and d its depth, plus SQLite's planning.
func newQueryExplainCmd(opts *RootOptions) *cobra.Command {
	var dbPath string
	cmd := &cobra.Command{
		Use:   "explain <sql>",
		Short: "Run EXPLAIN QUERY PLAN against the SQLite sidecar",
		Long: `Show how SQLite would run a query on the sidecar: the SQL runs under EXPLAIN
QUERY PLAN, on a read-only connection, and the plan is printed as a tree.
Use it to check that a query uses the indexes declared with "ledgerdb
collection apply".`,
		Args: oneArg,
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(args[0]) == "" {
				return queryapp.ErrQueryRequired
			}
			plan, err := opts.deps.Index.QueryExplainer().ExplainQueryPlan(cmd.Context(), resolveSidecarPath(dbPath, opts.RepoFlag), args[0])
			if err != nil {
				return err
			}
			return writeExplainResult(cmd, plan, opts)
		},
	}
	cmd.Flags().StringVar(&dbPath, "db", "", "Path to SQLite index database (defaults to <repo>/index.db)")
	return cmd
}

// resolveSidecarPath returns the sidecar query explain reads: dbFlag (--db)
// when it is not blank, else index.db in the directory of repoFlag (--repo
// as given), or in the working directory when repoFlag is blank.
//
// Concurrency: pure; safe from any goroutine.
// Why the flag as given, not the resolved repository: the default has always
// been joined to --repo as written, untrimmed, and the resolved path would
// name another file for a --repo with surrounding spaces.
func resolveSidecarPath(dbFlag, repoFlag string) string {
	if strings.TrimSpace(dbFlag) != "" {
		return dbFlag
	}
	if strings.TrimSpace(repoFlag) == "" {
		return "index.db"
	}
	return filepath.Join(repoFlag, "index.db")
}

// planRowOutput is one step of a plan in the JSON of `query explain`: its
// id, the id of the step it belongs to (0 at the top level, and kept) and
// what it does.
//
// Invariants: it has the fields of queryapp.PlanRow in their order, so it
// converts from it.
type planRowOutput struct {
	ID     int    `json:"id"`
	Parent int    `json:"parent"`
	Detail string `json:"detail"`
}

// writeExplainResult prints a query plan on the stdout of cmd: with --json
// the rows as an array of planRowOutput, [] for an empty plan; else "(empty
// plan)", or the title QUERY PLAN and one "- <detail>" line per step,
// indented two spaces per level below the top.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(s·d) | Space: O(s), where s is the number of steps and d the depth
// of the plan.
func writeExplainResult(cmd *cobra.Command, plan []queryapp.PlanRow, opts *RootOptions) error {
	out := cmd.OutOrStdout()
	if opts.JSONOutput {
		rows := make([]planRowOutput, len(plan))
		for i, row := range plan {
			rows[i] = planRowOutput(row)
		}
		return writeJSON(out, rows)
	}
	if len(plan) == 0 {
		_, err := fmt.Fprintln(out, "(empty plan)")
		return err
	}
	w := newLineWriter(out, opts.env)
	depths := planDepths(plan)
	w.printf("%s\n", w.ui.key("QUERY PLAN"))
	for _, row := range plan {
		w.printf("%s- %s\n", strings.Repeat("  ", depths[row.ID]), row.Detail)
	}
	return w.end()
}

// planDepths returns the depth of every step of plan by its id: 0 for a
// step at the top (parent 0), else one more than its parent's, with a parent
// not seen yet counting as the top.
//
// Requires: SQLite lists a parent before its children, as EXPLAIN QUERY PLAN
// does, for the depths to follow the tree.
// Guarantees: a step whose id repeats gets the depth of its last row.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(s) | Space: O(s), where s is the number of steps.
func planDepths(plan []queryapp.PlanRow) map[int]int {
	depths := make(map[int]int, len(plan))
	for _, row := range plan {
		depth := 0
		if row.Parent != 0 {
			depth = depths[row.Parent] + 1
		}
		depths[row.ID] = depth
	}
	return depths
}
