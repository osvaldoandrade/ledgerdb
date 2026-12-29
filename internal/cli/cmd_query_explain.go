package cli

import (
	"context"
	"errors"
	"fmt"
	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

// newQueryCmd builds `query`, the group of the commands on queries of the
// SQLite sidecar.
func newQueryCmd(*RootOptions) *cobra.Command {
	return groupCmd("query", "Query the SQLite sidecar index")
}

// QueryExplainer is what `query explain` calls on its use case.
// queryapp.ExplainService implements it.
type QueryExplainer interface {
	// Explain returns the plan SQLite chooses for query on the sidecar at
	// dbPath, without running the query. Errors: queryapp.ErrQueryRequired
	// for a blank query; domain.ErrInvalidSQL, wrapped, for SQL the sidecar
	// cannot run; any other error when the sidecar cannot be read.
	Explain(ctx context.Context, dbPath, query string) ([]queryapp.PlanRow, error)
}

// newQueryExplainCmd builds `query explain`, which shows how SQLite would
// run a query on the sidecar (queryapp.ExplainService.Explain, on a
// query-only connection) as a tree (writeExplainResult).
//
// Errors: queryapp.ErrQueryRequired for a blank query, as a usage error
// (exit 2), before the sidecar is opened; domain.ErrInvalidSQL, wrapped, for
// SQL SQLite rejects or more than one statement, exit 2; a sidecar that
// cannot be read, exit 1.
// Concurrency: see RootOptions.
//
// Time: O(s) | Space: O(s) for the command, where s is the number of steps
// of the plan, plus SQLite's planning.
func newQueryExplainCmd(opts *RootOptions) *cobra.Command {
	var dbPath string
	cmd := &cobra.Command{
		Use:   "explain <sql>",
		Short: "Run EXPLAIN QUERY PLAN against the SQLite sidecar",
		Long: `Show how SQLite would run a query on the sidecar: the SQL runs under EXPLAIN
QUERY PLAN, on a read-only connection, and the plan is printed as a tree.
Use it to check that a query uses the indexes declared with "ledgerdb
collection apply".`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan, err := opts.deps.Index.ExplainService().Explain(cmd.Context(), resolveSidecarPath(dbPath, opts.RepoFlag), args[0])
			if errors.Is(err, queryapp.ErrQueryRequired) {
				return usageError{err: err}
			}
			if err != nil {
				return err
			}
			return writeExplainResult(cmd, plan, opts.JSONOutput)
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

// writeExplainResult prints a query plan on the stdout of cmd: with asJSON
// the rows as an array, [] for an empty plan; else "(empty plan)", or the
// title QUERY PLAN and one "- <detail>" line per step, indented two spaces
// per level below the top.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(s·d) | Space: O(s), where s is the number of steps and d the depth
// of the plan.
func writeExplainResult(cmd *cobra.Command, plan []queryapp.PlanRow, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, orEmpty(plan))
	}
	if len(plan) == 0 {
		_, err := fmt.Fprintln(out, "(empty plan)")
		return err
	}
	ui := newRenderer(out, false)
	depths := planDepths(plan)
	if _, err := fmt.Fprintf(out, "%s\n", ui.key("QUERY PLAN")); err != nil {
		return err
	}
	for _, row := range plan {
		if _, err := fmt.Fprintf(out, "%s- %s\n", strings.Repeat("  ", depths[row.ID]), row.Detail); err != nil {
			return err
		}
	}
	return nil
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
