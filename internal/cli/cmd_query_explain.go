package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

func newQueryCmd(*RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "query",
		Short: "Query the SQLite sidecar index",
		Args:  groupArgs,
		RunE:  runHelp,
	}
}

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
			// A blank query is a mistake in the invocation, reported before
			// the sidecar is opened.
			if strings.TrimSpace(args[0]) == "" {
				return usageError{err: errors.New("sql query is required")}
			}
			plan, err := opts.deps.Index.ExplainQueryPlan(cmd.Context(), resolveSidecarPath(dbPath, opts.RepoPath), args[0])
			if err != nil {
				return err
			}
			return writeExplainResult(cmd, plan, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&dbPath, "db", "", "Path to SQLite index database (defaults to <repo>/index.db)")
	return cmd
}

// resolveSidecarPath returns the sidecar query explain reads: --db when it is
// set, else index.db in the repository directory (in the working directory
// when --repo is blank).
func resolveSidecarPath(flag, repoPath string) string {
	if strings.TrimSpace(flag) != "" {
		return flag
	}
	if strings.TrimSpace(repoPath) == "" {
		return "index.db"
	}
	return filepath.Join(repoPath, "index.db")
}

func writeExplainResult(cmd *cobra.Command, plan []PlanRow, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		if plan == nil {
			plan = []PlanRow{}
		}
		return encoder.Encode(plan)
	}

	if len(plan) == 0 {
		_, err := fmt.Fprintln(out, "(empty plan)")
		return err
	}

	ui := newRenderer(out, asJSON)
	indent := childIndentByParent(plan)
	if _, err := fmt.Fprintf(out, "%s\n", ui.key("QUERY PLAN")); err != nil {
		return err
	}
	for _, row := range plan {
		prefix := strings.Repeat("  ", indent[row.ID])
		if _, err := fmt.Fprintf(out, "%s- %s\n", prefix, row.Detail); err != nil {
			return err
		}
	}
	return nil
}

// childIndentByParent computes nesting depth for each row id based on parent links.
func childIndentByParent(plan []PlanRow) map[int]int {
	depths := make(map[int]int, len(plan))
	for _, row := range plan {
		if row.Parent == 0 {
			depths[row.ID] = 0
			continue
		}
		parentDepth, ok := depths[row.Parent]
		if !ok {
			parentDepth = 0
		}
		depths[row.ID] = parentDepth + 1
	}
	return depths
}
