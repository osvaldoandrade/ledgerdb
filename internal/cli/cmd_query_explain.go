package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"modernc.org/sqlite"
)

func newQueryCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "query",
		Short: "Query the SQLite sidecar index",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(newQueryExplainCmd(opts))
	return cmd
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
			path := resolveSidecarPath(dbPath, opts.RepoPath)
			plan, err := explainQueryPlan(cmd.Context(), path, args[0])
			if err != nil {
				return err
			}
			return writeExplainResult(cmd, plan, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&dbPath, "db", "", "Path to SQLite index database (defaults to <repo>/index.db)")
	return cmd
}

// explainPlanColumns are the columns of an EXPLAIN QUERY PLAN result.
var explainPlanColumns = []string{"id", "parent", "notused", "detail"}

// explainPlanRow mirrors the EXPLAIN QUERY PLAN output columns.
type explainPlanRow struct {
	ID     int    `json:"id"`
	Parent int    `json:"parent"`
	Detail string `json:"detail"`
}

func resolveSidecarPath(flag, repoPath string) string {
	if strings.TrimSpace(flag) != "" {
		return flag
	}
	if strings.TrimSpace(repoPath) == "" {
		return "index.db"
	}
	return filepath.Join(repoPath, "index.db")
}

// sqliteError is SQLITE_ERROR, the primary result code of SQL that SQLite
// cannot run on this database: a syntax error, a table, column or function
// that does not exist.
const sqliteError = 1

// invalidSQL marks err as the caller's mistake (exit 2) when SQLite rejected
// the query itself. A sidecar that is missing, unreadable or not a database
// has other result codes and stays an internal error.
func invalidSQL(step string, err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqliteError {
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: fmt.Errorf("invalid SQL: %w", err)}
	}
	return fmt.Errorf("%s: %w", step, err)
}

func explainQueryPlan(ctx context.Context, dbPath, query string) ([]explainPlanRow, error) {
	if strings.TrimSpace(query) == "" {
		return nil, usageError{err: errors.New("sql query is required")}
	}
	if strings.TrimSpace(dbPath) == "" {
		return nil, fmt.Errorf("sqlite path required")
	}

	// Open read-only to avoid mutating the sidecar.
	dsn := "file:" + dbPath + "?mode=ro"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	stmt := "EXPLAIN QUERY PLAN " + query
	rows, err := db.QueryContext(ctx, stmt)
	if err != nil {
		return nil, invalidSQL("explain query plan", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	// Only the first statement of a query runs under EXPLAIN QUERY PLAN. A
	// query with more hands back the rows of a later statement, not a plan.
	cols, err := rows.Columns()
	if err != nil {
		return nil, invalidSQL("explain query plan", err)
	}
	if !slices.Equal(cols, explainPlanColumns) {
		return nil, ExitError{Code: ExitInvalid, Kind: KindValidation,
			Err: errors.New("invalid SQL: explain takes one statement, and the query has more")}
	}

	var plan []explainPlanRow
	for rows.Next() {
		var row explainPlanRow
		var notused int
		if err := rows.Scan(&row.ID, &row.Parent, &notused, &row.Detail); err != nil {
			return nil, fmt.Errorf("scan plan row: %w", err)
		}
		plan = append(plan, row)
	}
	if err := rows.Err(); err != nil {
		return nil, invalidSQL("iterate plan rows", err)
	}
	return plan, nil
}

func writeExplainResult(cmd *cobra.Command, plan []explainPlanRow, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		if plan == nil {
			plan = []explainPlanRow{}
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
func childIndentByParent(plan []explainPlanRow) map[int]int {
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
