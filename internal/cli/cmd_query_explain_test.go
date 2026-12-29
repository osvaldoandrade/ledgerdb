package cli

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
)

// explainSidecarForTest creates a SQLite file with one table, standing in for
// a sidecar, in a new temporary directory of t, and returns its path.
//
// Time: O(1) | Space: O(1): one database with one empty table.
func explainSidecarForTest(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE tasks (doc_id TEXT PRIMARY KEY, status TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}
	return path
}

// TestQueryExplainPrintsThePlan checks that query explain --json prints the
// plan SQLite chose as a JSON array of queryapp.PlanRow that names the table
// the query reads.
func TestQueryExplainPrintsThePlan(t *testing.T) {
	repo := cliInitRepoForTest(t)
	db := explainSidecarForTest(t)
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "query", "explain", "--db", db,
		`SELECT status FROM tasks WHERE doc_id = 'a'`)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	var plan []queryapp.PlanRow
	if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
		t.Fatalf("plan is not JSON: %v: %q", err, stdout)
	}
	if len(plan) == 0 || !strings.Contains(plan[0].Detail, "tasks") {
		t.Fatalf("plan does not mention the table: %+v", plan)
	}
}

// TestQueryExplainRejectsInvalidSQL: SQL that SQLite cannot run on the sidecar
// is the caller's mistake, exit 2 and not 1, and so are an empty query and a
// query with a second statement, whose rows would be printed as a plan.
func TestQueryExplainRejectsInvalidSQL(t *testing.T) {
	repo := cliInitRepoForTest(t)
	db := explainSidecarForTest(t)
	cases := []struct {
		name  string
		query string
		want  string
	}{
		{name: "syntax error", query: "SELEC 1", want: `invalid SQL: SQL logic error: near "SELEC": syntax error`},
		{name: "table that does not exist", query: "SELECT * FROM missing", want: "invalid SQL: SQL logic error: no such table: missing"},
		{name: "column that does not exist", query: "SELECT nope FROM tasks", want: "invalid SQL: SQL logic error: no such column: nope"},
		{name: "second statement", query: "SELECT 1; SELECT 2", want: "invalid SQL: explain takes one statement"},
		{name: "empty query", query: " ", want: "sql query is required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "query", "explain", "--db", db, tc.query)
			if code != ExitInvalid || stdout != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q; want exit %d", code, stdout, stderr, ExitInvalid)
			}
			if kind, msg := cliDecodeErrorForTest(t, stderr); kind != string(KindValidation) || !strings.Contains(msg, tc.want) {
				t.Fatalf("got %s %q, want a validation error containing %q", kind, msg, tc.want)
			}
		})
	}
}

// TestQueryExplainSidecarProblemsStayInternal: a sidecar that is missing or
// is not a database is not a mistake in the query.
func TestQueryExplainSidecarProblemsStayInternal(t *testing.T) {
	repo := cliInitRepoForTest(t)
	missing := filepath.Join(t.TempDir(), "missing.db")
	code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "query", "explain", "--db", missing, "SELECT 1")
	if code != ExitInternal {
		t.Fatalf("exit %d, stderr %q; want exit %d", code, stderr, ExitInternal)
	}
	if kind, _ := cliDecodeErrorForTest(t, stderr); kind != string(KindInternal) {
		t.Fatalf("kind %s, want %s", kind, KindInternal)
	}
}
