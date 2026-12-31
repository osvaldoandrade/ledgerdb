package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
)

// explainIndex is an Index whose query explain runs on itself: it records
// the sidecar path and the query of every call, in order, and returns plan
// and err, as the sidecar adapter does.
//
// Invariants: the embedded Index is nil, so the index commands panic.
// Concurrency: one command at a time.
type explainIndex struct {
	Index // nil: only QueryExplainer is called

	plan  []queryapp.PlanRow
	err   error
	calls [][2]string // dbPath and query of each call, in order
}

// QueryExplainer returns i as the adapter `query explain` asks.
func (i *explainIndex) QueryExplainer() QueryExplainer { return i }

// ExplainQueryPlan records dbPath and query and returns the plan and the
// error held.
func (i *explainIndex) ExplainQueryPlan(_ context.Context, dbPath, query string) ([]queryapp.PlanRow, error) {
	i.calls = append(i.calls, [2]string{dbPath, query})
	return i.plan, i.err
}

// runExplain runs `query explain --json` of query on the sidecar db, on
// index, through invoke, and returns how it ended.
func runExplain(index *explainIndex, db, query string) cliRun {
	return invoke(context.Background(), invocation{
		Args: []string{"--repo", "repo", "--json", "query", "explain", "--db", db, query},
		Deps: Deps{Repo: portsRepo{}, Index: index},
	})
}

// TestExplainRefusesABlankQueryBeforeThePort checks that a query that is
// empty or only white space fails with queryapp.ErrQueryRequired itself,
// whose text the CLI prints, and that the adapter is not called for it: the
// sidecar must not be opened for a query that cannot be explained. (The
// command checks the query itself, where a use case, queryapp.ExplainService,
// stood between it and the adapter: this test and the next are the tests of
// that use case, under the names they had.)
func TestExplainRefusesABlankQueryBeforeThePort(t *testing.T) {
	t.Parallel()
	if got := queryapp.ErrQueryRequired.Error(); got != "sql query is required" {
		t.Fatalf("ErrQueryRequired = %q; the CLI prints this text", got)
	}
	for _, query := range []string{"", " ", "\t\n "} {
		port := &explainIndex{plan: []queryapp.PlanRow{{ID: 1}}}
		run := runExplain(port, "index.db", query)
		if run.Err != queryapp.ErrQueryRequired || run.Stdout != "" {
			t.Errorf("explain %q printed %q and failed with %v; want no plan and ErrQueryRequired itself", query, run.Stdout, run.Err)
		}
		if len(port.calls) != 0 {
			t.Errorf("explain %q called the adapter: %v", query, port.calls)
		}
	}
}

// TestExplainHandsThePortItsArgumentsAndReturnsItsAnswer checks that the
// sidecar path and the query reach the adapter as given, untrimmed, and
// that the plan and the error of the adapter come back as they are, so the
// CLI can still match the sentinel an adapter wrapped. A blank --db never
// reaches the adapter: the command reads it as not given, and asks for the
// default sidecar of --repo (resolveSidecarPath); what the adapter does
// with a blank path is pinned beside it.
func TestExplainHandsThePortItsArgumentsAndReturnsItsAnswer(t *testing.T) {
	t.Parallel()
	want := []queryapp.PlanRow{{ID: 2, Parent: 0, Detail: "SCAN tasks"}, {ID: 5, Parent: 2, Detail: "USE TEMP B-TREE FOR ORDER BY"}}
	port := &explainIndex{plan: want}
	run := runExplain(port, " index.db ", " SELECT 1 ")
	if plan := decodeJSON[[]queryapp.PlanRow](t, run.Stdout); run.Err != nil || !reflect.DeepEqual(plan, want) {
		t.Fatalf("explain = %v, %v; want the plan of the adapter", plan, run.Err)
	}
	if got := [][2]string{{" index.db ", " SELECT 1 "}}; !reflect.DeepEqual(port.calls, got) {
		t.Fatalf("the adapter was called with %q, want %q", port.calls, got)
	}

	port = &explainIndex{plan: want}
	if run := runExplain(port, " ", "SELECT 1"); run.Err != nil || !reflect.DeepEqual(port.calls, [][2]string{{filepath.Join("repo", "index.db"), "SELECT 1"}}) {
		t.Fatalf("explain with a blank --db: %v, adapter called with %q; want the default sidecar of --repo", run.Err, port.calls)
	}

	cause := errors.New("no such table")
	port = &explainIndex{err: cause}
	if run := runExplain(port, "index.db", "SELECT 1"); run.Err != cause || run.Stdout != "" {
		t.Fatalf("explain printed %q and failed with %v; want the error of the adapter itself", run.Stdout, run.Err)
	}
}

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
