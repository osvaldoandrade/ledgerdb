package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// explainTestDB creates a SQLite file with one table and one index on it,
// standing in for a sidecar, in a temporary directory of the test, and
// returns its path. A statement SQLite refuses fails the test.
//
// Time: O(1) | Space: O(1): two statements on a new file.
func explainTestDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = db.Close() }()
	for _, stmt := range []string{
		`CREATE TABLE tasks (doc_id TEXT PRIMARY KEY, status TEXT)`,
		`CREATE INDEX idx_tasks_status ON tasks (status)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return path
}

// TestExplainQueryPlanReturnsThePlan: the plan names the table and the index
// SQLite uses, every step has an id, and a step below another names its
// parent.
func TestExplainQueryPlanReturnsThePlan(t *testing.T) {
	path := explainTestDB(t)
	plan, err := ExplainQueryPlan(context.Background(), path, `SELECT doc_id FROM tasks WHERE status = 'open'`)
	if err != nil {
		t.Fatalf("ExplainQueryPlan: %v", err)
	}
	if len(plan) == 0 || !strings.Contains(plan[0].Detail, "tasks") || !strings.Contains(plan[0].Detail, "idx_tasks_status") {
		t.Fatalf("plan = %+v, want a step that searches tasks with idx_tasks_status", plan)
	}
	for _, row := range plan {
		if row.ID == 0 {
			t.Errorf("step %+v has no id", row)
		}
	}

	nested, err := ExplainQueryPlan(context.Background(), path,
		`SELECT doc_id FROM tasks WHERE status IN (SELECT status FROM tasks WHERE doc_id = 'a')`)
	if err != nil {
		t.Fatalf("ExplainQueryPlan with a subquery: %v", err)
	}
	ids := map[int]bool{}
	for _, row := range nested {
		ids[row.ID] = true
	}
	children := 0
	for _, row := range nested {
		if row.Parent != 0 {
			children++
			if !ids[row.Parent] {
				t.Errorf("step %+v names a parent that is not in the plan %+v", row, nested)
			}
		}
	}
	if children == 0 {
		t.Fatalf("plan of a subquery has no nested step: %+v", nested)
	}
}

// TestExplainQueryPlanRejectsInvalidSQL: SQL that SQLite cannot run on the
// database, and a query with a second statement, match domain.ErrInvalidSQL
// and read "invalid SQL: " followed by the detail.
func TestExplainQueryPlanRejectsInvalidSQL(t *testing.T) {
	path := explainTestDB(t)
	cases := []struct {
		name  string
		query string
		want  string
	}{
		{name: "syntax error", query: "SELEC 1", want: `invalid SQL: SQL logic error: near "SELEC": syntax error`},
		{name: "table that does not exist", query: "SELECT * FROM missing", want: "invalid SQL: SQL logic error: no such table: missing"},
		{name: "column that does not exist", query: "SELECT nope FROM tasks", want: "invalid SQL: SQL logic error: no such column: nope"},
		{name: "second statement", query: "SELECT 1; SELECT 2", want: "invalid SQL: explain takes one statement, and the query has more"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := ExplainQueryPlan(context.Background(), path, tc.query)
			if plan != nil || !errors.Is(err, domain.ErrInvalidSQL) {
				t.Fatalf("got %+v, %v; want domain.ErrInvalidSQL", plan, err)
			}
			if !strings.HasPrefix(err.Error(), tc.want) {
				t.Fatalf("error %q, want it to start with %q", err, tc.want)
			}
		})
	}
}

// TestExplainQueryPlanDatabaseProblemsAreNotInvalidSQL: a database that is
// missing or is not one is not a mistake in the query, and the read-only
// connection creates no file.
func TestExplainQueryPlanDatabaseProblemsAreNotInvalidSQL(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.db")
	notADatabase := filepath.Join(dir, "not-a-database.db")
	if err := os.WriteFile(notADatabase, []byte(strings.Repeat("this is not a SQLite database\n", 40)), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{missing, notADatabase} {
		_, err := ExplainQueryPlan(context.Background(), path, "SELECT 1")
		if err == nil || errors.Is(err, domain.ErrInvalidSQL) || !strings.HasPrefix(err.Error(), "explain query plan: ") {
			t.Errorf("%s: error %v, want an \"explain query plan: \" error that is not domain.ErrInvalidSQL", filepath.Base(path), err)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the missing database was created (stat error %v)", err)
	}
	if _, err := ExplainQueryPlan(context.Background(), " ", "SELECT 1"); err == nil || err.Error() != "sqlite path required" {
		t.Errorf("blank path: error %v, want \"sqlite path required\"", err)
	}
}
