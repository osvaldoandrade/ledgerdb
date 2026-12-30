package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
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
	plan, err := Sidecar{}.ExplainQueryPlan(context.Background(), path, `SELECT doc_id FROM tasks WHERE status = 'open'`)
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

	nested, err := Sidecar{}.ExplainQueryPlan(context.Background(), path,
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
			plan, err := Sidecar{}.ExplainQueryPlan(context.Background(), path, tc.query)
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
		_, err := Sidecar{}.ExplainQueryPlan(context.Background(), path, "SELECT 1")
		if err == nil || errors.Is(err, domain.ErrInvalidSQL) || !strings.HasPrefix(err.Error(), "explain query plan: ") {
			t.Errorf("%s: error %v, want an \"explain query plan: \" error that is not domain.ErrInvalidSQL", filepath.Base(path), err)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the missing database was created (stat error %v)", err)
	}
	if _, err := (Sidecar{}).ExplainQueryPlan(context.Background(), " ", "SELECT 1"); err == nil || err.Error() != "sqlite path required" {
		t.Errorf("blank path: error %v, want \"sqlite path required\"", err)
	}
}

// TestExplainQueryPlanOpensTheFileItsPathNames checks the defect the open
// string had: a path with '?' or '#' lost everything from that character on,
// so explain opened, and created, another file, found no table there and
// called the query invalid. The plan must come from the file the path
// names, and no other file may appear next to its directory.
func TestExplainQueryPlanOpensTheFileItsPathNames(t *testing.T) {
	names := []string{"side car ?#%", "a?b", "a#b", "100%"}
	if runtime.GOOS == "windows" {
		names = []string{"side car #%", "a#b", "100%"} // '?' cannot appear in a Windows file name
	}
	for _, name := range names {
		parent := t.TempDir()
		dir := filepath.Join(parent, name)
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "index.db")
		db, err := sql.Open("sqlite", fileURI(path, url.Values{"mode": {"rwc"}}))
		if err != nil {
			t.Fatal(err)
		}
		for _, stmt := range []string{
			`CREATE TABLE tasks (doc_id TEXT PRIMARY KEY, status TEXT)`,
			`CREATE INDEX idx_tasks_status ON tasks (status)`,
		} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		plan, err := Sidecar{}.ExplainQueryPlan(context.Background(), path, `SELECT doc_id FROM tasks WHERE status = 'open'`)
		if err != nil || len(plan) == 0 || !strings.Contains(plan[0].Detail, "idx_tasks_status") {
			t.Errorf("%q: plan %+v, error %v; want a step that searches tasks with idx_tasks_status", name, plan, err)
		}
		if entries, err := os.ReadDir(parent); err != nil || len(entries) != 1 || entries[0].Name() != name {
			t.Errorf("%q: explain left %v next to the sidecar's directory (%v)", name, entries, err)
		}
	}
}

// TestExplainQueryPlanLeavesNoWALFilesBehind checks the other defect of the
// read-only open: on a WAL sidecar nobody else has open, a mode=ro
// connection creates -wal and -shm files and cannot remove them, so they
// stay behind, possibly owned by another user, for the next sync to trip
// on. Explain must leave the directory as it found it.
func TestExplainQueryPlanLeavesNoWALFilesBehind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"PRAGMA journal_mode = WAL", "CREATE TABLE tasks (doc_id TEXT PRIMARY KEY)", "INSERT INTO tasks VALUES ('a')"} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(before) != 1 {
		t.Fatalf("the closed WAL sidecar has companions %v (%v)", before, err)
	}

	if _, err := (Sidecar{}).ExplainQueryPlan(context.Background(), path, "SELECT * FROM tasks"); err != nil {
		t.Fatalf("ExplainQueryPlan: %v", err)
	}
	if after, err := os.ReadDir(filepath.Dir(path)); err != nil || len(after) != 1 {
		t.Fatalf("explain left %v in the sidecar's directory (%v)", after, err)
	}
}

// TestExplainQueryPlanWritesNothing checks that nothing after the first
// statement of a query runs (SQLite would explain the first and run the
// others): the rows and the schema stay as they were, and no file appears
// next to the sidecar. The query-only connection alone refused the first
// three; the next two got past it, as a reviewer showed: a PRAGMA switched
// query_only off for the DELETE after it, and an ATTACH created a database
// and a table in it. A statement that is explained alone is not run either,
// an ATTACH included.
func TestExplainQueryPlanWritesNothing(t *testing.T) {
	path := explainTestDB(t)
	dir := filepath.Dir(path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`INSERT INTO tasks VALUES ('a', 'open')`); err != nil {
		t.Fatal(err)
	}
	other := "'" + filepath.ToSlash(filepath.Join(dir, "other.db")) + "'"
	for _, query := range []string{
		"SELECT 1; DELETE FROM tasks", "SELECT 1; CREATE TABLE x (a)", "SELECT 1; DROP TABLE tasks",
		"SELECT 1; PRAGMA query_only = 0; DELETE FROM tasks",
		"SELECT 1; ATTACH DATABASE " + other + " AS o; CREATE TABLE o.x (a)",
		"SELECT 1; ATTACH DATABASE " + other + " AS o",
	} {
		plan, err := (Sidecar{}).ExplainQueryPlan(context.Background(), path, query)
		if plan != nil || !errors.Is(err, domain.ErrInvalidSQL) || err.Error() != "invalid SQL: explain takes one statement, and the query has more" {
			t.Errorf("%q: plan %+v, error %v; want the refusal of a second statement", query, plan, err)
		}
	}
	for _, query := range []string{"ATTACH DATABASE " + other + " AS o", "DELETE FROM tasks", "PRAGMA query_only = 0", "DROP TABLE tasks"} {
		if _, err := (Sidecar{}).ExplainQueryPlan(context.Background(), path, query); err != nil {
			t.Errorf("%q, explained alone: %v", query, err)
		}
	}
	var tables []string
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	_ = rows.Close()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&count); err != nil || count != 1 || !slices.Equal(tables, []string{"tasks"}) {
		t.Fatalf("after explain: tables %v, %d row(s) in tasks (%v); want tasks with its row", tables, count, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "other.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("explain created the database a second statement attached (stat error %v)", err)
	}
}

// TestHasSecondStatement checks the scan that refuses a query before it
// runs, on the rules of SQLite's tokenizer it follows: a semicolon inside a
// string, a quoted name or a comment ends nothing; trailing semicolons, white
// space and comments are no second statement; a quote or a comment without
// its end takes the rest; a NUL ends the text; the body of a CREATE TRIGGER
// holds semicolons, and its statement ends with ";END;".
func TestHasSecondStatement(t *testing.T) {
	trigger := "CREATE TRIGGER tr AFTER INSERT ON tasks BEGIN DELETE FROM tasks; UPDATE tasks SET status = CASE WHEN 1 THEN 'x' END; END"
	for query, want := range map[string]bool{
		"":                                   false,
		"SELECT 1":                           false,
		"SELECT 1;":                          false,
		"SELECT 1;;":                         false,
		"SELECT 1; ; -- x":                   false,
		"SELECT 1; /* c */ ;\n\t":            false,
		"SELECT 1; \v ":                      false,
		"SELECT 1;\ufeff":                    false,
		"SELECT 1;--":                        false,
		"SELECT 1;/**/":                      false,
		"SELECT 1 -- x; SELECT 2":            false,
		"SELECT 1 /* ; SELECT 2 */":          false,
		"SELECT 1 /* ; SELECT 2":             false,
		"SELECT 1 /*/ ; SELECT 2":            false,
		"SELECT ';' ; ":                      false,
		"SELECT 'it''s; SELECT 2'":           false,
		"SELECT 'open; SELECT 2":             false,
		`SELECT "a;b" FROM tasks`:            false,
		`SELECT "a"";b" FROM tasks`:          false,
		"SELECT `a;b` FROM tasks":            false,
		"SELECT [a;b] FROM tasks":            false,
		"SELECT 1;\x00 SELECT 2":             false,
		trigger:                              false,
		trigger + ";":                        false,
		trigger + " ; -- done":               false,
		"create temp trigger" + trigger[14:]: false,
		"CREATE TEMPORARY /* c */ TRIGGER" + trigger[14:] + ";": false,
		"CREATE TRIGGER tr; DELETE FROM tasks":                  false, // SQLite refuses the first statement and runs nothing

		"SELECT 1; SELECT 2":         true,
		"SELECT 1;SELECT 2":          true,
		";SELECT 1":                  true,
		" ; ; SELECT 1":              true,
		"SELECT 1; garbage":          true,
		"SELECT 1;\v":                true,
		"SELECT 1;/*":                true,
		"SELECT 1;/":                 true,
		"SELECT 1;-":                 true,
		"SELECT 1 -- x\n; SELECT 2":  true,
		"SELECT 1 /* c */; SELECT 2": true,
		"SELECT ';'; SELECT 2":       true,
		"SELECT [a]]; SELECT 2":      true,
		"SELECT 1; PRAGMA query_only = 0; DELETE FROM tasks":       true,
		"SELECT 1; ATTACH DATABASE 'x.db' AS o":                    true,
		trigger + "; DELETE FROM tasks":                            true,
		"CREATE TABLE trigger_log (a); DELETE FROM tasks; END":     true,
		"CREATE INDEX i ON tasks (status); END; DELETE FROM tasks": true,
		"SELECT 1 AS \"CREATE TRIGGER\"; DELETE FROM tasks; END":   true,
		"CREATE TRIGGERS; DELETE FROM tasks":                       true,
	} {
		if got := hasSecondStatement(query); got != want {
			t.Errorf("hasSecondStatement(%q) = %v, want %v", query, got, want)
		}
	}
}

// TestSQLiteRunsNothingTheScanLetsThrough holds the scan against SQLite
// itself, on a connection that could write: every query the scan takes for
// one statement although it holds a DELETE after a semicolon is explained
// there, and the row must survive. Were SQLite to end a statement where the
// scan does not, it would run the DELETE.
func TestSQLiteRunsNothingTheScanLetsThrough(t *testing.T) {
	path := explainTestDB(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`INSERT INTO tasks VALUES ('a', 'open')`); err != nil {
		t.Fatal(err)
	}
	const wipe = "; DELETE FROM tasks"
	for _, query := range []string{
		"SELECT '" + wipe + "'",
		"SELECT '" + wipe,
		"SELECT 'a''" + wipe + "'",
		`SELECT "` + wipe + `" FROM tasks`,
		`SELECT "a""` + wipe + `" FROM tasks`,
		"SELECT `" + wipe + "` FROM tasks",
		"SELECT [" + wipe + "] FROM tasks",
		"SELECT 1 --" + wipe,
		"SELECT 1 /*" + wipe + " */",
		"SELECT 1 /*" + wipe,
		"SELECT 1 /*/" + wipe,
		"SELECT 1\x00" + wipe,
		"SELECT x'" + wipe + "'",
		"CREATE TRIGGER tr AFTER INSERT ON tasks BEGIN SELECT 1" + wipe + "; END",
		"CREATE TEMP TRIGGER tr AFTER INSERT ON tasks BEGIN SELECT 1" + wipe + "; END;",
		"CREATE TRIGGER tr" + wipe,
		"CREATE TRIGGER tr AFTER INSERT ON tasks BEGIN SELECT 1; END /* c */" + wipe[1:],
		"CREATE TEMP TEMP TRIGGER tr" + wipe,
		"CREATE TRIGGER tr AFTER INSERT ON tasks BEGIN SELECT 1; ENDS" + wipe,
		"CREATE TRIGGER tr AFTER INSERT ON tasks BEGIN SELECT 1; \"END\"" + wipe,
	} {
		if hasSecondStatement(query) {
			t.Errorf("the scan refuses %q, which this test means to run", query)
			continue
		}
		if rows, err := db.Query("EXPLAIN QUERY PLAN " + query); err == nil {
			for rows.Next() {
			}
			_ = rows.Close()
		}
		var count int
		if err := db.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%q: SQLite ran the DELETE the scan took for part of the first statement (%d rows, %v)", query, count, err)
		}
	}
}
