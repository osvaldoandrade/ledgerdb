package main

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

const testVersion = "v0.0.0-test"

func renderPage(t *testing.T) (string, *cobra.Command) {
	t.Helper()
	root := commandTree()
	var page bytes.Buffer
	if err := render(&page, root, testVersion); err != nil {
		t.Fatalf("render: %v", err)
	}
	return page.String(), root
}

// commandHeading matches the heading of a command section.
var commandHeading = regexp.MustCompile("(?m)^#{3,6} `(ledgerdb[^`]*)`$")

// sections splits the page into command sections keyed by command path. A
// section ends at the next command heading or at the next "## " heading.
func sections(page string) map[string]string {
	out := map[string]string{}
	locs := commandHeading.FindAllStringSubmatchIndex(page, -1)
	for i, loc := range locs {
		end := len(page)
		if i+1 < len(locs) {
			end = locs[i+1][0]
		}
		body := page[loc[1]:end]
		if j := strings.Index(body, "\n## "); j >= 0 {
			body = body[:j]
		}
		out[page[loc[2]:loc[3]]] = body
	}
	return out
}

func visibleFlags(fs *pflag.FlagSet) []*pflag.Flag {
	var out []*pflag.Flag
	fs.VisitAll(func(f *pflag.Flag) {
		if !f.Hidden && f.Deprecated == "" {
			out = append(out, f)
		}
	})
	return out
}

func TestPageHasASectionForEveryCommandWithItsFlags(t *testing.T) {
	page, root := renderPage(t)
	byPath := sections(page)
	commands := availableCommands(root)
	if len(commands) < 40 {
		t.Fatalf("only %d commands found; the tree is not being walked", len(commands))
	}
	if len(byPath) != len(commands) {
		t.Errorf("page has %d command sections, the CLI has %d commands", len(byPath), len(commands))
	}
	for _, c := range commands {
		body, ok := byPath[c.CommandPath()]
		if !ok {
			t.Errorf("no section for %q", c.CommandPath())
			continue
		}
		if !strings.Contains(page, "](#"+anchor(c)+")") {
			t.Errorf("the command index does not link to %q", c.CommandPath())
		}
		for _, f := range visibleFlags(c.NonInheritedFlags()) {
			if !regexp.MustCompile("`(-[a-zA-Z], )?--" + regexp.QuoteMeta(f.Name) + "[ `]").MatchString(body) {
				t.Errorf("section %q does not list --%s", c.CommandPath(), f.Name)
			}
		}
	}
	global := page[strings.Index(page, "## Global flags"):strings.Index(page, "## Environment variables")]
	for _, f := range visibleFlags(root.PersistentFlags()) {
		if !strings.Contains(global, "`--"+f.Name) {
			t.Errorf("the global flags table does not list --%s", f.Name)
		}
	}
}

// Every command and flag must say what it does: the page, `--help` and shell
// completion all show these texts.
func TestEveryCommandAndFlagIsDescribed(t *testing.T) {
	root := commandTree()
	for _, f := range visibleFlags(root.PersistentFlags()) {
		if strings.TrimSpace(f.Usage) == "" {
			t.Errorf("global flag --%s has no usage text", f.Name)
		}
	}
	for _, c := range availableCommands(root) {
		if strings.TrimSpace(c.Short) == "" {
			t.Errorf("%q has no Short description", c.CommandPath())
		}
		for _, f := range visibleFlags(c.NonInheritedFlags()) {
			if strings.TrimSpace(f.Usage) == "" {
				t.Errorf("%q: flag --%s has no usage text", c.CommandPath(), f.Name)
			}
		}
	}
}

func TestRequiredFlagsAreMarked(t *testing.T) {
	page, root := renderPage(t)
	byPath := sections(page)
	marked := 0
	for _, c := range availableCommands(root) {
		for _, f := range visibleFlags(c.NonInheritedFlags()) {
			if !isRequired(f) {
				continue
			}
			marked++
			row := regexp.MustCompile("(?m)^\\| `(-[a-zA-Z], )?--" + regexp.QuoteMeta(f.Name) + "[ `].*$").FindString(byPath[c.CommandPath()])
			if !strings.Contains(row, "(required") {
				t.Errorf("%q: required flag --%s is not marked as required: %q", c.CommandPath(), f.Name, row)
			}
		}
	}
	if marked == 0 {
		t.Fatal("no required flag found; collection apply --schema and index sync --db are required")
	}
}

// The page shows the defaults of a clean environment, whatever the
// environment of the machine that renders it.
func TestPageDoesNotDependOnTheEnvironment(t *testing.T) {
	clean, _ := renderPage(t)
	for _, env := range flagEnvironment {
		t.Setenv(env, "1")
	}
	t.Setenv("LEDGERDB_LOG_LEVEL", "debug")
	t.Setenv("LEDGERDB_DURABILITY", "relaxed")
	again, _ := renderPage(t)
	if clean != again {
		t.Fatal("the page changed with LEDGERDB_* environment variables set")
	}
	if !strings.Contains(clean, "| `--durability string` | `LEDGERDB_DURABILITY` | `full` |") {
		t.Fatal("the global flags table does not show --durability with its variable and default")
	}
}

// Each entry of flagEnvironment must name the variable that really sets the
// flag's default.
func TestGlobalFlagEnvironment(t *testing.T) {
	for name, env := range flagEnvironment {
		t.Run(name, func(t *testing.T) {
			before := cli.CommandTree().PersistentFlags().Lookup(name)
			if before == nil {
				t.Fatalf("flagEnvironment names --%s, which is not a global flag", name)
			}
			want := "set-by-" + env
			if before.Value.Type() == "bool" {
				want = "true"
				if before.DefValue == "true" {
					want = "false"
				}
			}
			t.Setenv(env, want)
			after := cli.CommandTree().PersistentFlags().Lookup(name)
			if after.DefValue != want {
				t.Fatalf("with %s=%s the default of --%s is %q, want %q", env, want, name, after.DefValue, want)
			}
		})
	}
}

// Every LEDGERDB_* variable the code reads must be on the page.
func TestEveryEnvironmentVariableIsDocumented(t *testing.T) {
	page, _ := renderPage(t)
	moduleRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(moduleRoot, "go.mod")); err != nil {
		t.Fatalf("module root not found at %s: %v", moduleRoot, err)
	}
	variable := regexp.MustCompile(`"(LEDGERDB_[A-Z0-9_]+)"`)
	found := map[string]string{}
	for _, dir := range []string{"cmd", "internal", "pkg"} {
		err := filepath.WalkDir(filepath.Join(moduleRoot, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for _, m := range variable.FindAllStringSubmatch(string(src), -1) {
				found[m[1]] = path
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(found) < len(flagEnvironment) {
		t.Fatalf("found only %d LEDGERDB_* variables in the code", len(found))
	}
	for name, path := range found {
		if !strings.Contains(page, "`"+name+"`") {
			t.Errorf("%s (read in %s) is not documented on the page", name, path)
		}
	}
}

// GFM splits table cells on every unescaped pipe, inside code spans too: a
// stray pipe in a help text would shift the columns of its row.
func TestTablesKeepTheirColumns(t *testing.T) {
	page, _ := renderPage(t)
	unescapedPipe := regexp.MustCompile(`(^|[^\\])\|`)
	columns := 0
	for i, line := range strings.Split(page, "\n") {
		if !strings.HasPrefix(line, "|") {
			columns = 0
			continue
		}
		n := len(unescapedPipe.FindAllString(line, -1))
		if columns == 0 {
			columns = n
			continue
		}
		if n != columns {
			t.Errorf("line %d has %d cell separators, its table has %d: %s", i+1, n, columns, line)
		}
	}
}

func TestHelpTextIsEscaped(t *testing.T) {
	r := newRenderer(commandTree())
	cases := map[string]string{
		`--since <commit> verifies`:            "`--since` \\<commit\\> verifies",
		`git *.lock files`:                     `git \*.lock files`,
		`run "ledgerdb maintenance run" first`: "run `ledgerdb maintenance run` first",
		`"index watch" is rejected`:            "`index watch` is rejected",
		`fails with "repository is busy"`:      `fails with "repository is busy"`,
		`a|b and dropped_tx`:                   `a\|b and dropped\_tx`,
		`--fetch=false, then`:                  "`--fetch=false`, then",
	}
	for in, want := range cases {
		if got := r.inline(in, false); got != want {
			t.Errorf("inline(%q) = %q, want %q", in, got, want)
		}
	}
	if got := r.inline(`"ledgerdb completion fish | source"`, true); got != "`ledgerdb completion fish \\| source`" {
		t.Errorf("a pipe in a code span of a table cell is not escaped: %q", got)
	}
}

func TestTextBlocks(t *testing.T) {
	r := newRenderer(commandTree())
	in := "First line\nwraps here.\n\n  aligned   column\n  table     rows\n\n- item one\n  continues\n- item two\n\n#### Linux:"
	want := "First line wraps here.\n\n```text\naligned   column\ntable     rows\n```\n\n- item one continues\n- item two\n\n**Linux:**"
	if got := r.textBlocks(in); got != want {
		t.Errorf("textBlocks:\n%s\nwant:\n%s", got, want)
	}
}

func TestRun(t *testing.T) {
	out := filepath.Join(t.TempDir(), "SDK-CLI-Reference.md")
	if err := run([]string{"-version", "v1.2.3", "-o", out}, nil); err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(page), "in **v1.2.3**") {
		t.Error("the page does not name the version it documents")
	}
	for _, bad := range []string{"", "main", "1.2.3", "v1.2", "v1.2.3; rm -rf /"} {
		if err := run([]string{"-version", bad}, &bytes.Buffer{}); err == nil {
			t.Errorf("-version %q was accepted", bad)
		}
	}
}
