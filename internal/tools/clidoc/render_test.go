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

// testVersion is the release version the tests render the page for: a
// fixed one, so the golden copy does not change with each release.
const testVersion = "v0.0.0-test"

// renderPage renders the page of the CLI's command tree for testVersion and
// returns it with the tree it documents. It fails the test with t.Fatalf
// when rendering fails.
//
// The tree is built in an environment where no variable is set
// (commandTree), whatever the test process holds: a test that needs one set
// builds the tree with cli.CommandTree instead (TestGlobalFlagEnvironment).
//
// Time: O(p) | Space: O(p), where p is the size of the page, which grows
// with the commands and flags it documents.
func renderPage(t *testing.T) (string, *cobra.Command) {
	t.Helper()
	root := commandTree()
	var page bytes.Buffer
	if err := render(&page, root, testVersion); err != nil {
		t.Fatalf("render: %v", err)
	}
	return page.String(), root
}

// commandHeading matches the heading of a command section. Compiled once
// for sections, which several tests call; read-only.
var commandHeading = regexp.MustCompile("(?m)^#{3,6} `(ledgerdb[^`]*)`$")

// sections splits the page into command sections keyed by command path. A
// section ends at the next command heading or at the next "## " heading.
// The bodies are slices of page, not copies.
//
// Time: O(p) | Space: O(s), where p is the size of the page and s the
// number of sections.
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

// visibleFlags returns the flags of fs that `--help` shows, and so the page
// must list: neither hidden nor deprecated, in the order pflag visits them.
//
// Time: O(f log f) | Space: O(f), where f is the number of flags of fs,
// which pflag sorts to visit them.
func visibleFlags(fs *pflag.FlagSet) []*pflag.Flag {
	var out []*pflag.Flag
	fs.VisitAll(func(f *pflag.Flag) {
		if !f.Hidden && f.Deprecated == "" {
			out = append(out, f)
		}
	})
	return out
}

// TestPageHasASectionForEveryCommandWithItsFlags checks that the page has
// one section for each command `--help` shows, linked from the index and
// listing every visible flag of the command, and that the table of global
// flags lists every visible persistent flag. It also fails when fewer than
// 40 commands are found, which would mean the tree is not walked.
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

// TestEveryCommandAndFlagIsDescribed checks that every command and flag says
// what it does: the page, `--help` and shell completion all show these
// texts.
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

// TestRequiredFlagsAreMarked checks that the row of every flag a command
// requires says "(required" in the command's section, and that the tree has
// required flags at all, so the check cannot pass on nothing.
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

// TestPageDoesNotDependOnTheEnvironment checks that the page shows the
// defaults of a clean environment, whatever the environment of the machine
// that renders it: the page rendered with LEDGERDB_* variables set is the
// clean one, whose --durability row shows its variable and the default
// full.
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

// TestGlobalFlagEnvironment checks that each entry of flagEnvironment names
// a global flag and the variable that really sets that flag's default. It
// builds the tree with cli.CommandTree, not commandTree, in an environment
// of its own that holds the one variable: nothing is set in the test
// process, so the cases run in parallel.
func TestGlobalFlagEnvironment(t *testing.T) {
	t.Parallel()
	for name, env := range flagEnvironment {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			before := cli.CommandTree(cli.Deps{}, func(string) string { return "" }, false).PersistentFlags().Lookup(name)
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
			set := func(key string) string {
				if key == env {
					return want
				}
				return ""
			}
			after := cli.CommandTree(cli.Deps{}, set, false).PersistentFlags().Lookup(name)
			if after.DefValue != want {
				t.Fatalf("with %s=%s the default of --%s is %q, want %q", env, want, name, after.DefValue, want)
			}
		})
	}
}

// TestEveryEnvironmentVariableIsDocumented checks that every LEDGERDB_*
// variable the code reads is on the page: it scans the non-test Go files of
// cmd, internal and pkg for quoted LEDGERDB_* names, so a variable added
// anywhere fails here until the page documents it.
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

// TestTablesKeepTheirColumns checks that every row of every table of the
// page has as many cell separators as the first row of its table. GFM
// splits table cells on every unescaped pipe, inside code spans too: a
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

// TestHelpTextIsEscaped pins how the renderer turns a line of help text
// into Markdown: flags and quoted commands become code spans, other quoted
// text stays as it is, angle brackets, asterisks, pipes and underscores are
// escaped, and a pipe inside a code span is escaped too when the text goes
// into a table cell. Help texts are written for a terminal; unescaped, they
// would turn into markup on the page.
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

// TestTextBlocks pins how the renderer turns a long help text into Markdown
// blocks: wrapped lines join into one paragraph, an indented block becomes
// a text code block without its indentation, the continuation lines of a
// list item join the item, and a "####" heading becomes bold text.
func TestTextBlocks(t *testing.T) {
	r := newRenderer(commandTree())
	in := "First line\nwraps here.\n\n  aligned   column\n  table     rows\n\n- item one\n  continues\n- item two\n\n#### Linux:"
	want := "First line wraps here.\n\n```text\naligned   column\ntable     rows\n```\n\n- item one continues\n- item two\n\n**Linux:**"
	if got := r.textBlocks(in); got != want {
		t.Errorf("textBlocks:\n%s\nwant:\n%s", got, want)
	}
}

// TestRun checks the command as the release workflow runs it: -o writes the
// page, which names the version it documents, to a file, and a -version
// that is not a release version (empty, a branch name, without its v,
// incomplete, or followed by anything else) is refused.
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
