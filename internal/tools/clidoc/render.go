package main

import (
	"cmp"
	_ "embed"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"text/template"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// pageTemplate is the page around the generated parts: a text/template
// whose fields are those of pageData. Read-only.
//
//go:embed reference.md.tmpl
var pageTemplate string

// flagEnvironment names the environment variable that sets the default of a
// global flag. TestGlobalFlagEnvironment checks every entry against the
// command tree, and TestEveryEnvironmentVariableIsDocumented checks that no
// variable the code reads is missing from the page. Read-only.
var flagEnvironment = map[string]string{
	"durability": "LEDGERDB_DURABILITY",
	"log-format": "LEDGERDB_LOG_FORMAT",
	"log-level":  "LEDGERDB_LOG_LEVEL",
	"sign":       "LEDGERDB_GIT_SIGN",
	"sign-key":   "LEDGERDB_GIT_SIGN_KEY",
	"sync":       "LEDGERDB_AUTO_SYNC",
}

// commandTree returns the CLI's command tree with the defaults a user gets
// from a clean environment: LEDGERDB_* variables would otherwise leak into the
// flag defaults on the page.
//
// Guarantees: every LEDGERDB_* variable of the process is unset, for good;
// the tree is built with the zero cli.Deps, which building calls nothing of.
// Concurrency: not safe while another goroutine reads the environment.
//
// Time: O(e + n) | Space: O(e + n), where e is the number of environment
// variables, which os.Environ copies, and n the number of commands.
func commandTree() *cobra.Command {
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "LEDGERDB_") {
			_ = os.Unsetenv(name)
		}
	}
	root := cli.CommandTree()
	// cobra adds the completion command when the CLI runs, and
	// `ledgerdb --help` lists it, so the page lists it too.
	root.InitDefaultCompletionCmd()
	return root
}

// pageData fills the fields of pageTemplate: the version the page
// documents, the three generated parts (the table of global flags, the
// index of commands and their sections), and the exit codes and error kinds
// of the CLI, which the template names rather than repeats.
type pageData struct {
	Version     string
	GlobalFlags string
	Index       string
	Commands    string
	Exit        exitCodes
	Kind        errorKinds
}

// exitCodes are the exit codes of the CLI by meaning (cli.Exit*).
type exitCodes struct{ Internal, Invalid, NotFound, Conflict int }

// errorKinds are the "kind" values of the JSON errors of the CLI, by meaning
// (cli.Kind*).
type errorKinds struct{ Internal, Validation, NotFound, Conflict string }

// render writes to w the page that documents the command tree of root as
// release version.
//
// Errors: that of parsing the page template, wrapped; those of executing the
// template, which fails on a field pageData lacks (missingkey=error), and of
// w, as they are.
// Concurrency: one goroutine; it builds a renderer of its own.
//
// Time: O(P·c) | Space: O(P), where P is the size of the page and c the most
// lines one list item of a help text spans (see textBlocks), plus the sorts
// of the commands and of their flags (see availableCommands and
// commandSection).
func render(w io.Writer, root *cobra.Command, version string) error {
	tmpl, err := template.New("page").Option("missingkey=error").Parse(pageTemplate)
	if err != nil {
		return fmt.Errorf("parse page template: %w", err)
	}
	r := newRenderer(root)
	commands := availableCommands(root)
	data := pageData{
		Version:     version,
		GlobalFlags: r.flagTable(root.PersistentFlags(), true),
		Index:       r.commandIndex(commands),
		Commands:    r.commandSections(commands),
		Exit:        exitCodes{cli.ExitInternal, cli.ExitInvalid, cli.ExitNotFound, cli.ExitConflict},
		Kind: errorKinds{
			string(cli.KindInternal), string(cli.KindValidation),
			string(cli.KindNotFound), string(cli.KindConflict),
		},
	}
	return tmpl.Execute(w, data)
}

// availableCommands lists every command `--help` shows, depth first, in
// cobra's order (sorted by name), without the root itself.
//
// Time: O(n·log n) | Space: O(n + d), where n is the number of commands of
// the tree, whose lists of subcommands cobra sorts the first time they are
// read, and d its depth, that of the recursion.
func availableCommands(root *cobra.Command) []*cobra.Command {
	var out []*cobra.Command
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		for _, sub := range c.Commands() {
			if !sub.IsAvailableCommand() {
				continue
			}
			out = append(out, sub)
			walk(sub)
		}
	}
	walk(root)
	return out
}

// depth is the number of command names below the root ("doc put" is 2).
//
// Time: O(d) | Space: O(1), where d is the result.
func depth(c *cobra.Command) int {
	n := 0
	for p := c; p.HasParent(); p = p.Parent() {
		n++
	}
	return n
}

// sentence ends a one-line summary with a period, for use as a paragraph,
// unless it already ends with a mark that closes a sentence or a colon.
//
// Time: O(n) | Space: O(n), where n is len(s).
func sentence(s string) string {
	if s == "" || strings.ContainsAny(s[len(s)-1:], ".!?:") {
		return s
	}
	return s + "."
}

// anchor is the id GitHub gives a heading whose text is the command path.
//
// Time: O(n) | Space: O(n), where n is the length of the path.
func anchor(c *cobra.Command) string {
	return strings.ReplaceAll(strings.ToLower(c.CommandPath()), " ", "-")
}

// renderer turns the help texts and flags of one command tree into
// Markdown.
//
// Invariants: built by newRenderer and never changed after.
// Concurrency: read-only once built; render uses it from one goroutine.
type renderer struct {
	// root is the root of the tree, whose persistent flags are the global
	// flags.
	root *cobra.Command
	// commandWords are the first words of a quoted string in help text that
	// is a command line: ledgerdb and the top-level commands.
	commandWords map[string]bool
}

// newRenderer returns the renderer of the tree of root.
//
// Time: O(t·log t) | Space: O(t), where t is the number of top-level
// commands, which cobra sorts the first time they are read.
func newRenderer(root *cobra.Command) *renderer {
	words := map[string]bool{root.Name(): true}
	for _, c := range root.Commands() {
		words[c.Name()] = true
	}
	return &renderer{root: root, commandWords: words}
}

// commandLink renders text as inline code that links to the section of c.
//
// Time: O(n) | Space: O(n), where n is the length of text and of the path
// of c.
func (r *renderer) commandLink(c *cobra.Command, text string) string {
	return "[" + codeSpan(text) + "](#" + anchor(c) + ")"
}

// cellCode renders s as inline code inside a table cell, where GFM splits
// cells on every unescaped pipe, code spans included.
//
// Time: O(n) | Space: O(n), where n is len(s).
func cellCode(s string) string {
	return codeSpan(strings.ReplaceAll(s, "|", `\|`))
}

// commandIndex renders the table of commands: a link to the section of each
// one and its summary, in the order of commands.
//
// Time: O(I) | Space: O(I), where I is the size of the table.
func (r *renderer) commandIndex(commands []*cobra.Command) string {
	var b strings.Builder
	b.WriteString("| Command | Description |\n|---|---|\n")
	for _, c := range commands {
		fmt.Fprintf(&b, "| %s | %s |\n", r.commandLink(c, c.CommandPath()), r.cell(c.Short))
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// commandSections renders the section of every command, in the order of
// commands.
//
// Time: O(S·c) | Space: O(S), where S is the size of the sections and c the
// most lines one list item of a description spans (see textBlocks), plus
// the sort of the flags of each command (see commandSection).
func (r *renderer) commandSections(commands []*cobra.Command) string {
	sections := make([]string, len(commands))
	for i, c := range commands {
		sections[i] = r.commandSection(c)
	}
	return strings.Join(sections, "\n\n")
}

// commandSection renders the section of c: a heading at the level of its
// depth (at most 6), then each part c has, in this order: its description
// (the long help, else the summary), its usage lines, aliases, examples, own
// flags, the flags it inherits below the root, and its subcommands.
//
// Time: O(s·c) | Space: O(s), where s is the size of the section and c the
// most lines one list item of its description spans (see textBlocks), plus
// the sort of its flags (see inheritedBelowRoot and flagTable).
func (r *renderer) commandSection(c *cobra.Command) string {
	// cobra merges the parents' persistent flags into a command when it runs;
	// merge them now so that UseLine shows "[flags]" as `--help` does.
	inherited := r.inheritedBelowRoot(c)

	parts := []string{strings.Repeat("#", min(depth(c)+2, 6)) + " " + codeSpan(c.CommandPath())}
	if description := cmp.Or(strings.TrimSpace(c.Long), sentence(strings.TrimSpace(c.Short))); description != "" {
		parts = append(parts, r.textBlocks(description))
	}

	var usage []string
	if c.Runnable() {
		usage = append(usage, c.UseLine())
	}
	if c.HasAvailableSubCommands() {
		usage = append(usage, c.CommandPath()+" [command]")
	}
	if len(usage) > 0 {
		parts = append(parts, fence(strings.Join(usage, "\n")))
	}
	if len(c.Aliases) > 0 {
		aliases := make([]string, len(c.Aliases))
		for i, a := range c.Aliases {
			aliases[i] = codeSpan(a)
		}
		parts = append(parts, "Aliases: "+strings.Join(aliases, ", ")+".")
	}
	if example := strings.TrimRight(c.Example, " \n"); example != "" {
		parts = append(parts, "Examples:", fence(dedent(strings.Split(example, "\n"))))
	}

	if table := r.flagTable(c.NonInheritedFlags(), false); table != "" {
		parts = append(parts, table)
	}
	if table := r.flagTable(inherited, false); table != "" {
		parts = append(parts, "Inherited flags:", table)
	}

	var subs []string
	for _, sub := range c.Commands() {
		if sub.IsAvailableCommand() {
			subs = append(subs, "- "+r.commandLink(sub, sub.Name())+": "+r.inline(sub.Short, false))
		}
	}
	if len(subs) > 0 {
		parts = append(parts, "Subcommands:", strings.Join(subs, "\n"))
	}
	return strings.Join(parts, "\n\n")
}

// inheritedBelowRoot returns the flags c inherits from the commands between
// the root and c. The root's own persistent flags are the global flags, listed
// once at the top of the page.
//
// Time: O(f·log f) | Space: O(f), where f is the number of flags c has or
// inherits, which cobra merges and pflag sorts the first time it visits a
// set.
func (r *renderer) inheritedBelowRoot(c *cobra.Command) *pflag.FlagSet {
	out := pflag.NewFlagSet(c.Name(), pflag.ContinueOnError)
	c.InheritedFlags().VisitAll(func(f *pflag.Flag) {
		if r.root.PersistentFlags().Lookup(f.Name) == nil {
			out.AddFlag(f)
		}
	})
	return out
}

// flagTable renders the visible flags of fs sorted by name, or nothing when
// there are none: name, shorthand and value name, the environment variable
// with withEnvironment, the default when it is not a zero value, and the
// usage, marked "(required)" when cobra requires the flag.
//
// Time: O(T + f·log f) | Space: O(T + f), where T is the size of the table
// and f the number of flags of fs, which pflag sorts the first time it
// visits a set.
func (r *renderer) flagTable(fs *pflag.FlagSet, withEnvironment bool) string {
	var rows []string
	fs.VisitAll(func(f *pflag.Flag) {
		if f.Hidden || f.Deprecated != "" {
			return
		}
		name := "--" + f.Name
		if f.Shorthand != "" && f.ShorthandDeprecated == "" {
			name = "-" + f.Shorthand + ", " + name
		}
		valueName, usage := pflag.UnquoteUsage(f)
		if valueName != "" {
			name += " " + valueName
		}
		if isRequired(f) && !strings.Contains(usage, "(required") {
			usage += " (required)"
		}
		row := "| " + cellCode(name) + " |"
		if withEnvironment {
			env := ""
			if v, ok := flagEnvironment[f.Name]; ok {
				env = cellCode(v)
			}
			row += " " + env + " |"
		}
		def := ""
		if !isZeroDefault(f) {
			def = cellCode(f.DefValue)
		}
		row += " " + def + " | " + r.cell(usage) + " |"
		rows = append(rows, row)
	})
	if len(rows) == 0 {
		return ""
	}
	header := "| Flag | Default | Description |\n|---|---|---|\n"
	if withEnvironment {
		header = "| Flag | Environment | Default | Description |\n|---|---|---|---|\n"
	}
	return header + strings.Join(rows, "\n")
}

// isRequired reports a flag marked with cobra's MarkFlagRequired.
func isRequired(f *pflag.Flag) bool {
	values := f.Annotations[cobra.BashCompOneRequiredFlag]
	return len(values) > 0 && values[0] == "true"
}

// isZeroDefault reports a default that `--help` does not show either: the
// zero value of the flag's type as pflag prints it.
func isZeroDefault(f *pflag.Flag) bool {
	switch f.DefValue {
	case "", "false", "0", "0s", "[]", "map[]":
		return true
	}
	return false
}

// textBlocks turns help text written for a terminal into Markdown:
//
//   - lines separated by a blank line are paragraphs;
//   - a line starting with "- " starts a list item, and the lines indented
//     below it continue the item;
//   - other indented lines (aligned tables, numbered steps, examples) keep
//     their layout in a text block;
//   - a Markdown heading becomes a bold line.
//
// Time: O(n·c) | Space: O(n), where n is len(text) and c the most lines one
// list item spans: each line that continues an item copies the item so far.
func (r *renderer) textBlocks(text string) string {
	var out, paragraph, indented, items []string
	flush := func() {
		if len(paragraph) > 0 {
			out = append(out, r.inline(strings.Join(paragraph, " "), false))
		}
		if len(indented) > 0 {
			out = append(out, fence(dedent(indented)))
		}
		if len(items) > 0 {
			out = append(out, strings.Join(items, "\n"))
		}
		paragraph, indented, items = nil, nil, nil
	}
	for _, line := range strings.Split(strings.ReplaceAll(text, "\t", "    "), "\n") {
		line = strings.TrimRight(line, " ")
		trimmed := strings.TrimLeft(line, " ")
		switch {
		case trimmed == "":
			flush()
		case line == trimmed && strings.HasPrefix(line, "- "):
			if len(items) == 0 {
				flush()
			}
			items = append(items, "- "+r.inline(strings.TrimPrefix(line, "- "), false))
		case line != trimmed && len(items) > 0:
			items[len(items)-1] += " " + r.inline(trimmed, false)
		case line != trimmed:
			if len(paragraph) > 0 {
				flush()
			}
			indented = append(indented, line)
		case strings.HasPrefix(trimmed, "#"):
			// A Markdown heading in help text (cobra's completion help has
			// some) would break the page's outline: show it in bold.
			flush()
			out = append(out, "**"+r.inline(strings.TrimSpace(strings.TrimLeft(trimmed, "#")), false)+"**")
		default:
			if len(indented) > 0 || len(items) > 0 {
				flush()
			}
			paragraph = append(paragraph, trimmed)
		}
	}
	flush()
	return strings.Join(out, "\n\n")
}

// dedent removes the indentation the non-blank lines have in common, and
// the spaces that end each line.
//
// Time: O(n) | Space: O(n), where n is the size of lines.
func dedent(lines []string) string {
	indent := -1
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		n := len(line) - len(strings.TrimLeft(line, " \t"))
		if indent < 0 || n < indent {
			indent = n
		}
	}
	out := make([]string, len(lines))
	for i, line := range lines {
		if indent > 0 && len(line) >= indent {
			line = line[indent:]
		}
		out[i] = strings.TrimRight(line, " \t")
	}
	return strings.Join(out, "\n")
}

// fence wraps text in a fenced block longer than any backtick run inside it.
//
// Time: O(n) | Space: O(n), where n is len(text).
func fence(text string) string {
	marker := strings.Repeat("`", max(3, longestRun(text, '`')+1))
	return marker + "text\n" + text + "\n" + marker
}

// codeSpan renders s as inline code, delimited by one backtick more than
// the longest run inside it, and padded with a space when s starts or ends
// with a backtick, as CommonMark requires.
//
// Time: O(n) | Space: O(n), where n is len(s).
func codeSpan(s string) string {
	marker := strings.Repeat("`", longestRun(s, '`')+1)
	if strings.HasPrefix(s, "`") || strings.HasSuffix(s, "`") {
		return marker + " " + s + " " + marker
	}
	return marker + s + marker
}

// longestRun returns the length of the longest run of r in s.
//
// Time: O(n) | Space: O(1), where n is len(s).
func longestRun(s string, r rune) int {
	longest, run := 0, 0
	for _, c := range s {
		if c == r {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}
	return longest
}

// codeLike matches the parts of help text that may be rendered as inline
// code: a quoted string (code only when it is a command line) or a flag.
// Read-only.
var codeLike = regexp.MustCompile(`"[^"\n]*"|--[a-z][a-z0-9-]*(?:=[^\s,;:)"]+)?`)

// inline renders one line of help text as Markdown. Flags and quoted command
// lines become inline code, and everything else is escaped, so that text such
// as <commit> or *.lock is shown as written. inTable escapes the pipes of
// code spans too, for a table cell.
//
// Time: O(n) | Space: O(n), where n is len(text).
func (r *renderer) inline(text string, inTable bool) string {
	code := codeSpan
	if inTable {
		code = cellCode
	}
	var b strings.Builder
	last := 0
	for _, loc := range codeLike.FindAllStringIndex(text, -1) {
		b.WriteString(escape(text[last:loc[0]]))
		match := text[loc[0]:loc[1]]
		switch {
		case strings.HasPrefix(match, "--"):
			b.WriteString(code(match))
		case r.isCommandLine(strings.Trim(match, `"`)):
			b.WriteString(code(strings.Trim(match, `"`)))
		default:
			b.WriteString(escape(match))
		}
		last = loc[1]
	}
	b.WriteString(escape(text[last:]))
	return b.String()
}

// isCommandLine reports whether s, a quoted string of help text, starts with
// ledgerdb or a top-level command.
//
// Time: O(n) | Space: O(1), where n is len(s).
func (r *renderer) isCommandLine(s string) bool {
	first, _, _ := strings.Cut(s, " ")
	return r.commandWords[first]
}

// cell renders help text for a table cell, on one line.
//
// Time: O(n) | Space: O(n), where n is len(text).
func (r *renderer) cell(text string) string {
	return r.inline(strings.Join(strings.Fields(text), " "), true)
}

// markdownEscaper escapes the characters that would make plain text
// Markdown: emphasis, code, links, HTML and table pipes. Read-only; a
// Replacer is safe for concurrent use.
var markdownEscaper = strings.NewReplacer(
	`\`, `\\`, "`", "\\`", `*`, `\*`, `_`, `\_`, `<`, `\<`, `>`, `\>`,
	`[`, `\[`, `]`, `\]`, `|`, `\|`,
)

// escape renders s as Markdown text that shows as written.
//
// Time: O(n) | Space: O(n), where n is len(s).
func escape(s string) string {
	return markdownEscaper.Replace(s)
}
