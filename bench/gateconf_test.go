package bench

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// gateLine is one line of gate.conf: a run of the test binary of a package
// (a path from the root of the module) with a -bench pattern and a
// -benchtime.
type gateLine struct {
	pkg, pattern, benchtime string
	line                    int // its line number in gate.conf, for messages
}

// readGateConf returns the lines of gate.conf that name a run, as
// scripts/bench-gate.sh reads them: blank lines and lines that start with
// "#" are skipped, and every other line has exactly three fields.
//
// Errors: t.Fatalf when the file cannot be read or a line has another
// number of fields.
//
// Time: O(n) | Space: O(n), where n is the size of the file.
func readGateConf(t *testing.T) []gateLine {
	t.Helper()
	data, err := os.ReadFile("gate.conf")
	if err != nil {
		t.Fatalf("read gate.conf: %v", err)
	}
	var lines []gateLine
	for i, text := range strings.Split(string(data), "\n") {
		fields := strings.Fields(text)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		if len(fields) != 3 {
			t.Fatalf("gate.conf:%d: want <package> <regex> <benchtime>, got %q", i+1, text)
		}
		lines = append(lines, gateLine{pkg: fields[0], pattern: fields[1], benchtime: fields[2], line: i + 1})
	}
	return lines
}

// benchmarksOf returns the names of the benchmark functions declared in the
// test files of the package at dir: every top-level func whose name starts
// with "Benchmark", whatever its build tags.
//
// Errors: t.Fatalf when the directory cannot be read or a file does not
// parse.
//
// Time: O(s) | Space: O(s), where s is the size of the test files.
func benchmarksOf(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	var names []string
	for _, file := range files {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range parsed.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Benchmark") {
				names = append(names, fn.Name.Name)
			}
		}
	}
	return names
}

// spelled returns every string the pattern re matches, when it spells them
// all out: literals, alternatives, optional parts, groups, small character
// classes and the anchors, which is how gate.conf names benchmarks
// ("^Benchmark(Put|Patch)(Flat|Sharded)$" is four names). It reports false
// for a pattern that matches without spelling (a star, a dot, a class of
// more than 16 characters), or that spells more than 64 strings.
//
// Time: O(m) | Space: O(m), where m is the total length of the strings.
func spelled(re *syntax.Regexp) ([]string, bool) {
	cross := func(heads, tails []string) []string {
		var out []string
		for _, h := range heads {
			for _, t := range tails {
				out = append(out, h+t)
			}
		}
		return out
	}
	var out []string
	switch re.Op {
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText:
		out = []string{""}
	case syntax.OpLiteral:
		out = []string{string(re.Rune)}
	case syntax.OpCharClass:
		for i := 0; i+1 < len(re.Rune); i += 2 {
			for r := re.Rune[i]; r <= re.Rune[i+1] && len(out) <= 16; r++ {
				out = append(out, string(r))
			}
		}
		if len(out) > 16 {
			return nil, false
		}
	case syntax.OpCapture:
		return spelled(re.Sub[0])
	case syntax.OpQuest:
		sub, ok := spelled(re.Sub[0])
		if !ok {
			return nil, false
		}
		out = append([]string{""}, sub...)
	case syntax.OpConcat:
		out = []string{""}
		for _, part := range re.Sub {
			sub, ok := spelled(part)
			if !ok {
				return nil, false
			}
			out = cross(out, sub)
		}
	case syntax.OpAlternate:
		for _, alt := range re.Sub {
			sub, ok := spelled(alt)
			if !ok {
				return nil, false
			}
			out = append(out, sub...)
		}
	default:
		return nil, false
	}
	return out, len(out) <= 64
}

// TestGateConfNamesBenchmarksThatExist checks every line of gate.conf
// against the code: its package is a directory of the module; the first
// element of its pattern (the part before the first "/", which selects the
// benchmark functions) spells out the names it means (spelled), and every
// one of them is a benchmark function that package declares; its benchtime
// is a count ("20x") or a duration ("300ms"); and no line repeats another.
//
// Why: the gate runs a line by handing its pattern to the test binary, and
// a pattern that matches nothing prints nothing and exits with success, on
// both sides. A benchmark that was renamed or moved would then drop out of
// the comparison without a word, even one of several a line names, and so
// would a typing error in a new line. The elements after the first "/"
// name sub-benchmarks, which only exist when the benchmark runs: the gate
// lists what ran on one side only, and benchgate fails when nothing ran on
// both.
func TestGateConfNamesBenchmarksThatExist(t *testing.T) {
	seen := map[string]int{}
	for _, l := range readGateConf(t) {
		key := l.pkg + " " + l.pattern
		if first, dup := seen[key]; dup {
			t.Errorf("gate.conf:%d repeats line %d: %s", l.line, first, key)
		}
		seen[key] = l.line

		if _, err := strconv.Atoi(strings.TrimSuffix(l.benchtime, "x")); err != nil || !strings.HasSuffix(l.benchtime, "x") {
			if _, err := time.ParseDuration(l.benchtime); err != nil {
				t.Errorf("gate.conf:%d: benchtime %q is neither a count (20x) nor a duration (300ms)", l.line, l.benchtime)
			}
		}
		dir := filepath.Join("..", filepath.FromSlash(l.pkg))
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			t.Errorf("gate.conf:%d: %s is not a package of the module", l.line, l.pkg)
			continue
		}
		top, _, _ := strings.Cut(l.pattern, "/")
		re, err := syntax.Parse(top, syntax.Perl)
		if err != nil {
			t.Errorf("gate.conf:%d: pattern %q: %v", l.line, top, err)
			continue
		}
		names, ok := spelled(re)
		if !ok || !strings.HasPrefix(top, "^") || !strings.HasSuffix(top, "$") {
			t.Errorf("gate.conf:%d: %s does not spell out the benchmarks it means (anchored names and alternatives): "+
				"nothing can tell which of them are gone", l.line, top)
			continue
		}
		declared := benchmarksOf(t, dir)
		for _, name := range names {
			if !slices.Contains(declared, name) {
				t.Errorf("gate.conf:%d: %s declares no %s: the gate would compare nothing for it", l.line, l.pkg, name)
			}
		}
	}
	if len(seen) == 0 {
		t.Error("gate.conf lists no benchmark")
	}
}
