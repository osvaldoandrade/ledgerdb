package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// module is the import path of this module; first-party imports start with it.
const module = "github.com/osvaldoandrade/ledgerdb/"

// ring is the layer a first-party package belongs to.
type ring int

// The rings, from outside the layering through the domain to the
// composition roots, and the leaves that import nothing of the module;
// violation gives each one its import rule.
const (
	unchecked ring = iota // benchmarks, examples, tools, test helpers: outside the layering
	domain                // internal/domain
	usecase               // internal/app/*
	adapter               // internal/infra/* and internal/platform
	driver                // internal/cli
	root                  // the composition roots
	leaf                  // buildinfo and the vendored third-party code: import nothing of ours
)

// rings maps package paths (relative to the module) to their ring: an entry
// holds the package of that path and every package below it, and the
// longest entry that holds a package wins. Read-only.
var rings = []struct {
	prefix string
	ring   ring
}{
	{"internal/domain", domain},
	{"internal/app", usecase},
	{"internal/infra", adapter},
	{"internal/platform", adapter},
	{"internal/cli", driver},
	{"internal/wire", root},
	{"pkg/ledgerdb", root},
	{"pkg/ledgerdbsdk", root},
	{"cmd", root},
	{"internal/buildinfo", leaf},
	{"internal/thirdparty", leaf},
}

// ringOf returns the ring of a package path relative to the module.
//
// Guarantees: an entry matches whole path elements only, so internal/cli
// holds internal/cli/x but not internal/client, and pkg/ledgerdb holds
// neither pkg/ledgerdbx nor pkg/ledgerdbsdk (which has an entry of its own).
//
// Time: O(r) | Space: O(1), where r is len(rings).
func ringOf(pkg string) ring {
	best, found := 0, unchecked
	for _, r := range rings {
		if hasPrefixIn(pkg, []string{r.prefix}) && len(r.prefix) > best {
			best, found = len(r.prefix), r.ring
		}
	}
	return found
}

// ioPackages are the standard library packages that reach the operating
// system, the network, a database or the system's entropy source. The domain
// and the use cases do I/O only through ports, so they may import none of
// them, nor a package below one. Read-only.
var ioPackages = []string{
	"os", "os/exec", "os/signal", "os/user", "syscall", "io/fs", "io/ioutil", "net", "database/sql",
	"crypto/rand", "archive", "compress",
}

// isIO reports whether imp is one of ioPackages or below one of them.
//
// Time: O(n) | Space: O(1), where n is len(ioPackages).
func isIO(imp string) bool {
	return hasPrefixIn(imp, ioPackages)
}

// forbiddenCalls are the functions of the standard library that do I/O
// although their package does not count as an I/O package, because the rest
// of it is pure and the inner rings use it: resolving a path against the
// working directory, listing directories, reading the wall clock, and
// waiting on it. The domain and the use cases may name none of them, called
// or not; the clock comes from their Clock port, a wait from their Sleeper
// port (internal/app/chain), and a repository path from the driver, which
// resolved it once. The table maps an import path to the names refused in
// it. Read-only.
var forbiddenCalls = map[string][]string{
	"path/filepath": {"Abs", "Glob", "Walk", "WalkDir"},
	"time":          {"Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTimer", "NewTicker"},
}

// randomPackages are the packages a random number is drawn from (math/rand
// and math/rand/v2; crypto/rand is an I/O package). The domain and the use
// cases import none of them: what they draw, they draw through their
// Sleeper port. Read-only.
var randomPackages = []string{"math/rand"}

// timerFiles are the files of the inner rings that may wait on a timer and
// draw from a random source all the same, by name, each with the reason: a
// timer is the right tool there, and nothing else of the ring may hold one.
// The paths are relative to the module, slash-separated. Read-only.
var timerFiles = map[string]string{
	"internal/app/chain/sleeper.go": "chain.Timer is the Sleeper of a process, the one implementation of the port: " +
		"a timer and a random source reach nothing outside the process, so no adapter would vary it, " +
		"and a loop a driver builds as a literal (index.WatchLoop) waits on it when it is handed no Sleeper",
}

// timers are the names of forbiddenCalls that timerFiles allows: those that
// wait. Read-only.
var timers = []string{"Sleep", "After", "AfterFunc", "Tick", "NewTimer", "NewTicker"}

// selectorViolation returns why a file of a package in ring from may not
// name sel of the package imported as imp (the selector imp.sel), or "" when
// it may.
//
// Time: O(n) | Space: O(1), where n is the length of the longest list of
// forbiddenCalls.
func selectorViolation(from ring, imp, sel string) string {
	if (from == domain || from == usecase) && slices.Contains(forbiddenCalls[imp], sel) {
		return "the domain and the use cases resolve no path, list no directory, read no clock and wait on no timer but through a port"
	}
	return ""
}

// timerViolation returns why the file at path (relative to the module,
// slash-separated) of a package in ring from may not import imp, a package
// of randomPackages, or name sel of imp, a function that waits, or "" when
// it may: the rule of selectorViolation and of the random sources, with the
// files of timerFiles allowed both. sel is "" for the import itself.
//
// Time: O(n) | Space: O(1), where n is the length of the tables above.
func timerViolation(from ring, path, imp, sel string) string {
	if from != domain && from != usecase || timerFiles[path] != "" {
		return ""
	}
	switch {
	case sel == "" && hasPrefixIn(imp, randomPackages):
		return "the domain and the use cases draw no random number but through a port (chain.Sleeper)"
	case imp == "time" && slices.Contains(timers, sel):
		return selectorViolation(from, imp, sel)
	}
	return ""
}

// driverModules are the only third-party modules the driving adapter may
// import: its command-line framework. Read-only.
var driverModules = []string{"github.com/spf13/cobra", "github.com/spf13/pflag"}

// sdkForbidden are the modules a program that embeds the SDK must not link:
// the CLI's command-line framework, and Prometheus' client library, whose
// collectors register themselves when a program starts (no package of the
// module links it: the telemetry adapter writes the exposition itself).
// Read-only.
var sdkForbidden = append(slices.Clone(driverModules), "github.com/prometheus")

// sdk is the package of the Go SDK, relative to the module.
const sdk = "pkg/ledgerdbsdk"

// isStd reports whether imp is a standard library package: its first path
// element has no dot.
func isStd(imp string) bool {
	first, _, _ := strings.Cut(imp, "/")
	return !strings.Contains(first, ".")
}

// rootEdges are the only imports allowed between composition roots: the CLI
// entry hands internal/wire to the CLI; internal/wire and the SDK build their
// use cases with the constructors of internal/wire/core; the binary calls
// the CLI entry. The SDK may not import internal/wire itself: that package
// links the CLI and cobra, which every program embedding the SDK would then
// carry (TestSDKLinksNeitherCobraNorPrometheus checks the whole graph). The
// table is about roots only: a root imports any adapter and any use case, so
// the SDK names the git store and the sidecar it configures itself, with no
// alias of them in internal/wire/core. Read-only.
var rootEdges = map[[2]string]bool{
	{"pkg/ledgerdb", "internal/wire"}:         true,
	{"internal/wire", "internal/wire/core"}:   true,
	{"pkg/ledgerdbsdk", "internal/wire/core"}: true,
	{"cmd/ledgerdb", "pkg/ledgerdb"}:          true,
}

// testHelpers is the directory of the packages that only tests import
// (internal/testutil and every package below it). No package of a ring may
// import one: production code would then link code written for tests.
const testHelpers = "internal/testutil"

// cliLeaf is the only leaf package the CLI may import: the version stamped
// at link time, which `ledgerdb version` and --version print.
const cliLeaf = "internal/buildinfo"

// cliRoots are the only composition roots that may import the CLI: the one
// that implements its dependencies, and the entry that hands them to it. The
// SDK and the constructors it shares with the CLI's root (internal/wire/core)
// may not: the CLI links cobra, which no program that embeds the SDK may
// carry, and an import of the CLI would be the shortest way to it. Each
// entry is that package alone, not the packages below it. Read-only.
var cliRoots = []string{"internal/wire", "pkg/ledgerdb"}

// violation returns why pkg (in ring from) may not import imp, or "" when it
// may. imp is a full import path; pkg is relative to the module.
//
// Time: O(n) | Space: O(1), where n is the length of the longest table above.
func violation(pkg string, from ring, imp string) string {
	own := strings.HasPrefix(imp, module)
	rel := strings.TrimPrefix(imp, module)
	to := ringOf(rel)
	if own && hasPrefixIn(rel, []string{testHelpers}) {
		return "production code imports no test helper"
	}
	switch from {
	case domain:
		switch {
		case own:
			return "the domain imports nothing of this module"
		case !isStd(imp):
			return "the domain imports no other module"
		case isIO(imp):
			return "the domain does no I/O"
		}
	case usecase:
		switch {
		case own && to != domain && to != usecase:
			return "a use case imports only the domain and other use cases"
		case !own && !isStd(imp):
			return "a use case imports no other module"
		case isIO(imp):
			return "a use case does I/O only through its ports"
		}
	case adapter:
		if own && (to == driver || to == root) {
			return "an adapter imports neither the CLI nor a composition root"
		}
	case driver:
		switch {
		case own && to == leaf && rel != cliLeaf:
			return "the CLI imports no leaf package but " + cliLeaf
		case own && to != domain && to != usecase && to != leaf:
			return "the CLI names no adapter and no composition root"
		case !own && !isStd(imp) && !hasPrefixIn(imp, driverModules):
			return "the CLI imports no module but its command-line framework"
		case imp == "database/sql":
			return "the CLI opens no database"
		}
	case root:
		switch {
		case own && to == root && !rootEdges[[2]string{pkg, rel}]:
			return "composition roots do not import each other"
		case own && to == driver && !slices.Contains(cliRoots, pkg):
			return "only the CLI's own roots import the CLI"
		}
	case leaf:
		if own {
			return "this package imports nothing of this module"
		}
	}
	return ""
}

// hasPrefixIn reports whether imp is one of mods or a package below one,
// matching whole path elements.
//
// Time: O(m) | Space: O(1), where m is len(mods).
func hasPrefixIn(imp string, mods []string) bool {
	for _, m := range mods {
		if imp == m || strings.HasPrefix(imp, m+"/") {
			return true
		}
	}
	return false
}

// linked returns what pkg links: the import paths of every module package
// it imports, directly or through the first-party packages it reaches,
// sorted, each once. imports maps a first-party package, relative to the
// module, to the import paths of its production files.
//
// Guarantees: the walk follows first-party imports only; what a module
// imports in turn is not in imports and is not followed. A cycle is visited
// once.
//
// Time: O(p·i·log(p·i)) | Space: O(p·i), where p is the number of packages
// pkg reaches and i the number of imports of each.
func linked(imports map[string]map[string]bool, pkg string) []string {
	seen := map[string]bool{pkg: true}
	modules := map[string]bool{}
	queue := []string{pkg}
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		for imp := range imports[next] {
			rel, own := strings.CutPrefix(imp, module)
			switch {
			case own && !seen[rel]:
				seen[rel] = true
				queue = append(queue, rel)
			case !own && !isStd(imp):
				modules[imp] = true
			}
		}
	}
	out := make([]string, 0, len(modules))
	for imp := range modules {
		out = append(out, imp)
	}
	sort.Strings(out)
	return out
}

// sdkViolations returns the module packages pkg links (see linked) that a
// program embedding the SDK must not link (sdkForbidden), sorted.
//
// Time: as linked, plus O(m·s), where m is the number of module packages
// linked and s is len(sdkForbidden).
func sdkViolations(imports map[string]map[string]bool, pkg string) []string {
	var out []string
	for _, imp := range linked(imports, pkg) {
		if hasPrefixIn(imp, sdkForbidden) {
			out = append(out, imp)
		}
	}
	return out
}

// moduleFile is one non-test Go file of the module, parsed: imports only,
// unless its package is in a ring whose selectors are checked
// (selectorViolation), whose files are parsed whole.
type moduleFile struct {
	pkg  string    // its package, relative to the module, slash-separated
	path string    // the file, relative to the module, as messages and positions name it
	file *ast.File // the parse
}

// parseModule parses every non-test Go file of the module, on every
// platform (build constraints are ignored, so a file for another operating
// system cannot hide an import or a call), and returns them with the file
// set of their positions. It fails the test when the module cannot be read
// or a file does not parse.
//
// Why test files are left out: a test may reach across rings, read the
// clock and use the file system to exercise what it tests.
//
// Time: O(b) | Space: O(b), where b is the size of the files parsed; the
// files of the domain and the use cases are parsed whole, the others up to
// their imports.
func parseModule(t *testing.T) (*token.FileSet, []moduleFile) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var files []moduleFile
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		pkg := filepath.ToSlash(filepath.Dir(rel))
		mode := parser.ImportsOnly
		if r := ringOf(pkg); r == domain || r == usecase {
			mode = 0
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		f, err := parser.ParseFile(fset, rel, src, mode)
		if err != nil {
			return err
		}
		files = append(files, moduleFile{pkg: pkg, path: rel, file: f})
		return nil
	})
	if err != nil {
		t.Fatalf("read the module: %v", err)
	}
	return fset, files
}

// importsOf returns the import paths of the production files of every
// package of files, by package.
//
// Time: O(f·i) | Space: O(p·i), where f is the number of files, p the number
// of packages and i the number of imports per file.
func importsOf(t *testing.T, files []moduleFile) map[string]map[string]bool {
	t.Helper()
	imports := map[string]map[string]bool{}
	for _, f := range files {
		if imports[f.pkg] == nil {
			imports[f.pkg] = map[string]bool{}
		}
		for _, spec := range f.file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("%s: import %s: %v", f.path, spec.Path.Value, err)
			}
			imports[f.pkg][imp] = true
		}
	}
	if len(imports) < 30 {
		t.Fatalf("found %d packages: the walk missed the module", len(imports))
	}
	return imports
}

// TestImportsPointInwards reads the imports of every non-test Go file of the
// module and fails on each import that breaks the layering (violation).
//
// Time: O(b + f·i) | Space: O(b + p·i), with b, f, p and i as in parseModule
// and importsOf.
func TestImportsPointInwards(t *testing.T) {
	_, files := parseModule(t)
	var problems []string
	for pkg, imps := range importsOf(t, files) {
		from := ringOf(pkg)
		if from == unchecked {
			continue
		}
		for imp := range imps {
			if why := violation(pkg, from, imp); why != "" {
				problems = append(problems, pkg+" imports "+imp+": "+why)
			}
		}
	}
	sort.Strings(problems)
	for _, p := range problems {
		t.Error(p)
	}
}

// TestInnerRingsCallNoHiddenIO reads every selector expression of the
// production files of the domain and the use cases and fails on each one
// that names a function of forbiddenCalls (selectorViolation): a package
// that is not an I/O package still has functions that resolve a path
// against the working directory, read the clock or wait on it, which the
// import rule cannot see. It fails too on each import of a random source
// (timerViolation); the files of timerFiles alone may wait on a timer and
// draw. A selector names such a function when its left side is the
// name the file gives the import and nothing in the file redeclares that
// name. A dot import of a package of forbiddenCalls is refused too, since
// its functions would then be named without a selector.
//
// Time: O(b) | Space: O(b), where b is the size of the files parsed.
func TestInnerRingsCallNoHiddenIO(t *testing.T) {
	fset, files := parseModule(t)
	checked := 0
	var problems []string
	for _, f := range files {
		from := ringOf(f.pkg)
		if from != domain && from != usecase {
			continue
		}
		checked++
		names := map[string]string{} // the name a file gives an import -> its path
		for _, spec := range f.file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("%s: import %s: %v", f.path, spec.Path.Value, err)
			}
			if why := timerViolation(from, filepath.ToSlash(f.path), imp, ""); why != "" {
				problems = append(problems, fset.Position(spec.Pos()).String()+": import of "+imp+": "+why)
			}
			if _, risky := forbiddenCalls[imp]; !risky {
				continue
			}
			name := imp[strings.LastIndex(imp, "/")+1:]
			if spec.Name != nil {
				name = spec.Name.Name
			}
			if name == "." {
				problems = append(problems, fset.Position(spec.Pos()).String()+": dot import of "+imp+": "+selectorViolation(from, imp, forbiddenCalls[imp][0]))
				continue
			}
			names[name] = imp
		}
		ast.Inspect(f.file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			// A package name is never declared in the file, so its
			// identifier stays unresolved (Obj == nil); a local variable of
			// the same name is resolved and is not the package.
			if x, ok := sel.X.(*ast.Ident); ok && x.Obj == nil {
				imp, name := names[x.Name], sel.Sel.Name
				why := selectorViolation(from, imp, name)
				if imp == "time" && slices.Contains(timers, name) {
					why = timerViolation(from, filepath.ToSlash(f.path), imp, name)
				}
				if why != "" {
					problems = append(problems, fset.Position(sel.Pos()).String()+": "+x.Name+"."+name+": "+why)
				}
			}
			return true
		})
	}
	if checked < 30 {
		t.Fatalf("checked %d files of the domain and the use cases: the walk missed them", checked)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

// TestSDKLinksNeitherCobraNorPrometheus follows the imports of the SDK
// through every first-party package it reaches and fails on each module
// package of sdkForbidden it links: a program that embeds the SDK must not
// carry the CLI's command-line framework, nor Prometheus, whose collectors
// register themselves when the program starts. The import rule alone sees
// only the SDK's own imports (rootEdges keeps it off internal/wire, which
// links both); a package below internal/wire/core that started to import
// one of them would pass it.
//
// Time: O(b + p·i·log(p·i)) | Space: O(b + p·i), with b, p and i as in
// parseModule and linked.
func TestSDKLinksNeitherCobraNorPrometheus(t *testing.T) {
	_, files := parseModule(t)
	imports := importsOf(t, files)
	if len(imports[sdk]) == 0 {
		t.Fatalf("%s has no imports: the walk missed it", sdk)
	}
	if bad := sdkViolations(imports, sdk); len(bad) > 0 {
		t.Errorf("%s links %s: a program that embeds the SDK must link neither cobra nor Prometheus", sdk, strings.Join(bad, ", "))
	}
}

// unlayered are the directories of internal/ whose packages belong to no
// ring on purpose, so TestRingsCoverEveryProductionPackage leaves them out:
// each holds its own package and the packages below it. Read-only.
var unlayered = []string{
	"internal/tools",    // tools run by hand or by the release workflow; nothing links them
	"internal/archtest", // this test; its doc.go only documents it
	testHelpers,         // helpers only tests import (waits, diffs and golden files; and below it fakes, memstore, gittest, backupfix and apirender); violation keeps production code off all of them
}

// TestRingsCoverEveryProductionPackage fails when a package of internal/ or
// pkg/ belongs to no ring and is not one of unlayered: a new package must be
// placed in the layering before it can be checked.
//
// Time: O(p·(r+u)) | Space: O(p), where p is the number of packages, r is
// len(rings) and u is len(unlayered).
func TestRingsCoverEveryProductionPackage(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, top := range []string{"internal", "pkg"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.IsDir() || d.Name() == "testdata" {
				return err
			}
			if !hasProductionGo(path) {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			pkg := filepath.ToSlash(rel)
			if ringOf(pkg) == unchecked && !hasPrefixIn(pkg, unlayered) {
				t.Errorf("%s belongs to no ring of the layering", pkg)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// hasProductionGo reports whether dir holds a Go file that is not a test.
//
// Time: O(e) | Space: O(e), where e is the number of entries of dir.
func hasProductionGo(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		n := e.Name()
		if !e.IsDir() && strings.HasSuffix(n, ".go") && !strings.HasSuffix(n, "_test.go") {
			return true
		}
	}
	return false
}

// TestViolationRules checks every rule on cases whose verdict is known, one
// allowed and one refused per rule at least, so that a rule that stopped
// refusing anything (a typo in a prefix, a case that no longer matches)
// fails here instead of letting the layering erode silently: the walks of
// the other tests pass as well when a rule is broken as when the code obeys
// it. The rules are those of the imports (violation), of whole path elements
// (ringOf), of the selectors of the inner rings (selectorViolation) and of
// what the SDK links (sdkViolations, on a graph made up for the purpose).
//
// Time: O(c·n) | Space: O(1), where c is the number of cases and n as in
// violation.
func TestViolationRules(t *testing.T) {
	imports := []struct {
		pkg     string
		imp     string
		refused bool
	}{
		{"internal/domain", "strings", false},
		{"internal/domain", "os", true},
		{"internal/domain", module + "internal/app/doc", true},
		{"internal/domain", "github.com/go-git/go-git/v5", true},
		{"internal/domain", "crypto/rand", true},
		{"internal/domain", "crypto/sha256", false},
		{"internal/app/doc", module + "internal/domain", false},
		{"internal/app/doc", module + "internal/app/chain", false},
		{"internal/app/doc", module + "internal/infra/gitrepo", true},
		{"internal/app/doc", "database/sql", true},
		{"internal/app/doc", "archive/tar", true},
		{"internal/app/doc", "github.com/spf13/cobra", true},
		{"internal/app/doc", "os/user", true},
		{"internal/app/doc", "io/ioutil", true},
		{"internal/app/doc", "crypto/rand", true},
		{"internal/app/doc", "io", false},
		{"internal/app/doc", "path/filepath", false},
		{"internal/app/doc", "osx", false}, // whole elements: not os
		{"internal/app/query", module + "internal/domain", false},
		{"internal/app/query", module + "internal/infra/sqliteindex", true}, // the plan comes through a port
		{"internal/app/query", "database/sql", true},
		{"internal/infra/gitrepo", "github.com/go-git/go-git/v5", false},
		{"internal/infra/gitrepo", module + "internal/app/doc", false},
		{"internal/infra/gitrepo", module + "internal/cli", true},
		{"internal/infra/gitrepo", module + "internal/wire", true},
		{"internal/infra/gitrepo", module + "internal/client", false},         // whole elements: not the CLI
		{"internal/infra/gitrepo", module + "internal/app/repo", false},       // the manifest repair port and its types
		{"internal/infra/sqliteindex", module + "internal/app/query", false},  // the plan rows of the explainer port
		{"internal/infra/sqliteindex", module + "internal/app/doctor", false}, // the sidecar probe
		{"internal/infra/sqliteindex", module + "internal/wire/core", true},   // an adapter names no root
		{"internal/infra/sqliteindex", module + "pkg/ledgerdbsdk", true},      // nor the SDK that reads through it
		{"internal/cli", module + "internal/app/doc", false},
		{"internal/cli", module + "internal/platform", true}, // the logger comes through the Logging family
		{"internal/cli", module + "internal/buildinfo", false},
		{"internal/cli", module + "internal/thirdparty/jsonschema", true},
		{"internal/cli", "github.com/spf13/cobra", false},
		{"internal/cli", module + "internal/app/query", false},
		{"internal/cli", module + "internal/infra/gitrepo", true},
		{"internal/cli", module + "internal/infra/sqliteindex", true},
		{"internal/cli", module + "internal/wire", true},
		{"internal/cli", "github.com/go-git/go-git/v5", true},
		{"internal/cli", "database/sql", true},
		{"internal/client", module + "internal/infra/gitrepo", false}, // whole elements: not in the CLI's ring
		{"pkg/ledgerdb", module + "internal/wire", false},
		{"pkg/ledgerdbx", module + "internal/wire/core", false}, // whole elements: not a composition root
		{"internal/wire", module + "internal/wire/core", false},
		{"internal/wire", module + "internal/infra/sqliteindex", false},
		{"internal/wire/core", module + "internal/infra/sqliteindex", false},
		{"internal/wire/core", module + "internal/wire", true}, // the shared constructors link no CLI
		{"pkg/ledgerdbsdk", module + "internal/wire/core", false},
		{"pkg/ledgerdbsdk", module + "internal/infra/gitrepo", false},     // a root names the adapters it configures
		{"pkg/ledgerdbsdk", module + "internal/infra/sqliteindex", false}, // and the one it reads through
		{"pkg/ledgerdbsdk", module + "internal/app/index", false},
		{"pkg/ledgerdbsdk", module + "internal/wire", true},
		{"pkg/ledgerdbsdk", module + "pkg/ledgerdb", true},
		{"cmd/ledgerdb", module + "pkg/ledgerdb", false},
		{"internal/wire", module + "internal/cli", false},     // the root that implements the CLI's dependencies
		{"pkg/ledgerdb", module + "internal/cli", false},      // the entry that hands them to it
		{"pkg/ledgerdbsdk", module + "internal/cli", true},    // the SDK links no CLI
		{"internal/wire/core", module + "internal/cli", true}, // nor do the constructors it shares
		{"cmd/ledgerdb", module + "internal/cli", true},       // the binary goes through the entry
		{"internal/wire", module + "internal/platform", false},
		{"internal/buildinfo", module + "internal/domain", true},
		{"internal/app/doc", module + testHelpers + "/apirender", true},
		{"pkg/ledgerdbsdk", module + testHelpers + "/apirender", true},
		{"internal/infra/sqliteindex", module + testHelpers, true},                   // the helpers themselves, and every package below them:
		{"internal/app/doc", module + testHelpers + "/fakes", true},                  // the fakes of the codecs,
		{"internal/app/maintenance", module + testHelpers + "/memstore", true},       // the stream store in memory,
		{"internal/app/dr", module + testHelpers + "/backupfix", true},               // the backup fixtures, from the use case
		{"internal/infra/backupfile", module + testHelpers + "/backupfix", true},     // and from its adapter,
		{"internal/infra/gitrepo/objstore", module + testHelpers + "/gittest", true}, // the git adapter's helpers,
		{"internal/cli", module + testHelpers + "/fakes", true},                      // from the driver,
		{"internal/wire", module + testHelpers + "/fakes", true},                     // from a composition root
		{"cmd/ledgerdb", module + testHelpers, true},                                 // and from the binary
		{"internal/infra/gitrepo", module + "internal/testutilx", false},             // whole elements: not a test helper
	}
	for _, c := range imports {
		why := violation(c.pkg, ringOf(c.pkg), c.imp)
		if (why != "") != c.refused {
			t.Errorf("%s importing %s: violation %q, want refused=%v", c.pkg, c.imp, why, c.refused)
		}
	}

	for pkg, want := range map[string]ring{
		"internal/cli":               driver,
		"internal/cli/sub":           driver,
		"internal/client":            unchecked,
		"internal/infrastructure":    unchecked,
		"internal/domainx":           unchecked,
		"internal/app/doc":           usecase,
		"internal/app/query":         usecase,
		"internal/infra/sqliteindex": adapter,
		"internal/wire/core":         root,
		"internal/application":       unchecked,
		"pkg/ledgerdb":               root,
		"pkg/ledgerdbx":              unchecked,
		"pkg/ledgerdbsdk":            root,
		"cmd/ledgerdb":               root,
		"cmdx":                       unchecked,
		"internal/thirdparty/x":      leaf,
	} {
		if got := ringOf(pkg); got != want {
			t.Errorf("ringOf(%q) = %d, want %d", pkg, got, want)
		}
	}

	selectors := []struct {
		pkg, imp, sel string
		refused       bool
	}{
		{"internal/app/doc", "path/filepath", "Abs", true},
		{"internal/app/doc", "path/filepath", "Glob", true},
		{"internal/app/doc", "path/filepath", "Walk", true},
		{"internal/app/doc", "path/filepath", "WalkDir", true},
		{"internal/app/doc", "path/filepath", "Join", false},
		{"internal/app/doc", "path/filepath", "Base", false},
		{"internal/domain", "time", "Now", true},
		{"internal/domain", "time", "Since", true},
		{"internal/app/index", "time", "Until", true},
		{"internal/app/index", "time", "Duration", false},
		{"internal/app/index", "time", "Unix", false},
		{"internal/app/index", "time", "NewTimer", true},
		{"internal/app/index", "time", "NewTicker", true},
		{"internal/app/index", "time", "After", true},
		{"internal/app/index", "time", "AfterFunc", true},
		{"internal/app/remote", "time", "Sleep", true},
		{"internal/domain", "time", "Tick", true},
		{"internal/app/index", "time", "Timer", false}, // the type alone waits on nothing
		{"internal/infra/gitrepo", "time", "NewTimer", false},
		{"internal/cli", "time", "Sleep", false},
		{"internal/app/doc", "strings", "Abs", false},
		{"internal/infra/gitrepo", "path/filepath", "Abs", false},
		{"internal/cli", "time", "Now", false},
		{"pkg/ledgerdbsdk", "path/filepath", "Abs", false},
	}
	for _, c := range selectors {
		why := selectorViolation(ringOf(c.pkg), c.imp, c.sel)
		if (why != "") != c.refused {
			t.Errorf("%s naming %s.%s: violation %q, want refused=%v", c.pkg, c.imp, c.sel, why, c.refused)
		}
	}

	timed := []struct {
		path, imp, sel string
		refused        bool
	}{
		{"internal/app/index/watch.go", "math/rand/v2", "", true},
		{"internal/app/remote/service.go", "math/rand", "", true},
		{"internal/domain/backoff.go", "math/rand/v2", "", true},
		{"internal/app/index/watch.go", "time", "NewTimer", true},
		{"internal/app/index/watch.go", "time", "Now", false},     // the clock's rule is selectorViolation's, for every file
		{"internal/app/index/watch.go", "math/random", "", false}, // whole elements: not math/rand
		{"internal/app/chain/sleeper.go", "math/rand/v2", "", false},
		{"internal/app/chain/sleeper.go", "time", "NewTimer", false},
		{"internal/app/chain/chain.go", "time", "NewTimer", true}, // the file is allowed, not its package
		{"internal/infra/gitrepo/tx_store.go", "math/rand/v2", "", false},
		{"internal/cli/cmd_serve.go", "time", "NewTimer", false},
	}
	for _, c := range timed {
		why := timerViolation(ringOf(filepath.ToSlash(filepath.Dir(c.path))), c.path, c.imp, c.sel)
		if (why != "") != c.refused {
			t.Errorf("%s naming %s %s: violation %q, want refused=%v", c.path, c.imp, c.sel, why, c.refused)
		}
	}
	for path, reason := range timerFiles {
		if r := ringOf(filepath.ToSlash(filepath.Dir(path))); (r != domain && r != usecase) || reason == "" {
			t.Errorf("timerFiles allows %s, which is no file of the inner rings or has no reason", path)
		}
	}

	graph := map[string]map[string]bool{
		"pkg/ledgerdbsdk":    {module + "internal/wire/core": true, "context": true},
		"internal/wire/core": {module + "internal/infra/a": true, "github.com/go-git/go-git/v5": true},
		"internal/infra/a":   {module + "internal/wire/core": true, "modernc.org/sqlite": true},
		"internal/wire":      {"github.com/spf13/cobra": true, "github.com/prometheus/client_golang/prometheus": true},
	}
	if bad := sdkViolations(graph, sdk); len(bad) != 0 {
		t.Errorf("sdkViolations of a clean graph = %v, want none", bad)
	}
	graph["internal/infra/a"]["github.com/prometheus/client_golang/prometheus"] = true
	graph["internal/infra/a"]["github.com/spf13/pflag"] = true
	want := []string{"github.com/prometheus/client_golang/prometheus", "github.com/spf13/pflag"}
	if bad := sdkViolations(graph, sdk); !slices.Equal(bad, want) {
		t.Errorf("sdkViolations of a package below the SDK that links them = %v, want %v", bad, want)
	}
}
