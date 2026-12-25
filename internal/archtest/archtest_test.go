package archtest

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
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

// rings maps package path prefixes (relative to the module) to their ring;
// the longest matching prefix wins. Read-only.
var rings = []struct {
	prefix string
	ring   ring
}{
	{"internal/domain", domain},
	{"internal/app/", usecase},
	{"internal/infra", adapter},
	{"internal/platform", adapter},
	{"internal/cli", driver},
	{"internal/wire", root},
	{"pkg/ledgerdb", root},
	{"pkg/ledgerdbsdk", root},
	{"cmd/", root},
	{"internal/buildinfo", leaf},
	{"internal/thirdparty/", leaf},
}

// ringOf returns the ring of a package path relative to the module.
//
// Time: O(r) | Space: O(1), where r is len(rings).
func ringOf(pkg string) ring {
	best, found := 0, unchecked
	for _, r := range rings {
		if (pkg == strings.TrimSuffix(r.prefix, "/") || strings.HasPrefix(pkg, r.prefix)) && len(r.prefix) > best {
			best, found = len(r.prefix), r.ring
		}
	}
	return found
}

// ioPackages are the standard library packages that reach the operating
// system, the network or a database. The domain and the use cases do I/O only
// through ports, so they may import none of them. Read-only.
var ioPackages = []string{
	"os", "os/exec", "os/signal", "syscall", "io/fs", "net", "database/sql",
	"archive/", "compress/",
}

// isIO reports whether imp is one of ioPackages or below one of them.
//
// Time: O(n) | Space: O(1), where n is len(ioPackages).
func isIO(imp string) bool {
	for _, p := range ioPackages {
		if imp == strings.TrimSuffix(p, "/") || strings.HasPrefix(imp, strings.TrimSuffix(p, "/")+"/") {
			return true
		}
	}
	return false
}

// driverModules are the only third-party modules the driving adapter may
// import: its command-line framework. Read-only.
var driverModules = []string{"github.com/spf13/cobra", "github.com/spf13/pflag"}

// isStd reports whether imp is a standard library package: its first path
// element has no dot.
func isStd(imp string) bool {
	first, _, _ := strings.Cut(imp, "/")
	return !strings.Contains(first, ".")
}

// rootEdges are the only imports allowed between composition roots: the CLI
// entry hands internal/wire to the CLI; internal/wire and the SDK build their
// use cases and adapters with the constructors of internal/wire/core; the
// binary calls the CLI entry. The SDK may not import internal/wire itself:
// that package links the CLI, cobra and Prometheus, which every program
// embedding the SDK would then carry. Read-only.
var rootEdges = map[[2]string]bool{
	{"pkg/ledgerdb", "internal/wire"}:         true,
	{"internal/wire", "internal/wire/core"}:   true,
	{"pkg/ledgerdbsdk", "internal/wire/core"}: true,
	{"cmd/ledgerdb", "pkg/ledgerdb"}:          true,
}

// testHelpers is the directory of the packages that only tests import
// (internal/testutil). No package of a ring may import one: production code
// would then link code written for tests.
const testHelpers = "internal/testutil"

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
		case own && to != domain && to != usecase && to != leaf && rel != "internal/platform":
			return "the CLI names no adapter and no composition root"
		case !own && !isStd(imp) && !hasPrefixIn(imp, driverModules):
			return "the CLI imports no module but its command-line framework"
		case imp == "database/sql":
			return "the CLI opens no database"
		}
	case root:
		if own && to == root && !rootEdges[[2]string{pkg, rel}] {
			return "composition roots do not import each other"
		}
	case leaf:
		if own {
			return "this package imports nothing of this module"
		}
	}
	return ""
}

// hasPrefixIn reports whether imp is one of mods or a package below one.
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

// TestImportsPointInwards reads the imports of every non-test Go file of the
// module (on every platform: build constraints are ignored, so a file for
// another operating system cannot hide an import) and fails on each import
// that breaks the layering. Test files are left out: a test may reach across
// rings to exercise what it tests.
//
// Time: O(f·i) | Space: O(p·i), where f is the number of Go files, p the
// number of packages and i the number of imports per file.
func TestImportsPointInwards(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	imports := map[string]map[string]bool{} // package -> its imports
	fset := token.NewFileSet()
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
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		dir, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		pkg := filepath.ToSlash(dir)
		if imports[pkg] == nil {
			imports[pkg] = map[string]bool{}
		}
		for _, spec := range f.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			imports[pkg][imp] = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the module: %v", err)
	}
	if len(imports) < 30 {
		t.Fatalf("found %d packages under %s: the walk missed the module", len(imports), root)
	}

	var problems []string
	for pkg, imps := range imports {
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

// unlayered are the directories of internal/ whose packages belong to no
// ring on purpose, so TestRingsCoverEveryProductionPackage leaves them out:
// each holds its own package and the packages below it. Read-only.
var unlayered = []string{
	"internal/tools",    // tools run by hand or by the release workflow; nothing links them
	"internal/archtest", // this test; its doc.go only documents it
	testHelpers,         // helpers only tests import (apirender renders the exported API for the golden tests of pkg/ledgerdb and pkg/ledgerdbsdk); violation keeps production code off them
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

// TestViolationRules checks the rules of violation on imports whose verdict
// is known, one allowed and one refused per rule at least, so that a rule
// that stopped refusing anything (a typo in a prefix, a case that no longer
// matches) fails here instead of letting the layering erode silently: the
// walk of TestImportsPointInwards passes as well when a rule is broken as
// when the code obeys it.
//
// Time: O(c·n) | Space: O(1), where c is the number of cases and n as in
// violation.
func TestViolationRules(t *testing.T) {
	cases := []struct {
		pkg     string
		imp     string
		refused bool
	}{
		{"internal/domain", "strings", false},
		{"internal/domain", "os", true},
		{"internal/domain", module + "internal/app/doc", true},
		{"internal/domain", "github.com/go-git/go-git/v5", true},
		{"internal/app/doc", module + "internal/domain", false},
		{"internal/app/doc", module + "internal/app/chain", false},
		{"internal/app/doc", module + "internal/infra/gitrepo", true},
		{"internal/app/doc", "database/sql", true},
		{"internal/app/doc", "archive/tar", true},
		{"internal/app/doc", "github.com/spf13/cobra", true},
		{"internal/infra/gitrepo", "github.com/go-git/go-git/v5", false},
		{"internal/infra/gitrepo", module + "internal/app/doc", false},
		{"internal/infra/gitrepo", module + "internal/cli", true},
		{"internal/infra/gitrepo", module + "internal/wire", true},
		{"internal/cli", module + "internal/app/doc", false},
		{"internal/cli", module + "internal/platform", false},
		{"internal/cli", module + "internal/buildinfo", false},
		{"internal/cli", "github.com/spf13/cobra", false},
		{"internal/cli", module + "internal/infra/gitrepo", true},
		{"internal/cli", module + "internal/wire", true},
		{"internal/cli", "github.com/go-git/go-git/v5", true},
		{"internal/cli", "database/sql", true},
		{"pkg/ledgerdb", module + "internal/wire", false},
		{"internal/wire", module + "internal/wire/core", false},
		{"pkg/ledgerdbsdk", module + "internal/wire/core", false},
		{"pkg/ledgerdbsdk", module + "internal/wire", true},
		{"pkg/ledgerdbsdk", module + "pkg/ledgerdb", true},
		{"cmd/ledgerdb", module + "pkg/ledgerdb", false},
		{"internal/buildinfo", module + "internal/domain", true},
		{"internal/app/doc", module + testHelpers + "/apirender", true},
		{"pkg/ledgerdbsdk", module + testHelpers + "/apirender", true},
	}
	for _, c := range cases {
		why := violation(c.pkg, ringOf(c.pkg), c.imp)
		if (why != "") != c.refused {
			t.Errorf("%s importing %s: violation %q, want refused=%v", c.pkg, c.imp, why, c.refused)
		}
	}
}
