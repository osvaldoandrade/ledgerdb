package cli

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// unclassedSentinels lists the exported sentinels of the use cases and of
// the domain that errorClasses does not name, on purpose, each with the
// reason it needs no class: by its package below internal/ and its name.
// An error that matches one of them and nothing the table names is reported
// as the default says, an internal error (exit 1).
//
// TestEverySentinelIsClassedOnPurpose requires every exported Err* variable
// of internal/app and internal/domain to be in the table or here, so a
// sentinel somebody adds exits 1 by a decision, not by omission. Read-only.
var unclassedSentinels = map[string]string{
	// A stream that is damaged, met by a command that reads one document.
	// These are faults (exit 1): no mistake of the caller, and nothing a
	// second run settles. The checks that look for damage (integrity
	// verify, backup verify, restore) report it as issues and as
	// drapp.ErrIntegrityFailed, which has its class.
	"app/chain.ErrDecode":        "a stored transaction that does not decode: damaged data, a fault",
	"app/chain.ErrInvalidTx":     "a stored transaction that decodes but is not valid: damaged data, a fault",
	"app/chain.ErrDuplicateHash": "two stored transactions with one hash: damaged data, a fault",
	"app/chain.ErrCycle":         "a parent link that comes back to its transaction: damaged or forged data, a fault",
	"app/chain.ErrMissingTx":     "a parent link to a transaction the stream does not hold: damaged data, a fault",
	"app/chain.ErrNoTxs":         "a stream whose HEAD names no transaction: damaged data, a fault",
	"domain.ErrHeadTxMissing": "a HEAD file that names no transaction file of its stream: damaged data, a fault; " +
		"a read of the document answers domain.ErrDocNotFound for it, which has its class",
	"app/doc.ErrPatchUnsupported": "a stored chain that links but cannot be replayed: damaged data, a fault, " +
		"and not the mistake its twin of the index sync is (indexapp.ErrPatchUnsupported, exit 2)",

	// Never returned to a command: a use case answers them itself.
	"app/chain.ErrStreamNotFound":   "the document use cases return domain.ErrDocNotFound for it, and the checks an issue",
	"app/chain.ErrPatchAfterDelete": "the document use cases return docapp.ErrDocDeleted for it",
	"app/chain.ErrPatchWithoutBase": "the document use cases return docapp.ErrPatchUnsupported for it, the cause as text",
	"app/chain.ErrMergeWithoutBase": "the document use cases return docapp.ErrPatchUnsupported for it, the cause as text",
	"app/remote.ErrPushRejected":    "a sync answers it with another pass and then domain.ErrRemoteChanged, a push with domain.ErrSyncConflict",
	"app/remote.ErrMainMoved":       "always joined to the lost swap, which matches domain.ErrRefChanged and gets its class",
	"app/integrity.ErrConflictingOptions": "integrity verify matches it itself and words the mistake for its flags, " +
		"as a validation error (exit 2)",

	// What no composition root can produce: a port left out, or an answer
	// only the stores of the tests give.
	"app/chain.ErrPatcherRequired":            "no composition root replays without a patcher",
	"app/chain.ErrWalkUnsupported":            "no production store refuses to walk a stream",
	"app/index.ErrFetchUnavailable":           "no composition root builds an index sync without a fetcher",
	"app/integrity.ErrIncrementalUnsupported": "the git store selects the changed streams and keeps the verified refs",

	// What no command can meet: a use case only the Go SDK drives.
	"app/query.ErrMissingOrderBy": "the paging of the Go SDK refuses a query without ORDER BY with it; no command pages a query",

	// A fault of a run, with no better class.
	"app/index.ErrStateUnavailable": "a state sync falls back to history on it; it is returned only when the state tree " +
		"went missing after the sync began, a fault",
}

// parseGo parses the Go file at name, and fails the test when it does not
// parse.
func parseGo(t *testing.T, name string) *ast.File {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return file
}

// classedSentinels returns the sentinels of internal/app and internal/domain
// that errorClasses names, each as "<package below internal/>.<name>",
// read from the source of errors.go: the table holds addresses, which say
// nothing of the names behind them.
//
// Time: O(n) | Space: O(s), where n is the size of errors.go and s the
// number of sentinels of the table.
func classedSentinels(t *testing.T) map[string]bool {
	t.Helper()
	file := parseGo(t, "errors.go")
	packages := map[string]string{} // the name a package is imported by → its path below internal/
	for _, spec := range file.Imports {
		full, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		_, below, internal := strings.Cut(full, "/internal/")
		if !internal {
			continue
		}
		name := path.Base(full)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		packages[name] = below
	}
	classed := map[string]bool{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			table := spec.(*ast.ValueSpec)
			if len(table.Names) != 1 || table.Names[0].Name != "errorClasses" {
				continue
			}
			ast.Inspect(table, func(n ast.Node) bool {
				address, ok := n.(*ast.UnaryExpr)
				if !ok || address.Op != token.AND {
					return true
				}
				if sel, ok := address.X.(*ast.SelectorExpr); ok {
					if pkg, ok := sel.X.(*ast.Ident); ok && packages[pkg.Name] != "" {
						classed[packages[pkg.Name]+"."+sel.Sel.Name] = true
					}
				}
				return true
			})
		}
	}
	return classed
}

// declaredSentinels returns every exported package-level variable named
// Err* that the non-test files of internal/app and internal/domain declare,
// each as "<package below internal/>.<name>".
//
// Time: O(n) | Space: O(s), where n is the size of the source of the two
// trees and s the number of sentinels.
func declaredSentinels(t *testing.T) map[string]bool {
	t.Helper()
	internal := ".." // the tests of a package run in its directory
	declared := map[string]bool{}
	for _, tree := range []string{"app", "domain"} {
		err := filepath.WalkDir(filepath.Join(internal, tree), func(name string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return err
			}
			below, err := filepath.Rel(internal, filepath.Dir(name))
			if err != nil {
				return err
			}
			for _, decl := range parseGo(t, name).Decls {
				gen, ok := decl.(*ast.GenDecl)
				if !ok || gen.Tok != token.VAR {
					continue
				}
				for _, spec := range gen.Specs {
					for _, ident := range spec.(*ast.ValueSpec).Names {
						if ident.IsExported() && strings.HasPrefix(ident.Name, "Err") {
							declared[filepath.ToSlash(below)+"."+ident.Name] = true
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return declared
}

// TestEverySentinelIsClassedOnPurpose checks that the exit code of every
// sentinel of the use cases and of the domain is a decision: each exported
// Err* variable of internal/app and internal/domain is named by a class of
// errorClasses, or listed in unclassedSentinels with the reason it needs
// none, and never both. Before, a sentinel nobody added to the table was an
// internal error (exit 1) by default, and nothing said whether that was
// meant: docapp.ErrPatchUnsupported was one, next to its twin of the index
// sync, which the table names.
//
// It reads the source (go/parser), the sentinels where they are declared
// and the table in errors.go, so a sentinel added in any use case fails
// here until somebody classes it.
func TestEverySentinelIsClassedOnPurpose(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat(filepath.Join("..", "domain")); err != nil {
		t.Fatalf("internal/domain not found from the directory of the test: %v", err)
	}
	classed, declared := classedSentinels(t), declaredSentinels(t)
	if len(declared) < 60 || len(classed) < 60 {
		t.Fatalf("found %d sentinels declared and %d in the table: the walk missed them", len(declared), len(classed))
	}
	for name := range declared {
		reason, listed := unclassedSentinels[name]
		switch {
		case classed[name] && listed:
			t.Errorf("%s is in errorClasses and in unclassedSentinels: it has a class, so it leaves the list", name)
		case !classed[name] && !listed:
			t.Errorf("%s is neither in errorClasses (errors.go) nor in unclassedSentinels (sentinels_test.go): "+
				"give it the class its failure has, or list it with the reason it needs none; until then it exits %d by default", name, ExitInternal)
		case listed && strings.TrimSpace(reason) == "":
			t.Errorf("%s is in unclassedSentinels without a reason", name)
		}
	}
	for name := range unclassedSentinels {
		if !declared[name] {
			t.Errorf("unclassedSentinels lists %s, which internal/app and internal/domain do not declare", name)
		}
	}
	for name := range classed {
		if !declared[name] {
			t.Errorf("errorClasses names %s, which the walk of internal/app and internal/domain did not find", name)
		}
	}
}
