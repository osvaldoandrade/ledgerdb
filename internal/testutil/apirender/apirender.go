// Package apirender renders the exported API of a Go package as text, for
// the golden tests that pin the public API of pkg/ledgerdb and
// pkg/ledgerdbsdk (their api_characterization_test.go and
// testdata/exported_api.golden).
//
// It exists for tests only (see package testutil).
//
// Concurrency: Render and Check share no state; any goroutine may call them.
// Why a package and not a _test.go file: Go shares no test helper between
// the tests of two packages, and the two golden tests need the same
// renderer. Why syntax and not types: go/parser and go/ast
// need no build of the package's dependencies, so the golden tests stay fast;
// the price is that an exported variable declared without a type must get
// its type from the caller (Render's varType).
package apirender

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// file is one parsed source file and the packages it imports, keyed by the
// name the file uses for them, so that expr can print a qualifier as the
// import path.
type file struct {
	syntax  *ast.File
	imports map[string]string
}

// apiType is one exported type: its rendered declaration and its rendered
// exported methods, in the order they were found (Render sorts them).
type apiType struct {
	decl    string
	methods []string
}

// Check is the golden test of the exported API of a package: it renders the
// package in the working directory, which go test makes the directory of the
// package under test, and compares the text with the golden file at golden,
// or rewrites that file when update is set. pkg names the package in the
// failure ("pkg/ledgerdb").
//
// Requires: varType as Render takes it; update is the -update flag of the
// calling test, which each package declares itself, because the flag package
// registers a flag once per test binary.
// Guarantees: with update the golden file is written and tb does not fail;
// otherwise the file is only read (see testutil.CheckGolden).
// Errors: it fails tb when the package does not render, when the golden file
// cannot be read or written, and, with the golden path and the lines that
// differ (testutil.Diff), when the API differs from the file.
// Why one helper: the golden tests of pkg/ledgerdb and pkg/ledgerdbsdk
// make the same comparison, so a change to it (the line endings of a
// Windows checkout, the failure text) is made once.
//
// Time: see Render, plus the size of the golden file and, when the API
// differs, the cost of testutil.Diff.
func Check(tb testing.TB, pkg, golden string, update bool, varType func(name string) (string, bool)) {
	tb.Helper()
	got, err := Render(".", varType)
	if err != nil {
		tb.Fatalf("render the exported API: %v", err)
	}
	if want, same := testutil.CheckGolden(tb, golden, got, update); !same {
		tb.Fatalf("the exported API of %s changed (%s):\n%s", pkg, golden, testutil.Diff(want, got, nil))
	}
}

// Render renders the exported API declared by the non-test Go files of dir:
// constants with their values, variables with their static types,
// functions, and types with their exported fields (declaration order, tags
// included) and exported methods. Comments, parameter names, file names and
// the order of declarations are left out, so only a change of the API
// changes the text.
//
// varType returns the static type of an exported variable declared without
// one (`var ErrX = errors.New(...)`), which the syntax alone does not give.
//
// Requires: dir holds the Go files of one package.
// Guarantees: the text starts with "package <name>", then the sorted
// constants, variables and functions, each group after a blank line, then
// every exported type in name order with its sorted methods; methods of a
// type the package does not export are left out.
// Errors: the error of reading dir or of parsing a file, as it is; an error
// when dir holds no Go file or the files of two packages; and one naming
// every exported variable whose type is neither declared nor known to
// varType, so that a gap in the golden file cannot go unnoticed.
//
// Time: O(s + d·log d) | Space: O(s), where s is the size of the package's
// sources and d the number of exported declarations, plus the listing of
// dir (see parse).
func Render(dir string, varType func(name string) (string, bool)) (string, error) { //nolint:funlen,gocognit // test support: one pass over every declaration, a case per kind; the limits are those of the code that ships
	files, pkgName, err := parse(dir)
	if err != nil {
		return "", err
	}

	var consts, vars, funcs, problems []string
	typesByName := map[string]*apiType{}
	typeOf := func(name string) *apiType {
		if typesByName[name] == nil {
			typesByName[name] = &apiType{}
		}
		return typesByName[name]
	}

	for _, src := range files {
		for _, decl := range src.syntax.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				switch d.Tok {
				case token.CONST:
					consts = append(consts, src.constLines(d)...)
				case token.VAR:
					lines, missing := src.varLines(d, varType)
					vars = append(vars, lines...)
					problems = append(problems, missing...)
				case token.TYPE:
					for _, spec := range d.Specs {
						ts := spec.(*ast.TypeSpec)
						if ts.Name.IsExported() {
							typeOf(ts.Name.Name).decl = src.typeDecl(ts)
						}
					}
				}
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					funcs = append(funcs, "func "+d.Name.Name+src.typeParams(d.Type.TypeParams)+src.signature(d.Type))
					continue
				}
				recv, base := src.receiver(d.Recv)
				if ast.IsExported(base) {
					t := typeOf(base)
					t.methods = append(t.methods, "func ("+recv+") "+d.Name.Name+src.signature(d.Type))
				}
			}
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return "", fmt.Errorf("exported variables without a declared type must be listed in the variable table of the API test: %s", strings.Join(problems, ", "))
	}

	var out strings.Builder
	out.WriteString("package " + pkgName + "\n")
	for _, section := range [][]string{consts, vars, funcs} {
		if len(section) == 0 {
			continue
		}
		sort.Strings(section)
		out.WriteString("\n" + strings.Join(section, "\n") + "\n")
	}
	names := make([]string, 0, len(typesByName))
	for name := range typesByName {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t := typesByName[name]
		if t.decl == "" {
			// Methods of a type this package does not declare as exported.
			continue
		}
		out.WriteString("\n" + t.decl + "\n")
		sort.Strings(t.methods)
		for _, method := range t.methods {
			out.WriteString(method + "\n")
		}
	}
	return out.String(), nil
}

// parse parses the non-test Go files of dir in name order and returns them
// with the name of their package.
//
// Errors: the error of reading dir or of parsing a file, as it is; an error
// that names dir when it holds no Go file, and one that names the file and
// both packages when the files declare two.
//
// Time: O(s + e·log e) | Space: O(s + e), where s is the size of the files
// it parses and e the number of entries of dir, which os.ReadDir sorts.
func parse(dir string) ([]*file, string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", err
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)

	fset := token.NewFileSet()
	var files []*file
	pkgName := ""
	for _, name := range names {
		syntax, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, "", err
		}
		if pkgName == "" {
			pkgName = syntax.Name.Name
		}
		if syntax.Name.Name != pkgName {
			return nil, "", fmt.Errorf("%s declares package %s, want %s", name, syntax.Name.Name, pkgName)
		}
		files = append(files, &file{syntax: syntax, imports: importNames(syntax)})
	}
	if len(files) == 0 {
		return nil, "", fmt.Errorf("no Go files in %s", dir)
	}
	return files, pkgName, nil
}

// importNames maps the name a file uses for each import to its path. An
// import without a name is assumed to be named after the last element of
// its path, or the element before it when the last is a major version
// suffix ("v2"). Blank and dot imports name nothing and are left out.
//
// Time: O(i) | Space: O(i), where i is the number of imports of the file.
func importNames(syntax *ast.File) map[string]string {
	imports := map[string]string{}
	for _, spec := range syntax.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		name := path.Base(importPath)
		if len(name) > 1 && name[0] == 'v' && strings.Trim(name[1:], "0123456789") == "" {
			name = path.Base(path.Dir(importPath))
		}
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name != "_" && name != "." {
			imports[name] = importPath
		}
	}
	return imports
}

// constLines renders the exported constants of one declaration. A constant
// that repeats the previous expression (`B` after `A = iota`) is rendered
// with that expression and its own iota, so that inserting a constant
// before it shows as a change of its value.
//
// Time: O(c·n) | Space: O(c·n), where c is the number of constants of the
// declaration and n the size of the longest expression.
func (f *file) constLines(decl *ast.GenDecl) []string {
	var lines []string
	var lastType ast.Expr
	var lastValues []ast.Expr
	for index, spec := range decl.Specs {
		vs := spec.(*ast.ValueSpec)
		if len(vs.Values) > 0 {
			lastType, lastValues = vs.Type, vs.Values
		}
		for i, name := range vs.Names {
			if !name.IsExported() {
				continue
			}
			line := "const " + name.Name
			if lastType != nil {
				line += " " + f.expr(lastType)
			}
			if i < len(lastValues) {
				line += " = " + f.expr(lastValues[i])
				if usesIota(lastValues[i]) {
					line += " // iota == " + strconv.Itoa(index)
				}
			}
			lines = append(lines, line)
		}
	}
	return lines
}

// usesIota reports whether e mentions iota, whose value depends on the
// constant's position in its declaration.
//
// Time: O(n) | Space: O(h), where n is the number of nodes of e and h its
// depth.
func usesIota(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && id.Name == "iota" {
			found = true
		}
		return !found
	})
	return found
}

// varLines renders the exported variables of one declaration with their
// static types: the declared type, or else varType's. It returns, as
// missing, the names whose type is neither declared nor known to varType.
//
// Time: O(v·n) | Space: O(v·n), where v is the number of variables of the
// declaration and n the size of the longest type.
func (f *file) varLines(decl *ast.GenDecl, varType func(string) (string, bool)) (lines, missing []string) {
	for _, spec := range decl.Specs {
		vs := spec.(*ast.ValueSpec)
		for _, name := range vs.Names {
			if !name.IsExported() {
				continue
			}
			typ, known := varType(name.Name)
			if vs.Type != nil {
				typ, known = f.expr(vs.Type), true
			}
			if !known {
				missing = append(missing, name.Name)
				continue
			}
			lines = append(lines, "var "+name.Name+" "+typ)
		}
	}
	return lines, missing
}

// typeDecl renders one exported type. A struct lists its exported fields in
// declaration order, one per line with its tag, and says whether it also
// has unexported fields; an interface lists its methods sorted; an alias
// keeps its "=".
//
// Time: O(n·log n) | Space: O(n), where n is the size of the type's
// declaration.
func (f *file) typeDecl(ts *ast.TypeSpec) string {
	head := "type " + ts.Name.Name + f.typeParams(ts.TypeParams) + " "
	if ts.Assign.IsValid() {
		head += "= "
	}
	switch t := ts.Type.(type) {
	case *ast.StructType:
		lines, unexported := f.structFields(t)
		if unexported {
			lines = append(lines, "// has unexported fields")
		}
		return head + "struct " + block(lines)
	case *ast.InterfaceType:
		lines := f.interfaceMembers(t)
		sort.Strings(lines)
		return head + "interface " + block(lines)
	default:
		return head + f.expr(ts.Type)
	}
}

// block renders lines as the body of a struct or an interface: "{}" when
// there are none, else one indented line each between braces.
//
// Time: O(l) | Space: O(l), where l is the total length of lines.
func block(lines []string) string {
	if len(lines) == 0 {
		return "{}"
	}
	return "{\n\t" + strings.Join(lines, "\n\t") + "\n}"
}

// structFields returns one line per exported field (embedded fields
// included, one line per name of a field list "Rows, Cols int") and whether
// the struct has unexported fields.
//
// Time: O(n) | Space: O(n), where n is the size of the struct's fields.
func (f *file) structFields(t *ast.StructType) (lines []string, unexported bool) {
	for _, field := range t.Fields.List {
		typ := f.expr(field.Type)
		tag := ""
		if field.Tag != nil {
			tag = " " + field.Tag.Value
		}
		if len(field.Names) == 0 {
			if ast.IsExported(baseName(field.Type)) {
				lines = append(lines, typ+tag)
			} else {
				unexported = true
			}
			continue
		}
		for _, name := range field.Names {
			if name.IsExported() {
				lines = append(lines, name.Name+" "+typ+tag)
			} else {
				unexported = true
			}
		}
	}
	return lines, unexported
}

// interfaceMembers returns one line per method of an interface, with its
// signature, and one per embedded interface or type constraint, unsorted.
//
// Time: O(n) | Space: O(n), where n is the size of the interface's members.
func (f *file) interfaceMembers(t *ast.InterfaceType) []string {
	var lines []string
	for _, member := range t.Methods.List {
		if fn, ok := member.Type.(*ast.FuncType); ok && len(member.Names) > 0 {
			for _, name := range member.Names {
				lines = append(lines, name.Name+f.signature(fn))
			}
			continue
		}
		lines = append(lines, f.expr(member.Type))
	}
	return lines
}

// baseName is the type name of an embedded field or of a receiver: T for
// T, *T, pkg.T and T[P]; "" for any other expression.
//
// Time: O(h) | Space: O(h), where h is the depth of e.
func baseName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.StarExpr:
		return baseName(x.X)
	case *ast.ParenExpr:
		return baseName(x.X)
	case *ast.SelectorExpr:
		return x.Sel.Name
	case *ast.IndexExpr:
		return baseName(x.X)
	case *ast.IndexListExpr:
		return baseName(x.X)
	}
	return ""
}

// receiver renders a method receiver without its name ("*Client",
// "Report") and returns the name of its base type, so that Render can file
// the method under that type.
//
// Time: O(n) | Space: O(n), where n is the size of the receiver's type.
func (f *file) receiver(recv *ast.FieldList) (string, string) {
	if len(recv.List) == 0 {
		return "", ""
	}
	typ := recv.List[0].Type
	return f.expr(typ), baseName(typ)
}

// typeParams renders a list of type parameters with their constraints
// ("[K comparable, V any]"), or "" when there is none.
//
// Time: O(n) | Space: O(n), where n is the size of the list.
func (f *file) typeParams(list *ast.FieldList) string {
	if list == nil || len(list.List) == 0 {
		return ""
	}
	var parts []string
	for _, field := range list.List {
		for _, name := range field.Names {
			parts = append(parts, name.Name+" "+f.expr(field.Type))
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// signature renders parameters and results by type only: renaming a
// parameter does not change the API. One result is written bare, several
// in parentheses.
//
// Time: O(n) | Space: O(n), where n is the size of the function type.
func (f *file) signature(fn *ast.FuncType) string {
	out := "(" + strings.Join(f.fieldTypes(fn.Params), ", ") + ")"
	results := f.fieldTypes(fn.Results)
	switch len(results) {
	case 0:
		return out
	case 1:
		return out + " " + results[0]
	default:
		return out + " (" + strings.Join(results, ", ") + ")"
	}
}

// fieldTypes renders the type of each parameter or result of list, once
// per name ("a, b int" gives two), or nil when list is nil.
//
// Time: O(n) | Space: O(n), where n is the size of list.
func (f *file) fieldTypes(list *ast.FieldList) []string {
	if list == nil {
		return nil
	}
	var out []string
	for _, field := range list.List {
		typ := f.expr(field.Type)
		for i := 0; i < max(1, len(field.Names)); i++ {
			out = append(out, typ)
		}
	}
	return out
}

// expr renders a type or constant expression. A package qualifier is
// replaced by the import path, so the text does not depend on the name a
// file gives to an import. An expression of a kind this switch does not
// list is rendered by go/types.
//
// Time: O(n·l) | Space: O(n·l), where n is the number of nodes of e and l
// the length of its text: each level copies the text of the levels below.
func (f *file) expr(e ast.Expr) string { //nolint:funlen // test support: one case per kind of expression of go/ast
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.BasicLit:
		return x.Value
	case *ast.SelectorExpr:
		if id, ok := x.X.(*ast.Ident); ok {
			if importPath, ok := f.imports[id.Name]; ok {
				return importPath + "." + x.Sel.Name
			}
		}
		return f.expr(x.X) + "." + x.Sel.Name
	case *ast.StarExpr:
		return "*" + f.expr(x.X)
	case *ast.ParenExpr:
		return "(" + f.expr(x.X) + ")"
	case *ast.Ellipsis:
		if x.Elt == nil {
			return "..."
		}
		return "..." + f.expr(x.Elt)
	case *ast.ArrayType:
		if x.Len == nil {
			return "[]" + f.expr(x.Elt)
		}
		return "[" + f.expr(x.Len) + "]" + f.expr(x.Elt)
	case *ast.MapType:
		return "map[" + f.expr(x.Key) + "]" + f.expr(x.Value)
	case *ast.ChanType:
		switch x.Dir {
		case ast.SEND:
			return "chan<- " + f.expr(x.Value)
		case ast.RECV:
			return "<-chan " + f.expr(x.Value)
		default:
			return "chan " + f.expr(x.Value)
		}
	case *ast.FuncType:
		return "func" + f.signature(x)
	case *ast.StructType:
		lines, unexported := f.structFields(x)
		if unexported {
			lines = append(lines, "/* unexported fields */")
		}
		return "struct{" + strings.Join(lines, "; ") + "}"
	case *ast.InterfaceType:
		lines := f.interfaceMembers(x)
		sort.Strings(lines)
		return "interface{" + strings.Join(lines, "; ") + "}"
	case *ast.IndexExpr:
		return f.expr(x.X) + "[" + f.expr(x.Index) + "]"
	case *ast.IndexListExpr:
		parts := make([]string, 0, len(x.Indices))
		for _, index := range x.Indices {
			parts = append(parts, f.expr(index))
		}
		return f.expr(x.X) + "[" + strings.Join(parts, ", ") + "]"
	case *ast.UnaryExpr:
		return x.Op.String() + f.expr(x.X)
	case *ast.BinaryExpr:
		return f.expr(x.X) + " " + x.Op.String() + " " + f.expr(x.Y)
	case *ast.CallExpr:
		parts := make([]string, 0, len(x.Args))
		for _, arg := range x.Args {
			parts = append(parts, f.expr(arg))
		}
		return f.expr(x.Fun) + "(" + strings.Join(parts, ", ") + ")"
	default:
		return types.ExprString(e)
	}
}
