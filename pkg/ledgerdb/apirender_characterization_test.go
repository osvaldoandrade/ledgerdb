package ledgerdb

// This file renders the exported API of a package as text, for the golden
// test in api_characterization_test.go. It uses go/parser and go/ast only (no
// type checking), so it needs no build of the package's dependencies.
//
// pkg/ledgerdbsdk holds a copy of this file: a test helper cannot be shared
// between two packages without a non-test package.

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// charAPIFile is one parsed source file and the packages it imports, keyed by
// the name the file uses for them.
type charAPIFile struct {
	syntax  *ast.File
	imports map[string]string
}

// charAPIType is one exported type: its declaration and its exported methods.
type charAPIType struct {
	decl    string
	methods []string
}

var charAPIMajorVersion = regexp.MustCompile(`^v[0-9]+$`)

// charRenderAPI renders the exported API declared by the non-test Go files of
// dir: constants with their values, variables with their static types,
// functions, and types with their exported fields (declaration order, tags
// included) and exported methods. Comments, parameter names, file names and
// the order of declarations are left out, so only a change of the API changes
// the text.
//
// varType returns the static type of an exported variable declared without
// one (`var ErrX = errors.New(...)`), which the syntax alone does not give.
func charRenderAPI(dir string, varType func(name string) (string, bool)) (string, error) {
	files, pkgName, err := charParseAPIFiles(dir)
	if err != nil {
		return "", err
	}

	var consts, vars, funcs, problems []string
	typesByName := map[string]*charAPIType{}
	typeOf := func(name string) *charAPIType {
		if typesByName[name] == nil {
			typesByName[name] = &charAPIType{}
		}
		return typesByName[name]
	}

	for _, file := range files {
		for _, decl := range file.syntax.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				switch d.Tok {
				case token.CONST:
					consts = append(consts, file.constLines(d)...)
				case token.VAR:
					lines, missing := file.varLines(d, varType)
					vars = append(vars, lines...)
					problems = append(problems, missing...)
				case token.TYPE:
					for _, spec := range d.Specs {
						ts := spec.(*ast.TypeSpec)
						if ts.Name.IsExported() {
							typeOf(ts.Name.Name).decl = file.typeDecl(ts)
						}
					}
				}
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					funcs = append(funcs, "func "+d.Name.Name+file.typeParams(d.Type.TypeParams)+file.signature(d.Type))
					continue
				}
				recv, base := file.receiver(d.Recv)
				if ast.IsExported(base) {
					t := typeOf(base)
					t.methods = append(t.methods, "func ("+recv+") "+d.Name.Name+file.signature(d.Type))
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

// charParseAPIFiles parses the non-test Go files of dir in name order.
func charParseAPIFiles(dir string) ([]*charAPIFile, string, error) {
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
	var files []*charAPIFile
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
		files = append(files, &charAPIFile{syntax: syntax, imports: charAPIImports(syntax)})
	}
	if len(files) == 0 {
		return nil, "", fmt.Errorf("no Go files in %s", dir)
	}
	return files, pkgName, nil
}

// charAPIImports maps the name a file uses for each import to its path. An
// import without a name is assumed to be named after the last element of its
// path (the element before a major version suffix).
func charAPIImports(file *ast.File) map[string]string {
	imports := map[string]string{}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		name := path.Base(importPath)
		if charAPIMajorVersion.MatchString(name) {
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
// with that expression and its own iota.
func (f *charAPIFile) constLines(decl *ast.GenDecl) []string {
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
				if charAPIUsesIota(lastValues[i]) {
					line += " // iota == " + strconv.Itoa(index)
				}
			}
			lines = append(lines, line)
		}
	}
	return lines
}

func charAPIUsesIota(e ast.Expr) bool {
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
// static types. It returns the names whose type is neither declared nor known
// to varType.
func (f *charAPIFile) varLines(decl *ast.GenDecl, varType func(string) (string, bool)) (lines, missing []string) {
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
// declaration order, one per line with its tag, and says whether it also has
// unexported fields; an interface lists its methods sorted.
func (f *charAPIFile) typeDecl(ts *ast.TypeSpec) string {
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
		return head + "struct " + charAPIBlock(lines)
	case *ast.InterfaceType:
		lines := f.interfaceMembers(t)
		sort.Strings(lines)
		return head + "interface " + charAPIBlock(lines)
	default:
		return head + f.expr(ts.Type)
	}
}

func charAPIBlock(lines []string) string {
	if len(lines) == 0 {
		return "{}"
	}
	return "{\n\t" + strings.Join(lines, "\n\t") + "\n}"
}

// structFields returns one line per exported field (embedded fields
// included) and whether the struct has unexported fields.
func (f *charAPIFile) structFields(t *ast.StructType) (lines []string, unexported bool) {
	for _, field := range t.Fields.List {
		typ := f.expr(field.Type)
		tag := ""
		if field.Tag != nil {
			tag = " " + field.Tag.Value
		}
		if len(field.Names) == 0 {
			if ast.IsExported(charAPIBaseName(field.Type)) {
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

func (f *charAPIFile) interfaceMembers(t *ast.InterfaceType) []string {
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

// charAPIBaseName is the type name of an embedded field or of a receiver:
// T for T, *T, pkg.T and T[P].
func charAPIBaseName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.StarExpr:
		return charAPIBaseName(x.X)
	case *ast.ParenExpr:
		return charAPIBaseName(x.X)
	case *ast.SelectorExpr:
		return x.Sel.Name
	case *ast.IndexExpr:
		return charAPIBaseName(x.X)
	case *ast.IndexListExpr:
		return charAPIBaseName(x.X)
	}
	return ""
}

// receiver renders a method receiver without its name ("*Client", "Report")
// and returns the name of its base type.
func (f *charAPIFile) receiver(recv *ast.FieldList) (string, string) {
	if len(recv.List) == 0 {
		return "", ""
	}
	typ := recv.List[0].Type
	return f.expr(typ), charAPIBaseName(typ)
}

func (f *charAPIFile) typeParams(list *ast.FieldList) string {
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
// parameter does not change the API.
func (f *charAPIFile) signature(fn *ast.FuncType) string {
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

func (f *charAPIFile) fieldTypes(list *ast.FieldList) []string {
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

// expr renders a type or constant expression. A package qualifier is replaced
// by the import path, so the text does not depend on the name a file gives to
// an import.
func (f *charAPIFile) expr(e ast.Expr) string {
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

// charDiffAPI describes how got differs from want: the first line that
// differs, then the lines only one of them has.
func charDiffAPI(want, got string) string {
	wantLines := strings.Split(want, "\n")
	gotLines := strings.Split(got, "\n")
	var out strings.Builder
	for i := 0; i < max(len(wantLines), len(gotLines)); i++ {
		w, g := "<end of file>", "<end of file>"
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if w != g {
			fmt.Fprintf(&out, "first difference at line %d:\n  golden: %s\n  now:    %s\n", i+1, w, g)
			break
		}
	}
	count := func(lines []string) map[string]int {
		m := map[string]int{}
		for _, line := range lines {
			m[line]++
		}
		return m
	}
	inWant, inGot := count(wantLines), count(gotLines)
	for _, line := range wantLines {
		if inGot[line] < inWant[line] {
			fmt.Fprintf(&out, "- %s\n", line)
			inGot[line]++
		}
	}
	inGot = count(gotLines)
	for _, line := range gotLines {
		if inWant[line] < inGot[line] {
			fmt.Fprintf(&out, "+ %s\n", line)
			inWant[line]++
		}
	}
	return out.String()
}
