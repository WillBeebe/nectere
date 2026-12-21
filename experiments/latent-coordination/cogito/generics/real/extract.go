//go:build ignore

// Read source text from Git blobs supplied by freeze.py. Never walk working files.
package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
)

// Preserve pointers/slices. Unsupported field spellings stay recorded as missing
// from the subset so a withheld field cannot become a negative example.
func spelling(e ast.Expr, pkg string, imports map[string]string, params map[string]bool) string {
	switch x := e.(type) {
	case *ast.Ident:
		if params[x.Name] {
			return ""
		}
		if ast.IsExported(x.Name) {
			return pkg + "." + x.Name
		}
		if slices.Contains(strings.Fields("bool string byte rune error any int int8 int16 int32 int64 uint uint8 uint16 uint32 uint64 uintptr float32 float64 complex64 complex128"), x.Name) {
			return x.Name
		}
	case *ast.SelectorExpr:
		if alias, ok := x.X.(*ast.Ident); ok && imports[alias.Name] != "" && ast.IsExported(x.Sel.Name) {
			return imports[alias.Name] + "." + x.Sel.Name
		}
	case *ast.StarExpr:
		if s := spelling(x.X, pkg, imports, params); s != "" {
			return "*" + s
		}
	case *ast.ArrayType:
		if s := spelling(x.Elt, pkg, imports, params); x.Len == nil && s != "" {
			return "[]" + s
		}
	case *ast.MapType:
		k, v := spelling(x.Key, pkg, imports, params), spelling(x.Value, pkg, imports, params)
		if k != "" && v != "" {
			return "map[" + k + "]" + v
		}
	}
	return ""
}

func main() {
	var src map[string]string
	if err := json.NewDecoder(os.Stdin).Decode(&src); err != nil {
		panic(err)
	}
	out := json.NewEncoder(os.Stdout)
	for filename, body := range src {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, filename, body, parser.SkipObjectResolution)
		if err != nil {
			panic(err)
		}
		if f.Name.Name == "main" {
			continue
		}
		pkg := "github.com/WillBeebe/nectere/v2/" + path.Dir(filename)
		imports := map[string]string{}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				panic(err)
			}
			name := path.Base(p)
			if imp.Name != nil {
				name = imp.Name.Name
			}
			imports[name] = p
		}
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, s := range gd.Specs {
				ts := s.(*ast.TypeSpec)
				st, ok := ts.Type.(*ast.StructType)
				if !ok || !ts.Name.IsExported() || ts.Assign.IsValid() {
					continue
				}
				owner := pkg + "." + ts.Name.Name
				params := map[string]bool{}
				if ts.TypeParams != nil {
					for _, p := range ts.TypeParams.List {
						for _, id := range p.Names {
							params[id.Name] = true
						}
					}
				}
				for _, field := range st.Fields.List {
					for _, name := range field.Names {
						if !name.IsExported() {
							continue
						}
						pos := fset.PositionFor(name.Pos(), false)
						if err := out.Encode([]any{owner, name.Name, spelling(field.Type, pkg, imports, params), filename, pos.Line}); err != nil {
							panic(err)
						}
					}
				}
			}
		}
	}
}
