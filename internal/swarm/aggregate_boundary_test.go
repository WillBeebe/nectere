package swarm

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

func TestLiveSwarmRetainsOnlyScopedOwners(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "engine.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	ast.Inspect(f, func(node ast.Node) bool {
		spec, ok := node.(*ast.TypeSpec)
		if !ok || spec.Name.Name != "liveSwarm" {
			return true
		}
		found = true
		st, ok := spec.Type.(*ast.StructType)
		if !ok {
			t.Fatal("liveSwarm aggregate must remain a concrete owner")
		}
		for _, field := range st.Fields.List {
			ast.Inspect(field.Type, func(node ast.Node) bool {
				if ident, ok := node.(*ast.Ident); ok && (ident.Name == "Manager" || ident.Name == "SwarmSnapshot") {
					t.Errorf("liveSwarm retains %s, which bypasses its scoped owners", ident.Name)
				}
				return true
			})
		}
		return false
	})
	if !found {
		t.Fatal("liveSwarm owner declaration not found")
	}
}

func TestRecordsOwnedOnlyByAggregate(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), ".go") || strings.HasSuffix(file.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			if !ok || (selector.Sel.Name != "Attention" && selector.Sel.Name != "Accords" && selector.Sel.Name != "AccordOrder" && selector.Sel.Name != "Tasks" && selector.Sel.Name != "TaskOrder" && selector.Sel.Name != "Members") {
				return true
			}
			if owner, ok := selector.X.(*ast.SelectorExpr); ok && owner.Sel.Name == "state" {
				t.Errorf("%s accesses canonical %s through live DTO; use aggregate commands/detached projections", file.Name(), selector.Sel.Name)
			}
			return true
		})
	}
}
