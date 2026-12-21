// Package frontier extracts independent review questions from the damaged Go
// declarations. Only worker-visible input is used to build the graph.
package frontier

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

// Build samples sites in source order, spread across the complete snippet.
// Both arms receive the same graph before applying their own reader limit.
// A signal is a distinct identifier spelling, operator or literal referenced by
// the site. Equal spellings share an upstream node within a repair. This is
// lexical overlap, not a claim about runtime data flow.
func Build(broken, brief string, width int) ([]cogitamus.Branch, map[string]string, error) {
	if (width != 6 && width != 12) || strings.TrimSpace(brief) == "" {
		return nil, nil, errors.New("expected a repair brief and 6 or 12 review sites")
	}
	files := token.NewFileSet()
	f, err := parser.ParseFile(files, "repair.go", "package repair\n"+broken, parser.SkipObjectResolution)
	if err != nil {
		return nil, nil, err
	}
	var sites []site
	// Avoid asking twice about the same expression, e.g. an if condition
	// revisited as a binary expression or call.
	seen := map[ast.Node]bool{}
	ast.Inspect(f, func(node ast.Node) bool {
		s := review(node)
		if s.node != nil && !seen[s.node] {
			seen[s.node] = true
			sites = append(sites, s)
		}
		return true
	})
	if len(sites) < width {
		return nil, nil, fmt.Errorf("only %d review sites for width %d", len(sites), width)
	}
	// Nested expressions can start before the containing statement's
	// condition (for example the initializer of an if).
	slices.SortStableFunc(sites, func(a, b site) int { return int(a.node.Pos() - b.node.Pos()) })
	branches := make([]cogitamus.Branch, width)
	hints := make(map[string]string, width)
	for i := range width {
		s := sites[i*(len(sites)-1)/(width-1)]
		line := files.PositionFor(s.node.Pos(), false).Line - 1
		name := fmt.Sprintf("review_%02d", i+1)
		deps := signals(s.node)
		if len(deps) == 0 {
			return nil, nil, fmt.Errorf("no evidence for %s", name)
		}
		branches[i] = cogitamus.Branch{Name: name, Neighbors: deps}
		var code bytes.Buffer
		if err := format.Node(&code, token.NewFileSet(), s.node); err != nil {
			return nil, nil, err
		}
		excerpt := strings.NewReplacer("\n", " ", "\t", " ").Replace(code.String())
		if len(excerpt) > 58 {
			excerpt = excerpt[:55]
			for !utf8.ValidString(excerpt) {
				excerpt = excerpt[:len(excerpt)-1]
			}
			excerpt += "..."
		}
		hints[name] = fmt.Sprintf("Line %d, %s. %s", line, excerpt, s.check)
	}
	return branches, hints, nil
}

type site struct {
	node  ast.Node
	check string
}

func review(node ast.Node) site {
	switch n := node.(type) {
	case *ast.AssignStmt:
		return site{n, "Trace the new value and check which previous values must survive."}
	case *ast.IfStmt:
		return site{n.Cond, "Test inputs on both sides of this guard against the brief."}
	case *ast.ReturnStmt:
		if len(n.Results) > 0 {
			return site{n, "Check every result for the path that reaches this exit."}
		}
	case *ast.RangeStmt:
		return site{n.X, "Trace empty and multi-element inputs through this loop."}
	case *ast.ForStmt:
		if n.Cond != nil {
			return site{n.Cond, "Check the first and last iteration and how this loop terminates."}
		}
	case *ast.CaseClause:
		if len(n.List) > 0 {
			return site{n.List[0], "Verify this case and the nearest input that should skip it."}
		}
	case *ast.CallExpr:
		return site{n, "Check argument order and the result for an edge case."}
	case *ast.IndexExpr:
		return site{n, "Check what guarantees this key or index and its value."}
	case *ast.SliceExpr:
		return site{n, "Check both endpoints and whether the cut drops required data."}
	case *ast.BinaryExpr:
		if n.Op == token.LAND || n.Op == token.LOR {
			return site{n, "Try inputs where only one side holds and check short-circuiting."}
		}
		switch n.Op {
		case token.EQL, token.NEQ, token.GEQ, token.LEQ, token.GTR, token.LSS:
			return site{n, "Try equal operands and decide whether this comparison should hold."}
		}
		return site{n, "Trace both operands and check the result at a boundary."}
	case *ast.TypeAssertExpr:
		return site{n, "Check the path for unexpected input types."}
	}
	return site{}
}

func signals(site ast.Node) []string {
	var names []string
	ast.Inspect(site, func(node ast.Node) bool {
		if len(names) == cogitamus.MaxNeighbors {
			return false
		}
		var key string
		switch n := node.(type) {
		case *ast.Ident:
			if n.Name != "_" {
				key = n.Name
			}
		case *ast.BasicLit:
			key = n.Value
		case *ast.BinaryExpr:
			key = n.Op.String()
		case *ast.UnaryExpr:
			key = n.Op.String()
		}
		if key != "" && !slices.Contains(names, key) {
			names = append(names, key)
		}
		return true
	})
	return names
}
