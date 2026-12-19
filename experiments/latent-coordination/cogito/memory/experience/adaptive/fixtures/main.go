// Command fixtures reconstructs the sealed case file from the named repository functions.
// Run at the root of memory/experience with go run ./adaptive/fixtures.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
)

type spec struct {
	Name, Brief, Origin               string
	Imports                           []string
	First, Repl1, Second, Repl2, Test string
}
type fixture struct {
	ID      string   `json:"id"`
	Origin  string   `json:"origin"`
	Brief   string   `json:"brief"`
	Broken  string   `json:"broken"`
	Imports []string `json:"imports"`
	Correct string   `json:"correct"`
	Tests   string   `json:"tests"`
}

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func canonical(s string) string {
	b, e := format.Source([]byte(s))
	check(e)
	return strings.TrimSpace(string(b))
}
func build(r spec, i int) fixture {
	p := filepath.Join("../../../../..", r.Origin)
	set := token.NewFileSet()
	file, e := parser.ParseFile(set, p, nil, 0)
	check(e)
	for _, d := range file.Decls {
		f, ok := d.(*ast.FuncDecl)
		if !ok || f.Name.Name != r.Name || f.Recv != nil {
			continue
		}
		var code bytes.Buffer
		check(format.Node(&code, set, f))
		ref := code.String()
		a, b := strings.Replace(ref, r.First, r.Repl1, 1), strings.Replace(ref, r.Second, r.Repl2, 1)
		broken := strings.Replace(a, r.Second, r.Repl2, 1)
		if a == ref || b == ref || broken == a || broken == b || broken == ref {
			panic("mutation drift " + r.Name)
		}
		return fixture{fmt.Sprintf("c%02d", i+1), r.Origin, r.Brief, canonical(broken), r.Imports, ref, canonical("func TestRepair(t *testing.T){" + r.Test + "}")}
	}
	panic("source drift " + r.Name)
}
func main() {
	var entries []spec
	b, e := os.ReadFile("adaptive/fixtures/manifest.json")
	check(e)
	check(json.Unmarshal(b, &entries))
	var prior []byte
	for _, name := range []string{"coding", "rework"} {
		b, e := os.ReadFile(name + "/cases.json")
		check(e)
		prior = append(prior, b...)
	}
	seen := map[string]bool{}
	out := make([]fixture, len(entries))
	for i, r := range entries {
		if seen[r.Name] || bytes.Contains(prior, []byte("func "+r.Name+"(")) {
			panic("overlapping function " + r.Name)
		}
		seen[r.Name] = true
		out[i] = build(r, i)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	check(enc.Encode(out))
}
