// Command probes appends a second, retrospective test to each frozen case.
// It does not need access to results, trial directories, or submissions.
package main

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
)

const sourceDigest = "0c30f78a377979df1d7b7c387bef5d7f81c42f4bd84e2f17f675f234b81385c5"

//go:embed manifest.gotxt
var manifest []byte

type fixture struct {
	ID      string   `json:"id"`
	Origin  string   `json:"origin"`
	Brief   string   `json:"brief"`
	Broken  string   `json:"broken"`
	Imports []string `json:"imports"`
	Correct string   `json:"correct"`
	Tests   string   `json:"tests"`
}

func appendTests(raw []byte) ([]fixture, error) {
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != sourceDigest {
		return nil, fmt.Errorf("expected sealed adaptive case file")
	}
	var cases []fixture
	if err := json.Unmarshal(raw, &cases); err != nil {
		return nil, err
	}
	set := token.NewFileSet()
	f, err := parser.ParseFile(set, "manifest.gotxt", manifest, 0)
	if err != nil {
		return nil, err
	}
	if len(cases) != 50 || len(f.Decls) != len(cases) {
		return nil, fmt.Errorf("need one test for each of 50 cases")
	}
	for i, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Name.Name != fmt.Sprintf("TestSupplementC%02d", i+1) || cases[i].ID != fmt.Sprintf("c%02d", i+1) {
			return nil, fmt.Errorf("unexpected test at index %d", i)
		}
		start, end := set.Position(fn.Pos()).Offset, set.Position(fn.End()).Offset
		cases[i].Tests += "\n\n" + string(manifest[start:end])
	}
	return cases, nil
}
func run() error {
	if len(os.Args) != 2 {
		return fmt.Errorf("usage: probes <original cases.json>")
	}
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		return err
	}
	cases, err := appendTests(raw)
	if err != nil {
		return err
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	e.SetEscapeHTML(false)
	return e.Encode(cases)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
