// Command repocheck compares a checkout with an exported merge base. Growth is
// advisory. Removed or incompatible public Manager methods fail the check.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/importer"
	"go/token"
	"go/types"
	"io"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func main() {
	base := flag.String("base", "", "path to a clean export of the base revision")
	flag.Parse()
	if *base == "" {
		flag.Usage()
		os.Exit(2)
	}
	oldDir, err := filepath.Abs(*base)
	if err != nil {
		log.Fatal(err)
	}
	dir, err := os.Getwd()
	if err != nil {
		log.Fatal(err)
	}
	files, err := exec.Command("git", "ls-files", "-co", "--exclude-standard", "-z").Output()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("### Source files at or above the advisory limit")
	fmt.Println("Changes are relative to the base. Generated files and tests are excluded.")
	for _, name := range bytes.Split(files, []byte{0}) {
		path := string(name)
		if n, ok := activeconv.SourceLines(dir, path); ok && n >= activeconv.SourceLineLimit {
			before, _ := activeconv.SourceLines(oldDir, path)
			fmt.Printf("- %q %d → %d (%+d)\n", path, before, n, n-before)
		}
	}
	old, err := methods(oldDir)
	if err != nil {
		log.Fatal("base: ", err)
	}
	next, err := methods(dir)
	if err != nil {
		log.Fatal("candidate: ", err)
	}
	fmt.Printf("\n### Exported *swarm.Manager methods (%d → %d)\n", len(old), len(next))
	if !compare(os.Stdout, old, next) {
		os.Exit(1)
	}
}

// Use production compiler export data, so build constraints, promoted methods,
// package identity and variadic parameters are part of the comparison.
func methods(dir string) (map[string]string, error) {
	// Resolve the package separately in each checkout. A v1 merge base and a
	// v2 candidate have different module paths even when the API is identical.
	const format = "{{.ImportPath}} {{if not .DepOnly}}root{{else if and .Module .Module.Main}}local{{else}}dep{{end}} {{.Export}}"
	cmd := exec.Command("go", "list", "-mod=readonly", "-deps", "-export", "-f", format, "./internal/swarm")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	exports := map[string]string{}
	local := map[string]bool{}
	var swarmPath string
	for line := range strings.SplitSeq(string(data), "\n") {
		name, rest, _ := strings.Cut(line, " ")
		kind, p, _ := strings.Cut(rest, " ")
		exports[name] = p
		if kind == "root" {
			swarmPath = name
		}
		local[name] = kind == "root" || kind == "local"
	}
	module, ok := strings.CutSuffix(swarmPath, "/internal/swarm")
	if !ok {
		return nil, fmt.Errorf("unexpected swarm package %q", swarmPath)
	}
	im := importer.ForCompiler(token.NewFileSet(), "gc", func(name string) (io.ReadCloser, error) { return os.Open(exports[name]) })
	pkg, err := im.Import(swarmPath)
	if err != nil {
		return nil, err
	}
	manager := pkg.Scope().Lookup("Manager")
	if manager == nil {
		return nil, fmt.Errorf("missing swarm.Manager")
	}
	set := types.NewMethodSet(types.NewPointer(manager.Type()))
	out := map[string]string{}
	for i := 0; i < set.Len(); i++ {
		m := set.At(i)
		if !m.Obj().Exported() {
			continue
		}
		sig := m.Type().(*types.Signature)
		out[m.Obj().Name()] = signature(sig, qualifier(module, local))
	}
	return out, nil
}

// Compare only local types by relative path. A v1 dependency of the v2
// candidate must stay distinct from the candidate's own packages.
func qualifier(module string, local map[string]bool) types.Qualifier {
	return func(p *types.Package) string {
		if local[p.Path()] {
			return "." + strings.TrimPrefix(p.Path(), module)
		}
		return p.Path()
	}
}

func signature(s *types.Signature, qualify types.Qualifier) string {
	// Parameter and result names are not part of call compatibility.
	unnamed := func(t *types.Tuple) *types.Tuple {
		var vs []*types.Var
		for i := 0; i < t.Len(); i++ {
			vs = append(vs, types.NewVar(token.NoPos, nil, "", types.Unalias(t.At(i).Type())))
		}
		return types.NewTuple(vs...)
	}
	return types.TypeString(types.NewSignatureType(nil, nil, nil, unnamed(s.Params()), unnamed(s.Results()), s.Variadic()), qualify)
}

func compare(w io.Writer, old, next map[string]string) bool {
	ok := true
	for _, name := range slices.Sorted(maps.Keys(old)) {
		if next[name] != old[name] {
			fmt.Fprintf(w, "- Removed or changed %s %s → %s\n", name, old[name], next[name])
			ok = false
		}
	}
	for _, name := range slices.Sorted(maps.Keys(next)) {
		if _, exists := old[name]; !exists {
			fmt.Fprintf(w, "- Added %s %s\n", name, next[name])
		}
	}
	return ok
}
