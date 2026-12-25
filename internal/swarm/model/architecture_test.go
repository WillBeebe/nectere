package model_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const repositoryModule = "github.com/WillBeebe/nectere/v2"

type ioPolicy int

const (
	ioNone ioPolicy = iota
	ioEnvOrFile
	ioAllowed
)

type packagePolicy struct {
	io      ioPolicy
	allowed map[string]struct{}
}

func makePackagePolicy(io ioPolicy, allowed ...string) packagePolicy {
	set := make(map[string]struct{}, len(allowed))
	for _, dep := range allowed {
		set[dep] = struct{}{}
	}
	return packagePolicy{io: io, allowed: set}
}

// Every extracted production subpackage under internal/swarm,
// internal/lsclient/model, and internal/worktree/model must declare an explicit
// entry here — even if it has zero internal imports. Do not add broad prefix or
// suffix exemptions.
var extractedPackagePolicies = map[string]packagePolicy{
	"lsclient/model":                     makePackagePolicy(ioNone),
	"worktree/model":                     makePackagePolicy(ioNone),
	"swarm/collaboration":                makePackagePolicy(ioAllowed, "swarm/collaboration/boardpolicy", "swarm/model", "swarm/reviewpolicy", "swarm/state", "swarm/state/flatfile", "swarm/views/progress"),
	"swarm/collaboration/boardpolicy":    makePackagePolicy(ioNone, "swarm/model"),
	"swarm/commitment":                   makePackagePolicy(ioAllowed, "swarm/lifecycle", "swarm/model", "swarm/state", "swarm/state/backend"),
	"swarm/commitment/custody":           makePackagePolicy(ioEnvOrFile),
	"swarm/commitment/identity":          makePackagePolicy(ioAllowed),
	"swarm/commitment/proof":             makePackagePolicy(ioAllowed, "swarm/model", "swarm/state", "swarm/state/flatfile"),
	"swarm/commitment/v3":                makePackagePolicy(ioAllowed, "swarm/commitment/identity", "swarm/commitment/proof", "swarm/lifecycle", "swarm/lineage", "swarm/model", "swarm/reviewpolicy", "swarm/state", "telemetry"),
	"swarm/fari5wave4/cascade":           makePackagePolicy(ioNone),
	"swarm/fari5wave4/costprof":          makePackagePolicy(ioNone),
	"swarm/fari5wave4/governance":        makePackagePolicy(ioNone),
	"swarm/fari5wave4/hedge":             makePackagePolicy(ioNone),
	"swarm/fari5wave4/reviewsettle":      makePackagePolicy(ioNone),
	"swarm/fari5wave4/tapercompact":      makePackagePolicy(ioNone),
	"swarm/fari5wave4/taskflow":          makePackagePolicy(ioNone),
	"swarm/fari5wave4/telemetry":         makePackagePolicy(ioNone),
	"swarm/internal/handoffw5":           makePackagePolicy(ioNone),
	"swarm/internal/hostw5":              makePackagePolicy(ioNone),
	"swarm/internal/polw5":               makePackagePolicy(ioNone),
	"swarm/internal/weaverw5":            makePackagePolicy(ioNone),
	"swarm/lifecycle":                    makePackagePolicy(ioNone, "modelguide/policy", "swarm/collaboration/boardpolicy", "swarm/model", "swarm/reviewpolicy", "swarm/state", "swarm/views/progress"),
	"swarm/lineage":                      makePackagePolicy(ioAllowed, "swarm/commitment/proof", "swarm/lifecycle", "swarm/model", "swarm/workspace", "telemetry"),
	"swarm/model":                        makePackagePolicy(ioNone, "modelguide/policy", "faritext", "lsclient/model", "worktree/model"),
	"swarm/modelprofile":                 makePackagePolicy(ioEnvOrFile, "swarm/modelprofile/internal/profw5"),
	"swarm/modelprofile/internal/profw5": makePackagePolicy(ioNone),
	"swarm/obligations":                  makePackagePolicy(ioAllowed, "swarm/model", "swarm/state/backend"),
	"swarm/placement":                    makePackagePolicy(ioNone, "faricore/limits", "faritext", "swarm/model", "swarm/placement/internal/placew5"),
	"swarm/placement/internal/placew5":   makePackagePolicy(ioNone),
	"swarm/projectiongen":                makePackagePolicy(ioAllowed, "faribuild"),
	"swarm/resources":                    makePackagePolicy(ioAllowed, "activeconv", "faritext", "lsclient", "swarm/model"),
	"swarm/reviewpolicy":                 makePackagePolicy(ioNone, "faritext", "swarm/model"),
	"swarm/routing":                      makePackagePolicy(ioNone, "swarm/model", "swarm/placement", "swarm/routing/internal/routew5"),
	"swarm/routing/internal/routew5":     makePackagePolicy(ioNone),
	"swarm/runtime":                      makePackagePolicy(ioAllowed, "activeconv", "coordinator", "lsclient", "schema", "swarm/model", "swarm/runtime/host", "telemetry"),
	"swarm/runtime/host":                 makePackagePolicy(ioAllowed, "lsclient"),
	"swarm/state":                        makePackagePolicy(ioNone, "swarm/model"),
	"swarm/state/backend":                makePackagePolicy(ioAllowed, "swarm/model", "swarm/state"),
	"swarm/state/flatfile":               makePackagePolicy(ioAllowed, "swarm/model", "swarm/state", "swarm/state/backend"),
	"swarm/state/sql":                    makePackagePolicy(ioAllowed, "swarm/model", "swarm/state", "swarm/state/backend", "telemetry"),
	"swarm/views":                        makePackagePolicy(ioNone, "swarm/collaboration", "swarm/lifecycle", "swarm/model", "swarm/reviewpolicy", "swarm/views/internal/viewsw5", "swarm/views/progress", "swarm/workspace"),
	"swarm/views/internal/viewsw5":       makePackagePolicy(ioNone),
	"swarm/views/progress":               makePackagePolicy(ioNone, "faritext", "swarm/model"),
	"swarm/workspace":                    makePackagePolicy(ioAllowed, "activeconv", "lsclient", "swarm/collaboration", "swarm/model", "worktree"),
}

// This check deliberately inspects production source instead of transitive Go
// package dependencies: an allowed value dependency must not hide a reverse
// import or infrastructure handle behind a compatibility alias.
func TestExtractedPackageBoundaries(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(wd, "_")
	swarmRoot := filepath.Dir(filepath.Dir(source))
	internalRoot := filepath.Dir(swarmRoot)

	discovered, err := discoverProductionPackages(internalRoot)
	if err != nil {
		t.Fatalf("discover production packages: %v", err)
	}
	for _, required := range []string{"lsclient/model", "worktree/model", "swarm/model", "swarm/modelprofile"} {
		if len(discovered[required]) == 0 {
			t.Fatalf("expected production package %q to be discovered under %s", required, internalRoot)
		}
	}

	violations, err := inspectDiscoveredBoundaries(discovered, extractedPackagePolicies)
	if err != nil {
		t.Fatalf("inspect extracted boundaries: %v", err)
	}
	for _, v := range violations {
		t.Error(v)
	}
}

func discoverProductionPackages(internalRoot string) (map[string][]string, error) {
	pkgs := make(map[string][]string)
	roots := []struct {
		dir      string
		skipSelf bool
	}{
		{dir: filepath.Join(internalRoot, "swarm"), skipSelf: true},
		{dir: filepath.Join(internalRoot, "lsclient", "model"), skipSelf: false},
		{dir: filepath.Join(internalRoot, "worktree", "model"), skipSelf: false},
	}
	for _, root := range roots {
		info, err := os.Stat(root.dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			continue
		}
		err = filepath.WalkDir(root.dir, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if path != root.dir {
					name := entry.Name()
					if name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
						return fs.SkipDir
					}
				}
				return nil
			}
			dir := filepath.Dir(path)
			if root.skipSelf && dir == root.dir {
				return nil
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(internalRoot, dir)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			pkgs[rel] = append(pkgs[rel], path)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for pkg := range pkgs {
		slices.Sort(pkgs[pkg])
	}
	return pkgs, nil
}

type parsedSourceFile struct {
	path string
	file *ast.File
}

func inspectExtractedBoundaries(internalRoot string, policies map[string]packagePolicy) ([]string, error) {
	discovered, err := discoverProductionPackages(internalRoot)
	if err != nil {
		return nil, err
	}
	return inspectDiscoveredBoundaries(discovered, policies)
}

func inspectDiscoveredBoundaries(discovered map[string][]string, policies map[string]packagePolicy) ([]string, error) {
	pkgs := make([]string, 0, len(discovered))
	for pkg := range discovered {
		pkgs = append(pkgs, pkg)
	}
	slices.Sort(pkgs)

	var violations []string
	for _, pkg := range pkgs {
		pol, hasPolicy := policies[pkg]
		if !hasPolicy {
			violations = append(violations, fmt.Sprintf("%s: production subpackage has no explicit boundary policy", pkg))
		}
		files := make([]parsedSourceFile, 0, len(discovered[pkg]))
		for _, path := range discovered[pkg] {
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return nil, fmt.Errorf("parse %s: %w", path, err)
			}
			for _, spec := range file.Imports {
				imp, err := strconv.Unquote(spec.Path.Value)
				if err != nil {
					return nil, fmt.Errorf("unquote import in %s: %w", path, err)
				}
				if reason := disallowedImportWithPolicy(pkg, imp, pol, hasPolicy); reason != "" {
					violations = append(violations, fmt.Sprintf("%s imports %s: %s", path, imp, reason))
				}
			}
			files = append(files, parsedSourceFile{path: path, file: file})
		}
		violations = append(violations, checkForbiddenAggregateTypes(files)...)
	}
	return violations, nil
}

func disallowedImport(pkg, imp string) string {
	pol, hasPolicy := extractedPackagePolicies[pkg]
	return disallowedImportWithPolicy(pkg, imp, pol, hasPolicy)
}

func disallowedImportWithPolicy(pkg, imp string, pol packagePolicy, hasPolicy bool) string {
	if imp == repositoryModule+"/internal/swarm" {
		return "lower packages cannot depend on the compatibility facade"
	}
	if pkg == "lsclient/model" && imp == repositoryModule+"/internal/lsclient" {
		return "lower model package cannot depend on parent package"
	}
	if pkg == "worktree/model" && imp == repositoryModule+"/internal/worktree" {
		return "lower model package cannot depend on parent package"
	}
	if isPkgOrSubpkg(imp, "modernc.org/sqlite") {
		return "lower production packages cannot import SQLite driver directly"
	}
	if hasPolicy {
		if reason := disallowedIOImport(pol.io, imp); reason != "" {
			return reason
		}
	}
	if imp == repositoryModule || (strings.HasPrefix(imp, repositoryModule+"/") && !strings.HasPrefix(imp, repositoryModule+"/internal/")) {
		return "lower packages cannot depend on top-level repository packages"
	}
	if !strings.HasPrefix(imp, repositoryModule+"/internal/") {
		return ""
	}
	if !hasPolicy {
		return "package has no explicit boundary policy"
	}
	dep := strings.TrimPrefix(imp, repositoryModule+"/internal/")
	if _, ok := pol.allowed[dep]; !ok {
		return "dependency points outside the declared ownership boundary"
	}
	return ""
}

func isPkgOrSubpkg(imp, prefix string) bool {
	return imp == prefix || strings.HasPrefix(imp, prefix+"/")
}

func disallowedIOImport(mode ioPolicy, imp string) string {
	switch mode {
	case ioNone:
		if isPkgOrSubpkg(imp, "os") ||
			isPkgOrSubpkg(imp, "database/sql") ||
			isPkgOrSubpkg(imp, "net") ||
			isPkgOrSubpkg(imp, "io/fs") ||
			isPkgOrSubpkg(imp, "io/ioutil") ||
			isPkgOrSubpkg(imp, "syscall") ||
			isPkgOrSubpkg(imp, "golang.org/x/sys") {
			return "value/policy/contract packages cannot perform infrastructure I/O"
		}
	case ioEnvOrFile:
		if isPkgOrSubpkg(imp, "os/exec") ||
			isPkgOrSubpkg(imp, "database/sql") ||
			isPkgOrSubpkg(imp, "net") ||
			isPkgOrSubpkg(imp, "syscall") ||
			isPkgOrSubpkg(imp, "golang.org/x/sys") {
			return "profile loader packages cannot perform database, network, subprocess, or syscall I/O"
		}
	}
	return ""
}

func checkForbiddenAggregateTypes(files []parsedSourceFile) []string {
	type typeSpecDecl struct {
		path string
		spec *ast.TypeSpec
	}
	var typeSpecs []typeSpecDecl
	for _, pf := range files {
		ast.Inspect(pf.file, func(n ast.Node) bool {
			if ts, ok := n.(*ast.TypeSpec); ok {
				typeSpecs = append(typeSpecs, typeSpecDecl{path: pf.path, spec: ts})
			}
			return true
		})
	}

	aggregateAliases := make(map[string]string)
	pointerAliases := make(map[string]string)
	for {
		changed := false
		for _, td := range typeSpecs {
			name := td.spec.Name.Name
			if name == "_" {
				continue
			}
			base := unwrapParen(td.spec.Type)
			switch base.(type) {
			case *ast.StructType, *ast.InterfaceType:
				continue
			}
			if _, exists := aggregateAliases[name]; !exists {
				if target := aggregateTargetName(base, aggregateAliases); target != "" {
					aggregateAliases[name] = target
					changed = true
					continue
				}
			}
			if _, exists := pointerAliases[name]; !exists {
				if _, target := forbiddenTypeViolation(base, aggregateAliases, pointerAliases, true); target != "" {
					pointerAliases[name] = target
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}

	var violations []string
	for _, td := range typeSpecs {
		name := td.spec.Name.Name
		base := unwrapParen(td.spec.Type)
		switch base.(type) {
		case *ast.StructType, *ast.InterfaceType:
			continue
		}
		if name == "_" {
			if target := aggregateTargetName(base, aggregateAliases); target != "" {
				violations = append(violations, fmt.Sprintf("%s declares a forbidden aggregate alias _ (-> %s)", td.path, target))
			} else if detail, target := forbiddenTypeViolation(base, aggregateAliases, pointerAliases, true); target != "" {
				violations = append(violations, fmt.Sprintf("%s declares a forbidden aggregate pointer alias _ (%s)", td.path, detail))
			}
			continue
		}
		if target, ok := aggregateAliases[name]; ok {
			violations = append(violations, fmt.Sprintf("%s declares a forbidden aggregate alias %s (-> %s)", td.path, name, target))
			continue
		}
		if target, ok := pointerAliases[name]; ok {
			violations = append(violations, fmt.Sprintf("%s declares a forbidden aggregate pointer alias %s (-> *%s)", td.path, name, target))
		}
	}

	for _, pf := range files {
		ast.Inspect(pf.file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.Field:
				if detail, target := forbiddenTypeViolation(node.Type, aggregateAliases, pointerAliases, false); target != "" {
					violations = append(violations, fmt.Sprintf("%s retains a forbidden aggregate pointer %s", pf.path, detail))
				}
			case *ast.ValueSpec:
				if detail, target := forbiddenTypeViolation(node.Type, aggregateAliases, pointerAliases, false); target != "" {
					violations = append(violations, fmt.Sprintf("%s retains a forbidden aggregate pointer %s", pf.path, detail))
				}
			case *ast.TypeAssertExpr:
				if detail, target := forbiddenTypeViolation(node.Type, aggregateAliases, pointerAliases, false); target != "" {
					violations = append(violations, fmt.Sprintf("%s asserts a forbidden aggregate pointer %s", pf.path, detail))
				}
			}
			return true
		})
	}
	return violations
}

func unwrapParen(expr ast.Expr) ast.Expr {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.X
	}
}

func aggregateTargetName(expr ast.Expr, aggregateAliases map[string]string) string {
	switch typ := unwrapParen(expr).(type) {
	case *ast.Ident:
		if typ.Name == "Manager" || typ.Name == "liveSwarm" {
			return typ.Name
		}
		if target, ok := aggregateAliases[typ.Name]; ok {
			return target
		}
	case *ast.SelectorExpr:
		if typ.Sel != nil && (typ.Sel.Name == "Manager" || typ.Sel.Name == "liveSwarm") {
			return typ.Sel.Name
		}
	}
	return ""
}

func forbiddenTypeViolation(expr ast.Expr, aggregateAliases, pointerAliases map[string]string, descendFunc bool) (string, string) {
	if expr == nil {
		return "", ""
	}
	switch typ := unwrapParen(expr).(type) {
	case *ast.Ident:
		if target, ok := pointerAliases[typ.Name]; ok {
			return fmt.Sprintf("via alias %s (*%s)", typ.Name, target), target
		}
	case *ast.StarExpr:
		inner := unwrapParen(typ.X)
		if target := aggregateTargetName(inner, aggregateAliases); target != "" {
			if id, ok := inner.(*ast.Ident); ok && id.Name != target {
				return fmt.Sprintf("*%s (-> *%s)", id.Name, target), target
			}
			return "*" + target, target
		}
		return forbiddenTypeViolation(inner, aggregateAliases, pointerAliases, descendFunc)
	case *ast.IndexExpr:
		if detail, target := forbiddenTypeViolation(typ.X, aggregateAliases, pointerAliases, descendFunc); target != "" {
			return detail, target
		}
		if target := aggregateTargetName(typ.Index, aggregateAliases); target != "" {
			return fmt.Sprintf("via generic argument %s", target), target
		}
		return forbiddenTypeViolation(typ.Index, aggregateAliases, pointerAliases, descendFunc)
	case *ast.IndexListExpr:
		if detail, target := forbiddenTypeViolation(typ.X, aggregateAliases, pointerAliases, descendFunc); target != "" {
			return detail, target
		}
		for _, idx := range typ.Indices {
			if target := aggregateTargetName(idx, aggregateAliases); target != "" {
				return fmt.Sprintf("via generic argument %s", target), target
			}
			if detail, target := forbiddenTypeViolation(idx, aggregateAliases, pointerAliases, descendFunc); target != "" {
				return detail, target
			}
		}
	case *ast.ArrayType:
		return forbiddenTypeViolation(typ.Elt, aggregateAliases, pointerAliases, descendFunc)
	case *ast.Ellipsis:
		return forbiddenTypeViolation(typ.Elt, aggregateAliases, pointerAliases, descendFunc)
	case *ast.MapType:
		if detail, target := forbiddenTypeViolation(typ.Key, aggregateAliases, pointerAliases, descendFunc); target != "" {
			return detail, target
		}
		return forbiddenTypeViolation(typ.Value, aggregateAliases, pointerAliases, descendFunc)
	case *ast.ChanType:
		return forbiddenTypeViolation(typ.Value, aggregateAliases, pointerAliases, descendFunc)
	case *ast.UnaryExpr:
		if typ.Op == token.TILDE {
			return forbiddenTypeViolation(typ.X, aggregateAliases, pointerAliases, descendFunc)
		}
	case *ast.BinaryExpr:
		if typ.Op == token.OR {
			if detail, target := forbiddenTypeViolation(typ.X, aggregateAliases, pointerAliases, descendFunc); target != "" {
				return detail, target
			}
			return forbiddenTypeViolation(typ.Y, aggregateAliases, pointerAliases, descendFunc)
		}
	case *ast.FuncType:
		if !descendFunc {
			return "", ""
		}
		if typ.Params != nil {
			for _, f := range typ.Params.List {
				if detail, target := forbiddenTypeViolation(f.Type, aggregateAliases, pointerAliases, true); target != "" {
					return detail, target
				}
			}
		}
		if typ.Results != nil {
			for _, f := range typ.Results.List {
				if detail, target := forbiddenTypeViolation(f.Type, aggregateAliases, pointerAliases, true); target != "" {
					return detail, target
				}
			}
		}
	}
	return "", ""
}
