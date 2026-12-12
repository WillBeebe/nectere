package model_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const repositoryModule = "github.com/WillBeebe/nectere"

// This check deliberately inspects production source instead of transitive Go
// package dependencies: an allowed value dependency must not hide a reverse
// import or infrastructure handle behind a compatibility alias.
func TestExtractedPackageBoundaries(t *testing.T) {
	_, source, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate architecture test")
	}
	swarmRoot := filepath.Dir(filepath.Dir(source))
	internalRoot := filepath.Dir(swarmRoot)
	roots := []string{filepath.Join(swarmRoot, "views"), filepath.Join(swarmRoot, "collaboration"), filepath.Join(swarmRoot, "resources"), filepath.Join(swarmRoot, "placement"), filepath.Join(swarmRoot, "workspace"), filepath.Join(swarmRoot, "lineage"), filepath.Join(swarmRoot, "runtime"), filepath.Join(swarmRoot, "model"), filepath.Join(swarmRoot, "state"), filepath.Join(swarmRoot, "reviewpolicy"), filepath.Join(swarmRoot, "lifecycle"), filepath.Join(swarmRoot, "commitment"), filepath.Join(internalRoot, "lsclient", "model"), filepath.Join(internalRoot, "worktree", "model")}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(internalRoot, filepath.Dir(path))
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			for _, spec := range file.Imports {
				imp, err := strconv.Unquote(spec.Path.Value)
				if err != nil {
					return err
				}
				if reason := disallowedImport(rel, imp); reason != "" {
					t.Errorf("%s imports %s: %s", path, imp, reason)
				}
			}
			ast.Inspect(file, func(node ast.Node) bool {
				field, ok := node.(*ast.Field)
				if !ok {
					return true
				}
				ast.Inspect(field.Type, func(node ast.Node) bool {
					star, ok := node.(*ast.StarExpr)
					if !ok {
						return true
					}
					name := ""
					switch typ := star.X.(type) {
					case *ast.Ident:
						name = typ.Name
					case *ast.SelectorExpr:
						name = typ.Sel.Name
					}
					if name == "Manager" || name == "liveSwarm" {
						t.Errorf("%s retains a forbidden aggregate pointer *%s", path, name)
					}
					return true
				})
				return true
			})
			return nil
		})
		if err != nil {
			t.Errorf("inspect %s: %v", root, err)
		}
	}
}

func disallowedImport(pkg, imp string) string {
	if imp == repositoryModule+"/internal/swarm" {
		return "lower packages cannot depend on the compatibility facade"
	}
	pure := pkg == "swarm/collaboration/boardpolicy" || pkg == "swarm/views" || pkg == "swarm/placement" || pkg == "swarm/model" || pkg == "swarm/reviewpolicy" || pkg == "swarm/lifecycle" || pkg == "swarm/state" || strings.HasSuffix(pkg, "/model")
	if pure && (imp == "os" || strings.HasPrefix(imp, "os/") || imp == "database/sql" || strings.HasPrefix(imp, "database/sql/") || imp == "net" || strings.HasPrefix(imp, "net/")) {
		return "value/policy/contract packages cannot perform infrastructure I/O"
	}
	if !strings.HasPrefix(imp, repositoryModule+"/internal/") {
		return ""
	}
	dep := strings.TrimPrefix(imp, repositoryModule+"/internal/")
	allowed := false
	switch {
	case pkg == "swarm/model":
		allowed = dep == "lsclient/model" || dep == "worktree/model"
	case pkg == "lsclient/model" || pkg == "worktree/model":
		allowed = false
	case pkg == "swarm/reviewpolicy":
		allowed = dep == "swarm/model"
	case pkg == "swarm/collaboration/boardpolicy":
		allowed = dep == "swarm/model"
	case pkg == "swarm/views/progress":
		allowed = dep == "swarm/model"
	case pkg == "swarm/lifecycle":
		allowed = dep == "swarm/views/progress" || dep == "swarm/collaboration/boardpolicy" || dep == "swarm/model" || dep == "swarm/reviewpolicy" || dep == "swarm/state"
	case strings.HasPrefix(pkg, "swarm/runtime/host"):
		allowed = dep == "lsclient"
	case pkg == "swarm/runtime":
		allowed = dep == "swarm/model" || dep == "swarm/runtime/host" || dep == "lsclient" || dep == "activeconv" || dep == "telemetry" || dep == "schema" || dep == "coordinator"
	case pkg == "swarm/commitment" || strings.HasPrefix(pkg, "swarm/commitment/"):
		allowed = dep == "swarm/model" || dep == "swarm/lifecycle" || dep == "swarm/state" || strings.HasPrefix(dep, "swarm/state/") || dep == "telemetry" || strings.HasPrefix(dep, "swarm/commitment/") || dep == "swarm/lineage" || dep == "swarm/reviewpolicy"
	case pkg == "swarm/views":
		allowed = dep == "swarm/views/progress" || dep == "swarm/model" || dep == "swarm/lifecycle" || dep == "swarm/workspace" || dep == "swarm/collaboration" || dep == "swarm/reviewpolicy"
	case pkg == "swarm/collaboration":
		allowed = dep == "swarm/views/progress" || dep == "swarm/collaboration/boardpolicy" || dep == "swarm/model" || dep == "swarm/state" || dep == "swarm/state/flatfile" || dep == "swarm/reviewpolicy"
	case pkg == "swarm/placement":
		allowed = dep == "swarm/model"
	case pkg == "swarm/resources" || strings.HasPrefix(pkg, "swarm/resources/"):
		allowed = dep == "swarm/model" || dep == "lsclient" || dep == "chargeledger" || dep == "activeconv"
	case pkg == "swarm/workspace" || strings.HasPrefix(pkg, "swarm/workspace/"):
		allowed = dep == "swarm/model" || dep == "lsclient" || dep == "activeconv" || dep == "worktree" || dep == "swarm/collaboration"
	case pkg == "swarm/lineage":
		allowed = dep == "swarm/model" || dep == "swarm/commitment/proof" || dep == "swarm/workspace" || dep == "telemetry" || dep == "swarm/lifecycle"
	case pkg == "swarm/state":
		allowed = dep == "swarm/model"
	case strings.HasPrefix(pkg, "swarm/state/"):
		allowed = dep == "swarm/model" || dep == "swarm/state" || strings.HasPrefix(dep, "swarm/state/") || dep == "telemetry"
	}
	if !allowed {
		return "dependency points outside the declared ownership boundary"
	}
	return ""
}
