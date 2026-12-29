package depcheck

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// These are upper bounds, not a requirement to keep any library. The names
// below are the distribution commands, not every development tool under cmd.
func coreBudgets(goos string) map[string][]string {
	const sys = "golang.org/x/sys"
	const yaml = "gopkg.in/yaml.v3"
	client := []string{sys, yaml, "github.com/modelcontextprotocol/go-sdk", "github.com/google/jsonschema-go", "github.com/segmentio/asm", "github.com/segmentio/encoding", "github.com/yosida95/uritemplate/v3", "golang.org/x/oauth2"}
	sqlite := []string{"modernc.org/sqlite", "modernc.org/libc", "modernc.org/mathutil", "modernc.org/memory", "github.com/dustin/go-humanize", "github.com/google/uuid", "github.com/remyoudompheng/bigfft"}
	if goos == "darwin" {
		sqlite = append(sqlite, "github.com/mattn/go-isatty", "github.com/ncruces/go-strftime")
	}
	host := slices.Concat(client, sqlite, []string{"github.com/rivo/uniseg", "golang.org/x/text"})
	return map[string][]string{
		"nectere-hook": nil, "fides": nil, "nectere-guides": nil, "nectere-tapers": nil,
		"nectere-actuator": nil, "nectere-budget-treasurer": nil, "nectere-event-sentinel": nil,
		"nectere-liveness-detector": nil, "nectere-mesh-broker": nil, "nectere-proof-verifier": nil,
		"nectere-obligations": nil, "nectere-voice": nil,
		"dag-ctl": client, "nectere-compute": client, "nectere-fari-gateway": client, "nectere-mcp": client,
		"nectere-exec": slices.Concat([]string{sys}, sqlite), "dag-runner": host, "nectere-ext": host,
	}
}

func reviewedCoreModule(path string) bool {
	switch path {
	case RootModulePath, "github.com/WillBeebe/ada-conversation", "github.com/WillBeebe/comlink", "github.com/WillBeebe/eventum",
		"github.com/WillBeebe/fabrica", "github.com/WillBeebe/fari/file", "github.com/WillBeebe/fari/wire", "github.com/WillBeebe/mater",
		"github.com/WillBeebe/memoria", "github.com/WillBeebe/nectere/sdk", "github.com/WillBeebe/nexum/v3", "github.com/WillBeebe/pgwire",
		"github.com/WillBeebe/posta", "github.com/WillBeebe/speculum", "github.com/WillBeebe/vestigium":
		return true
	}
	return false
}

type corePackage struct {
	ImportPath, Name     string
	Standard, Incomplete bool
	Imports              []string
	Module               *struct {
		Path    string
		Replace *json.RawMessage
	}
}

// Check module identity, not an import-path substring. Go's vendored standard
// library packages are reported as Standard. An unresolved edge is not clean.
func coreExternals(pkgs map[string]corePackage, root string) ([]string, error) {
	seen := map[string]bool{}
	external := map[string]bool{}
	pending := []string{root}
	for len(pending) > 0 {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[name] {
			continue
		}
		seen[name] = true
		p, ok := pkgs[name]
		if !ok || p.Incomplete {
			return nil, fmt.Errorf("missing or incomplete package %q", name)
		}
		if p.Standard {
			continue
		}
		if p.Module == nil || p.Module.Path == "" || p.Module.Replace != nil {
			return nil, fmt.Errorf("missing or replaced module for %q", name)
		}
		if !reviewedCoreModule(p.Module.Path) {
			external[p.Module.Path] = true
		}
		pending = append(pending, p.Imports...)
	}
	return slices.Sorted(maps.Keys(external)), nil
}

func TestCoreCommandClosure(t *testing.T) {
	root := DiscoverRepoRoot(".")
	raw, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	var actual []string
	for line := range strings.SplitSeq(strings.ReplaceAll(string(raw), "\\\n", " "), "\n") {
		if rhs, ok := strings.CutPrefix(line, "DIST_CORE_CMDS :="); ok {
			actual = append(actual, strings.Fields(rhs)...)
		}
	}
	slices.Sort(actual)
	if want := slices.Sorted(maps.Keys(coreBudgets("linux"))); len(want) != 19 || !slices.Equal(actual, want) {
		t.Fatalf("DIST_CORE_CMDS = %v, want reviewed commands %v", actual, want)
	}
	for _, target := range []string{"linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64"} {
		t.Run(target, func(t *testing.T) {
			goos, arch, _ := strings.Cut(target, "/")
			budgets := coreBudgets(goos)
			args := []string{"list", "-deps", "-mod=readonly", "-json=Name,ImportPath,Module,Standard,Imports,Incomplete"}
			for _, name := range actual {
				args = append(args, "./cmd/"+name)
			}
			cmd := exec.CommandContext(t.Context(), "go", args...)
			cmd.Dir = root
			// Preserve the caller's use-only sibling workspace for pre-release probes.
			cmd.Env = mergeEnv(os.Environ(), map[string]string{"GOOS": goos, "GOARCH": arch, "CGO_ENABLED": "0"})
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("go list %s: %v: %s", target, err, stderr.String())
			}
			pkgs := map[string]corePackage{}
			dec := json.NewDecoder(bytes.NewReader(out))
			for {
				var p corePackage
				err := dec.Decode(&p)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := pkgs[p.ImportPath]; ok {
					t.Fatalf("duplicate package %q", p.ImportPath)
				}
				pkgs[p.ImportPath] = p
			}
			clean := 0
			for _, name := range actual {
				path := RootModulePath + "/cmd/" + name
				p := pkgs[path]
				if p.Name != "main" || p.Module == nil || p.Module.Path != RootModulePath {
					t.Fatalf("expected root main package %q", path)
				}
				mods, err := coreExternals(pkgs, path)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if len(mods) == 0 {
					clean++
				}
				t.Logf("%s %s external=%d %v", target, name, len(mods), mods)
				for _, m := range mods {
					if !slices.Contains(budgets[name], m) {
						t.Errorf("%s %s unexpected external module %s", target, name, m)
					}
				}
			}
			t.Logf("%s clean=%d/%d", target, clean, len(actual))
		})
	}
}
