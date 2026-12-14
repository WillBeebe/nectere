package model_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func writeTestSource(t *testing.T, root, relPath, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func TestExtractedPackagePolicyTableInvariants(t *testing.T) {
	if _, ok := extractedPackagePolicies["swarm/modelprofile"]; !ok {
		t.Fatal("swarm/modelprofile must have an explicit boundary policy")
	}
	routingPolicy, ok := extractedPackagePolicies["swarm/routing"]
	if !ok {
		t.Fatal("swarm/routing must have an explicit boundary policy")
	}
	if routingPolicy.io != ioNone {
		t.Fatalf("swarm/routing must be pure (ioNone), got %v", routingPolicy.io)
	}

	for _, purePkg := range []string{
		"lsclient/model",
		"worktree/model",
		"swarm/model",
		"swarm/placement",
		"swarm/routing",
		"swarm/reviewpolicy",
		"swarm/collaboration/boardpolicy",
		"swarm/views",
		"swarm/views/progress",
		"swarm/lifecycle",
		"swarm/state",
	} {
		pol, exists := extractedPackagePolicies[purePkg]
		if !exists {
			t.Errorf("missing explicit policy for pure package %q", purePkg)
			continue
		}
		if pol.io != ioNone {
			t.Errorf("pure package %q must forbid I/O (ioNone), got %v", purePkg, pol.io)
		}
	}

	if pol := extractedPackagePolicies["swarm/modelprofile"]; pol.io != ioEnvOrFile {
		t.Errorf("swarm/modelprofile must use ioEnvOrFile, got %v", pol.io)
	}

	for pkg, pol := range extractedPackagePolicies {
		if pkg == "" || strings.HasPrefix(pkg, "/") || strings.HasSuffix(pkg, "/") || strings.Contains(pkg, "*") {
			t.Errorf("invalid policy key %q", pkg)
		}
		for dep := range pol.allowed {
			if dep == pkg {
				t.Errorf("policy %q lists self-dependency", pkg)
			}
			if dep == "swarm" {
				t.Errorf("policy %q must not allow reverse facade import %q", pkg, dep)
			}
			if dep == "chargeledger" {
				t.Errorf("policy %q retains stale internal %q permission", pkg, dep)
			}
			if strings.HasPrefix(dep, "swarm/") || strings.HasSuffix(dep, "/model") {
				if _, exists := extractedPackagePolicies[dep]; !exists {
					t.Errorf("policy %q allows undeclared extracted package %q", pkg, dep)
				}
			}
		}
	}
}

func TestDiscoverProductionPackages_RecursiveAndSkipsNonProd(t *testing.T) {
	internalRoot := t.TempDir()
	writeTestSource(t, internalRoot, "swarm/facade.go", "package swarm\n")
	writeTestSource(t, internalRoot, "swarm/modelprofile/profile.go", "package modelprofile\n")
	writeTestSource(t, internalRoot, "swarm/modelprofile/profile_test.go", "package modelprofile\n")
	writeTestSource(t, internalRoot, "swarm/modelprofile/profiles/default.json", "{}\n")
	writeTestSource(t, internalRoot, "swarm/routing/policy.go", "package routing\n")
	writeTestSource(t, internalRoot, "swarm/commitment/deep/nested/file.go", "package nested\n")
	writeTestSource(t, internalRoot, "swarm/testonly/only_test.go", "package testonly\n")
	writeTestSource(t, internalRoot, "swarm/testdata/fixture.go", "package testdata\n")
	writeTestSource(t, internalRoot, "swarm/.hidden/hidden.go", "package hidden\n")
	writeTestSource(t, internalRoot, "swarm/_ignored/ignored.go", "package ignored\n")
	writeTestSource(t, internalRoot, "lsclient/model/types.go", "package model\n")
	writeTestSource(t, internalRoot, "worktree/model/types.go", "package model\n")

	discovered, err := discoverProductionPackages(internalRoot)
	if err != nil {
		t.Fatalf("discoverProductionPackages: %v", err)
	}
	got := make([]string, 0, len(discovered))
	for pkg := range discovered {
		got = append(got, pkg)
	}
	slices.Sort(got)
	want := []string{
		"lsclient/model",
		"swarm/commitment/deep/nested",
		"swarm/modelprofile",
		"swarm/routing",
		"worktree/model",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("discovered = %v, want %v", got, want)
	}
}

func TestInspectExtractedBoundaries_RejectsUnlistedPackagesAndPrefixExemptions(t *testing.T) {
	internalRoot := t.TempDir()
	// Zero-import packages and subpackages under previously prefix-exempt roots
	// must all fail without an explicit policy entry.
	unlisted := []string{
		"swarm/unlisted",
		"swarm/commitment/unlisted",
		"swarm/resources/unlisted",
		"swarm/state/unlisted",
		"swarm/workspace/unlisted",
		"swarm/runtime/host/unlisted",
		"lsclient/model/unlisted",
		"worktree/model/unlisted",
	}
	for _, pkg := range unlisted {
		writeTestSource(t, internalRoot, pkg+"/doc.go", "package unlisted\n\ntype Marker struct{}\n")
	}

	violations, err := inspectExtractedBoundaries(internalRoot, extractedPackagePolicies)
	if err != nil {
		t.Fatalf("inspectExtractedBoundaries: %v", err)
	}
	for _, pkg := range unlisted {
		wantSubstr := pkg + ": production subpackage has no explicit boundary policy"
		if !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, wantSubstr) }) {
			t.Errorf("expected missing-policy violation for %q; got %v", pkg, violations)
		}
	}
}

func TestDisallowedImport_GuardsIOStalePermissionsAndReverseImports(t *testing.T) {
	cases := []struct {
		name      string
		pkg       string
		imp       string
		wantBlock bool
	}{
		// Stale internal chargeledger removed; external Nexum chargeledger preserved.
		{name: "resources rejects stale internal chargeledger", pkg: "swarm/resources", imp: repositoryModule + "/internal/chargeledger", wantBlock: true},
		{name: "resources allows external nexum chargeledger", pkg: "swarm/resources", imp: "github.com/WillBeebe/nexum/v3/chargeledger", wantBlock: false},

		// modelprofile allows os env/file loading, rejects SQL/net/exec/internal deps.
		{name: "modelprofile allows os", pkg: "swarm/modelprofile", imp: "os", wantBlock: false},
		{name: "modelprofile rejects database/sql", pkg: "swarm/modelprofile", imp: "database/sql", wantBlock: true},
		{name: "modelprofile rejects net/http", pkg: "swarm/modelprofile", imp: "net/http", wantBlock: true},
		{name: "modelprofile rejects os/exec", pkg: "swarm/modelprofile", imp: "os/exec", wantBlock: true},
		{name: "modelprofile rejects internal swarm/model", pkg: "swarm/modelprofile", imp: repositoryModule + "/internal/swarm/model", wantBlock: true},
		{name: "modelprofile rejects reverse swarm facade", pkg: "swarm/modelprofile", imp: repositoryModule + "/internal/swarm", wantBlock: true},

		// Pure routing package allows model and placement, forbids I/O and impure deps.
		{name: "routing allows swarm/model", pkg: "swarm/routing", imp: repositoryModule + "/internal/swarm/model", wantBlock: false},
		{name: "routing allows swarm/placement", pkg: "swarm/routing", imp: repositoryModule + "/internal/swarm/placement", wantBlock: false},
		{name: "routing rejects os", pkg: "swarm/routing", imp: "os", wantBlock: true},
		{name: "routing rejects database/sql", pkg: "swarm/routing", imp: "database/sql", wantBlock: true},
		{name: "routing rejects net", pkg: "swarm/routing", imp: "net", wantBlock: true},
		{name: "routing rejects io/fs", pkg: "swarm/routing", imp: "io/fs", wantBlock: true},
		{name: "routing rejects syscall", pkg: "swarm/routing", imp: "syscall", wantBlock: true},
		{name: "routing rejects decisions", pkg: "swarm/routing", imp: repositoryModule + "/internal/decisions", wantBlock: true},
		{name: "routing rejects modelprofile", pkg: "swarm/routing", imp: repositoryModule + "/internal/swarm/modelprofile", wantBlock: true},
		{name: "routing rejects reverse swarm facade", pkg: "swarm/routing", imp: repositoryModule + "/internal/swarm", wantBlock: true},

		// Pure packages (placement, lifecycle, views, views/progress) reject I/O & SQLite driver.
		{name: "placement rejects os", pkg: "swarm/placement", imp: "os", wantBlock: true},
		{name: "lifecycle rejects os/exec", pkg: "swarm/lifecycle", imp: "os/exec", wantBlock: true},
		{name: "views rejects database/sql", pkg: "swarm/views", imp: "database/sql", wantBlock: true},
		{name: "views rejects os", pkg: "swarm/views", imp: "os", wantBlock: true},
		{name: "views rejects modernc sqlite", pkg: "swarm/views", imp: "modernc.org/sqlite", wantBlock: true},
		{name: "views/progress rejects net/url", pkg: "swarm/views/progress", imp: "net/url", wantBlock: true},
		{name: "state/sql allows database/sql", pkg: "swarm/state/sql", imp: "database/sql", wantBlock: false},
		{name: "state/sql rejects modernc sqlite", pkg: "swarm/state/sql", imp: "modernc.org/sqlite", wantBlock: true},

		// Reverse and top-level imports blocked.
		{name: "lsclient/model rejects parent lsclient", pkg: "lsclient/model", imp: repositoryModule + "/internal/lsclient", wantBlock: true},
		{name: "worktree/model rejects parent worktree", pkg: "worktree/model", imp: repositoryModule + "/internal/worktree", wantBlock: true},
		{name: "placement rejects top-level cmd package", pkg: "swarm/placement", imp: repositoryModule + "/cmd/dag-runner", wantBlock: true},
		{name: "state/backend rejects inverted flatfile dep", pkg: "swarm/state/backend", imp: repositoryModule + "/internal/swarm/state/flatfile", wantBlock: true},
		{name: "commitment/proof rejects lineage cycle", pkg: "swarm/commitment/proof", imp: repositoryModule + "/internal/swarm/lineage", wantBlock: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reason := disallowedImport(tc.pkg, tc.imp)
			if tc.wantBlock && reason == "" {
				t.Errorf("disallowedImport(%q, %q) = allowed, want blocked", tc.pkg, tc.imp)
			}
			if !tc.wantBlock && reason != "" {
				t.Errorf("disallowedImport(%q, %q) = %q, want allowed", tc.pkg, tc.imp, reason)
			}
		})
	}
}

func TestInspectExtractedBoundaries_GuardsManagerPointerAliases(t *testing.T) {
	cases := []struct {
		name       string
		files      map[string]string
		wantFail   bool
		wantSubstr string
	}{
		{
			name: "direct Manager pointer field",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype Bad struct { m *Manager }\n",
			},
			wantFail:   true,
			wantSubstr: "*Manager",
		},
		{
			name: "qualified liveSwarm pointer field",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype Bad struct { ls *swarm.liveSwarm }\n",
			},
			wantFail:   true,
			wantSubstr: "*liveSwarm",
		},
		{
			name: "parenthesized double pointer",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype Bad struct { m **(Manager) }\n",
			},
			wantFail:   true,
			wantSubstr: "*Manager",
		},
		{
			name: "type alias to Manager pointer",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype mgrPtr = *Manager\ntype Bad struct { m mgrPtr }\n",
			},
			wantFail:   true,
			wantSubstr: "mgrPtr",
		},
		{
			name: "defined pointer type to liveSwarm",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype swarmHandle *liveSwarm\ntype Bad struct { h swarmHandle }\n",
			},
			wantFail:   true,
			wantSubstr: "swarmHandle",
		},
		{
			name: "cross-file chained aggregate and pointer aliases",
			files: map[string]string{
				"swarm/routing/a.go": "package routing\ntype ref = *mid\ntype Bad struct { r ref }\n",
				"swarm/routing/b.go": "package routing\ntype base = swarm.Manager\ntype mid = base\n",
			},
			wantFail:   true,
			wantSubstr: "ref",
		},
		{
			name: "generic atomic pointer to Manager",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\nimport \"sync/atomic\"\ntype Bad struct { m atomic.Pointer[Manager] }\n",
			},
			wantFail:   true,
			wantSubstr: "Manager",
		},
		{
			name: "package var holding Manager pointer",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\nvar global *Manager\n",
			},
			wantFail:   true,
			wantSubstr: "*Manager",
		},
		{
			name: "type assertion to liveSwarm pointer",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\nfunc peek(x any) { _ = x.(*liveSwarm) }\n",
			},
			wantFail:   true,
			wantSubstr: "*liveSwarm",
		},
		{
			name: "function alias taking Manager pointer",
			files: map[string]string{
				"swarm/routing/bad.go": "package routing\ntype hook = func(*Manager)\n",
			},
			wantFail:   true,
			wantSubstr: "hook",
		},
		{
			name: "positive control allows distinct manager names and field names",
			files: map[string]string{
				"swarm/routing/ok.go": "package routing\ntype V3AccordManager struct { Manager string }\nfunc (m *V3AccordManager) ManagerName() string { return m.Manager }\n",
			},
			wantFail: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			internalRoot := t.TempDir()
			for relPath, src := range tc.files {
				writeTestSource(t, internalRoot, relPath, src)
			}
			violations, err := inspectExtractedBoundaries(internalRoot, extractedPackagePolicies)
			if err != nil {
				t.Fatalf("inspectExtractedBoundaries: %v", err)
			}
			if tc.wantFail {
				if len(violations) == 0 {
					t.Fatalf("expected boundary violation containing %q, got none", tc.wantSubstr)
				}
				if tc.wantSubstr != "" && !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, tc.wantSubstr) }) {
					t.Errorf("violations %v did not contain %q", violations, tc.wantSubstr)
				}
				return
			}
			if len(violations) > 0 {
				t.Errorf("unexpected violations: %v", violations)
			}
		})
	}
}
