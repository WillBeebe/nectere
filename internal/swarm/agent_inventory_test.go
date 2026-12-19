package swarm

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAgentInventoryAcrossHosts(t *testing.T) {
	for _, host := range []string{"", "codex", "claude", "cursor", "opencode"} {
		t.Run(host, func(t *testing.T) {
			r, err := LoadAgentRegistry(filepath.Join("..", "..", host, "agents"))
			noErr(t, err, "load profiles")
			profiles := r.Inventory()
			wantEq(t, len(profiles), 43, "all profiles")
			var defaults []string
			for i, p := range profiles {
				if !p.Present || p.HostFile == "" || p.Label == "" || p.SourceVersion == "" || p.Role == "" || (i > 0 && p.ID <= profiles[i-1].ID) {
					t.Fatalf("incomplete or unsorted inventory item: %+v", p)
				}
				if p.Default {
					defaults = append(defaults, p.ID)
				}
				if p.Trusted != (host == "" || !p.SignedExtension) {
					t.Fatalf("%s has incorrect package provenance on %s: %+v", p.ID, host, p)
				}
				if !p.Executable && p.Available != p.Trusted {
					t.Fatalf("%s incorrectly marked available", p.ID)
				}
				if p.ManualReason == "" && (len(p.Signals) == 0 || len(p.Exclusions) == 0) {
					t.Fatalf("%s missing decision rule", p.ID)
				}
				if len(p.Signals) > 0 {
					p.Signals[0] = "changed"
					if r.Inventory()[i].Signals[0] == "changed" {
						t.Fatal("inventory slices alias registry state")
					}
				}
			}
			if !slices.Equal(defaults, []string{"nexum-verifier", "nexum-worker"}) {
				t.Fatalf("defaults: %v", defaults)
			}
			if _, ok := r.Get("cross-repo-conductor"); ok != (host == "") {
				t.Fatal("flat discovery must not bind descriptors")
			}
			if host != "" {
				wantEq(t, r.Len(), 10, "flat prompts do not grant runtime permissions")
			}
			d := r.RecommendAgent(AgentFacts{Repositories: []string{"client", "lib"}, PlanHandoff: true, DependencyEdges: 1})
			wantEq(t, d.SuggestedID, "cross-repo-conductor", "same suggestion on all hosts")
		})
	}
}

func TestAgentInventoryMissingChangedAndDuplicate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "agents")
	noErr(t, os.Mkdir(dir, 0755), "mkdir")
	r, err := LoadAgentRegistry(dir)
	noErr(t, err, "empty host")
	const id = "accord-stage-architect"
	f := AgentFacts{DesignVote: true}
	if d := r.RecommendAgent(f); d.SuggestedID != "" || d.Blocker != "" || d.Excluded[id] != "missing" {
		t.Fatalf("optional profile: %+v", d)
	}
	f.RequiredAgent = id
	if d := r.RecommendAgent(f); d.Blocker == "" || d.ReasonCode != "missing" {
		t.Fatalf("required profile: %+v", d)
	}
	path := filepath.Join(dir, id+".toml")
	raw, err := os.ReadFile(filepath.Join("..", "..", "codex", "agents", id+".toml"))
	noErr(t, err, "read host prompt")
	noErr(t, os.WriteFile(path, raw, 0644), "stage prompt")
	noErr(t, r.Reload(), "reload")
	wantEq(t, r.RecommendAgent(f).SuggestedID, id, "fresh installation")
	noErr(t, os.WriteFile(path, append(raw, '!'), 0644), "change host file")
	noErr(t, r.Reload(), "reload changed prompt")
	wantEq(t, r.RecommendAgent(f).ReasonCode, "untrusted", "changed file")
	noErr(t, os.WriteFile(filepath.Join(dir, id+".md"), []byte("duplicate"), 0644), "write duplicate")
	if err := r.Reload(); err == nil {
		t.Fatal("accepted conflicting flat IDs")
	}
	wantEq(t, r.RecommendAgent(f).ReasonCode, "untrusted", "failed reload must preserve previous snapshot")
}

func TestAgentInventoryCustomRegistration(t *testing.T) {
	dir := t.TempDir()
	write := func(folder string) {
		path := filepath.Join(dir, folder)
		noErr(t, os.Mkdir(path, 0755), "mkdir")
		noErr(t, os.WriteFile(filepath.Join(path, "agent.md"), []byte("---\nname: bespoke-reviewer\ndefaultRole: verifier\n---\nReview locally."), 0644), "write custom profile")
	}
	write("one")
	r, err := LoadAgentRegistry(dir)
	noErr(t, err, "custom profile")
	d := r.RecommendAgent(AgentFacts{ExplicitAgent: "bespoke-reviewer", Role: RoleVerifier})
	wantEq(t, d.SuggestedID, "bespoke-reviewer", "nameable custom profile")
	if d := r.RecommendAgent(AgentFacts{Role: RoleVerifier}); d.SuggestedID != "" || d.Excluded["bespoke-reviewer"] != "manual_only" {
		t.Fatalf("custom must be manual: %+v", d)
	}
	write("two")
	if err := r.Reload(); err == nil {
		t.Fatal("accepted duplicate directory identifiers")
	}
}

func TestAgentInventoryStagedPinsAndBinary(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join("..", "..")
	for from, to := range map[string]string{"extensions": "extensions", "codex/agents": "agents"} {
		noErr(t, os.CopyFS(filepath.Join(root, to), os.DirFS(filepath.Join(source, from))), "copy staged package")
	}
	lock, err := os.ReadFile(filepath.Join(source, "extensions.lock.json"))
	noErr(t, err, "read signed lock")
	noErr(t, os.WriteFile(filepath.Join(root, "extensions.lock.json"), lock, 0644), "install extension lock")
	noErr(t, os.Mkdir(filepath.Join(root, "bin"), 0755), "make binary folder")
	// Intentionally malformed bytes. Discovery must verify them without
	// launching any agent or consulting a network service.
	noErr(t, os.WriteFile(filepath.Join(root, "bin", "nectere-gate-witness"), []byte("wrong version"), 0755), "stage mismatched helper")
	r, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	noErr(t, err, "load staged profiles")
	seen := 0
	for _, p := range r.Inventory() {
		if !p.SignedExtension {
			continue
		}
		seen++
		if !p.Present || !p.Trusted || p.Available == p.Executable {
			t.Fatalf("staged profile %+v", p)
		}
	}
	wantEq(t, seen, 5, "all signed extensions")
	d := r.RecommendAgent(AgentFacts{ExecAllowed: true, ExactDigest: true, RequiredAgent: "zero-token-gate-witness"})
	if d.ReasonCode != "unavailable" || d.Blocker == "" || d.SuggestedID != "" {
		t.Fatalf("missing executable should block only a required assignment: %+v", d)
	}
	if _, ok := r.Get("federated-verifier-guild"); ok {
		t.Fatal("flat signed rendering granted runtime authority")
	}
	if r.ExtensionWitnessAutoAllowed("zero-token-gate-witness") {
		t.Fatal("mismatched helper binary must not auto-allow zero-token-gate-witness")
	}
	if binBytes, err := os.ReadFile(filepath.Join(source, "bin", "nectere-gate-witness")); err == nil {
		noErr(t, os.WriteFile(filepath.Join(root, "bin", "nectere-gate-witness"), binBytes, 0755), "stage real gate witness")
		// Reload with full canonical agent descriptors + valid extensions.lock.json.
		fullRoot := t.TempDir()
		for from, to := range map[string]string{"extensions": "extensions", "agents": "agents"} {
			noErr(t, os.CopyFS(filepath.Join(fullRoot, to), os.DirFS(filepath.Join(source, from))), "copy "+from)
		}
		noErr(t, os.WriteFile(filepath.Join(fullRoot, "extensions.lock.json"), lock, 0644), "write lock")
		noErr(t, os.Mkdir(filepath.Join(fullRoot, "bin"), 0755), "mkdir bin")
		noErr(t, os.WriteFile(filepath.Join(fullRoot, "bin", "nectere-gate-witness"), binBytes, 0755), "write real binary")
		fullReg, err := LoadAgentRegistry(filepath.Join(fullRoot, "agents"))
		noErr(t, err, "LoadAgentRegistry full")
		wantTrue(t, fullReg.ExtensionWitnessAutoAllowed("zero-token-gate-witness"), "valid extensions.lock.json + binary must auto-allow zero-token-gate-witness")
	}
}

func TestAgentInventorySidecarHelperPath(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "sidecars", "dag_runner", "executable-agents", "comlink-event-sentinel")
	noErr(t, os.CopyFS(dir, os.DirFS(filepath.Join("..", "..", "agents", "comlink-event-sentinel"))), "stage sidecar descriptor")
	r, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	noErr(t, err, "load sidecar")
	for _, p := range r.Inventory() {
		if p.ID == "comlink-event-sentinel" {
			if !p.Trusted || !p.Present || p.Available || p.HostFile != "sidecars/dag_runner/executable-agents/comlink-event-sentinel/agent.json" {
				t.Fatalf("sidecar: %+v", p)
			}
			return
		}
	}
	t.Fatal("sidecar absent from inventory")
}

func TestAgentGuidanceAcrossHosts(t *testing.T) {
	sharedRefsDir := filepath.Join("..", "..", "skills", "nectere", "references")
	for _, host := range []string{"", "codex", "cursor", "claude", "opencode"} {
		dir := filepath.Join("..", "..", host, "skills", "nectere")
		raw, err := os.ReadFile(filepath.Join(dir, "SKILL.md"))
		noErr(t, err, "read "+host+" skill")
		body := string(raw)
		// Slimmed SKILL.md (<=80L) delegates extended guidance to linked references/*.md
		// (or repo-root skills/nectere/references/*.md when referenced by codex).
		refDir := filepath.Join(dir, "references")
		if _, statErr := os.Stat(refDir); statErr != nil {
			refDir = sharedRefsDir
		}
		if entries, readErr := os.ReadDir(refDir); readErr == nil {
			var combined strings.Builder
			combined.WriteString(body)
			for _, ent := range entries {
				if !ent.IsDir() && strings.HasSuffix(ent.Name(), ".md") {
					refBytes, rErr := os.ReadFile(filepath.Join(refDir, ent.Name()))
					noErr(t, rErr, "read "+host+" reference "+ent.Name())
					combined.WriteByte('\n')
					combined.Write(refBytes)
				}
			}
			body = combined.String()
		}
		for _, required := range []string{"independent verifier", "leave `agent` omitted", "`witnesses`", "NECTERE_GUIDED_REVIEW=1", "require_strict_cross_family", "required_agent", "capability_tags", "strict_model_pin", "GET /api/agents/inventory"} {
			if !strings.Contains(body, required) {
				t.Errorf("%s skill missing %q", host, required)
			}
		}
		for _, stale := range []string{"\n- Run `>=2` reviewers", "Prefer heterogeneous `members", "Prefer specialist `agent` slugs"} {
			if strings.Contains(body, stale) {
				t.Errorf("%s skill contains conflicting guidance %q", host, stale)
			}
		}
	}
}
