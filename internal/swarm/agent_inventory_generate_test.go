package swarm

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/extension"
)

var updateAgentInventory = flag.Bool("update-agent-inventory", false, "regenerate the packaged agent inventory")

// Reuse the catalog contract and the runtime parser rather than introducing a
// second parser for agent definitions. Run go generate ./internal/swarm after
// rendering the four host packages.
func TestAgentInventoryMatchesPackages(t *testing.T) {
	root := filepath.Join("..", "..")
	reg, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	noErr(t, err, "load canonical profiles")
	raw, err := os.ReadFile(filepath.Join(root, "docs", "agent-catalog.md"))
	noErr(t, err, "load display labels")
	rows, err := parseCatalogRows(string(raw))
	noErr(t, err, "parse display labels")
	catalog := map[string]catalogEntry{}
	for _, row := range rows {
		if _, ok := catalog[row.Identifier]; ok {
			t.Fatalf("duplicate identifier %s", row.Identifier)
		}
		catalog[row.Identifier] = row
	}
	pins := map[string]string{}
	manifests, err := extension.Load(root, extension.Trust())
	noErr(t, err, "verify packaged extension versions")
	for _, m := range manifests {
		pins[m.Name] = m.Version
	}
	wantEq(t, len(catalog), reg.Len(), "one display row per profile")
	var buf bytes.Buffer
	buf.WriteString("[\n")
	for i, d := range reg.List() {
		id := d.Name
		row, ok := catalog[id]
		if !ok || row.Role != d.DefaultRole || row.SignedExtension != (pins[id] != "") {
			t.Fatalf("%s has stale or missing catalog metadata", id)
		}
		rel, err := filepath.Rel(root, d.Path)
		noErr(t, err, "relative profile path")
		limits, fallback, _ := strings.Cut(row.LimitsFallback, " Fallback: ")
		rule := recommendationRules[id]
		record := packagedAgent{
			AgentProfile: AgentProfile{
				ID: id, Label: row.Label, Role: d.DefaultRole, Status: row.Status,
				Purpose: row.WhenToUse, Limits: limits, Fallback: fallback, ManualReason: manualProfiles[id],
				HostFile: filepath.ToSlash(rel), Default: id == "nexum-worker" || id == "nexum-verifier",
				SignedExtension: row.SignedExtension, Executable: d.CommandSpec != nil,
				ReadOnly: d.ReadOnly, CapabilityTags: d.CapabilityTags, QuotaClass: d.QuotaClass, Signals: rule.signals, Exclusions: rule.exclusions,
			},
			Canonical: agentFileHash(d.Path),
		}
		if (record.ManualReason == "") != (rule.qualifies != nil) || record.Canonical == "" {
			t.Fatalf("%s needs a canonical file and either a decision rule or a manual-only reason", id)
		}
		record.SourceVersion = firstNonEmptyStr(pins[id], "sha256:"+record.Canonical[:16])
		for _, host := range []string{"codex", "claude", "cursor", "opencode"} {
			file := record.HostFile
			if !record.Executable {
				file = "agents/" + id + ".md"
				if host == "codex" {
					file = "agents/" + id + ".toml"
				}
			}
			path := filepath.Join(root, host, file)
			if !record.Executable {
				// A newly generated digest must not bless a stale host role.
				prompt, err := os.ReadFile(path)
				noErr(t, err, "read rendered agent profile")
				label := fmt.Sprintf("`default_role = %q`", d.DefaultRole)
				if host == "codex" {
					label = "# Role: " + d.DefaultRole + " | Sandbox:"
				}
				if !bytes.Contains(prompt, []byte(label)) {
					t.Fatalf("%s: expected runtime role %q in generated profile", path, d.DefaultRole)
				}
			}
			h := agentFileHash(path)
			if h == "" {
				t.Fatalf("%s missing from host %s", file, host)
			}
			switch {
			case record.Executable:
				if h != record.Canonical {
					t.Fatalf("%s executable descriptor differs in %s", id, host)
				}
			case host == "codex":
				record.TOML = h
			default:
				record.Markdown = append(record.Markdown, h)
			}
		}
		slices.Sort(record.Markdown)
		record.Markdown = slices.Compact(record.Markdown)
		line, err := json.Marshal(record)
		noErr(t, err, "encode inventory")
		if i > 0 {
			buf.WriteString(",\n")
		}
		buf.Write(line)
	}
	buf.WriteString("\n]\n")
	if *updateAgentInventory {
		noErr(t, os.WriteFile("agent_inventory.json", buf.Bytes(), 0644), "write packaged inventory")
	} else if !bytes.Equal(buf.Bytes(), inventoryJSON) {
		t.Fatal("agent inventory drifted. Regenerate host packages, then run go generate ./internal/swarm")
	}
}

var manualProfiles = map[string]string{
	"nexum-worker":                    "Use the ordinary worker role without injecting an explicit profile.",
	"nexum-verifier":                  "Enroll an independent verifier according to the active witness policy.",
	"dag-coordinator":                 "Only a configured automated pipeline should supervise a DAG.",
	"swarm-researcher":                "Choose multi-track research explicitly.",
	"red-team-auditor":                "Request an adversarial audit explicitly.",
	"synthesizer":                     "Choose the desired deliverable after upstream reviews settle.",
	"micro-shard-scout":               "Confirm that the check is atomic, read-only and narrowly scoped.",
	"kv-prefix-primer":                "Confirm host caching and a shared context for four or more workers.",
	"fractal-subswarm-architect":      "Confirm the delegation grant and remaining child budget.",
	"hypothesis-tournament-director":  "Choose competing designs, probes and a branch budget first.",
	"topology-dag-refactorer":         "Confirm a persistent bottleneck and disjoint paths.",
	"speculative-hedge-racer":         "Confirm isolated worktrees and approve duplicate spend.",
	"worktree-merge-train":            "Choose the branch integration order and isolation policy.",
	"emergent-knowledge-crystallizer": "Choose which board discussions to distill.",
	"capability-auction-dispatcher":   "Confirm routing constraints and quota headroom.",
	"sealed-veto-councilor":           "Requires a named seat on a sealed ballot.",
	"split-verdict-mediator":          "Confirm a disputed verdict or exhausted rework budget.",
	"spec-defect-renegotiator":        "Requires an explicitly reported specification defect.",
	"breach-incomplete-salvager":      "Confirm failed work is ready for partial closeout.",
	"liveness-deadlock-healer":        "Use the dedicated healer recovery path.",
	"dynamic-steering-controller":     "Requires a large swarm and explicit steering authority.",
	"experimenter":                    "Choose experiment evaluation, promotion, and rollout runs explicitly.",
	"mobile-accord-concierge":         "Choose mobile delivery for an owner decision explicitly.",
	"comlink-remote-executor":         "Confirm the remote target, isolation and transfer scope.",
	"federated-verifier-guild":        "Requires an authorized independent remote verifier.",
	"sandbox-hw-executor":             "Name the hardware target and approve remote execution.",
	"external-ci-incident-responder":  "Confirm the CI incident, isolated checkout and effect permissions.",
	"crypto-proof-verifier":           "Requires a structured proof verification request.",
	"throughput-pacer-daemon":         "Confirm a standing process is warranted by concurrency pressure.",
	"tree-budget-treasurer":           "Requires a configured nested budget.",
	"binding-actuation-executor":      "Requires a decided and authorized binding.",
	"comlink-mesh-broker":             "Confirm remote placement and configured peers.",
	"comlink-event-sentinel":          "Choose standing health observation explicitly.",
	"brokered-verify-worker":          "Requires an allowlisted verification request.",
	"threshold-decrypt-custodian":     "Requires an assigned threshold share and configured participants.",
	"bft-authority-node":              "Requires a configured multi-authority cluster.",
}
