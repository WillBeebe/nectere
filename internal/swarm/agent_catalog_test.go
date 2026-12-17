package swarm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type catalogEntry struct {
	Label           string
	Identifier      string
	Role            string
	Status          string
	SignedExtension bool
	WhenToUse       string
	LimitsFallback  string
}

func firstBacktickToken(s string) (string, bool) {
	start := strings.IndexByte(s, '`')
	if start < 0 {
		return "", false
	}
	rest := s[start+1:]
	end := strings.IndexByte(rest, '`')
	if end <= 0 {
		return "", false
	}
	return rest[:end], true
}

func parseCatalogRows(markdown string) ([]catalogEntry, error) {
	var out []catalogEntry
	for lineNo, raw := range strings.Split(markdown, "\n") {
		line := strings.TrimSpace(raw)
		if !strings.HasPrefix(line, "|") || !strings.HasSuffix(line, "|") {
			continue
		}
		parts := strings.Split(line[1:len(line)-1], "|")
		if len(parts) != 6 {
			return nil, fmt.Errorf("line %d: expected 6 table columns, got %d: %q", lineNo+1, len(parts), line)
		}
		first := strings.TrimSpace(parts[0])
		if first == "Plain-language label" || strings.HasPrefix(first, "---") || strings.HasPrefix(first, ":---") {
			continue
		}
		id, ok := firstBacktickToken(parts[1])
		if !ok {
			return nil, fmt.Errorf("line %d: identifier cell missing backticks: %q", lineNo+1, parts[1])
		}
		role, ok := firstBacktickToken(parts[2])
		if !ok {
			return nil, fmt.Errorf("line %d: role cell missing backticks: %q", lineNo+1, parts[2])
		}
		status, ok := firstBacktickToken(parts[3])
		if !ok {
			return nil, fmt.Errorf("line %d: status cell missing backticks: %q", lineNo+1, parts[3])
		}
		out = append(out, catalogEntry{
			Label:           first,
			Identifier:      id,
			Role:            role,
			Status:          status,
			SignedExtension: strings.Contains(parts[3], "(signed extension)"),
			WhenToUse:       strings.TrimSpace(parts[4]),
			LimitsFallback:  strings.TrimSpace(parts[5]),
		})
	}
	return out, nil
}

func TestAgentCatalog_MatchesShippedRegistry(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs root")

	reg, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	noErr(t, err, "LoadAgentRegistry")

	catalogBytes, err := os.ReadFile(filepath.Join(root, "docs", "agent-catalog.md"))
	noErr(t, err, "read docs/agent-catalog.md")

	entries, err := parseCatalogRows(string(catalogBytes))
	noErr(t, err, "parse docs/agent-catalog.md")

	lockBytes, err := os.ReadFile(filepath.Join(root, "extensions.lock.json"))
	noErr(t, err, "read extensions.lock.json")

	var lockFile struct {
		Packages []struct {
			Name    string `json:"name"`
			Witness bool   `json:"witness"`
		} `json:"packages"`
	}
	noErr(t, json.Unmarshal(lockBytes, &lockFile), "parse extensions.lock.json")

	lockExt := make(map[string]bool, len(lockFile.Packages))
	lockWitness := make(map[string]bool, len(lockFile.Packages))
	for _, pkg := range lockFile.Packages {
		lockExt[pkg.Name] = true
		if pkg.Witness {
			lockWitness[pkg.Name] = true
		}
	}

	byID := make(map[string]catalogEntry, len(entries))
	seenLabels := make(map[string]string, len(entries))
	for _, entry := range entries {
		if _, dup := byID[entry.Identifier]; dup {
			t.Fatalf("duplicate agent identifier %q in docs/agent-catalog.md", entry.Identifier)
		}
		byID[entry.Identifier] = entry

		wantTrue(t, entry.Label != "", "empty display label for %q", entry.Identifier)
		wantTrue(t, entry.Label != entry.Identifier, "display label for %q must use plain language, not raw slug", entry.Identifier)
		wantTrue(t, !strings.Contains(entry.Label, "`"), "display label for %q should not contain backticks: %q", entry.Identifier, entry.Label)
		if prev, dup := seenLabels[strings.ToLower(entry.Label)]; dup {
			t.Fatalf("duplicate plain-language label %q for %q and %q", entry.Label, prev, entry.Identifier)
		}
		seenLabels[strings.ToLower(entry.Label)] = entry.Identifier

		wantTrue(t, entry.WhenToUse != "", "empty usage guidance for %q", entry.Identifier)
		wantTrue(t, entry.LimitsFallback != "", "empty limits/fallback guidance for %q", entry.Identifier)
	}

	wantEq(t, len(byID), reg.Len(), "catalog entry count vs registry")

	styleCounts := map[string]int{}
	for _, desc := range reg.List() {
		styleCounts[desc.Style]++
		entry, ok := byID[desc.Name]
		wantTrue(t, ok, "shipped agent %q missing from docs/agent-catalog.md", desc.Name)
		wantEq(t, entry.Role, desc.DefaultRole, desc.Name, "default role")

		switch desc.Style {
		case "main":
			wantEq(t, entry.Status, "core", desc.Name, "core status")
		case "subagent":
			wantTrue(t, entry.Status == "specialist" || entry.Status == "experimental",
				"subagent %q has unexpected status %q", desc.Name, entry.Status)
		case "executable":
			wantEq(t, entry.Status, "executable", desc.Name, "executable status")
			_, err := executableLaunchSpec(&MemberRecord{Name: desc.Name, Agent: desc.Name, Role: desc.DefaultRole, Transport: TransportExec}, &desc, "")
			noErr(t, err, "managed launch contract for "+desc.Name)
		default:
			t.Fatalf("unexpected registry style %q for %q", desc.Style, desc.Name)
		}

		if entry.Status == "experimental" || entry.Status == "executable" {
			wantTrue(t, strings.Contains(strings.ToLower(entry.LimitsFallback), "fallback:"),
				"%s (%s) must document an explicit fallback in Limits & fallback: %q", desc.Name, entry.Status, entry.LimitsFallback)
		}

		wantEq(t, entry.SignedExtension, lockExt[desc.Name], desc.Name, "signed extension badge")
		if desc.ExtensionHelper {
			wantTrue(t, entry.SignedExtension, "extension helper %q must be marked as a signed extension", desc.Name)
		}
		if desc.ExtensionWitness {
			wantEq(t, desc.DefaultRole, RoleVerifier, desc.Name, "extension witness role")
			wantTrue(t, lockWitness[desc.Name], "extension witness %q missing witness flag in extensions.lock.json", desc.Name)
		}
	}

	for id := range byID {
		_, ok := reg.Get(id)
		wantTrue(t, ok, "catalog lists unknown agent %q absent from shipped registry", id)
	}

	wantEq(t, styleCounts["main"], 6, "core profile count")
	wantEq(t, styleCounts["subagent"], 27, "specialist/experimental subagent count")
	wantEq(t, styleCounts["executable"], 10, "executable helper count")

	wantEq(t, byID["constitutional-invariant-guardian"].Label, "Check project rules", "plan example display label")
	wantEq(t, byID["swarm-researcher"].Label, "Brainstorm Swarm", "research workflow display label")
}

func TestDocsNavigation_FirstRunAndOptionalEcosystem(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs root")

	readmeBytes, err := os.ReadFile(filepath.Join(root, "README.md"))
	noErr(t, err, "read README.md")
	readme := string(readmeBytes)

	for _, required := range []string{
		"## Run Your First Local Task",
		"docs/first-swarm.md",
		"docs/agent-catalog.md",
		"docs/EXTENSIONS.md",
		"docs/ecosystem.md",
		"### Keeping source files manageable",
		"NECTERE_FILE_LENGTH_ADVISORIES=0",
	} {
		wantTrue(t, strings.Contains(readme, required), "README.md missing %q", required)
	}
	wantTrue(t, !strings.Contains(readme, "## Part of the ContainerLabs Agent Stack"),
		"README.md should move the ContainerLabs stack list to docs/ecosystem.md")

	ecosystemBytes, err := os.ReadFile(filepath.Join(root, "docs", "ecosystem.md"))
	noErr(t, err, "read docs/ecosystem.md")
	ecosystem := string(ecosystemBytes)

	for _, required := range []string{
		"COOPERATION_CLI.md",
		"FIDES.md",
		"VESTIGIUM.md",
		"EXTENSIONS.md",
		"https://comlink.fyi",
		"https://nexum.fyi",
	} {
		wantTrue(t, strings.Contains(ecosystem, required), "docs/ecosystem.md missing %q", required)
	}
}
