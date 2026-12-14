package profiletext

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type agentFrontmatterMeta struct {
	Name                    string   `yaml:"name"`
	Description             string   `yaml:"description"`
	Tools                   []string `yaml:"tools"`
	MainAgent               bool     `yaml:"mainAgent"`
	Subagent                bool     `yaml:"subagent"`
	Hidden                  bool     `yaml:"hidden"`
	CommandExecutionPolicy  string   `yaml:"commandExecutionPolicy"`
	InheritCustomizations   bool     `yaml:"inheritCustomizations"`
	InheritMCP              bool     `yaml:"inheritMcp"`
	DefaultRole             string   `yaml:"default_role"`
	QuotaClass              string   `yaml:"quota_class"`
	DefaultPermissionPolicy string   `yaml:"default_permission_policy"`
	CapabilityTags          []string `yaml:"capability_tags"`
	Model                   string   `yaml:"model"`
}

func parseAgentFrontmatter(t *testing.T, label string, raw []byte) agentFrontmatterMeta {
	t.Helper()
	norm := strings.ReplaceAll(string(raw), "\r\n", "\n")
	parts := strings.SplitN(norm, "---\n", 3)
	if len(parts) < 3 || parts[0] != "" {
		t.Fatalf("%s missing YAML frontmatter delimiters", label)
	}
	var fm agentFrontmatterMeta
	if err := yaml.Unmarshal([]byte(parts[1]), &fm); err != nil {
		t.Fatalf("unmarshal %s frontmatter: %v", label, err)
	}
	return fm
}

func TestForHostRender_PinnedSignedMirrorsAndMetadataParity(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}

	wantSlugs := []string{
		"emergent-knowledge-crystallizer",
		"federated-verifier-guild",
		"mobile-accord-concierge",
	}
	gotSlugs := make([]string, 0, len(pinnedOverrides))
	for slug := range pinnedOverrides {
		gotSlugs = append(gotSlugs, slug)
	}
	slices.Sort(gotSlugs)
	if !slices.Equal(gotSlugs, wantSlugs) {
		t.Fatalf("pinned overrides = %v, want %v", gotSlugs, wantSlugs)
	}

	staleNexumRe := regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)

	for _, slug := range wantSlugs {
		t.Run(slug, func(t *testing.T) {
			signedPath := filepath.Join(root, "agents", slug, "agent.md")
			signedRaw, err := os.ReadFile(signedPath)
			if err != nil {
				t.Fatalf("read %s: %v", signedPath, err)
			}
			proposedPath := filepath.Join(root, "internal", "profiletext", "proposed", slug+".md")
			proposedRaw, err := os.ReadFile(proposedPath)
			if err != nil {
				t.Fatalf("read %s: %v", proposedPath, err)
			}

			got := ForHostRender(slug, signedRaw)
			if !bytes.Equal(got, proposedRaw) {
				t.Fatalf("ForHostRender(%q, signed) did not return embedded proposed profile", slug)
			}
			if bytes.Equal(got, signedRaw) {
				t.Fatalf("ForHostRender(%q, signed) unexpectedly matched unchanged signed input", slug)
			}
			if match := staleNexumRe.FindString(string(got)); match != "" {
				t.Errorf("rendered %s still contains stale Nexum release string %q", slug, match)
			}

			// Mutating the returned slice must not corrupt embedded state.
			mutated := got
			mutated[0] ^= 0xff
			again := ForHostRender(slug, signedRaw)
			if !bytes.Equal(again, proposedRaw) {
				t.Fatalf("mutating returned slice corrupted subsequent ForHostRender(%q) call", slug)
			}

			// Tool, role, and permission metadata must stay identical between signed mirror and rendered output.
			origFM := parseAgentFrontmatter(t, signedPath, signedRaw)
			renderedFM := parseAgentFrontmatter(t, proposedPath, again)
			if strings.TrimSpace(renderedFM.Description) == "" {
				t.Errorf("%s rendered description must not be empty", slug)
			}
			origFM.Description = ""
			renderedFM.Description = ""
			if origFM.Name != renderedFM.Name ||
				!slices.Equal(origFM.Tools, renderedFM.Tools) ||
				origFM.MainAgent != renderedFM.MainAgent ||
				origFM.Subagent != renderedFM.Subagent ||
				origFM.Hidden != renderedFM.Hidden ||
				origFM.CommandExecutionPolicy != renderedFM.CommandExecutionPolicy ||
				origFM.InheritCustomizations != renderedFM.InheritCustomizations ||
				origFM.InheritMCP != renderedFM.InheritMCP ||
				origFM.DefaultRole != renderedFM.DefaultRole ||
				origFM.QuotaClass != renderedFM.QuotaClass ||
				origFM.DefaultPermissionPolicy != renderedFM.DefaultPermissionPolicy ||
				!slices.Equal(origFM.CapabilityTags, renderedFM.CapabilityTags) ||
				origFM.Model != renderedFM.Model {
				t.Fatalf("%s tool/role/permission metadata drifted:\n  signed:   %+v\n  rendered: %+v", slug, origFM, renderedFM)
			}
		})
	}
}

func TestForHostRender_DigestMismatchAndUnpinnedPassThrough(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}

	pinnedSlugs := []string{
		"emergent-knowledge-crystallizer",
		"federated-verifier-guild",
		"mobile-accord-concierge",
	}
	signedBySlug := make(map[string][]byte, len(pinnedSlugs))
	for _, slug := range pinnedSlugs {
		raw, err := os.ReadFile(filepath.Join(root, "agents", slug, "agent.md"))
		if err != nil {
			t.Fatalf("read agents/%s/agent.md: %v", slug, err)
		}
		signedBySlug[slug] = raw
	}

	for i, slug := range pinnedSlugs {
		orig := signedBySlug[slug]
		otherSlug := pinnedSlugs[(i+1)%len(pinnedSlugs)]

		appended := append(slices.Clone(orig), '\n')
		if got := ForHostRender(slug, appended); !bytes.Equal(got, appended) {
			t.Errorf("%s: appended-byte digest mismatch was unexpectedly rewritten", slug)
		}

		flipped := slices.Clone(orig)
		flipped[len(flipped)/2] ^= 0x01
		if got := ForHostRender(slug, flipped); !bytes.Equal(got, flipped) {
			t.Errorf("%s: flipped-byte digest mismatch was unexpectedly rewritten", slug)
		}

		if got := ForHostRender(slug, []byte{}); len(got) != 0 {
			t.Errorf("%s: empty input was unexpectedly rewritten (len=%d)", slug, len(got))
		}
		if got := ForHostRender(slug, nil); got != nil {
			t.Errorf("%s: nil input was unexpectedly rewritten", slug)
		}

		// Already-rendered proposed bytes must pass through unchanged.
		rendered := ForHostRender(slug, orig)
		if got := ForHostRender(slug, rendered); !bytes.Equal(got, rendered) {
			t.Errorf("%s: rendered bytes were not idempotent on second call", slug)
		}

		// Exact signed bytes of a different pinned slug must not match under this slug.
		if got := ForHostRender(slug, signedBySlug[otherSlug]); !bytes.Equal(got, signedBySlug[otherSlug]) {
			t.Errorf("%s: cross-slug signed bytes (%s) were unexpectedly rewritten", slug, otherSlug)
		}

		// Unknown / unpinned slug must return signed bytes unchanged.
		if got := ForHostRender("unpinned-agent", orig); !bytes.Equal(got, orig) {
			t.Errorf("unpinned slug unexpectedly rewrote signed bytes of %s", slug)
		}
		if got := ForHostRender("", orig); !bytes.Equal(got, orig) {
			t.Errorf("empty slug unexpectedly rewrote signed bytes of %s", slug)
		}
	}

	// All other canonical agents/*/agent.md files must pass through unchanged.
	agentMDs, err := filepath.Glob(filepath.Join(root, "agents", "*", "agent.md"))
	if err != nil {
		t.Fatalf("glob agents/*/agent.md: %v", err)
	}
	unpinnedChecked := 0
	for _, abs := range agentMDs {
		slug := filepath.Base(filepath.Dir(abs))
		if _, isPinned := signedBySlug[slug]; isPinned {
			continue
		}
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatalf("read %s: %v", abs, err)
		}
		if got := ForHostRender(slug, raw); !bytes.Equal(got, raw) {
			t.Errorf("unpinned canonical agent %s was unexpectedly modified", slug)
		}
		unpinnedChecked++
	}
	if unpinnedChecked == 0 {
		t.Fatalf("expected unpinned canonical agents under agents/")
	}
}
