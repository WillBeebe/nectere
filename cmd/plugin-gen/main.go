// Command plugin-gen deterministically generates target-specific Nectere plugin
// bundles and overlay agent manifests from canonical repository sources
// (agents/*/agent.md, agents/*/agent.json, skills/, rules/, pipelines/) and an
// optional declarative ModelProfile JSON file.
//
// Supported targets:
//   - antigravity: portable Antigravity plugin layout
//   - codex:       OpenAI Codex Agent Plugins 1.0.0 bundle
//   - cursor:      Cursor rules, MCP config, and agent bundle
//   - overlay:     legacy agent.json + config.yaml manifests driven by Profile JSON
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/profiletext"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"gopkg.in/yaml.v3"
)

const (
	TargetAntigravity = "antigravity"
	TargetCodex       = "codex"
	TargetCursor      = "cursor"
	TargetOverlay     = "overlay"
)

// Config holds the inputs for a single plugin-gen run.
type Config struct {
	Target      string
	ProfilePath string
	RepoRoot    string
	OutDir      string
	Version     string
	Check       bool
}

type rootPluginMeta struct {
	Author      string
	AuthorEmail string
	Homepage    string
	Repository  string
	Version     string
}

type rawAgentJSON struct {
	Name                    string   `json:"name"`
	Description             string   `json:"description"`
	MainAgent               bool     `json:"main_agent"`
	Subagent                bool     `json:"subagent"`
	Hidden                  bool     `json:"hidden,omitempty"`
	DefaultRole             string   `json:"default_role,omitempty"`
	QuotaClass              string   `json:"quota_class,omitempty"`
	DefaultPermissionPolicy string   `json:"default_permission_policy,omitempty"`
	CapabilityTags          []string `json:"capability_tags,omitempty"`
	CommandSpec             *struct {
		Command        string            `json:"command,omitempty"`
		Binary         string            `json:"binary,omitempty"`
		Args           []string          `json:"args,omitempty"`
		Env            map[string]string `json:"env,omitempty"`
		Protocol       string            `json:"protocol,omitempty"`
		TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	} `json:"command_spec,omitempty"`
}

type agentFrontmatter struct {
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
}

type canonicalAgent struct {
	Slug                    string
	Name                    string
	Description             string
	Tools                   []string
	MainAgent               bool
	Subagent                bool
	Hidden                  bool
	CommandExecutionPolicy  string
	InheritCustomizations   bool
	InheritMCP              bool
	DefaultRole             string
	QuotaClass              string
	DefaultPermissionPolicy string
	CapabilityTags          []string
	HasMutatingTool         bool
	IsExecutable            bool
	ExecCommand             string
	ExecArgs                []string
	ExecProtocol            string
	RawAgentJSON            []byte
	RawAgentMD              []byte
	Body                    string
}

func main() {
	cfg := parseFlags()
	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "plugin-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() Config {
	var cfg Config
	flag.StringVar(&cfg.Target, "target", TargetAntigravity, "generation target: antigravity|codex|cursor|overlay")
	flag.StringVar(&cfg.ProfilePath, "profile", "", "optional path to ModelProfile JSON file (defaults to embedded public profile)")
	flag.StringVar(&cfg.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&cfg.OutDir, "out", "", "output directory (required unless --target=codex or --target=cursor)")
	flag.StringVar(&cfg.Version, "version", "", "plugin version override (defaults to .runtime_version)")
	flag.BoolVar(&cfg.Check, "check", false, "verify files on disk match deterministic output without modifying files")
	flag.Parse()
	cfg.Target = strings.ToLower(strings.TrimSpace(cfg.Target))
	if strings.TrimSpace(cfg.RepoRoot) == "" {
		cfg.RepoRoot = "."
	}
	return cfg
}

func run(cfg Config) error {
	if err := validateTarget(cfg.Target); err != nil {
		return err
	}
	repoRoot, err := filepath.Abs(cfg.RepoRoot)
	if err != nil {
		return fmt.Errorf("resolve repo root: %w", err)
	}
	cfg.RepoRoot = repoRoot

	outDir := strings.TrimSpace(cfg.OutDir)
	if outDir == "" {
		switch cfg.Target {
		case TargetCodex:
			outDir = filepath.Join(repoRoot, "codex")
		case TargetCursor:
			outDir = filepath.Join(repoRoot, "cursor")
		default:
			return fmt.Errorf("--out is required for --target=%s", cfg.Target)
		}
	} else {
		outDir, err = filepath.Abs(outDir)
		if err != nil {
			return fmt.Errorf("resolve out dir: %w", err)
		}
	}
	cfg.OutDir = outDir

	files, err := Generate(cfg)
	if err != nil {
		return err
	}
	if cfg.Check {
		return CheckDir(outDir, files)
	}
	if err := WriteDir(outDir, files); err != nil {
		return err
	}
	fmt.Printf("plugin-gen (%s): wrote %d files to %s\n", cfg.Target, len(files), outDir)
	return nil
}

func validateTarget(target string) error {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case TargetAntigravity, TargetCodex, TargetCursor, TargetOverlay:
		return nil
	default:
		return fmt.Errorf("unsupported target %q (want one of: %s, %s, %s, %s)",
			target, TargetAntigravity, TargetCodex, TargetCursor, TargetOverlay)
	}
}

// Generate computes the deterministic relative-path -> contents map for the
// selected target and profile.
func Generate(cfg Config) (map[string][]byte, error) {
	target := strings.ToLower(strings.TrimSpace(cfg.Target))
	if err := validateTarget(target); err != nil {
		return nil, err
	}
	repoRoot := strings.TrimSpace(cfg.RepoRoot)
	if repoRoot == "" {
		repoRoot = "."
	}

	var (
		profile modelprofile.Profile
		err     error
	)
	if p := strings.TrimSpace(cfg.ProfilePath); p != "" {
		profile, err = modelprofile.LoadFile(p)
		if err != nil {
			return nil, fmt.Errorf("load profile %s: %w", p, err)
		}
	} else {
		profile = modelprofile.PublicDefault()
	}

	meta, err := loadRootPluginMeta(repoRoot)
	if err != nil {
		return nil, err
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = meta.Version
	}
	if version == "" {
		return nil, errors.New("missing plugin version in .runtime_version and plugin.json")
	}

	agents, err := loadCanonicalAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}

	switch target {
	case TargetOverlay:
		return generateOverlay(agents, profile)
	case TargetAntigravity:
		return generateAntigravity(repoRoot, version, agents, profile)
	case TargetCodex:
		return generateCodex(repoRoot, version, meta, agents, profile)
	case TargetCursor:
		return generateCursor(repoRoot, version, meta, agents, profile)
	default:
		return nil, fmt.Errorf("unsupported target %q", target)
	}
}

// WriteDir writes every generated file into outDir, creating parent directories
// and skipping unchanged files.
func WriteDir(outDir string, files map[string][]byte) error {
	for _, rel := range sortedKeys(files) {
		target := filepath.Join(outDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("mkdir %s: %w", filepath.Dir(target), err)
		}
		if existing, err := os.ReadFile(target); err == nil && bytes.Equal(existing, files[rel]) {
			continue
		}
		if err := os.WriteFile(target, files[rel], 0o644); err != nil {
			return fmt.Errorf("write %s: %w", target, err)
		}
	}
	return nil
}

// CheckDir verifies that every generated file in files exists on disk under
// outDir and matches byte-for-byte.
func CheckDir(outDir string, files map[string][]byte) error {
	var diffs []string
	for _, rel := range sortedKeys(files) {
		target := filepath.Join(outDir, filepath.FromSlash(rel))
		got, err := os.ReadFile(target)
		if err != nil {
			diffs = append(diffs, fmt.Sprintf("missing %s (%v)", rel, err))
			continue
		}
		if !bytes.Equal(got, files[rel]) {
			gotSum := sha256.Sum256(got)
			wantSum := sha256.Sum256(files[rel])
			diffs = append(diffs, fmt.Sprintf("drift %s (got=%x want=%x)", rel, gotSum[:6], wantSum[:6]))
		}
	}
	if len(diffs) > 0 {
		return fmt.Errorf("generated output out of sync:\n  - %s", strings.Join(diffs, "\n  - "))
	}
	return nil
}

func loadRootPluginMeta(repoRoot string) (rootPluginMeta, error) {
	var meta rootPluginMeta
	if raw, err := os.ReadFile(filepath.Join(repoRoot, "plugin.json")); err == nil {
		var rawMeta struct {
			Author     json.RawMessage `json:"author"`
			Homepage   string          `json:"homepage"`
			Repository json.RawMessage `json:"repository"`
			Version    string          `json:"version"`
		}
		if err := json.Unmarshal(raw, &rawMeta); err != nil {
			return meta, fmt.Errorf("parse plugin.json: %w", err)
		}
		meta.Homepage = strings.TrimSpace(rawMeta.Homepage)
		meta.Version = strings.TrimSpace(rawMeta.Version)
		if len(rawMeta.Author) > 0 {
			var s string
			if err := json.Unmarshal(rawMeta.Author, &s); err == nil {
				meta.Author = strings.TrimSpace(s)
			} else {
				var obj struct {
					Name  string `json:"name"`
					Email string `json:"email"`
				}
				if err := json.Unmarshal(rawMeta.Author, &obj); err == nil {
					meta.Author = strings.TrimSpace(obj.Name)
					meta.AuthorEmail = strings.TrimSpace(obj.Email)
				}
			}
		}
		if len(rawMeta.Repository) > 0 {
			var s string
			if err := json.Unmarshal(rawMeta.Repository, &s); err == nil {
				meta.Repository = strings.TrimSpace(s)
			} else {
				var obj struct {
					URL string `json:"url"`
				}
				if err := json.Unmarshal(rawMeta.Repository, &obj); err == nil {
					meta.Repository = strings.TrimSpace(obj.URL)
				}
			}
		}
	}
	if rv, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version")); err == nil {
		if v := strings.TrimSpace(string(rv)); v != "" {
			meta.Version = v
		}
	}
	if meta.Author == "" {
		meta.Author = "Will Beebe"
	}
	if meta.Homepage == "" {
		meta.Homepage = "https://github.com/WillBeebe/nectere"
	}
	if meta.Repository == "" {
		meta.Repository = meta.Homepage
	}
	return meta, nil
}

func loadCanonicalAgents(repoRoot string) ([]canonicalAgent, error) {
	agentsDir := filepath.Join(repoRoot, "agents")
	entries, err := os.ReadDir(agentsDir)
	if err != nil {
		return nil, fmt.Errorf("read agents dir: %w", err)
	}
	var slugs []string
	for _, e := range entries {
		if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			slugs = append(slugs, e.Name())
		}
	}
	slices.Sort(slugs)

	out := make([]canonicalAgent, 0, len(slugs))
	for _, slug := range slugs {
		a, err := loadCanonicalAgent(repoRoot, slug)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func loadCanonicalAgent(repoRoot, slug string) (canonicalAgent, error) {
	dir := filepath.Join(repoRoot, "agents", slug)
	if rawMD, err := os.ReadFile(filepath.Join(dir, "agent.md")); err == nil {
		rawMD = profiletext.ForHostRender(slug, rawMD)
		fmStr, body := splitYAMLFrontmatter(string(rawMD))
		var fm agentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			return canonicalAgent{}, fmt.Errorf("parse agents/%s/agent.md frontmatter: %w", slug, err)
		}
		name := strings.TrimSpace(fm.Name)
		if name == "" {
			name = slug
		}
		a := canonicalAgent{
			Slug:                    slug,
			Name:                    name,
			Description:             normalizeSingleLine(fm.Description),
			MainAgent:               fm.MainAgent,
			Subagent:                fm.Subagent,
			Hidden:                  fm.Hidden,
			CommandExecutionPolicy:  strings.ToLower(strings.TrimSpace(fm.CommandExecutionPolicy)),
			InheritCustomizations:   fm.InheritCustomizations,
			InheritMCP:              fm.InheritMCP,
			DefaultRole:             strings.TrimSpace(fm.DefaultRole),
			QuotaClass:              strings.TrimSpace(fm.QuotaClass),
			DefaultPermissionPolicy: strings.TrimSpace(fm.DefaultPermissionPolicy),
			CapabilityTags:          slices.Clone(fm.CapabilityTags),
			RawAgentMD:              rawMD,
			Body:                    strings.TrimSpace(body),
		}
		for _, tn := range fm.Tools {
			tn = strings.TrimSpace(tn)
			if tn == "" {
				continue
			}
			a.Tools = append(a.Tools, tn)
			if isMutatingBuiltinTool(tn) {
				a.HasMutatingTool = true
			}
		}
		if a.DefaultRole == "" {
			a.DefaultRole = inferDefaultRole(a)
		}
		return a, nil
	} else if !os.IsNotExist(err) {
		return canonicalAgent{}, fmt.Errorf("read agents/%s/agent.md: %w", slug, err)
	}

	rawJSON, err := os.ReadFile(filepath.Join(dir, "agent.json"))
	if err != nil {
		return canonicalAgent{}, fmt.Errorf("read agents/%s/agent.json: %w", slug, err)
	}
	var aj rawAgentJSON
	if err := json.Unmarshal(rawJSON, &aj); err != nil {
		return canonicalAgent{}, fmt.Errorf("parse agents/%s/agent.json: %w", slug, err)
	}
	name := strings.TrimSpace(aj.Name)
	if name == "" {
		name = slug
	}
	a := canonicalAgent{
		Slug:                    slug,
		Name:                    name,
		Description:             normalizeSingleLine(aj.Description),
		MainAgent:               aj.MainAgent,
		Subagent:                aj.Subagent,
		Hidden:                  aj.Hidden,
		DefaultRole:             strings.TrimSpace(aj.DefaultRole),
		QuotaClass:              strings.TrimSpace(aj.QuotaClass),
		DefaultPermissionPolicy: strings.TrimSpace(aj.DefaultPermissionPolicy),
		CapabilityTags:          slices.Clone(aj.CapabilityTags),
		RawAgentJSON:            rawJSON,
	}
	if aj.CommandSpec != nil {
		a.IsExecutable = true
		a.ExecCommand = firstNonEmpty(aj.CommandSpec.Command, aj.CommandSpec.Binary)
		a.ExecArgs = slices.Clone(aj.CommandSpec.Args)
		a.ExecProtocol = strings.TrimSpace(aj.CommandSpec.Protocol)
	}
	if a.DefaultRole == "" {
		a.DefaultRole = inferDefaultRole(a)
	}
	return a, nil
}

func isMutatingBuiltinTool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func inferDefaultRole(a canonicalAgent) string {
	switch {
	case a.Name == "dag-coordinator":
		return "coordinator"
	case strings.Contains(a.Name, "verifier") || strings.Contains(a.Name, "witness") ||
		a.Name == "red-team-auditor" || a.Name == "sealed-veto-councilor" ||
		a.Name == "split-verdict-mediator" || a.Name == "constitutional-invariant-guardian":
		return "verifier"
	case strings.Contains(a.Name, "healer"):
		return "healer"
	case a.Name == "brokered-verify-worker" || strings.Contains(a.Name, "verify-worker"):
		return "worker"
	case strings.Contains(a.Name, "broker") || a.Name == "capability-auction-dispatcher":
		return "broker"
	case strings.Contains(a.Name, "actuator") || a.Name == "binding-actuation-executor":
		return "actuator"
	case strings.Contains(a.Name, "pacer") || strings.Contains(a.Name, "treasurer") ||
		strings.Contains(a.Name, "sentinel") || strings.Contains(a.Name, "steering") ||
		strings.Contains(a.Name, "authority") || strings.Contains(a.Name, "custodian") ||
		strings.Contains(a.Name, "operator"):
		return "operator"
	case strings.Contains(a.Name, "planner") || a.Name == "accord-stage-architect" ||
		a.Name == "workspace-conflict-arbiter" || a.Name == "topology-dag-refactorer" ||
		a.Name == "spec-defect-renegotiator" || a.Name == "cross-repo-conductor":
		return "planner"
	default:
		return "worker"
	}
}

func inferAgentTier(a canonicalAgent) string {
	if a.IsExecutable || strings.EqualFold(a.QuotaClass, "zero_token") {
		return "trivial"
	}
	switch strings.ToLower(strings.TrimSpace(a.QuotaClass)) {
	case "trivial", "standard", "complex", "critical":
		return strings.ToLower(strings.TrimSpace(a.QuotaClass))
	case "verifier":
		return "standard"
	}
	switch a.Name {
	case "micro-shard-scout", "context-compactor-reducer":
		return "trivial"
	case "nexum-worker", "swarm-researcher", "red-team-auditor", "synthesizer",
		"fractal-subswarm-architect", "cross-repo-conductor", "accord-stage-architect",
		"hypothesis-tournament-director":
		return "complex"
	default:
		return "standard"
	}
}

func addTreeFiles(dst map[string][]byte, srcRoot, dstPrefix string) error {
	info, err := os.Stat(srcRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		raw, err := os.ReadFile(srcRoot)
		if err != nil {
			return err
		}
		dst[filepath.ToSlash(dstPrefix)] = raw
		return nil
	}
	return filepath.WalkDir(srcRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, path)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		dst[filepath.ToSlash(filepath.Join(dstPrefix, rel))] = raw
		return nil
	})
}

func splitYAMLFrontmatter(raw string) (string, string) {
	norm := strings.ReplaceAll(raw, "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return "", raw
	}
	parts := strings.SplitN(norm, "---\n", 3)
	if len(parts) < 3 {
		return "", raw
	}
	return parts[1], parts[2]
}

func marshalCanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func normalizeTrailingNewline(raw []byte) []byte {
	trimmed := bytes.TrimRight(raw, "\r\n")
	out := make([]byte, len(trimmed)+1)
	copy(out, trimmed)
	out[len(trimmed)] = '\n'
	return out
}

func sortedKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func normalizeSingleLine(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
