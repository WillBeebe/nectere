// Command plugin-gen deterministically generates target-specific Nectere plugin
// bundles and overlay agent manifests from canonical repository sources
// (agents/*/agent.md, agents/*/agent.json, skills/, rules/, pipelines/) and an
// optional declarative ModelProfile JSON file.
//
// Supported targets:
//   - antigravity:   portable Antigravity plugin layout
//   - codex:         OpenAI Codex Agent Plugins 1.0.0 bundle
//   - cursor:        Cursor rules, MCP config, and agent bundle
//   - overlay:       legacy agent.json + config.yaml manifests driven by Profile JSON
//   - agent-plugins: portable Agent Plugins 1.1.0 bundle
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/cmd/plugin-gen/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const (
	TargetAntigravity  = "antigravity"
	TargetCodex        = "codex"
	TargetCursor       = "cursor"
	TargetOverlay      = "overlay"
	TargetAgentPlugins = "agent-plugins"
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

type (
	rootPluginMeta = plugingen.RootPluginMeta
	canonicalAgent = plugingen.AgentSpec
)

func main() {
	cfg := parseFlags()
	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "plugin-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() Config {
	var cfg Config
	flag.StringVar(&cfg.Target, "target", TargetAntigravity, "generation target: antigravity|codex|cursor|overlay|agent-plugins")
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
	if err := plugingen.SyncBundleDir(outDir, files, nil, cfg.Check); err != nil {
		return err
	}
	if !cfg.Check {
		fmt.Printf("plugin-gen (%s): wrote %d files to %s\n", cfg.Target, len(files), outDir)
	}
	return nil
}

func validateTarget(target string) error {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case TargetAntigravity, TargetCodex, TargetCursor, TargetOverlay, TargetAgentPlugins:
		return nil
	default:
		return fmt.Errorf("unsupported target %q (want one of: %s, %s, %s, %s, %s)",
			target, TargetAntigravity, TargetCodex, TargetCursor, TargetOverlay, TargetAgentPlugins)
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

	meta, version, err := plugingen.ResolveMetaAndVersion(repoRoot, cfg.Version)
	if err != nil {
		return nil, err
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
	case TargetAgentPlugins:
		return generateAgentPlugins(repoRoot, version, meta, agents)
	default:
		return nil, fmt.Errorf("unsupported target %q", target)
	}
}

// WriteDir writes every generated file into outDir, creating parent directories
// and skipping unchanged files.
func WriteDir(outDir string, files map[string][]byte) error {
	return plugingen.WriteDir(outDir, files, nil)
}

// CheckDir verifies that every generated file in files exists on disk under
// outDir and matches byte-for-byte.
func CheckDir(outDir string, files map[string][]byte) error {
	return plugingen.CheckDir(outDir, files, nil)
}

func loadCanonicalAgents(repoRoot string) ([]canonicalAgent, error) {
	agents, err := plugingen.LoadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	for i := range agents {
		if agents[i].DefaultRole == "" {
			agents[i].DefaultRole = inferDefaultRole(agents[i])
		}
	}
	return agents, nil
}

func inferDefaultRole(a canonicalAgent) string {
	windows := faritext.Windows(faritext.Substring(a.Name), 64)
	in := decisions.DefaultPluginGenRoleInput()
	in.CanExact = len(windows) == 1
	for _, name := range windows {
		in.Name = name
		if res, err := decisions.PluginGenRole(in); err == nil {
			in.PriorRole = res.Role
		}
	}
	if in.PriorRole == "verify_worker" || in.PriorRole == "none" {
		return "worker"
	}
	return in.PriorRole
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
	return plugingen.AddTreeFiles(dst, srcRoot, dstPrefix)
}

func splitYAMLFrontmatter(raw string) (string, string) {
	return plugingen.SplitYAMLFrontmatter(raw)
}

func marshalCanonicalJSON(v any) ([]byte, error) {
	return plugingen.MarshalCanonicalJSON(v)
}

func normalizeTrailingNewline(raw []byte) []byte {
	return plugingen.NormalizeTrailingNewline(raw)
}
