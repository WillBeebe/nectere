// Command cursor-gen deterministically generates the Cursor plugin bundle under
// cursor/ from the shipped Nectere manifests in agents/, skills/nectere/,
// rules/nectere-routing.md, assets/logo.svg, plugin.json, and .runtime_version.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/cmd/cursor-gen/decisions"
	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

var cursorManagedDirs = []string{".cursor-plugin", "agents", "assets", "hooks", "rules", "skills"}

type options struct {
	RepoRoot string
	OutDir   string
	Version  string
	Check    bool
}

type (
	agentSpec              = plugingen.AgentSpec
	cursorPluginManifest   = plugingen.CursorPluginManifest
	cursorMCPConfig        = plugingen.CursorMCPConfig
	cursorHooksConfig      = plugingen.CursorHooksConfig
	cursorHookItem         = plugingen.CursorHookItem
	cursorAgentFrontmatter = plugingen.CursorAgentFrontmatter
)

func main() {
	opts := parseFlags()
	if err := run(opts); err != nil {
		fmt.Fprintf(os.Stderr, "cursor-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.StringVar(&opts.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&opts.OutDir, "out", "", "output cursor plugin directory (defaults to <repo>/cursor)")
	flag.StringVar(&opts.Version, "version", "", "plugin version override (defaults to .runtime_version)")
	flag.BoolVar(&opts.Check, "check", false, "verify generated files on disk match deterministic output without modifying files")
	flag.Parse()
	if strings.TrimSpace(opts.RepoRoot) == "" {
		opts.RepoRoot = "."
	}
	return opts
}

func run(opts options) error {
	repoRoot, err := filepath.Abs(opts.RepoRoot)
	if err != nil {
		return fmt.Errorf("resolve repo root: %w", err)
	}
	outDir := opts.OutDir
	if strings.TrimSpace(outDir) == "" {
		outDir = filepath.Join(repoRoot, "cursor")
	} else if outDir, err = filepath.Abs(outDir); err != nil {
		return fmt.Errorf("resolve out dir: %w", err)
	}

	files, err := Generate(repoRoot, opts.Version)
	if err != nil {
		return err
	}
	if err := plugingen.SyncBundleDir(outDir, files, cursorManagedDirs, opts.Check); err != nil {
		return err
	}
	if !opts.Check {
		fmt.Printf("cursor-gen: wrote %d files to %s\n", len(files), outDir)
	}
	return nil
}

// Generate computes the deterministic map of relative-path -> file contents for
// the Cursor plugin bundle under cursor/.
func Generate(repoRoot, versionOverride string) (map[string][]byte, error) {
	meta, version, err := plugingen.ResolveMetaAndVersion(repoRoot, versionOverride)
	if err != nil {
		return nil, err
	}
	agents, err := plugingen.LoadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}
	for i := range agents {
		if agents[i].DefaultRole == "" {
			agents[i].DefaultRole = inferDefaultRole(agents[i])
		}
	}
	return plugingen.GenerateCursorBundle(repoRoot, version, meta, agents, "nectere", plugingen.CursorDefaultModel)
}

func inferDefaultRole(a agentSpec) string {
	windows := faritext.Windows(faritext.Substring(a.Name), 64)
	in := decisions.DefaultDecideCursorGenRoleInput()
	if len(windows) > 1 {
		in.CanExact = []uint16{0}
	}
	for _, name := range windows {
		in.Name = name
		if role, err := decisions.DecideCursorGenRole(in); err == nil {
			in.PriorRole = role
		}
	}
	if in.PriorRole == "verify_worker" || in.PriorRole == "none" {
		return "worker"
	}
	return in.PriorRole
}

func writeDir(outDir string, files map[string][]byte, managedDirs []string) error {
	return plugingen.WriteDir(outDir, files, managedDirs)
}

func checkDir(outDir string, files map[string][]byte, managedDirs []string) error {
	return plugingen.CheckDir(outDir, files, managedDirs)
}

func splitYAMLFrontmatter(raw string) (string, string) {
	return plugingen.SplitYAMLFrontmatter(raw)
}

func normalizeTrailingNewline(raw []byte) []byte {
	return plugingen.NormalizeTrailingNewline(raw)
}
