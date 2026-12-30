// Package bundles verifies packaged Nectere release tarballs and .mcpb archives without running cross-built binaries.
package bundles

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/citools/cipolicy"
)

var (
	CoreHosts      = []string{"nectere"}
	HostTarBundles = []string{
		"codex-nectere",
		"cursor-nectere",
		"claude-nectere",
		"opencode-nectere",
		"agent-plugins-nectere",
	}
	Commands = []string{
		"nectere-ext", "dag-ctl", "fides", "nectere-guides", "nectere-tapers", "nectere-fari-gateway",
		"nectere-mcp", "nectere-hook", "nectere-gate-witness", "nectere-proof-verifier", "nectere-pacer",
		"nectere-budget-treasurer", "nectere-liveness-detector", "nectere-actuator", "nectere-mesh-broker",
		"nectere-event-sentinel", "nectere-exec", "nectere-compute", "nectere-obligations", "nectere-voice",
	}
	BaseBundleDocs = []string{
		"README.md", "docs/first-swarm.md", "docs/FIDES.md", "docs/EXTENSIONS.md",
		"docs/fari.md", "docs/fari-gateway.md", "docs/model-guides.md", "docs/model-tapers.md",
		"internal/modelguide/guides/catalog.json",
		"internal/modeltaper/tapers/catalog.json",
		"internal/recordpolicy/recording.fari",
		"docs/agent-catalog.md", "docs/ecosystem.md", "docs/obligations.md",
		"docs/nectere-extension.schema.json", "docs/nectere-2.md", "extensions.lock.json",
		"fides/testdata/handoff.json", "fides/testdata/pins.json", "fides/testdata/standing.json",
		"fides/testdata/portable/proofs.json", "fides/testdata/portable/pins.json",
		"fides/testdata/portable/binding-a.json", "fides/testdata/portable/binding-b.json",
		"fides/testdata/portable/attestation.json", "fides/testdata/portable/standing.json",
		"docs/images/swarm.svg", "docs/images/task-review.svg", "docs/images/plugin.svg",
	}
)

type ExtManifest struct {
	Name         string   `json:"name"`
	Revision     string   `json:"revision"`
	Capabilities []string `json:"capabilities"`
	Files        []struct {
		Path string `json:"path"`
	} `json:"files"`
}

type BuildDep struct {
	Path    string          `json:"Path"`
	Version string          `json:"Version"`
	Replace json.RawMessage `json:"Replace"`
}

type BuildSetting struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

type BuildInfoJSON struct {
	Path     string         `json:"Path"`
	Deps     []BuildDep     `json:"Deps"`
	Settings []BuildSetting `json:"Settings"`
}

// Deps contains hooks for building/running external go/nectere-ext checks in tests or production.
type Deps struct {
	InspectBinary func(binPath string) (BuildInfoJSON, error)
	VerifyExt     func(rootDir, targetOS, arch, extBin string) error
	BuildExtBin   func(repoRoot, tempDir string) (string, error)
	ResolveGitSHA func(repoRoot, sha string) (string, error)
}

func hostGoEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOOS=") || strings.HasPrefix(kv, "GOARCH=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

func defaultInspectBinary(binPath string) (BuildInfoJSON, error) {
	out, err := exec.Command("go", "version", "-m", "-json", binPath).Output()
	if err != nil {
		return BuildInfoJSON{}, fmt.Errorf("go version -m -json %s: %w", binPath, err)
	}
	var info BuildInfoJSON
	if err := json.Unmarshal(out, &info); err != nil {
		return BuildInfoJSON{}, fmt.Errorf("parse go version JSON for %s: %w", binPath, err)
	}
	return info, nil
}

func defaultBuildExtBin(repoRoot, tempDir string) (string, error) {
	exeName := "nectere-ext"
	if runtime.GOOS == "windows" {
		exeName = "nectere-ext.exe"
	}
	outPath := filepath.Join(tempDir, exeName)
	cmd := exec.Command("go", "build", "-o", outPath, "./cmd/nectere-ext")
	cmd.Dir = repoRoot
	cmd.Env = hostGoEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build nectere-ext verifier: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return outPath, nil
}

func defaultVerifyExt(rootDir, targetOS, arch, extBin string) error {
	var cmd *exec.Cmd
	if extBin != "" {
		cmd = exec.Command(extBin, "verify", "--plugin", rootDir, "--target", targetOS+"/"+arch)
	} else {
		cmd = exec.Command("go", "run", "./cmd/nectere-ext", "verify", "--plugin", rootDir, "--target", targetOS+"/"+arch)
	}
	cmd.Env = hostGoEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s verify failed: %w (%s)", extBin, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func defaultResolveGitSHA(repoRoot, sha string) (string, error) {
	cmd := exec.Command("git", "rev-parse", "--verify", "--end-of-options", sha+"^{commit}")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("could not resolve GITHUB_SHA %s to a commit in this checkout", sha)
	}
	return strings.TrimSpace(string(out)), nil
}

func withDefaultDeps(d Deps) Deps {
	if d.InspectBinary == nil {
		d.InspectBinary = defaultInspectBinary
	}
	if d.VerifyExt == nil {
		d.VerifyExt = defaultVerifyExt
	}
	if d.BuildExtBin == nil {
		d.BuildExtBin = defaultBuildExtBin
	}
	if d.ResolveGitSHA == nil {
		d.ResolveGitSHA = defaultResolveGitSHA
	}
	return d
}

// LoadBundleDocs returns BUNDLE_DOCS including dynamic catalog guide/taper .fari entries.
func LoadBundleDocs(repoRoot string) ([]string, error) {
	docs := append([]string(nil), BaseBundleDocs...)
	guidesRaw, err := os.ReadFile(filepath.Join(repoRoot, "internal/modelguide/guides/catalog.json"))
	if err != nil {
		return nil, err
	}
	var guides map[string]any
	if err := json.Unmarshal(guidesRaw, &guides); err != nil {
		return nil, fmt.Errorf("guides catalog.json: %w", err)
	}
	for g := range guides {
		docs = append(docs, "internal/modelguide/guides/"+g+".fari")
	}

	tapersRaw, err := os.ReadFile(filepath.Join(repoRoot, "internal/modeltaper/tapers/catalog.json"))
	if err != nil {
		return nil, err
	}
	var tapers map[string]any
	if err := json.Unmarshal(tapersRaw, &tapers); err != nil {
		return nil, fmt.Errorf("tapers catalog.json: %w", err)
	}
	for tp := range tapers {
		docs = append(docs, "internal/modeltaper/tapers/"+tp+".fari")
	}
	return docs, nil
}

// PinnedManifests loads each pinned extension object referenced in extensions.lock.json.
func PinnedManifests(repoRoot string) ([]ExtManifest, error) {
	lockBytes, err := os.ReadFile(filepath.Join(repoRoot, "extensions.lock.json"))
	if err != nil {
		return nil, err
	}
	var lock struct {
		Packages []struct {
			ManifestSHA256 string `json:"manifest_sha256"`
		} `json:"packages"`
	}
	if err := json.Unmarshal(lockBytes, &lock); err != nil {
		return nil, err
	}
	out := make([]ExtManifest, 0, len(lock.Packages))
	for _, entry := range lock.Packages {
		objBytes, err := os.ReadFile(filepath.Join(repoRoot, "extensions/objects", entry.ManifestSHA256))
		if err != nil {
			return nil, err
		}
		var m ExtManifest
		if err := json.Unmarshal(objBytes, &m); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func roleForCommand(cmd string) cipolicy.CommandRole {
	switch cmd {
	case "dag-runner":
		return cipolicy.CommandRoleRoleDagRunner
	case "nectere-pacer", "nectere-gate-witness":
		return cipolicy.CommandRoleRoleExternal
	case "nectere-tui":
		return cipolicy.CommandRoleRoleTUI
	default:
		return cipolicy.CommandRoleRoleStandard
	}
}

func hostChoice(host string, isMCPB bool) (cipolicy.BundleHost, error) {
	if isMCPB {
		return cipolicy.BundleHostHostClaudeMcpb, nil
	}
	switch host {
	case "nectere":
		return cipolicy.BundleHostHostNectere, nil
	case "codex-nectere":
		return cipolicy.BundleHostHostCodex, nil
	case "cursor-nectere":
		return cipolicy.BundleHostHostCursor, nil
	case "claude-nectere":
		return cipolicy.BundleHostHostClaudeTar, nil
	case "opencode-nectere":
		return cipolicy.BundleHostHostOpenCode, nil
	case "agent-plugins-nectere":
		return cipolicy.BundleHostHostAgentPlugins, nil
	default:
		return 0, fmt.Errorf("unknown bundle host: %s", host)
	}
}

// reviewedDeps lists the sibling modules a shipped dag-runner must link, at the
// versions go.mod selects. Update it in the same change as go.mod:
// TestReviewedDepsMatchGoMod fails otherwise.
var reviewedDeps = []struct{ name, version string }{
	{"comlink", "v1.9.0"},
	{"eventum", "v0.6.3"},
	{"fari/wire", "v0.5.0"},
	{"nexum/v3", "v3.13.0"},
}

func verifyBinaryInfo(repoRoot, command string, info BuildInfoJSON, expectedSettings map[string]string, manifests []ExtManifest) error {
	return verifyBinaryInfoWithVoice(repoRoot, command, info, expectedSettings, manifests, resolvedVoiceSpec{flavor: VoiceFlavorStock})
}

func verifyBinaryInfoWithVoice(repoRoot, command string, info BuildInfoJSON, expectedSettings map[string]string, manifests []ExtManifest, voice resolvedVoiceSpec) error {
	cp, err := cipolicy.ResolveCommandPolicy(roleForCommand(command))
	if err != nil {
		return err
	}
	settings := make(map[string]string, len(info.Settings))
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	if cp.NeedsPinnedDeps() {
		deps := make(map[string]struct {
			Version string
			Replace bool
		}, len(info.Deps))
		for _, d := range info.Deps {
			hasReplace := hasReplaceDirective(d)
			deps[d.Path] = struct {
				Version string
				Replace bool
			}{Version: d.Version, Replace: hasReplace}
		}
		for _, p := range reviewedDeps {
			dep, ok := deps["github.com/WillBeebe/"+p.name]
			if !ok || dep.Version != p.version || dep.Replace {
				return fmt.Errorf("%s must link the reviewed %s %s", command, p.name, p.version)
			}
		}
	}

	isEnhancedVoice := command == VoiceBinaryName && voice.flavor == VoiceFlavorEnhanced
	if cp.ModuleKind() == cipolicy.ModuleKindModNectereV2 && !isEnhancedVoice {
		for _, d := range info.Deps {
			if d.Path == adaConversationModulePath {
				return fmt.Errorf("%s must not link %s (%s)", command, adaConversationModulePath, d.Version)
			}
		}
	}

	var module string
	switch cp.ModuleKind() {
	case cipolicy.ModuleKindModNectereV2:
		module = "nectere/v2"
	case cipolicy.ModuleKindModNectereExt:
		module = "nectere-extensions"
	case cipolicy.ModuleKindModClaudeTUI:
		module = "nectere/claude/tui"
	}
	if isEnhancedVoice {
		if err := verifyVoiceBuildInfo(info, VoiceFlavorEnhanced, voice.manifest); err != nil {
			return err
		}
		module = "nectere/voice"
	} else if command == VoiceBinaryName {
		if err := verifyVoiceBuildInfo(info, VoiceFlavorStock, nil); err != nil {
			return err
		}
	}
	wantPath := "github.com/WillBeebe/" + module + "/cmd/" + command
	if info.Path != wantPath {
		return fmt.Errorf("%s contains the wrong command: %s", command, info.Path)
	}

	merged := make(map[string]string, len(expectedSettings)+2)
	for k, v := range expectedSettings {
		merged[k] = v
	}
	if isEnhancedVoice {
		if _, needRev := merged["vcs.revision"]; needRev && voice.manifest.VCSRevision == "" {
			return errors.New("enhanced nectere-voice manifest missing vcs_revision")
		}
		if voice.manifest.VCSRevision != "" {
			merged["vcs.revision"] = voice.manifest.VCSRevision
			merged["vcs.modified"] = "false"
		} else {
			delete(merged, "vcs.revision")
			delete(merged, "vcs.modified")
		}
	}
	if cp.NeedsExternalRev() {
		var revisions []string
		for _, m := range manifests {
			for _, f := range m.Files {
				if f.Path == "bin/"+command {
					revisions = append(revisions, m.Revision)
					break
				}
			}
		}
		if len(revisions) != 1 {
			return fmt.Errorf("missing or ambiguous revision for %s", command)
		}
		merged["vcs.revision"] = revisions[0]
		merged["vcs.modified"] = "false"
	}
	for k, want := range merged {
		if got := settings[k]; got != want {
			return fmt.Errorf("%s has %s=%q, expected %q", command, k, got, want)
		}
	}
	return nil
}

func isSelected(member string) bool {
	if member == "bin/nectere-pacer" || member == "bin/nectere-gate-witness" ||
		member == "extensions.lock.json" || member == "extensions/index.json" {
		return true
	}
	return strings.HasPrefix(member, "extensions/objects/") ||
		strings.HasPrefix(member, "agents/") ||
		strings.HasPrefix(member, "sidecars/dag_runner/executable-agents/")
}

func saveSelected(rootDir, member string, r io.Reader, mode os.FileMode, seen map[string]bool) error {
	parts := strings.Split(member, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("unsafe or duplicate member: %s", member)
		}
	}
	if strings.Contains(member, "\\") || seen[member] {
		return fmt.Errorf("unsafe or duplicate member: %s", member)
	}
	seen[member] = true
	target := filepath.Join(append([]string{rootDir}, parts...)...)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, r)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Chmod(target, mode&0o777)
}

func verifyExtensions(repoRoot, rootDir, targetOS, arch, host, extBin string, manifests []ExtManifest, policy cipolicy.BundlePolicy, deps Deps) error {
	bundledLock, err := os.ReadFile(filepath.Join(rootDir, "extensions.lock.json"))
	if err != nil {
		return err
	}
	checkoutLock, err := os.ReadFile(filepath.Join(repoRoot, "extensions.lock.json"))
	if err != nil {
		return err
	}
	if !bytes.Equal(bundledLock, checkoutLock) {
		return errors.New("bundled extensions.lock.json differs from checkout")
	}
	if policy.ChecksFlatAgents() {
		generator := strings.TrimSuffix(host, "-nectere")
		suffix := ".md"
		if policy.AgentToml() {
			suffix = ".toml"
		}
		for _, m := range manifests {
			if slices.Contains(m.Capabilities, "agent") {
				profileRel := filepath.Join("agents", m.Name+suffix)
				got, err := os.ReadFile(filepath.Join(rootDir, profileRel))
				if err != nil {
					return err
				}
				want, err := os.ReadFile(filepath.Join(repoRoot, generator, profileRel))
				if err != nil {
					return err
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("bundled %s differs from %s generator output", filepath.ToSlash(profileRel), generator)
				}
			}
		}
	}
	return deps.VerifyExt(rootDir, targetOS, arch, extBin)
}

func VerifyPortableConfig(configs map[string]map[string]any) error {
	const base = "https://agent-plugins.org/schemas/1.1.0/"
	for _, spec := range []struct{ file, schema string }{
		{"plugin.json", "plugin"},
		{"mcp.json", "mcp"},
		{"hooks.json", "hooks"},
	} {
		cfg := configs[spec.file]
		if cfg == nil || cfg["$schema"] != base+spec.schema+".schema.json" {
			return fmt.Errorf("incorrect portable schema in %s", spec.file)
		}
	}
	if configs["plugin.json"]["name"] != "nectere" {
		return errors.New("incorrect portable plugin name")
	}
	mcpServers, _ := configs["mcp.json"]["mcpServers"].(map[string]any)
	server, _ := mcpServers["nectere"].(map[string]any)
	if server["type"] != "stdio" || server["command"] != "./bin/nectere-mcp" {
		return errors.New("incorrect portable MCP configuration")
	}
	hooks, _ := configs["hooks.json"]["hooks"].(map[string]any)
	wantHooks := []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}
	if len(hooks) != len(wantHooks) {
		return errors.New("incorrect portable hook events")
	}
	for _, ev := range wantHooks {
		rawHandlers, ok := hooks[ev]
		if !ok {
			return errors.New("incorrect portable hook events")
		}
		handlers, ok := rawHandlers.([]any)
		if !ok || len(handlers) == 0 {
			return errors.New("incorrect portable hook handler")
		}
		for _, item := range handlers {
			hm, ok := item.(map[string]any)
			if !ok || hm["command"] != "./bin/nectere-hook" {
				return errors.New("incorrect portable hook handler")
			}
		}
	}
	return nil
}

type binaryJob struct {
	binPath string
	command string
}

type binaryPool struct {
	sem  chan struct{}
	wg   sync.WaitGroup
	mu   sync.Mutex
	errs []error
	fn   func(binPath, cmd string) error
}

func newBinaryPool(workers int, fn func(binPath, cmd string) error) *binaryPool {
	return &binaryPool{
		sem: make(chan struct{}, max(1, workers)),
		fn:  fn,
	}
}

func (p *binaryPool) submit(binPath, cmd string) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.sem <- struct{}{}
		defer func() { <-p.sem }()
		if err := p.fn(binPath, cmd); err != nil {
			p.mu.Lock()
			p.errs = append(p.errs, err)
			p.mu.Unlock()
		}
	}()
}

func (p *binaryPool) wait() error {
	p.wg.Wait()
	if len(p.errs) > 0 {
		return p.errs[0]
	}
	return nil
}

func hostRequirements(host string, policy cipolicy.BundlePolicy, bundleDocs []string) (binaries, required map[string]string) {
	binaries = make(map[string]string, len(Commands)+2)
	for _, cmd := range Commands {
		binaries["bin/"+cmd] = cmd
	}
	required = make(map[string]string, len(bundleDocs)+len(Commands)+10)
	required[".runtime_version"] = ""
	for _, doc := range bundleDocs {
		required[doc] = ""
	}
	if policy.NeedsSidecarRunner() {
		binaries["sidecars/dag_runner/dag-runner"] = "dag-runner"
		for _, r := range []string{"plugin.json", "hooks.json", "mcp_config.json", "sidecars/dag_runner/sidecar.json"} {
			required[r] = ""
		}
	}
	if policy.NeedsBinDagRunner() {
		binaries["bin/dag-runner"] = "dag-runner"
	}
	if policy.NeedsTui() {
		binaries["bin/nectere-tui"] = "nectere-tui"
	}
	switch host {
	case "cursor-nectere":
		for _, r := range []string{".cursor-plugin/plugin.json", ".mcp.json", "hooks/hooks.json", "docs/CURSOR_DRIVER.md"} {
			required[r] = ""
		}
	case "claude-nectere":
		for _, r := range []string{".claude-plugin/plugin.json", ".mcp.json", "claude_desktop_config.example.json", "hooks/hooks.json", "docs/CLAUDE_DRIVER.md"} {
			required[r] = ""
		}
	case "agent-plugins-nectere":
		for _, r := range []string{"plugin.json", "mcp.json", "hooks.json", "skills/nectere/SKILL.md", "docs/AGENT_PLUGINS.md"} {
			required[r] = ""
		}
	case "opencode-nectere":
		for _, r := range []string{"opencode.json", "AGENTS.md", "plugins/nectere.ts", "commands/nectere.md", "docs/OPENCODE_DRIVER.md"} {
			required[r] = ""
		}
	case "codex-nectere":
		for _, r := range []string{"plugin.json", ".codex-plugin/plugin.json", "hooks.json", ".mcp.json", "AGENTS.md", "docs/CODEX_DRIVER.md"} {
			required[r] = ""
		}
	}
	for k := range binaries {
		required[k] = ""
	}
	return binaries, required
}

func baseSettings(targetOS, arch, revision string) map[string]string {
	settings := map[string]string{
		"GOOS":        targetOS,
		"GOARCH":      arch,
		"CGO_ENABLED": "0",
	}
	if revision != "" {
		settings["vcs.revision"] = revision
		settings["vcs.modified"] = "false"
	}
	return settings
}

// VerifyArchive inspects a stock <host>-<os>-<arch>.tar.gz archive.
func VerifyArchive(repoRoot, distDir, host, targetOS, arch, revision, extBin string, binWorkers int, bundleDocs []string, manifests []ExtManifest, deps Deps, printMu *sync.Mutex, stdout io.Writer) error {
	return verifyArchiveWithVoice(repoRoot, distDir, host, targetOS, arch, revision, extBin, binWorkers, bundleDocs, manifests, deps, resolvedVoiceSpec{flavor: VoiceFlavorStock}, printMu, stdout)
}

func verifyArchiveWithVoice(repoRoot, distDir, host, targetOS, arch, revision, extBin string, binWorkers int, bundleDocs []string, manifests []ExtManifest, deps Deps, voice resolvedVoiceSpec, printMu *sync.Mutex, stdout io.Writer) error {
	deps = withDefaultDeps(deps)
	hc, err := hostChoice(host, false)
	if err != nil {
		return err
	}
	policy, err := cipolicy.ResolveBundlePolicy(hc)
	if err != nil {
		return err
	}
	archiveName := fmt.Sprintf("%s-%s-%s.tar.gz", host, targetOS, arch)
	archivePath := filepath.Join(distDir, archiveName)
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	settings := baseSettings(targetOS, arch, revision)
	binaries, required := hostRequirements(host, policy, bundleDocs)
	if voice.flavor == VoiceFlavorEnhanced {
		required[VoiceManifestMember] = ""
	}

	tempDir, err := os.MkdirTemp("", "verify-archive-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tempDir)
	rootDir := filepath.Join(tempDir, "root")
	binDir := filepath.Join(tempDir, "bins")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return err
	}

	seen := make(map[string]bool)
	selectedSeen := make(map[string]bool)
	portableConfigs := make(map[string]map[string]any)
	var embeddedVoiceManifest []byte
	pool := newBinaryPool(binWorkers, func(binPath, cmd string) error {
		if cmd == VoiceBinaryName && voice.flavor == VoiceFlavorEnhanced {
			if err := verifyFileSHA256AndSize(binPath, voice.manifest.BinarySHA256, voice.manifest.BinaryBytes); err != nil {
				return err
			}
		}
		info, err := deps.InspectBinary(binPath)
		if err != nil {
			return err
		}
		return verifyBinaryInfoWithVoice(repoRoot, cmd, info, settings, manifests, voice)
	})
	binIndex := 0

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			pool.wait()
			return err
		}
		root, member, hasSlash := strings.Cut(hdr.Name, "/")
		if !hasSlash || root != host {
			continue
		}
		isDir := hdr.Typeflag == tar.TypeDir
		isReg := hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA

		var data []byte
		if isSelected(member) || (required[member] == "" && func() bool { _, ok := required[member]; return ok }()) {
			if !isDir && isReg {
				data, err = io.ReadAll(tr)
				if err != nil {
					pool.wait()
					return err
				}
			}
		}

		if isSelected(member) {
			if isDir {
				continue
			}
			if !isReg {
				pool.wait()
				return fmt.Errorf("invalid selected archive member: %s", hdr.Name)
			}
			if err := saveSelected(rootDir, member, bytes.NewReader(data), os.FileMode(hdr.Mode), selectedSeen); err != nil {
				pool.wait()
				return err
			}
		}

		if member == VoiceManifestMember && voice.flavor == VoiceFlavorStock {
			pool.wait()
			return fmt.Errorf("unexpected %s in stock archive: %s", VoiceManifestMember, hdr.Name)
		}
		if _, needed := required[member]; !needed {
			continue
		}
		if seen[member] || !isReg || hdr.Size == 0 {
			pool.wait()
			return fmt.Errorf("invalid or duplicate archive member: %s", hdr.Name)
		}
		seen[member] = true
		if member == VoiceManifestMember && voice.flavor == VoiceFlavorEnhanced {
			embeddedVoiceManifest = append([]byte(nil), data...)
		}

		if policy.ChecksPortable() && (member == "plugin.json" || member == "mcp.json" || member == "hooks.json") {
			var cfg map[string]any
			if err := json.Unmarshal(data, &cfg); err != nil {
				pool.wait()
				return fmt.Errorf("%s: %w", member, err)
			}
			portableConfigs[member] = cfg
		}
		if policy.ChecksCodexHooks() && member == ".codex-plugin/plugin.json" {
			var cfg map[string]any
			if err := json.Unmarshal(data, &cfg); err != nil {
				pool.wait()
				return fmt.Errorf("%s: %w", hdr.Name, err)
			}
			if cfg["hooks"] != "./hooks.json" {
				pool.wait()
				return fmt.Errorf("%s must declare ./hooks.json", hdr.Name)
			}
		}
		if cmdName, isBin := binaries[member]; isBin {
			if hdr.Mode&0o100 == 0 {
				pool.wait()
				return fmt.Errorf("%s lacks execute permission", hdr.Name)
			}
			if isSelected(member) {
				pool.submit(filepath.Join(rootDir, filepath.FromSlash(member)), cmdName)
			} else {
				binIndex++
				binPath := filepath.Join(binDir, fmt.Sprintf("%03d-%s", binIndex, cmdName))
				if err := os.WriteFile(binPath, data, 0o755); err != nil {
					pool.wait()
					return err
				}
				pool.submit(binPath, cmdName)
			}
		}
	}

	if _, err := io.Copy(io.Discard, gz); err != nil {
		pool.wait()
		return err
	}

	var missing []string
	for req := range required {
		if !seen[req] {
			missing = append(missing, req)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		pool.wait()
		return errors.New("missing archive members: " + strings.Join(missing, ", "))
	}

	if voice.flavor == VoiceFlavorEnhanced && !bytes.Equal(embeddedVoiceManifest, voice.rawManifest) {
		pool.wait()
		return errors.New("embedded voice-manifest.json does not match supplied manifest")
	}
	if policy.ChecksPortable() {
		if err := VerifyPortableConfig(portableConfigs); err != nil {
			pool.wait()
			return err
		}
	}
	if err := verifyExtensions(repoRoot, rootDir, targetOS, arch, host, extBin, manifests, policy, deps); err != nil {
		pool.wait()
		return err
	}
	if err := pool.wait(); err != nil {
		return err
	}
	if stdout != nil {
		printMu.Lock()
		if voice.flavor == VoiceFlavorEnhanced {
			fmt.Fprintf(stdout, "Verified %s (%d executables, voice=%s)\n", archiveName, len(binaries), voice.flavor)
		} else {
			fmt.Fprintf(stdout, "Verified %s (%d executables)\n", archiveName, len(binaries))
		}
		printMu.Unlock()
	}
	return nil
}

// VerifyMCPB inspects claude-nectere-<os>-<arch>.mcpb zip archives.
func VerifyMCPB(repoRoot, distDir, targetOS, arch, revision, extBin string, binWorkers int, bundleDocs []string, manifests []ExtManifest, deps Deps, printMu *sync.Mutex, stdout io.Writer) error {
	deps = withDefaultDeps(deps)
	policy, err := cipolicy.ResolveBundlePolicy(cipolicy.BundleHostHostClaudeMcpb)
	if err != nil {
		return err
	}
	archiveName := fmt.Sprintf("claude-nectere-%s-%s.mcpb", targetOS, arch)
	archivePath := filepath.Join(distDir, archiveName)
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return err
	}
	defer zr.Close()

	settings := baseSettings(targetOS, arch, revision)
	binaries := map[string]string{"bin/dag-runner": "dag-runner"}
	for _, cmd := range Commands {
		binaries["bin/"+cmd] = cmd
	}
	required := make(map[string]bool, len(bundleDocs)+len(binaries)+2)
	required["manifest.json"] = true
	required[".runtime_version"] = true
	for _, doc := range bundleDocs {
		required[doc] = true
	}
	for k := range binaries {
		required[k] = true
	}

	tempDir, err := os.MkdirTemp("", "verify-mcpb-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tempDir)
	rootDir := filepath.Join(tempDir, "root")
	binDir := filepath.Join(tempDir, "bins")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return err
	}

	seen := make(map[string]bool)
	selectedSeen := make(map[string]bool)
	pool := newBinaryPool(binWorkers, func(binPath, cmd string) error {
		info, err := deps.InspectBinary(binPath)
		if err != nil {
			return err
		}
		return verifyBinaryInfo(repoRoot, cmd, info, settings, manifests)
	})
	binIndex := 0

	for _, zf := range zr.File {
		member := zf.Name
		info := zf.FileInfo()
		isDir := info.IsDir()
		mode := zf.Mode()

		if isSelected(member) {
			if isDir {
				continue
			}
			if !mode.IsRegular() {
				pool.wait()
				return fmt.Errorf("invalid selected archive member: %s", member)
			}
			rc, err := zf.Open()
			if err != nil {
				pool.wait()
				return err
			}
			saveErr := saveSelected(rootDir, member, rc, mode, selectedSeen)
			rc.Close()
			if saveErr != nil {
				pool.wait()
				return saveErr
			}
		}

		if member == VoiceManifestMember {
			pool.wait()
			return fmt.Errorf("unexpected %s in stock archive: %s", VoiceManifestMember, member)
		}
		if !required[member] {
			continue
		}
		if seen[member] || isDir || zf.UncompressedSize64 == 0 {
			pool.wait()
			return fmt.Errorf("invalid or duplicate archive member: %s", member)
		}
		seen[member] = true

		if member == "manifest.json" {
			rc, err := zf.Open()
			if err != nil {
				pool.wait()
				return err
			}
			raw, readErr := io.ReadAll(rc)
			rc.Close()
			if readErr != nil {
				pool.wait()
				return readErr
			}
			var mf struct {
				ManifestVersion string `json:"manifest_version"`
				Server          struct {
					EntryPoint string `json:"entry_point"`
				} `json:"server"`
			}
			if err := json.Unmarshal(raw, &mf); err != nil {
				pool.wait()
				return err
			}
			if mf.ManifestVersion != "0.3" {
				pool.wait()
				return fmt.Errorf("unexpected manifest_version: %q", mf.ManifestVersion)
			}
			if mf.Server.EntryPoint != "bin/nectere-mcp" {
				pool.wait()
				return fmt.Errorf("unexpected server.entry_point: %q", mf.Server.EntryPoint)
			}
		} else if cmdName, isBin := binaries[member]; isBin {
			perm := mode.Perm()
			if perm&0o100 == 0 {
				pool.wait()
				return fmt.Errorf("%s lacks execute permission (mode=%#o)", member, perm)
			}
			if isSelected(member) {
				pool.submit(filepath.Join(rootDir, filepath.FromSlash(member)), cmdName)
			} else {
				rc, err := zf.Open()
				if err != nil {
					pool.wait()
					return err
				}
				binIndex++
				binPath := filepath.Join(binDir, fmt.Sprintf("%03d-%s", binIndex, cmdName))
				out, createErr := os.Create(binPath)
				if createErr != nil {
					rc.Close()
					pool.wait()
					return createErr
				}
				_, copyErr := io.Copy(out, rc)
				out.Close()
				rc.Close()
				if copyErr != nil {
					pool.wait()
					return copyErr
				}
				pool.submit(binPath, cmdName)
			}
		}
	}

	var missing []string
	for req := range required {
		if !seen[req] {
			missing = append(missing, req)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		pool.wait()
		return errors.New("missing archive members: " + strings.Join(missing, ", "))
	}
	if err := verifyExtensions(repoRoot, rootDir, targetOS, arch, "claude-nectere", extBin, manifests, policy, deps); err != nil {
		pool.wait()
		return err
	}
	if err := pool.wait(); err != nil {
		return err
	}
	if stdout != nil {
		printMu.Lock()
		fmt.Fprintf(stdout, "Verified %s (%d executables)\n", archiveName, len(binaries))
		printMu.Unlock()
	}
	return nil
}

// VerifyBundles verifies selected stock archives concurrently under distDir.
func VerifyBundles(repoRoot, distDir, targetOS, arch, only string, workers int, deps Deps, stdout io.Writer) error {
	return VerifyBundlesWithOptions(repoRoot, distDir, targetOS, arch, only, workers, VerifyOptions{}, deps, stdout)
}

// VerifyBundlesWithOptions verifies selected archives concurrently under distDir using opts.
func VerifyBundlesWithOptions(repoRoot, distDir, targetOS, arch, only string, workers int, opts VerifyOptions, deps Deps, stdout io.Writer) error {
	deps = withDefaultDeps(deps)
	voice, err := resolveVoiceSpec(opts, targetOS, arch)
	if err != nil {
		return err
	}
	var revision string
	if sha := os.Getenv("GITHUB_SHA"); sha != "" {
		res, err := deps.ResolveGitSHA(repoRoot, sha)
		if err != nil {
			return err
		}
		revision = res
	}
	bundleDocs, err := LoadBundleDocs(repoRoot)
	if err != nil {
		return err
	}
	manifests, err := PinnedManifests(repoRoot)
	if err != nil {
		return err
	}

	type verifyTask struct {
		kind  string
		host  string
		label string
	}
	var tasks []verifyTask
	if opts.Host != "" {
		if only != "" && only != "all" {
			return errors.New("--host cannot be combined with --only")
		}
		if !isKnownTarHost(opts.Host) {
			return fmt.Errorf("unknown tar bundle host %q", opts.Host)
		}
		tasks = append(tasks, verifyTask{"tar", opts.Host, fmt.Sprintf("%s-%s-%s.tar.gz", opts.Host, targetOS, arch)})
	} else {
		if only == "core" || only == "all" {
			for _, host := range CoreHosts {
				tasks = append(tasks, verifyTask{"tar", host, fmt.Sprintf("%s-%s-%s.tar.gz", host, targetOS, arch)})
			}
		}
		if only == "hosts" || only == "all" {
			for _, host := range HostTarBundles {
				tasks = append(tasks, verifyTask{"tar", host, fmt.Sprintf("%s-%s-%s.tar.gz", host, targetOS, arch)})
			}
			tasks = append(tasks, verifyTask{"mcpb", "claude-nectere", fmt.Sprintf("claude-nectere-%s-%s.mcpb", targetOS, arch)})
		}
		if len(tasks) == 0 {
			return fmt.Errorf("invalid --only value %q (want core, hosts, or all)", only)
		}
	}
	if voice.flavor == VoiceFlavorEnhanced {
		for _, t := range tasks {
			if t.kind == "mcpb" {
				return errors.New("enhanced voice flavor is supported for tar.gz archives only")
			}
		}
	}

	cpus := runtime.NumCPU()
	if cpus <= 0 {
		cpus = 4
	}
	binWorkers := workers
	if binWorkers <= 0 {
		binWorkers = min(16, max(4, cpus*2))
	}
	archiveWorkers := workers
	if archiveWorkers <= 0 {
		archiveWorkers = max(2, cpus)
	}
	archiveWorkers = min(len(tasks), archiveWorkers)

	toolTmp, err := os.MkdirTemp("", "nectere-ext-build-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(toolTmp)
	extBin, err := deps.BuildExtBin(repoRoot, toolTmp)
	if err != nil {
		return err
	}

	var printMu sync.Mutex
	var errMu sync.Mutex
	var errs []string
	sem := make(chan struct{}, max(1, archiveWorkers))
	var wg sync.WaitGroup

	for _, t := range tasks {
		wg.Add(1)
		go func(t verifyTask) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var runErr error
			if t.kind == "tar" {
				runErr = verifyArchiveWithVoice(repoRoot, distDir, t.host, targetOS, arch, revision, extBin, binWorkers, bundleDocs, manifests, deps, voice, &printMu, stdout)
			} else {
				runErr = VerifyMCPB(repoRoot, distDir, targetOS, arch, revision, extBin, binWorkers, bundleDocs, manifests, deps, &printMu, stdout)
			}
			if runErr != nil {
				errMu.Lock()
				errs = append(errs, fmt.Sprintf("%s: %v", t.label, runErr))
				errMu.Unlock()
			}
		}(t)
	}
	wg.Wait()
	if len(errs) > 0 {
		sort.Strings(errs)
		return errors.New(strings.Join(errs, "\n"))
	}
	return nil
}

// RunCLI parses verify-bundles flags and positional args (supporting flags before or after positional args).
func RunCLI(args []string, repoRoot string, deps Deps, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("verify-bundles", flag.ContinueOnError)
	fs.SetOutput(stderr)
	only := fs.String("only", "all", "Subset of bundles to verify (core|hosts|all)")
	workers := fs.Int("workers", 0, "Max concurrent verification worker goroutines (0 = auto)")
	host := fs.String("host", "", "Verify a single tar bundle host (cannot be combined with --only)")
	voiceFlavor := fs.String("voice-flavor", VoiceFlavorStock, "Expected nectere-voice flavor (stock|enhanced)")
	voiceManifest := fs.String("voice-manifest", "", "Verified voice manifest JSON (required for --voice-flavor enhanced)")

	valueFlags := []string{"only", "workers", "host", "voice-flavor", "voice-manifest"}
	isValueFlag := func(a string) bool {
		for _, name := range valueFlags {
			if a == "--"+name || a == "-"+name {
				return true
			}
		}
		return false
	}
	isValueFlagEq := func(a string) bool {
		for _, name := range valueFlags {
			if strings.HasPrefix(a, "--"+name+"=") || strings.HasPrefix(a, "-"+name+"=") {
				return true
			}
		}
		return false
	}

	// Reorder flag arguments ahead of positionals to match argparse flexibility (`verify-bundles <dist> <os> <arch> --only core`).
	var reordered, pos []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if isValueFlag(arg) {
			reordered = append(reordered, arg)
			if i+1 < len(args) {
				i++
				reordered = append(reordered, args[i])
			}
		} else if isValueFlagEq(arg) {
			reordered = append(reordered, arg)
		} else if strings.HasPrefix(arg, "-") && arg != "-" {
			reordered = append(reordered, arg)
		} else {
			pos = append(pos, arg)
		}
	}
	reordered = append(reordered, pos...)
	if err := fs.Parse(reordered); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	rest := fs.Args()
	if len(rest) != 3 {
		fmt.Fprintln(stderr, "usage: verify-bundles [--only core|hosts|all | --host NAME] [--workers N] [--voice-flavor stock|enhanced] [--voice-manifest FILE] <dist> <target_os> <target_arch>")
		return 2
	}
	switch *only {
	case "core", "hosts", "all":
	default:
		fmt.Fprintf(stderr, "verify-bundles: invalid --only choice %q\n", *only)
		return 2
	}
	if _, err := strconv.Atoi(fmt.Sprint(*workers)); err != nil {
		return 2
	}
	opts := VerifyOptions{
		Host:              *host,
		VoiceFlavor:       *voiceFlavor,
		VoiceManifestPath: *voiceManifest,
	}
	if err := VerifyBundlesWithOptions(repoRoot, rest[0], rest[1], rest[2], *only, *workers, opts, deps, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
