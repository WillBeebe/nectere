package depcheck

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// TestSuiteSpec defines one Go consumer/integration test command executed in offline or clean-cache mode.
type TestSuiteSpec struct {
	Name string   `json:"name"`
	Dir  string   `json:"dir"`
	Args []string `json:"args"`
}

// DefaultTestSuites matches docs/dependencies.md underlying verification commands.
func DefaultTestSuites() []TestSuiteSpec {
	return []TestSuiteSpec{
		{
			Name: "obligation-handoff",
			Dir:  ".",
			Args: []string{"test", "-mod=readonly", "-tags=nexum_integration", "-count=1", "./internal/swarm", "-run", "^TestNexumRequiredMethods$"},
		},
		{
			Name: "cooperation-contracts",
			Dir:  ".",
			Args: []string{"test", "-mod=readonly", "-count=1", "./fides", "./internal/reproduction", "./internal/discovery", "./internal/recheck", "./internal/provenance", "./internal/turnloop/commons"},
		},
		{
			Name: "compute-contracts",
			Dir:  ".",
			Args: []string{"test", "-mod=readonly", "-count=1", "./internal/compute", "-run", "^Test(ContractEndToEndAndDeterminism|VerifyRequestTamperAndPinFailures|CheckProtocolTamperMatrix|BuildAndVerifyEvidenceWithSmallFiles|VerifyEvidenceRejectsSignedBadVestigiumGraphAndNullFields)$"},
		},
		{
			Name: "extensions-consumers",
			Dir:  ".",
			Args: []string{"test", "-mod=readonly", "-count=1", "./internal/extension", "./internal/extdata", "./internal/extcheck", "./cmd/nectere-ext", "./exthelper", "./internal/execagents"},
		},
		{
			Name: "extensions-mcp-auth",
			Dir:  ".",
			Args: []string{"test", "-mod=readonly", "-count=1", "./internal/mcp", "-run", "^Test(ExecAuth_.*|MCP_HealerActionsDispatchAndSchema|Wave1AgentManifests_MCPConfigAndCommandSpec)$"},
		},
		{
			Name: "claude-tui",
			Dir:  "claude/tui",
			Args: []string{"test", "-mod=readonly", "-count=1", "./..."},
		},
		{
			Name: "sdk",
			Dir:  "sdk",
			Args: []string{"test", "-mod=readonly", "-count=1", "./..."},
		},
		{
			Name: "extcompat",
			Dir:  "integration/extcompat",
			Args: []string{"test", "-mod=readonly", "-count=1", "./..."},
		},
	}
}

// Options configures a dependency verification run.
type Options struct {
	RepoRoot        string
	Mode            string
	CompareBase     string
	CompareManifest string
	OutDir          string
	ModCache        string
	KeepCache       bool
	SkipTests       bool
	DryRun          bool
	IsTag           bool
	ExtensionsMode  string
	Env             []string
}

// ModuleVerifySummary records verification details for one Go module.
type ModuleVerifySummary struct {
	Module          string                 `json:"module"`
	Dir             string                 `json:"dir"`
	Verified        bool                   `json:"verified"`
	TidyClean       bool                   `json:"tidy_clean"`
	Selected        map[string]ModuleEntry `json:"selected"`
	RawListOutput   string                 `json:"-"`
	BaseGraphSource string                 `json:"base_graph_source,omitempty"`
	DiffFromBase    *ModuleGraphDiff       `json:"diff_from_base,omitempty"`
}

// SuiteResult records execution status for one test suite.
type SuiteResult struct {
	Name   string `json:"name"`
	Dir    string `json:"dir"`
	Status string `json:"status"` // passed | failed | skipped | dry_run
	Output string `json:"output,omitempty"`
}

// Report is the full structured manifest emitted as dependencies-manifest.json.
type Report struct {
	SchemaVersion   string                `json:"schema_version"`
	GeneratedAt     string                `json:"generated_at_utc"`
	Mode            string                `json:"mode"`
	DryRun          bool                  `json:"dry_run"`
	OK              bool                  `json:"ok"`
	CompareBase     string                `json:"compare_base,omitempty"`
	Environment     map[string]string     `json:"environment"`
	Versions        VersionAlignment      `json:"versions"`
	Approvals       ApprovalsResult       `json:"approvals"`
	Schedule        ScheduleCheckResult   `json:"schedule"`
	Extensions      ExtensionsCheckResult `json:"extensions"`
	ExtLockDiff     *ExtensionLockDiff    `json:"extensions_lock_diff,omitempty"`
	RootModule      ModuleVerifySummary   `json:"root_module"`
	TUIModule       ModuleVerifySummary   `json:"tui_module"`
	SDKModule       ModuleVerifySummary   `json:"sdk_module"`
	ExtCompatModule ModuleVerifySummary   `json:"extcompat_module"`
	SDKClosure      SDKClosureCheckResult `json:"sdk_closure"`
	Suites          []SuiteResult         `json:"suites,omitempty"`
	Errors          []string              `json:"errors,omitempty"`
}

// DiscoverRepoRoot walks upward from startDir to find the nectere repository root.
func DiscoverRepoRoot(startDir string) string {
	cur, err := filepath.Abs(startDir)
	if err != nil {
		return startDir
	}
	for {
		modPath := filepath.Join(cur, "go.mod")
		if raw, err := os.ReadFile(modPath); err == nil && strings.Contains(string(raw), RootModulePath) {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return startDir
		}
		cur = parent
	}
}

// CollectEnvironment captures non-secret Go toolchain metadata.
func CollectEnvironment(repoRoot, modCache, goProxy, goSumDB string) map[string]string {
	env := map[string]string{
		"GOWORK":  "off",
		"GOPROXY": goProxy,
		"GOSUMDB": goSumDB,
	}
	if modCache != "" {
		env["GOMODCACHE"] = modCache
	}
	cmd := exec.Command("go", "version")
	cmd.Dir = repoRoot
	if out, err := cmd.Output(); err == nil {
		env["go_version"] = strings.TrimSpace(string(out))
	}
	return env
}

// Run executes static, offline, or clean-cache dependency verification.
func Run(opts Options) (Report, error) {
	if opts.Mode == "" {
		opts.Mode = ModeStatic
	}
	if opts.ExtensionsMode == "" {
		opts.ExtensionsMode = "compat"
	}
	repoRoot := opts.RepoRoot
	if repoRoot == "" {
		wd, _ := os.Getwd()
		repoRoot = DiscoverRepoRoot(wd)
	}
	baseEnv := opts.Env
	if len(baseEnv) == 0 {
		baseEnv = os.Environ()
	}

	report := Report{
		SchemaVersion: "nectere.dependencies_manifest/v1",
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		Mode:          opts.Mode,
		DryRun:        opts.DryRun,
		CompareBase:   opts.CompareBase,
	}

	rootModRaw, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		return report, fmt.Errorf("read root go.mod: %w", err)
	}
	tuiModRaw, err := os.ReadFile(filepath.Join(repoRoot, "claude", "tui", "go.mod"))
	if err != nil {
		return report, fmt.Errorf("read claude/tui/go.mod: %w", err)
	}
	sdkModRaw, err := os.ReadFile(filepath.Join(repoRoot, "sdk", "go.mod"))
	if err != nil {
		return report, fmt.Errorf("read sdk/go.mod: %w", err)
	}
	extCompatModRaw, err := os.ReadFile(filepath.Join(repoRoot, "integration", "extcompat", "go.mod"))
	if err != nil {
		return report, fmt.Errorf("read integration/extcompat/go.mod: %w", err)
	}
	schedRaw, err := os.ReadFile(filepath.Join(repoRoot, ScheduleDoc))
	if err != nil {
		return report, fmt.Errorf("read %s: %w", ScheduleDoc, err)
	}

	rootMod := ParseGoMod(string(rootModRaw))
	tuiMod := ParseGoMod(string(tuiModRaw))
	sdkMod := ParseGoMod(string(sdkModRaw))
	extCompatMod := ParseGoMod(string(extCompatModRaw))
	schedRows := ParseScheduleDoc(string(schedRaw))

	report.Schedule = CheckScheduleAlignment(rootMod, tuiMod, schedRows)
	report.Versions = ReadNectereVersions(repoRoot, opts.IsTag, opts.ExtensionsMode)
	report.Approvals = Check20Approvals(repoRoot, opts.Mode, report.Versions, false)
	report.Extensions = CheckExtensions(repoRoot, rootMod, report.Versions.RuntimeVersion)
	report.SDKClosure = CheckSDKModule(repoRoot, sdkMod)

	report.Errors = append(report.Errors, report.Schedule.Errors...)
	report.Errors = append(report.Errors, report.Versions.Errors...)
	report.Errors = append(report.Errors, report.Approvals.Errors...)
	report.Errors = append(report.Errors, report.Extensions.Errors...)
	report.Errors = append(report.Errors, report.SDKClosure.Errors...)
	report.Errors = append(report.Errors, CheckExtCompatModule(rootMod, extCompatMod)...)

	report.RootModule = ModuleVerifySummary{Module: rootMod.Module, Dir: ".", Selected: map[string]ModuleEntry{}}
	report.TUIModule = ModuleVerifySummary{Module: tuiMod.Module, Dir: "claude/tui", Selected: map[string]ModuleEntry{}}
	report.SDKModule = ModuleVerifySummary{Module: sdkMod.Module, Dir: "sdk", Selected: map[string]ModuleEntry{}}
	report.ExtCompatModule = ModuleVerifySummary{Module: extCompatMod.Module, Dir: "integration/extcompat", Selected: map[string]ModuleEntry{}}

	if opts.CompareBase != "" {
		var headLock ExtensionLock
		if raw, err := os.ReadFile(filepath.Join(repoRoot, ExtensionsLockFile)); err == nil {
			_ = json.Unmarshal(raw, &headLock)
		}
		if baseBytes, err := gitShowFile(repoRoot, opts.CompareBase, ExtensionsLockFile); err == nil {
			var baseLock ExtensionLock
			if json.Unmarshal(baseBytes, &baseLock) == nil {
				d := DiffExtensionLocks(&baseLock, &headLock)
				report.ExtLockDiff = &d
			}
		}
	}

	if opts.Mode == ModeStatic {
		report.Environment = CollectEnvironment(repoRoot, opts.ModCache, "off", "off")
		report.OK = len(report.Errors) == 0 // The written report records the result.
		if opts.OutDir != "" && !opts.DryRun {
			if wErr := WriteArtifacts(opts.OutDir, report); wErr != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("write artifacts: %v", wErr))
			}
		}
		report.OK = len(report.Errors) == 0
		return report, nil
	}

	goProxy := "off"
	goSumDB := "off"
	modCache := opts.ModCache
	cleanupCache := ""
	if opts.Mode == ModeCleanCache {
		goProxy = os.Getenv("GOPROXY")
		if goProxy == "" {
			goProxy = "https://proxy.golang.org,direct"
		}
		goSumDB = os.Getenv("GOSUMDB")
		if goSumDB == "" {
			goSumDB = "sum.golang.org"
		}
		if modCache == "" {
			tmpCache, cErr := os.MkdirTemp("", "nectere-depcheck-modcache-*")
			if cErr != nil {
				return report, cErr
			}
			modCache = tmpCache
			if !opts.KeepCache {
				cleanupCache = tmpCache
			}
		}
	}
	if cleanupCache != "" {
		defer removeModCache(cleanupCache)
	}

	report.Environment = CollectEnvironment(repoRoot, modCache, goProxy, goSumDB)
	goEnvMap := map[string]string{
		"GOWORK":  "off",
		"GOPROXY": goProxy,
		"GOSUMDB": goSumDB,
	}
	if modCache != "" {
		goEnvMap["GOMODCACHE"] = modCache
	}
	goEnv := mergeEnv(baseEnv, goEnvMap)

	if opts.DryRun {
		for _, spec := range DefaultTestSuites() {
			report.Suites = append(report.Suites, SuiteResult{
				Name:   spec.Name,
				Dir:    spec.Dir,
				Status: "dry_run",
			})
		}
		report.OK = len(report.Errors) == 0
		return report, nil
	}

	var rootErr, tuiErr, sdkErr, extCompatErr error
	report.RootModule, rootErr = VerifyModule(repoRoot, ".", rootMod.Module, opts.Mode, goEnv)
	if rootErr != nil {
		report.Errors = append(report.Errors, fmt.Sprintf("root module verify: %v", rootErr))
	} else if entry, hasExt := report.RootModule.Selected[ExtensionsModulePath]; hasExt {
		report.Errors = append(report.Errors, fmt.Sprintf("root module must not select %s (found %s)", ExtensionsModulePath, entry.Version))
	}
	report.TUIModule, tuiErr = VerifyModule(repoRoot, "claude/tui", tuiMod.Module, opts.Mode, goEnv)
	if tuiErr != nil {
		report.Errors = append(report.Errors, fmt.Sprintf("tui module verify: %v", tuiErr))
	}
	report.SDKModule, sdkErr = VerifyModule(repoRoot, "sdk", sdkMod.Module, opts.Mode, goEnv)
	if sdkErr != nil {
		report.Errors = append(report.Errors, fmt.Sprintf("sdk module verify: %v", sdkErr))
	} else if len(report.SDKModule.Selected) > 0 {
		mods := make([]string, 0, len(report.SDKModule.Selected))
		for mod := range report.SDKModule.Selected {
			mods = append(mods, mod)
		}
		sort.Strings(mods)
		for _, mod := range mods {
			report.SDKClosure.recordDisallowedSDKImport("sdk go list -m all", mod)
		}
		report.SDKClosure.finalize()
		report.Errors = append(report.Errors, fmt.Sprintf("sdk module selected %d non-stdlib module(s): %s", len(mods), strings.Join(mods, ", ")))
	}
	report.ExtCompatModule, extCompatErr = VerifyModule(repoRoot, "integration/extcompat", extCompatMod.Module, opts.Mode, goEnv)
	if extCompatErr != nil {
		report.Errors = append(report.Errors, fmt.Sprintf("extcompat module verify: %v", extCompatErr))
	}
	if closureErrs := VerifySDKClosure(repoRoot, goEnv, &report.SDKClosure); len(closureErrs) > 0 {
		report.Errors = append(report.Errors, closureErrs...)
	}

	if opts.CompareManifest != "" {
		if baseRoot, err := ParseManifestModuleMap(opts.CompareManifest, "root_module"); err == nil {
			d := DiffModuleMaps(baseRoot, report.RootModule.Selected)
			report.RootModule.BaseGraphSource = "manifest"
			report.RootModule.DiffFromBase = &d
		} else {
			report.Errors = append(report.Errors, fmt.Sprintf("read compare-manifest root: %v", err))
		}
		if baseTUI, err := ParseManifestModuleMap(opts.CompareManifest, "tui_module"); err == nil {
			d := DiffModuleMaps(baseTUI, report.TUIModule.Selected)
			report.TUIModule.BaseGraphSource = "manifest"
			report.TUIModule.DiffFromBase = &d
		} else {
			report.Errors = append(report.Errors, fmt.Sprintf("read compare-manifest tui: %v", err))
		}
		if baseSDK, err := ParseManifestModuleMap(opts.CompareManifest, "sdk_module"); err == nil {
			d := DiffModuleMaps(baseSDK, report.SDKModule.Selected)
			report.SDKModule.BaseGraphSource = "manifest"
			report.SDKModule.DiffFromBase = &d
		} else {
			report.Errors = append(report.Errors, fmt.Sprintf("read compare-manifest sdk: %v", err))
		}
		if baseExtCompat, err := ParseManifestModuleMap(opts.CompareManifest, "extcompat_module"); err == nil {
			d := DiffModuleMaps(baseExtCompat, report.ExtCompatModule.Selected)
			report.ExtCompatModule.BaseGraphSource = "manifest"
			report.ExtCompatModule.DiffFromBase = &d
		} else {
			report.Errors = append(report.Errors, fmt.Sprintf("read compare-manifest extcompat: %v", err))
		}
	} else if opts.CompareBase != "" {
		if baseRoot, src, err := ResolveBaseModuleGraph(repoRoot, ".", opts.CompareBase, opts.Mode, goProxy, goEnv); err != nil {
			report.Errors = append(report.Errors, err.Error())
		} else {
			d := DiffModuleMaps(baseRoot, report.RootModule.Selected)
			report.RootModule.BaseGraphSource = src
			report.RootModule.DiffFromBase = &d
		}
		if baseTUI, src, err := ResolveBaseModuleGraph(repoRoot, "claude/tui", opts.CompareBase, opts.Mode, goProxy, goEnv); err != nil {
			report.Errors = append(report.Errors, err.Error())
		} else {
			d := DiffModuleMaps(baseTUI, report.TUIModule.Selected)
			report.TUIModule.BaseGraphSource = src
			report.TUIModule.DiffFromBase = &d
		}
		if baseSDK, src, err := ResolveBaseModuleGraph(repoRoot, "sdk", opts.CompareBase, opts.Mode, goProxy, goEnv); err == nil {
			d := DiffModuleMaps(baseSDK, report.SDKModule.Selected)
			report.SDKModule.BaseGraphSource = src
			report.SDKModule.DiffFromBase = &d
		} else if _, showErr := gitShowFile(repoRoot, opts.CompareBase, "sdk/go.mod"); showErr == nil {
			report.Errors = append(report.Errors, err.Error())
		}
		if baseExtCompat, src, err := ResolveBaseModuleGraph(repoRoot, "integration/extcompat", opts.CompareBase, opts.Mode, goProxy, goEnv); err == nil {
			d := DiffModuleMaps(baseExtCompat, report.ExtCompatModule.Selected)
			report.ExtCompatModule.BaseGraphSource = src
			report.ExtCompatModule.DiffFromBase = &d
		} else if _, showErr := gitShowFile(repoRoot, opts.CompareBase, "integration/extcompat/go.mod"); showErr == nil {
			report.Errors = append(report.Errors, err.Error())
		}
	}

	for _, spec := range DefaultTestSuites() {
		if opts.SkipTests {
			report.Suites = append(report.Suites, SuiteResult{
				Name:   spec.Name,
				Dir:    spec.Dir,
				Status: "skipped",
			})
			continue
		}
		out, err := runGoCmd(filepath.Join(repoRoot, spec.Dir), goEnv, spec.Args...)
		sr := SuiteResult{
			Name:   spec.Name,
			Dir:    spec.Dir,
			Status: "passed",
		}
		if err != nil {
			sr.Status = "failed"
			sr.Output = truncateTail(out, 4000)
			report.Errors = append(report.Errors, fmt.Sprintf("suite %s failed: %v", spec.Name, err))
		}
		report.Suites = append(report.Suites, sr)
	}

	report.OK = len(report.Errors) == 0 // The written report records the result.
	if opts.OutDir != "" {
		if wErr := WriteArtifacts(opts.OutDir, report); wErr != nil {
			report.Errors = append(report.Errors, fmt.Sprintf("write artifacts: %v", wErr))
		}
	}

	report.OK = len(report.Errors) == 0
	return report, nil
}

// removeModCache deletes a temporary module cache. Go makes the directories it
// extracts read-only, so os.RemoveAll alone leaves nearly all of it behind.
func removeModCache(dir string) error {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		return os.Chmod(path, 0o700)
	})
	return errors.Join(err, os.RemoveAll(dir))
}

// VerifySDKClosure verifies `go vet` and stdlib-only closure (`go list -deps -test`) inside sdk/.
func VerifySDKClosure(repoRoot string, goEnv []string, res *SDKClosureCheckResult) []string {
	sdkDir := filepath.Join(repoRoot, "sdk")
	sdkEnv := mergeEnv(goEnv, map[string]string{
		"GOWORK":  "off",
		"GOPROXY": "off",
		"GOSUMDB": "off",
	})
	var newErrors []string
	if _, err := runGoCmd(sdkDir, sdkEnv, "vet", "-mod=readonly", "./..."); err != nil {
		msg := fmt.Sprintf("sdk go vet: %v", err)
		res.Errors = append(res.Errors, msg)
		newErrors = append(newErrors, msg)
	}
	listOut, err := runGoCmd(sdkDir, sdkEnv, "list", "-mod=readonly", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "-test", "./...")
	if err != nil {
		msg := fmt.Sprintf("sdk closure go list: %v", err)
		res.Errors = append(res.Errors, msg)
		newErrors = append(newErrors, msg)
		res.finalize()
		return newErrors
	}
	before := len(res.Errors)
	validateSDKClosureOutput(listOut, res)
	if len(res.Errors) > before {
		newErrors = append(newErrors, res.Errors[before:]...)
	}
	res.CheckedClosure = true
	res.finalize()
	return newErrors
}

func validateSDKClosureOutput(listOut string, res *SDKClosureCheckResult) {
	for _, rawLine := range strings.Split(listOut, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		pkg, _, _ := strings.Cut(line, " ")
		if classifySDKPackage(pkg) != "sdk" {
			res.recordDisallowedSDKImport("sdk closure", pkg)
		}
	}
}

// VerifyModule runs go mod download (clean-cache), verify, tidy -diff, and list -m all.
func VerifyModule(repoRoot, relDir, modName, mode string, goEnv []string) (ModuleVerifySummary, error) {
	summary := ModuleVerifySummary{
		Module:   modName,
		Dir:      relDir,
		Selected: map[string]ModuleEntry{},
	}
	dir := filepath.Join(repoRoot, relDir)
	if mode == ModeCleanCache {
		// Not "download all": that form also writes checksums for unused modules
		// to go.sum, and the tidy check below then rejects them.
		if _, err := runGoCmd(dir, goEnv, "mod", "download"); err != nil {
			return summary, fmt.Errorf("go mod download: %w", err)
		}
	}
	if _, err := runGoCmd(dir, goEnv, "mod", "verify"); err != nil {
		return summary, fmt.Errorf("go mod verify: %w", err)
	}
	summary.Verified = true

	if _, err := runGoCmd(dir, goEnv, "mod", "tidy", "-diff"); err != nil {
		return summary, fmt.Errorf("go mod tidy -diff: %w", err)
	}
	summary.TidyClean = true

	listOut, err := runGoCmd(dir, goEnv, "list", "-mod=readonly", "-m", "all")
	if err != nil {
		return summary, fmt.Errorf("go list -mod=readonly -m all: %w", err)
	}
	summary.RawListOutput = listOut
	selected, err := ParseGoListMAll(listOut, modName)
	if err != nil {
		return summary, err
	}
	summary.Selected = selected
	return summary, nil
}

func runGoCmd(dir string, env []string, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = env
	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined
	if err := cmd.Run(); err != nil {
		return combined.String(), fmt.Errorf("%v: %s", err, truncateTail(combined.String(), 600))
	}
	return combined.String(), nil
}

func mergeEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if _, shadowed := overrides[k]; shadowed {
			continue
		}
		out = append(out, kv)
	}
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

func truncateTail(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return "...\n" + s[len(s)-maxBytes:]
}

// FormatMarkdownReport renders a human-readable Markdown dependency verification report.
func FormatMarkdownReport(report Report) string {
	var b strings.Builder
	status := "PASS"
	if !report.OK {
		status = "FAIL"
	}
	fmt.Fprintf(&b, "# Nectere Dependency Verification (%s — %s)\n\n", report.Mode, status)
	fmt.Fprintf(&b, "- **Generated (UTC):** `%s`\n", report.GeneratedAt)
	fmt.Fprintf(&b, "- **Runtime / Binary Version:** `%s` / `%s` (scope `%s`)\n",
		report.Versions.RuntimeVersion, report.Versions.BinaryVersion, report.Versions.ReleaseScope)
	fmt.Fprintf(&b, "- **Schedule Alignment:** %v (%d sibling pins)\n",
		report.Schedule.OK, report.Schedule.SiblingCount)
	fmt.Fprintf(&b, "- **Signed Extensions:** %v (%d packages, index `%s`)\n",
		report.Extensions.OK, report.Extensions.Packages, report.Extensions.IndexSHA256)
	fmt.Fprintf(&b, "- **SDK Isolation:** %v (`%s`, closure_checked=%v)\n",
		report.SDKClosure.OK, report.SDKClosure.Module, report.SDKClosure.CheckedClosure)
	if report.CompareBase != "" {
		fmt.Fprintf(&b, "- **Compare Base:** `%s`\n", report.CompareBase)
	}
	if report.RootModule.DiffFromBase != nil {
		d := report.RootModule.DiffFromBase
		fmt.Fprintf(&b, "- **Root Graph Diff (%s):** +%d / -%d / ~%d (unchanged %d)\n",
			report.RootModule.BaseGraphSource, len(d.Added), len(d.Removed), len(d.Changed), d.UnchangedCount)
	}
	if report.TUIModule.DiffFromBase != nil {
		d := report.TUIModule.DiffFromBase
		fmt.Fprintf(&b, "- **TUI Graph Diff (%s):** +%d / -%d / ~%d (unchanged %d)\n",
			report.TUIModule.BaseGraphSource, len(d.Added), len(d.Removed), len(d.Changed), d.UnchangedCount)
	}
	if report.SDKModule.DiffFromBase != nil {
		d := report.SDKModule.DiffFromBase
		fmt.Fprintf(&b, "- **SDK Graph Diff (%s):** +%d / -%d / ~%d (unchanged %d)\n",
			report.SDKModule.BaseGraphSource, len(d.Added), len(d.Removed), len(d.Changed), d.UnchangedCount)
	}
	if report.ExtCompatModule.DiffFromBase != nil {
		d := report.ExtCompatModule.DiffFromBase
		fmt.Fprintf(&b, "- **ExtCompat Graph Diff (%s):** +%d / -%d / ~%d (unchanged %d)\n",
			report.ExtCompatModule.BaseGraphSource, len(d.Added), len(d.Removed), len(d.Changed), d.UnchangedCount)
	}
	if len(report.Suites) > 0 {
		b.WriteString("\n## Test Suites\n\n| Suite | Dir | Status |\n| --- | --- | --- |\n")
		for _, s := range report.Suites {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` |\n", s.Name, s.Dir, s.Status)
		}
	}
	if len(report.Errors) > 0 {
		b.WriteString("\n## Errors\n\n")
		for _, e := range report.Errors {
			fmt.Fprintf(&b, "- %s\n", e)
		}
	}
	return b.String()
}

// WriteArtifacts persists manifest JSON, module lists, Markdown summary, and SHA256SUMS.
func WriteArtifacts(outDir string, report Report) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	manifestBytes, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	manifestBytes = append(manifestBytes, '\n')
	files := map[string][]byte{
		"dependencies-manifest.json": manifestBytes,
		"dependencies-report.md":     []byte(FormatMarkdownReport(report)),
		"root-modules.txt":           []byte(report.RootModule.RawListOutput),
		"claude-tui-modules.txt":     []byte(report.TUIModule.RawListOutput),
		"sdk-modules.txt":            []byte(report.SDKModule.RawListOutput),
		"extcompat-modules.txt":      []byte(report.ExtCompatModule.RawListOutput),
	}

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)

	var sums strings.Builder
	for _, name := range names {
		data := files[name]
		if err := os.WriteFile(filepath.Join(outDir, name), data, 0o644); err != nil {
			return err
		}
		fmt.Fprintf(&sums, "%s  %s\n", sha256Hex(data), name)
	}
	return os.WriteFile(filepath.Join(outDir, "SHA256SUMS"), []byte(sums.String()), 0o644)
}
