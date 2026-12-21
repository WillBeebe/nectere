// Package daemon provides flock-guarded, self-managed lifecycle management
// (EnsureRunning, Status, Stop, DashboardURL) for the Nectere dag-runner daemon
// across Antigravity, standalone Codex CLI/Desktop, Cursor IDE/CLI, Claude Code CLI/Desktop,
// and OpenCode CLI/Desktop/Web hosts.
package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	HostAuto         = "auto"
	HostAntigravity  = activeconv.AntigravityHostID
	HostCodex        = "codex"
	HostCursor       = "cursor"
	HostClaude       = "claude"
	HostOpenCode     = "opencode"
	HostAgentPlugins = "agent-plugins"

	DefaultStartupTimeout = 15 * time.Second
	DefaultStopTimeout    = 5 * time.Second
	DefaultHealthTimeout  = 1 * time.Second
)

type hostAliasEntry struct {
	canonical      string
	defaultDataDir string
}

var (
	hostAliasMu sync.RWMutex
	hostAliases = make(map[string]hostAliasEntry)
)

var loopbackClient = &http.Client{
	Transport: &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        8,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	},
}

// Options configures host resolution, directory paths, and timeouts for daemon lifecycle calls.
type Options struct {
	Host           string
	PluginRoot     string
	DataDir        string
	PluginDataDir  string
	RunnerPath     string
	RuntimeFile    string
	LockFile       string
	LogFile        string
	Port           int
	StartupTimeout time.Duration
	StopTimeout    time.Duration
	HealthTimeout  time.Duration
	ExtraEnv       []string
}

// StatusReport summarizes live daemon reachability, metadata, and health diagnostics.
type StatusReport struct {
	Running      bool                    `json:"running"`
	Healthy      bool                    `json:"healthy"`
	Host         string                  `json:"host,omitempty"`
	PID          int                     `json:"pid,omitempty"`
	Port         int                     `json:"port,omitempty"`
	URL          string                  `json:"url,omitempty"`
	DashboardURL string                  `json:"dashboard_url,omitempty"`
	DataDir      string                  `json:"data_dir,omitempty"`
	RuntimeFile  string                  `json:"runtime_file,omitempty"`
	LogFile      string                  `json:"log_file,omitempty"`
	StartedAt    time.Time               `json:"started_at,omitempty"`
	Runtime      *activeconv.RuntimeInfo `json:"runtime,omitempty"`
	Health       map[string]any          `json:"health,omitempty"`
	Error        string                  `json:"error,omitempty"`
}

type resolvedConfig struct {
	explicitHost      string
	host              string
	explicitScope     bool
	pluginRoot        string
	dataDir           string
	pluginDataDir     string
	runtimeFile       string
	lockFile          string
	logFile           string
	runnerPath        string
	port              int
	startupTimeout    time.Duration
	stopTimeout       time.Duration
	healthTimeout     time.Duration
	extraEnv          []string
	runtimeCandidates []string
}

func normalizeBuiltinHost(s string) (string, bool) {
	switch s {
	case "", HostAuto, "default":
		return HostAuto, true
	case HostAntigravity, "antigravity", "agy":
		return HostAntigravity, true
	case HostCodex, "openai-codex":
		return HostCodex, true
	case HostCursor, "cursor-cli", "cursor-agent":
		return HostCursor, true
	case HostClaude, "claude-code", "claude-cli":
		return HostClaude, true
	case HostOpenCode, "opencode-cli":
		return HostOpenCode, true
	case HostAgentPlugins:
		return HostAgentPlugins, true
	default:
		return s, false
	}
}

func lookupHostLocked(raw string) (canonical string, defaultDataDir string, known bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || s == HostAuto || s == "default" {
		return HostAuto, "", true
	}
	if entry, ok := hostAliases[s]; ok {
		dataDir := entry.defaultDataDir
		cur := entry.canonical
		for i := 0; i < len(hostAliases); i++ {
			if b, isBuiltin := normalizeBuiltinHost(cur); isBuiltin {
				return b, dataDir, true
			}
			next, exists := hostAliases[cur]
			if !exists || next.canonical == "" || next.canonical == cur {
				break
			}
			if dataDir == "" && next.defaultDataDir != "" {
				dataDir = next.defaultDataDir
			}
			cur = next.canonical
		}
		if b, isBuiltin := normalizeBuiltinHost(cur); isBuiltin {
			return b, dataDir, true
		}
		return cur, dataDir, true
	}
	if b, ok := normalizeBuiltinHost(s); ok {
		return b, "", true
	}
	for _, entry := range hostAliases {
		if entry.canonical == s {
			return s, "", true
		}
	}
	return s, "", false
}

func lookupHostAlias(raw string) (canonical string, defaultDataDir string, known bool) {
	hostAliasMu.RLock()
	canonical, defaultDataDir, known = lookupHostLocked(raw)
	hostAliasMu.RUnlock()
	return canonical, defaultDataDir, known
}

// RegisterHostAlias registers a case-insensitive host alias mapping to canonical
// (for example, registering a private host brand alias to HostAntigravity) along
// with an optional defaultDataDir used when no explicit data-dir override is set.
// Registering an empty/"auto"/"default" alias or canonical host, rebinding a
// built-in canonical host to a different target, or creating an alias cycle panics.
func RegisterHostAlias(alias, canonical, defaultDataDir string) {
	key := strings.ToLower(strings.TrimSpace(alias))
	if key == "" || key == HostAuto || key == "default" {
		panic("daemon: RegisterHostAlias alias must not be empty or \"auto\"")
	}
	rawCanonical := strings.ToLower(strings.TrimSpace(canonical))
	if rawCanonical == "" {
		panic("daemon: RegisterHostAlias canonical host must not be empty")
	}
	trimmedDir := strings.TrimSpace(defaultDataDir)

	hostAliasMu.Lock()
	defer hostAliasMu.Unlock()

	target, _, _ := lookupHostLocked(rawCanonical)
	if target == HostAuto {
		panic("daemon: RegisterHostAlias canonical host must not be \"auto\"")
	}
	if builtin, ok := normalizeBuiltinHost(key); ok {
		if builtin != target {
			panic(fmt.Sprintf("daemon: RegisterHostAlias cannot rebind built-in host %q to %q", alias, canonical))
		}
		if trimmedDir != "" {
			hostAliases[key] = hostAliasEntry{canonical: builtin, defaultDataDir: trimmedDir}
		}
		return
	}
	if rawCanonical == key {
		if trimmedDir == "" {
			delete(hostAliases, key)
			return
		}
		hostAliases[key] = hostAliasEntry{canonical: key, defaultDataDir: trimmedDir}
		return
	}
	if target == key {
		panic(fmt.Sprintf("daemon: RegisterHostAlias(%q, %q) would create an alias cycle", alias, canonical))
	}
	hostAliases[key] = hostAliasEntry{canonical: target, defaultDataDir: trimmedDir}
}

// NormalizeHost canonicalizes a host name or registered alias ("agy" -> "antigravity",
// "openai-codex" -> "codex", "cursor-cli"/"cursor-agent" -> "cursor",
// "claude-code"/"claude-cli" -> "claude", "opencode-cli" -> "opencode", "default" -> "auto").
func NormalizeHost(raw string) string {
	canonical, _, _ := lookupHostAlias(raw)
	return canonical
}

func normalizeExplicitHost(raw string) (string, string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "":
		return "", "", nil
	case HostAuto, "default":
		return HostAuto, "", nil
	}
	canonical, dataDir, known := lookupHostAlias(trimmed)
	if !known {
		return "", "", fmt.Errorf("unsupported host %q (want auto|antigravity|codex|cursor|claude|opencode)", raw)
	}
	return canonical, dataDir, nil
}

// ResolveHost resolves the target host profile from explicit input, NECTERE_HOST,
// or host environment markers, defaulting to antigravity for backward compatibility.
func ResolveHost(explicit string) string {
	host, _ := resolveHostWithAliasDataDir(explicit)
	return host
}

func resolveHostWithAliasDataDir(explicit string) (string, string) {
	cand := strings.ToLower(strings.TrimSpace(explicit))
	if cand == "" || cand == HostAuto || cand == "default" {
		cand = strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_HOST")))
	}
	if cand != "" && cand != HostAuto && cand != "default" {
		if canonical, dataDir, known := lookupHostAlias(cand); known {
			return canonical, dataDir
		}
	}
	for _, k := range []string{
		"ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return HostAntigravity, ""
		}
	}
	for _, k := range []string{
		"CODEX_THREAD_ID",
		"CODEX_SANDBOX",
		"CODEX_APP_SERVER_URL",
		"CODEX_CI",
		"CODEX_MANAGED_BY_NPM",
		"CODEX_HOME",
	} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return HostCodex, ""
		}
	}
	for _, k := range []string{
		"CURSOR_AGENT",
		"CURSOR_CLI",
		"CURSOR_TRACE_ID",
		"CURSOR_CONFIG_DIR",
		"CURSOR_INVOKED_AS",
		"CURSOR_API_KEY",
	} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return HostCursor, ""
		}
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("TERM_PROGRAM")), "cursor") {
		return HostCursor, ""
	}
	for _, k := range []string{
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_DATA",
		"CLAUDE_CODE_SESSION_ID",
	} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return HostClaude, ""
		}
	}
	for _, k := range []string{
		"OPENCODE",
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
		"OPENCODE_BIN_PATH",
	} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return HostOpenCode, ""
		}
	}
	return HostAntigravity, ""
}

// ResolveDataDir resolves the daemon data directory for opts without mutating disk state.
func ResolveDataDir(opts Options) string {
	cfg, err := resolveConfig(opts)
	if err != nil {
		return ""
	}
	return cfg.dataDir
}

func inferPluginRoot(runnerPath string) string {
	for _, envKey := range []string{
		"PLUGIN_ROOT",
		"CURSOR_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_ROOT",
		"OPENCODE_NECTERE_ROOT",
	} {
		if envRoot := strings.TrimSpace(os.Getenv(envKey)); envRoot != "" {
			return filepath.Clean(envRoot)
		}
	}
	var seeds []string
	if strings.TrimSpace(runnerPath) != "" {
		seeds = append(seeds, filepath.Dir(filepath.Clean(runnerPath)))
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		seeds = append(seeds, filepath.Dir(filepath.Clean(exe)))
	}
	for _, dir := range seeds {
		cur := dir
		for depth := 0; depth < 3; depth++ {
			if hasPluginMarker(cur) {
				return cur
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
	}
	return ""
}

func hasPluginMarker(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	for _, rel := range []string{
		"plugin.json",
		filepath.Join(".codex-plugin", "plugin.json"),
		filepath.Join(".cursor-plugin", "plugin.json"),
		filepath.Join("cursor", ".cursor-plugin", "plugin.json"),
		filepath.Join(".claude-plugin", "plugin.json"),
		filepath.Join("claude", ".claude-plugin", "plugin.json"),
		filepath.Join("plugins", "nectere.ts"),
		filepath.Join("opencode", "plugins", "nectere.ts"),
		"agents",
	} {
		if _, err := os.Stat(filepath.Join(dir, rel)); err == nil {
			return true
		}
	}
	return false
}

func expandDefaultDataDir(raw string) string {
	d := strings.TrimSpace(raw)
	if d == "" {
		return ""
	}
	if d == "~" || strings.HasPrefix(d, "~/") || strings.HasPrefix(d, "~\\") {
		if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			if d == "~" {
				return filepath.Clean(home)
			}
			return filepath.Clean(filepath.Join(home, d[2:]))
		}
	}
	return filepath.Clean(d)
}

func registeredAliasDataDirs(targetHost string) []string {
	hostAliasMu.RLock()
	keys := make([]string, 0, len(hostAliases))
	for k := range hostAliases {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var dirs []string
	for _, k := range keys {
		canonical, rawDir, _ := lookupHostLocked(k)
		if rawDir == "" {
			continue
		}
		if targetHost != "" && canonical != targetHost {
			continue
		}
		dirs = appendUniquePath(dirs, expandDefaultDataDir(rawDir))
	}
	hostAliasMu.RUnlock()
	return dirs
}

func defaultCursorDataDir(home string) string {
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".cursor", "plugin_data", "cursor-nectere")
}

func defaultHostDataDir(host, aliasDataDir string) string {
	home, _ := os.UserHomeDir()
	switch host {
	case HostAgentPlugins:
		if d := strings.TrimSpace(os.Getenv("PLUGIN_DATA")); d != "" {
			return filepath.Clean(d)
		}
		if home != "" {
			return filepath.Join(home, ".local", "share", "nectere", "agent-plugins")
		}
		return filepath.Join(os.TempDir(), "nectere-agent-plugins")
	case HostCodex:
		if codexHome := strings.TrimSpace(os.Getenv("CODEX_HOME")); codexHome != "" {
			return filepath.Join(filepath.Clean(codexHome), "plugin_data", "codex-nectere")
		}
		if d := expandDefaultDataDir(aliasDataDir); d != "" {
			return d
		}
		if d := activeconv.CodexDataDir(); d != "" {
			return d
		}
		return filepath.Join(os.TempDir(), "codex-nectere")
	case HostCursor:
		if cursorCfg := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cursorCfg != "" {
			return filepath.Join(filepath.Clean(cursorCfg), "plugin_data", "cursor-nectere")
		}
		if d := expandDefaultDataDir(aliasDataDir); d != "" {
			return d
		}
		if d := defaultCursorDataDir(home); d != "" {
			return d
		}
		return filepath.Join(os.TempDir(), "cursor-nectere")
	case HostClaude:
		if d := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); d != "" {
			return filepath.Clean(d)
		}
		if claudeCfg := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); claudeCfg != "" {
			return filepath.Join(filepath.Clean(claudeCfg), "plugin_data", "claude-nectere")
		}
		if d := expandDefaultDataDir(aliasDataDir); d != "" {
			return d
		}
		if d := activeconv.DefaultClaudeDataDir(home); d != "" {
			return d
		}
		return filepath.Join(os.TempDir(), "claude-nectere")
	case HostOpenCode:
		if ocCfg := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); ocCfg != "" {
			return filepath.Join(filepath.Clean(ocCfg), "plugin_data", "opencode-nectere")
		}
		if d := expandDefaultDataDir(aliasDataDir); d != "" {
			return d
		}
		if d := activeconv.DefaultOpenCodeDataDir(home); d != "" {
			return d
		}
		return filepath.Join(os.TempDir(), "opencode-nectere")
	}
	if d := strings.TrimSpace(os.Getenv("PLUGIN_DATA")); d != "" {
		return filepath.Clean(d)
	}
	if d := strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR")); d != "" {
		return filepath.Clean(d)
	}
	if d := expandDefaultDataDir(aliasDataDir); d != "" {
		return d
	}
	if d := activeconv.DefaultSidecarDataDir(home); d != "" {
		return d
	}
	return filepath.Join(os.TempDir(), "nectere")
}

func appendUniquePath(dst []string, p string) []string {
	p = strings.TrimSpace(p)
	if p == "" {
		return dst
	}
	p = filepath.Clean(p)
	if slices.Contains(dst, p) {
		return dst
	}
	return append(dst, p)
}

func resolveConfig(opts Options) (resolvedConfig, error) {
	explicitHost, explicitAliasDir, err := normalizeExplicitHost(opts.Host)
	if err != nil {
		return resolvedConfig{}, err
	}
	host, resolvedAliasDir := resolveHostWithAliasDataDir(opts.Host)
	aliasDataDir := explicitAliasDir
	if aliasDataDir == "" {
		aliasDataDir = resolvedAliasDir
	}
	explicitScope := strings.TrimSpace(opts.DataDir) != "" ||
		strings.TrimSpace(opts.RuntimeFile) != "" ||
		strings.TrimSpace(opts.PluginDataDir) != ""

	pluginRoot := strings.TrimSpace(opts.PluginRoot)
	if pluginRoot != "" {
		pluginRoot = filepath.Clean(pluginRoot)
	} else {
		pluginRoot = inferPluginRoot(opts.RunnerPath)
	}

	dataDir := strings.TrimSpace(opts.DataDir)
	switch {
	case dataDir != "":
		dataDir = filepath.Clean(dataDir)
	case strings.TrimSpace(opts.RuntimeFile) != "":
		dataDir = filepath.Dir(filepath.Clean(opts.RuntimeFile))
	case strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")) != "":
		dataDir = filepath.Clean(os.Getenv("NECTERE_DATA_DIR"))
	case explicitHost == HostCodex:
		dataDir = defaultHostDataDir(HostCodex, aliasDataDir)
	case explicitHost == HostCursor:
		dataDir = defaultHostDataDir(HostCursor, aliasDataDir)
	case explicitHost == HostClaude:
		dataDir = defaultHostDataDir(HostClaude, aliasDataDir)
	case explicitHost == HostOpenCode:
		dataDir = defaultHostDataDir(HostOpenCode, aliasDataDir)
	case explicitHost == HostAntigravity:
		dataDir = defaultHostDataDir(HostAntigravity, aliasDataDir)
	default:
		dataDir = defaultHostDataDir(host, aliasDataDir)
	}

	pluginDataDir := strings.TrimSpace(opts.PluginDataDir)
	if pluginDataDir != "" {
		pluginDataDir = filepath.Clean(pluginDataDir)
	} else {
		pluginDataDir = dataDir
	}

	runtimeFile := strings.TrimSpace(opts.RuntimeFile)
	if runtimeFile != "" {
		runtimeFile = filepath.Clean(runtimeFile)
	} else {
		runtimeFile = filepath.Join(dataDir, "runtime.json")
	}

	lockFile := strings.TrimSpace(opts.LockFile)
	if lockFile != "" {
		lockFile = filepath.Clean(lockFile)
	} else {
		lockFile = filepath.Join(dataDir, "daemon.lock")
	}

	logFile := strings.TrimSpace(opts.LogFile)
	if logFile != "" {
		logFile = filepath.Clean(logFile)
	} else {
		logFile = filepath.Join(dataDir, "daemon.log")
	}

	var candidates []string
	candidates = appendUniquePath(candidates, runtimeFile)
	if pluginDataDir != dataDir {
		candidates = appendUniquePath(candidates, filepath.Join(pluginDataDir, "runtime.json"))
	}
	if !explicitScope {
		switch explicitHost {
		case HostCodex:
			if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if ch := strings.TrimSpace(os.Getenv("CODEX_HOME")); ch != "" {
				candidates = appendUniquePath(candidates, filepath.Join(ch, "plugin_data", "codex-nectere", "runtime.json"))
			}
			if home, hErr := os.UserHomeDir(); hErr == nil && home != "" {
				if cd := activeconv.DefaultCodexDataDir(home); cd != "" {
					candidates = appendUniquePath(candidates, filepath.Join(cd, "runtime.json"))
				}
			}
		case HostCursor:
			if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if cc := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cc != "" {
				candidates = appendUniquePath(candidates, filepath.Join(cc, "plugin_data", "cursor-nectere", "runtime.json"))
			}
			for _, d := range registeredAliasDataDirs(HostCursor) {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if home, hErr := os.UserHomeDir(); hErr == nil && home != "" {
				if cd := defaultCursorDataDir(home); cd != "" {
					candidates = appendUniquePath(candidates, filepath.Join(cd, "runtime.json"))
				}
			}
		case HostClaude:
			if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if d := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); d != "" {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if cc := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); cc != "" {
				candidates = appendUniquePath(candidates, filepath.Join(cc, "plugin_data", "claude-nectere", "runtime.json"))
			}
			for _, d := range registeredAliasDataDirs(HostClaude) {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if home, hErr := os.UserHomeDir(); hErr == nil && home != "" {
				if cd := activeconv.DefaultClaudeDataDir(home); cd != "" {
					candidates = appendUniquePath(candidates, filepath.Join(cd, "runtime.json"))
				}
			}
		case HostOpenCode:
			if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			if oc := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); oc != "" {
				candidates = appendUniquePath(candidates, filepath.Join(oc, "plugin_data", "opencode-nectere", "runtime.json"))
			}
			for _, d := range registeredAliasDataDirs(HostOpenCode) {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			home, _ := os.UserHomeDir()
			if od := activeconv.DefaultOpenCodeDataDir(home); od != "" {
				candidates = appendUniquePath(candidates, filepath.Join(od, "runtime.json"))
			}
		case HostAntigravity:
			home, _ := os.UserHomeDir()
			excluded := make(map[string]struct{})
			addExcluded := func(dir string) {
				if strings.TrimSpace(dir) != "" {
					excluded[filepath.Clean(filepath.Join(dir, "runtime.json"))] = struct{}{}
				}
			}
			if home != "" {
				addExcluded(activeconv.DefaultCodexDataDir(home))
				addExcluded(defaultCursorDataDir(home))
				addExcluded(activeconv.DefaultClaudeDataDir(home))
			}
			addExcluded(activeconv.DefaultOpenCodeDataDir(home))
			if ch := strings.TrimSpace(os.Getenv("CODEX_HOME")); ch != "" {
				addExcluded(filepath.Join(ch, "plugin_data", "codex-nectere"))
			}
			if cc := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cc != "" {
				addExcluded(filepath.Join(cc, "plugin_data", "cursor-nectere"))
			}
			if cd := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); cd != "" {
				addExcluded(cd)
			}
			if clc := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); clc != "" {
				addExcluded(filepath.Join(clc, "plugin_data", "claude-nectere"))
			}
			if oc := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); oc != "" {
				addExcluded(filepath.Join(oc, "plugin_data", "opencode-nectere"))
			}
			for _, d := range registeredAliasDataDirs(HostAntigravity) {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			for _, p := range activeconv.RuntimePaths() {
				cp := filepath.Clean(p)
				if _, skip := excluded[cp]; skip {
					continue
				}
				candidates = appendUniquePath(candidates, cp)
			}
		default:
			for _, d := range registeredAliasDataDirs("") {
				candidates = appendUniquePath(candidates, filepath.Join(d, "runtime.json"))
			}
			for _, p := range activeconv.RuntimePaths() {
				candidates = appendUniquePath(candidates, p)
			}
			if cc := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cc != "" {
				candidates = appendUniquePath(candidates, filepath.Join(cc, "plugin_data", "cursor-nectere", "runtime.json"))
			}
			if home, hErr := os.UserHomeDir(); hErr == nil && home != "" {
				if cd := defaultCursorDataDir(home); cd != "" {
					candidates = appendUniquePath(candidates, filepath.Join(cd, "runtime.json"))
				}
			}
		}
	}

	startupTimeout := opts.StartupTimeout
	if startupTimeout <= 0 {
		startupTimeout = DefaultStartupTimeout
	}
	stopTimeout := opts.StopTimeout
	if stopTimeout <= 0 {
		stopTimeout = DefaultStopTimeout
	}
	healthTimeout := opts.HealthTimeout
	if healthTimeout <= 0 {
		healthTimeout = DefaultHealthTimeout
	}

	return resolvedConfig{
		explicitHost:      explicitHost,
		host:              host,
		explicitScope:     explicitScope,
		pluginRoot:        pluginRoot,
		dataDir:           dataDir,
		pluginDataDir:     pluginDataDir,
		runtimeFile:       runtimeFile,
		lockFile:          lockFile,
		logFile:           logFile,
		runnerPath:        strings.TrimSpace(opts.RunnerPath),
		port:              opts.Port,
		startupTimeout:    startupTimeout,
		stopTimeout:       stopTimeout,
		healthTimeout:     healthTimeout,
		extraEnv:          slices.Clone(opts.ExtraEnv),
		runtimeCandidates: candidates,
	}, nil
}

// DashboardURL formats the browser-accessible dashboard URL for rt and optional swarmID.
func DashboardURL(rt *activeconv.RuntimeInfo, swarmID string) string {
	if rt == nil || rt.Port <= 0 {
		return ""
	}
	base := fmt.Sprintf("http://127.0.0.1:%d/", rt.Port)
	var params []string
	if tok := strings.TrimSpace(rt.Token); tok != "" {
		params = append(params, "token="+url.QueryEscape(tok))
	}
	if sid := strings.TrimSpace(swarmID); sid != "" {
		params = append(params, "swarm="+url.QueryEscape(sid))
	}
	if len(params) == 0 {
		return base
	}
	return base + "?" + strings.Join(params, "&")
}

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func readRuntimeFile(path string) (*activeconv.RuntimeInfo, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rt activeconv.RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, fmt.Errorf("parse runtime.json %q: %w", path, err)
	}
	if rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
		return nil, fmt.Errorf("invalid runtime.json %q: missing port or token", path)
	}
	return &rt, nil
}

func probeHealth(ctx context.Context, rt *activeconv.RuntimeInfo, timeout time.Duration) (map[string]any, error) {
	if rt == nil || rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
		return nil, errors.New("missing runtime port or token")
	}
	if timeout <= 0 {
		timeout = DefaultHealthTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d/api/health", rt.Port)
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Sidecar-Token", rt.Token)

	resp, err := loopbackClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("health HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if readErr != nil {
		// An empty body is treated as healthy below, so a reset mid-body must not be.
		return nil, fmt.Errorf("read /api/health: %w", readErr)
	}
	var health map[string]any
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &health); err != nil {
			return nil, fmt.Errorf("decode /api/health: %w", err)
		}
		if st, ok := health["status"].(string); ok && st != "" && st != "ok" {
			return health, fmt.Errorf("unhealthy daemon status %q", st)
		}
	}
	return health, nil
}

func hostCompatible(cfg resolvedConfig, rt *activeconv.RuntimeInfo) bool {
	if rt == nil || rt.Host == "" {
		return true
	}
	if cfg.explicitHost == "" || cfg.explicitHost == HostAuto {
		return true
	}
	rtHost := NormalizeHost(rt.Host)
	return strings.EqualFold(rtHost, cfg.host)
}

func findHealthyRuntime(ctx context.Context, cfg resolvedConfig) (rt *activeconv.RuntimeInfo, rtPath string, health map[string]any, err error) {
	for _, cand := range cfg.runtimeCandidates {
		info, rErr := readRuntimeFile(cand)
		if rErr != nil {
			continue
		}
		if info.PID > 0 && !info.PIDNamespaced && !isProcessAlive(info.PID) {
			continue
		}
		hMap, hErr := probeHealth(ctx, info, cfg.healthTimeout)
		if hErr != nil {
			continue
		}
		if !hostCompatible(cfg, info) {
			if cfg.explicitScope {
				return nil, cand, nil, fmt.Errorf("daemon already running at %s with host=%q (requested host=%q)", cand, info.Host, cfg.host)
			}
			continue
		}
		return info, cand, hMap, nil
	}
	return nil, "", nil, nil
}

func acquireFlock(ctx context.Context, lockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open daemon lock %q: %w", lockPath, err)
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			return nil, fmt.Errorf("flock %q: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func releaseFlock(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

func resolveRunnerPath(cfg resolvedConfig) (string, error) {
	if cfg.runnerPath != "" {
		p := filepath.Clean(cfg.runnerPath)
		if isExecutableFile(p) {
			return p, nil
		}
		return "", fmt.Errorf("configured dag-runner %q is not an executable file", p)
	}
	var candidates []string
	if envBin := strings.TrimSpace(os.Getenv("NECTERE_DAG_RUNNER")); envBin != "" {
		candidates = appendUniquePath(candidates, envBin)
	}
	if cfg.pluginRoot != "" {
		candidates = appendUniquePath(candidates, filepath.Join(cfg.pluginRoot, "sidecars", "dag_runner", "dag-runner"))
		candidates = appendUniquePath(candidates, filepath.Join(cfg.pluginRoot, "bin", "dag-runner"))
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		exeDir := filepath.Dir(filepath.Clean(exe))
		candidates = appendUniquePath(candidates, filepath.Join(exeDir, "dag-runner"))
		candidates = appendUniquePath(candidates, filepath.Join(exeDir, "..", "sidecars", "dag_runner", "dag-runner"))
	}
	if binDir := strings.TrimSpace(os.Getenv("NECTERE_BIN_DIR")); binDir != "" {
		candidates = appendUniquePath(candidates, filepath.Join(binDir, "dag-runner"))
	}
	for _, cand := range candidates {
		if isExecutableFile(cand) {
			return cand, nil
		}
	}
	if found, err := exec.LookPath("dag-runner"); err == nil && isExecutableFile(found) {
		return found, nil
	}
	return "", fmt.Errorf("unable to locate executable dag-runner binary (checked %v and PATH)", candidates)
}

func stripEnvKeys(env []string, keys map[string]struct{}) []string {
	if len(keys) == 0 {
		return env
	}
	filtered := make([]string, 0, len(env))
	for _, kv := range env {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, skip := keys[strings.ToUpper(kv[:idx])]; skip {
				continue
			}
		}
		filtered = append(filtered, kv)
	}
	return filtered
}

func buildDaemonEnv(cfg resolvedConfig) []string {
	base := os.Environ()
	switch cfg.host {
	case HostCodex, HostCursor, HostClaude, HostOpenCode, HostAgentPlugins:
		base = activeconv.SanitizedSubprocessEnv(base, nil)
		base = stripEnvKeys(base, map[string]struct{}{
			"CLAUDECODE":             {},
			"CLAUDE_CODE_ENTRYPOINT": {},
			"CLAUDE_CODE_SSE_PORT":   {},
			"CLAUDE_CODE_SESSION_ID": {},
		})
	default:
		// Never let stale runtime file overrides trap the spawned daemon's own path.
		base = stripEnvKeys(base, map[string]struct{}{
			"NECTERE_RUNTIME_FILE":         {},
			"ANTIGRAVITY_DAG_RUNTIME_FILE": {},
		})
	}
	portVal := "0"
	if cfg.port > 0 {
		portVal = strconv.Itoa(cfg.port)
	}
	overrides := []string{
		"NECTERE_HOST=" + cfg.host,
		"NECTERE_DATA_DIR=" + cfg.dataDir,
		"PLUGIN_DATA=" + cfg.pluginDataDir,
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + cfg.dataDir,
		"ANTIGRAVITY_SIDECAR_WEB_PORT=" + portVal,
	}
	if cfg.pluginRoot != "" {
		overrides = append(overrides, "PLUGIN_ROOT="+cfg.pluginRoot)
	}
	overrides = append(overrides, cfg.extraEnv...)
	return mergeEnv(base, overrides)
}

func mergeEnv(base, overrides []string) []string {
	drop := make(map[string]struct{}, len(overrides))
	for _, kv := range overrides {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			drop[strings.ToUpper(kv[:idx])] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := drop[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}
	out = append(out, overrides...)
	return out
}

func removeStaleRuntimeFiles(cfg resolvedConfig) {
	paths := []string{cfg.runtimeFile}
	if cfg.pluginDataDir != "" && cfg.pluginDataDir != cfg.dataDir {
		paths = appendUniquePath(paths, filepath.Join(cfg.pluginDataDir, "runtime.json"))
	}
	for _, p := range paths {
		info, err := readRuntimeFile(p)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				_ = os.Remove(p)
			}
			continue
		}
		if info.PID <= 0 || (!info.PIDNamespaced && !isProcessAlive(info.PID)) {
			_ = os.Remove(p)
		}
	}
}

func readLogTailSuffix(logPath string) string {
	raw, err := os.ReadFile(logPath)
	if err != nil || len(raw) == 0 {
		return ""
	}
	const maxBytes = 2048
	if len(raw) > maxBytes {
		raw = raw[len(raw)-maxBytes:]
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) > 8 {
		lines = lines[len(lines)-8:]
	}
	tail := strings.TrimSpace(strings.Join(lines, " | "))
	if tail == "" {
		return ""
	}
	return ": " + tail
}

// EnsureRunning returns a healthy running daemon RuntimeInfo, spawning a detached
// dag-runner process under an exclusive flock if one is not already active.
// The boolean result reports whether EnsureRunning started a new daemon process.
func EnsureRunning(ctx context.Context, opts Options) (*activeconv.RuntimeInfo, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := resolveConfig(opts)
	if err != nil {
		return nil, false, err
	}

	// 1. Pre-lock fast check.
	if rt, _, _, err := findHealthyRuntime(ctx, cfg); err != nil {
		return nil, false, err
	} else if rt != nil {
		return rt, false, nil
	}

	// 2. Acquire exclusive flock across concurrent starters.
	if err := os.MkdirAll(cfg.dataDir, 0o700); err != nil {
		return nil, false, fmt.Errorf("create daemon data dir %q: %w", cfg.dataDir, err)
	}
	if cfg.pluginDataDir != cfg.dataDir {
		if err := os.MkdirAll(cfg.pluginDataDir, 0o700); err != nil {
			return nil, false, fmt.Errorf("create daemon plugin data dir %q: %w", cfg.pluginDataDir, err)
		}
	}
	lockFile, err := acquireFlock(ctx, cfg.lockFile)
	if err != nil {
		return nil, false, err
	}
	defer releaseFlock(lockFile)

	// 3. Double-check inside flock before spawning.
	if rt, _, _, err := findHealthyRuntime(ctx, cfg); err != nil {
		return nil, false, err
	} else if rt != nil {
		return rt, false, nil
	}

	runnerPath, err := resolveRunnerPath(cfg)
	if err != nil {
		return nil, false, err
	}

	removeStaleRuntimeFiles(cfg)

	if err := os.MkdirAll(filepath.Dir(cfg.logFile), 0o700); err != nil {
		return nil, false, fmt.Errorf("create daemon log dir: %w", err)
	}
	logF, err := os.OpenFile(cfg.logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, false, fmt.Errorf("open daemon log %q: %w", cfg.logFile, err)
	}
	devNull, _ := os.Open(os.DevNull)

	args := []string{"--host=" + cfg.host, "--daemon"}
	cmd := exec.Command(runnerPath, args...)
	cmd.Env = buildDaemonEnv(cfg)
	cmd.Dir = cfg.dataDir
	if devNull != nil {
		cmd.Stdin = devNull
	}
	cmd.Stdout = logF
	cmd.Stderr = logF
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	spawnStart := time.Now().UTC()
	if err := cmd.Start(); err != nil {
		_ = logF.Close()
		if devNull != nil {
			_ = devNull.Close()
		}
		return nil, false, fmt.Errorf("start dag-runner %q: %w", runnerPath, err)
	}
	_ = logF.Close()
	if devNull != nil {
		_ = devNull.Close()
	}

	spawnedPID := cmd.Process.Pid
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	// 4. Bounded readiness wait on runtime.json + /api/health.
	deadline := time.Now().Add(cfg.startupTimeout)
	var exitedZero bool
	var exitZeroDeadline time.Time
	pollPaths := []string{cfg.runtimeFile}
	if cfg.pluginDataDir != cfg.dataDir {
		pollPaths = appendUniquePath(pollPaths, filepath.Join(cfg.pluginDataDir, "runtime.json"))
	}

	for attempt := 0; ; attempt++ {
		for _, cand := range pollPaths {
			rt, rErr := readRuntimeFile(cand)
			if rErr != nil {
				continue
			}
			if rt.PID != spawnedPID && !rt.PIDNamespaced && !exitedZero && rt.StartedAt.Before(spawnStart.Add(-1*time.Second)) {
				continue
			}
			if rt.PID > 0 && !rt.PIDNamespaced && !isProcessAlive(rt.PID) {
				continue
			}
			if _, hErr := probeHealth(ctx, rt, cfg.healthTimeout); hErr == nil {
				if !hostCompatible(cfg, rt) {
					return nil, false, fmt.Errorf("spawned daemon host=%q mismatches requested host=%q", rt.Host, cfg.host)
				}
				return rt, true, nil
			}
		}

		select {
		case wErr := <-waitCh:
			if wErr != nil {
				return nil, false, fmt.Errorf("dag-runner (pid %d) exited before ready (%v); see %s%s", spawnedPID, wErr, cfg.logFile, readLogTailSuffix(cfg.logFile))
			}
			exitedZero = true
			exitZeroDeadline = time.Now().Add(1500 * time.Millisecond)
			if deadline.After(exitZeroDeadline) {
				deadline = exitZeroDeadline
			}
		default:
		}

		if ctx.Err() != nil {
			if isProcessAlive(spawnedPID) {
				_ = syscall.Kill(spawnedPID, syscall.SIGTERM)
			}
			return nil, false, ctx.Err()
		}
		if time.Now().After(deadline) {
			if isProcessAlive(spawnedPID) {
				_ = syscall.Kill(spawnedPID, syscall.SIGTERM)
			}
			return nil, false, fmt.Errorf("timed out after %s waiting for dag-runner health; see %s%s", cfg.startupTimeout, cfg.logFile, readLogTailSuffix(cfg.logFile))
		}

		delay := 25 * time.Millisecond
		if attempt >= 10 {
			delay = 50 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			if isProcessAlive(spawnedPID) {
				_ = syscall.Kill(spawnedPID, syscall.SIGTERM)
			}
			return nil, false, ctx.Err()
		case <-timer.C:
		}
	}
}

// Status inspects the target Nectere daemon's runtime file, process liveness, and HTTP health.
func Status(ctx context.Context, opts Options) (*StatusReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := resolveConfig(opts)
	if err != nil {
		return nil, err
	}
	rep := &StatusReport{
		Host:        cfg.host,
		DataDir:     cfg.dataDir,
		RuntimeFile: cfg.runtimeFile,
		LogFile:     cfg.logFile,
	}

	var firstStaleErr string
	for _, cand := range cfg.runtimeCandidates {
		rt, rErr := readRuntimeFile(cand)
		if rErr != nil {
			if !errors.Is(rErr, os.ErrNotExist) && firstStaleErr == "" {
				firstStaleErr = rErr.Error()
			}
			continue
		}
		if !hostCompatible(cfg, rt) && !cfg.explicitScope {
			continue
		}
		alive := rt.PID > 0 && (rt.PIDNamespaced || isProcessAlive(rt.PID))
		healthMap, hErr := probeHealth(ctx, rt, cfg.healthTimeout)
		healthy := hErr == nil

		if rt.PID == 0 && !rt.PIDNamespaced && !healthy {
			if firstStaleErr == "" && hErr != nil {
				firstStaleErr = hErr.Error()
			}
			continue
		}
		if !alive && !healthy {
			if firstStaleErr == "" {
				if hErr != nil {
					firstStaleErr = fmt.Sprintf("stale runtime at %s (pid %d dead): %v", cand, rt.PID, hErr)
				} else {
					firstStaleErr = fmt.Sprintf("stale runtime at %s (pid %d dead)", cand, rt.PID)
				}
			}
			continue
		}

		rep.Running = alive || healthy
		rep.Healthy = healthy
		if rt.Host != "" {
			rep.Host = rt.Host
		}
		rep.PID = rt.PID
		rep.Port = rt.Port
		rep.URL = fmt.Sprintf("http://127.0.0.1:%d", rt.Port)
		rep.DashboardURL = DashboardURL(rt, "")
		rep.RuntimeFile = cand
		rep.StartedAt = rt.StartedAt
		rep.Runtime = rt
		rep.Health = healthMap
		if hErr != nil {
			rep.Error = hErr.Error()
		}
		return rep, nil
	}

	if firstStaleErr != "" {
		rep.Error = firstStaleErr
	}
	return rep, nil
}

// Stop gracefully terminates the target daemon with SIGTERM (escalating to SIGKILL
// only after StopTimeout) and cleans up stale runtime.json metadata.
// Returns true if an active daemon process was stopped, or false if none was running.
func Stop(ctx context.Context, opts Options) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := resolveConfig(opts)
	if err != nil {
		return false, err
	}

	var targetRT *activeconv.RuntimeInfo
	var targetPath string
	for _, cand := range cfg.runtimeCandidates {
		rt, rErr := readRuntimeFile(cand)
		if rErr != nil {
			continue
		}
		if !hostCompatible(cfg, rt) && !cfg.explicitScope {
			continue
		}
		if rt.PID <= 0 {
			if _, hErr := probeHealth(ctx, rt, cfg.healthTimeout); hErr != nil {
				_ = os.Remove(cand)
				continue
			}
			return false, fmt.Errorf("runtime file %q has no PID; cannot stop daemon", cand)
		}
		if !rt.PIDNamespaced && !isProcessAlive(rt.PID) {
			cleanupRuntimeFilesForPID(cfg, cand, rt.PID)
			continue
		}
		targetRT = rt
		targetPath = cand
		break
	}
	if targetRT == nil {
		return false, nil
	}
	if targetRT.PID == os.Getpid() {
		return false, fmt.Errorf("refusing to stop current process (pid %d)", targetRT.PID)
	}

	if err := syscall.Kill(targetRT.PID, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			cleanupRuntimeFilesForPID(cfg, targetPath, targetRT.PID)
			return false, nil
		}
		return false, fmt.Errorf("send SIGTERM to daemon pid %d: %w", targetRT.PID, err)
	}

	if !waitForProcessExit(ctx, targetRT.PID, cfg.stopTimeout) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if kErr := syscall.Kill(targetRT.PID, syscall.SIGKILL); kErr != nil && !errors.Is(kErr, syscall.ESRCH) {
			return false, fmt.Errorf("send SIGKILL to daemon pid %d: %w", targetRT.PID, kErr)
		}
		if !waitForProcessExit(ctx, targetRT.PID, 500*time.Millisecond) {
			return false, fmt.Errorf("daemon pid %d did not exit after SIGTERM/SIGKILL", targetRT.PID)
		}
	}

	cleanupRuntimeFilesForPID(cfg, targetPath, targetRT.PID)
	return true, nil
}

func waitForProcessExit(ctx context.Context, pid int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if !isProcessAlive(pid) {
			return true
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return !isProcessAlive(pid)
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return !isProcessAlive(pid)
		case <-timer.C:
		}
	}
}

func cleanupRuntimeFilesForPID(cfg resolvedConfig, targetPath string, pid int) {
	paths := []string{targetPath, cfg.runtimeFile}
	if cfg.pluginDataDir != "" && cfg.pluginDataDir != cfg.dataDir {
		paths = append(paths, filepath.Join(cfg.pluginDataDir, "runtime.json"))
	}
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		cp := filepath.Clean(p)
		if _, dup := seen[cp]; dup {
			continue
		}
		seen[cp] = struct{}{}
		if info, err := readRuntimeFile(cp); err == nil && info.PID != pid {
			continue
		}
		_ = os.Remove(cp)
	}
}
