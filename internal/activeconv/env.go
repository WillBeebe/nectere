package activeconv

import (
	"net"
	"net/url"
	"os"
	"strings"
)

// BinaryVersion is the default release version reported by --version (used by
// release smoke tests) and may be overridden at link time via -ldflags.
var BinaryVersion = "1.29.0"

// sensitiveSubprocessEnvKeys lists host and sidecar authentication/control
// environment variables that must never leak into spawned child subprocesses
// (such as git hooks/helpers or optional external CLIs). Proxy variables
// (HTTP_PROXY, HTTPS_PROXY, NO_PROXY) are intentionally preserved so external
// CLI subprocesses honor the sidecar sandbox egress proxy.
var sensitiveSubprocessEnvKeys = map[string]struct{}{
	"ANTIGRAVITY_SIDECAR_UI_TOKEN": {},
	"ANTIGRAVITY_CSRF_TOKEN":       {},
	"ANTIGRAVITY_LS_ADDRESS":       {},
	"NECTERE_RUNTIME_FILE":         {},
	"ANTIGRAVITY_DAG_RUNTIME_FILE": {},
}

// SanitizedSubprocessEnv returns a copy of base with host/sidecar secret
// variables removed and any keys defined in extra replaced by the entries from
// extra (preserving order of surviving base entries followed by extra).
func SanitizedSubprocessEnv(base, extra []string) []string {
	drop := make(map[string]struct{}, len(sensitiveSubprocessEnvKeys)+len(extra))
	for k := range sensitiveSubprocessEnvKeys {
		drop[k] = struct{}{}
	}
	for _, kv := range extra {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			drop[strings.ToUpper(kv[:idx])] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := drop[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}
	out = append(out, extra...)
	return out
}

// IsLoopbackURL reports whether rawURL targets the local loopback interface
// (localhost, 127.0.0.0/8, or ::1). Used so local daemon and language-server
// clients bypass external HTTP proxy variables and cannot leak auth tokens
// off-host.
func IsLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func hasAnyLookupEnv(lookup func(string) (string, bool), keys ...string) bool {
	for _, k := range keys {
		if v, ok := lookup(k); ok && strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// DetectHostFromEnv inspects runtime environment markers to identify the active
// host profile, returning "" when no host marker matches. Active process-local
// launch markers (e.g. CLAUDECODE, CODEX_THREAD_ID, CURSOR_AGENT,
// ANTIGRAVITY_LS_ADDRESS, OPENCODE) are checked BEFORE ambient shell/config
// variables (e.g. CODEX_HOME, CURSOR_API_KEY, CURSOR_CONFIG_DIR,
// CLAUDE_CONFIG_DIR, NECTERE_RUNTIME_FILE, TERM_PROGRAM=cursor) so a CLI
// launched from a shell with another host's ambient config resolves accurately.
func DetectHostFromEnv(lookup func(string) (string, bool)) string {
	if lookup == nil {
		lookup = os.LookupEnv
	}

	// Tier 1: Active process-local launch markers.
	if hasAnyLookupEnv(lookup,
		"ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
	) {
		return AntigravityHostID
	}
	if hasAnyLookupEnv(lookup,
		"CODEX_THREAD_ID",
		"CODEX_SANDBOX",
		"CODEX_APP_SERVER_URL",
		"CODEX_CI",
		"CODEX_MANAGED_BY_NPM",
	) {
		return "codex"
	}
	if hasAnyLookupEnv(lookup,
		"CURSOR_AGENT",
		"CURSOR_CLI",
		"CURSOR_TRACE_ID",
		"CURSOR_INVOKED_AS",
	) {
		return "cursor"
	}
	if hasAnyLookupEnv(lookup,
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CODE_SESSION_ID",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_DATA",
	) {
		return "claude"
	}
	if hasAnyLookupEnv(lookup,
		"OPENCODE",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
	) {
		return "opencode"
	}

	// Tier 2: Ambient shell/config/fallback variables.
	if hasAnyLookupEnv(lookup,
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	) {
		return AntigravityHostID
	}
	if hasAnyLookupEnv(lookup, "CODEX_HOME") {
		return "codex"
	}
	if hasAnyLookupEnv(lookup,
		"CURSOR_CONFIG_DIR",
		"CURSOR_API_KEY",
	) {
		return "cursor"
	}
	if tp, ok := lookup("TERM_PROGRAM"); ok && strings.EqualFold(strings.TrimSpace(tp), "cursor") {
		return "cursor"
	}
	if hasAnyLookupEnv(lookup, "CLAUDE_CONFIG_DIR") {
		return "claude"
	}
	if hasAnyLookupEnv(lookup,
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_BIN_PATH",
	) {
		return "opencode"
	}
	return ""
}

// PluginRootEnvKeys returns the plugin-root environment variable lookup order
// prioritized for the given canonical or aliased host name. PLUGIN_ROOT always
// wins as an explicit override, followed by the resolved host's own variable
// before sibling hosts' potentially stale variables.
func PluginRootEnvKeys(host string) []string {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "claude", "claude-code", "claude-cli":
		return []string{"PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT"}
	case "opencode", "opencode-cli":
		return []string{"PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT"}
	case "cursor", "cursor-cli", "cursor-agent":
		return []string{"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT"}
	default:
		return []string{"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT"}
	}
}
