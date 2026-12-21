package activeconv

import (
	"net"
	"net/url"
	"strings"
)

// BinaryVersion is the default release version reported by --version (used by
// release smoke tests) and may be overridden at link time via -ldflags.
var BinaryVersion = "2.0.0-rc.1"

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
