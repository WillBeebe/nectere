package schema

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSidecarSandboxHardening enforces least-privilege defaults in sidecar.json
// so discouraged sandbox bypass flags, wildcard network grants, or deprecated
// host credential mounts are never accidentally checked in.
func TestSidecarSandboxHardening(t *testing.T) {
	p := filepath.Join("..", "..", "sidecars", "dag_runner", "sidecar.json")
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var cfg struct {
		Sandbox struct {
			DisableSandbox           bool     `json:"disable_sandbox"`
			AllowUnrestrictedNetwork bool     `json:"allow_unrestricted_network"`
			AllowFullNetwork         bool     `json:"allow_full_network"`
			AllowUnrestrictedRPCs    bool     `json:"allow_unrestricted_rpcs"`
			AllowedHTTPHosts         []string `json:"allowed_http_hosts"`
			AllowedRPCs              []string `json:"allowed_rpcs"`
			ReadOnlyPaths            []string `json:"read_only_paths"`
			ReadWritePaths           []string `json:"read_write_paths"`
		} `json:"sandbox"`
		AgentPermissions struct {
			AllowsUserInteractions bool     `json:"allows_user_interactions"`
			AccessGrants           []string `json:"access_grants"`
		} `json:"agent_permissions"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("parse %s: %v", p, err)
	}
	if cfg.Sandbox.DisableSandbox {
		t.Error("sidecar.json must not set sandbox.disable_sandbox=true")
	}
	if cfg.Sandbox.AllowUnrestrictedNetwork {
		t.Error("sidecar.json must not set sandbox.allow_unrestricted_network=true")
	}
	if cfg.Sandbox.AllowFullNetwork {
		t.Error("sidecar.json must not set deprecated sandbox.allow_full_network=true")
	}
	if cfg.Sandbox.AllowUnrestrictedRPCs {
		t.Error("sidecar.json must not set sandbox.allow_unrestricted_rpcs=true")
	}
	for _, host := range cfg.Sandbox.AllowedHTTPHosts {
		if strings.Contains(host, "*") || strings.Contains(host, "://") || strings.EqualFold(host, "localhost") {
			t.Errorf("sandbox.allowed_http_hosts entry %q violates exact multi-label hostname rule", host)
		}
	}
	for _, rpc := range cfg.Sandbox.AllowedRPCs {
		trimmed := strings.TrimSpace(rpc)
		if trimmed == "*" || strings.EqualFold(trimmed, "all") || strings.HasPrefix(trimmed, "*@*") {
			t.Errorf("sandbox.allowed_rpcs entry %q is a forbidden catch-all wildcard", rpc)
		}
	}
	protectedPrefixes := []string{
		"/run/credentials-cache", "/run/ccache", "/run/user",
		"/var/run/credentials-cache", "/var/run/ccache", "/var/run/user",
	}
	for _, mount := range append(append([]string(nil), cfg.Sandbox.ReadOnlyPaths...), cfg.Sandbox.ReadWritePaths...) {
		clean := filepath.Clean(mount)
		for _, bad := range protectedPrefixes {
			if clean == bad || strings.HasPrefix(clean, bad+"/") {
				t.Errorf("sidecar.json must not manually mount protected credential/runtime path %q", mount)
			}
		}
	}
	if !cfg.AgentPermissions.AllowsUserInteractions {
		t.Error("sidecar.json should set agent_permissions.allows_user_interactions=true for interactive sidecar turns")
	}
}
