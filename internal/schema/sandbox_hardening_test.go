package schema

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSidecarSandboxHardening(t *testing.T) {
	p := filepath.Join("..", "..", "sidecars", "dag_runner", "sidecar.json")
	raw, err := os.ReadFile(p)
	req(t, err == nil, "read %s: %v", p, err)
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
			AllowsUserInteractions bool `json:"allows_user_interactions"`
		} `json:"agent_permissions"`
	}
	req(t, json.Unmarshal(raw, &cfg) == nil, "parse %s", p)
	req(t, !cfg.Sandbox.DisableSandbox && !cfg.Sandbox.AllowUnrestrictedNetwork && !cfg.Sandbox.AllowFullNetwork && !cfg.Sandbox.AllowUnrestrictedRPCs, "sidecar.json bypass flags set")
	for _, host := range cfg.Sandbox.AllowedHTTPHosts {
		req(t, !strings.Contains(host, "*") && !strings.Contains(host, "://") && !strings.EqualFold(host, "localhost"), "bad allowed_http_hosts %q", host)
	}
	for _, rpc := range cfg.Sandbox.AllowedRPCs {
		tr := strings.TrimSpace(rpc)
		req(t, tr != "*" && !strings.EqualFold(tr, "all") && !strings.HasPrefix(tr, "*@*"), "bad allowed_rpcs %q", rpc)
	}
	for _, mount := range append(slices.Clone(cfg.Sandbox.ReadOnlyPaths), cfg.Sandbox.ReadWritePaths...) {
		clean := filepath.Clean(mount)
		for _, bad := range []string{"/run/credentials-cache", "/run/ccache", "/run/loas", "/run/connectd", "/run/user", "/var/run/credentials-cache", "/var/run/ccache", "/var/run/loas", "/var/run/connectd", "/var/run/user"} {
			req(t, clean != bad && !strings.HasPrefix(clean, bad+"/"), "protected mount %q", mount)
		}
	}
	req(t, cfg.AgentPermissions.AllowsUserInteractions, "allows_user_interactions must be true")
}
