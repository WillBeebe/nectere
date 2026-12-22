package claude

import (
	"fmt"
	"path"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const claudeWorkersSubdir = "claude-workers"

// Env vars that carry conversation-scoped MCP credentials to the claude CLI,
// matching the names the Claude TUI uses.
const (
	envSidecarToken  = "NECTERE_SIDECAR_TOKEN"
	envConvID        = "NECTERE_CONV_ID"
	envConvSig       = "NECTERE_CONV_SIG"
	envConvWorkspace = "NECTERE_CONV_WORKSPACE"
)

func isWindowsDrivePath(p string) bool {
	return len(p) >= 3 &&
		((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z')) &&
		p[1] == ':' && (p[2] == '/' || p[2] == '\\')
}

func isAbsoluteWorkspacePath(p string) bool {
	return filepath.IsAbs(p) || isWindowsDrivePath(p)
}

func cleanWorkspacePath(p string) string {
	if isWindowsDrivePath(p) && !filepath.IsAbs(p) {
		return path.Clean(strings.ReplaceAll(p, "\\", "/"))
	}
	return filepath.Clean(p)
}

// convWorkspaceHeaderValue returns the cleaned absolute workspace path to send
// via X-Nectere-Workspace / NECTERE_CONV_WORKSPACE, or "" when workDir is empty,
// relative, contains "${", or contains any byte outside printable ASCII
// (0x20..0x7E) so HTTP headers and Node/undici ByteString checks never fail.
func convWorkspaceHeaderValue(workDir string) string {
	dir := strings.TrimSpace(workDir)
	if dir == "" || !isAbsoluteWorkspacePath(dir) || strings.Contains(dir, "${") {
		return ""
	}
	for i := 0; i < len(dir); i++ {
		if dir[i] < 0x20 || dir[i] > 0x7e {
			return ""
		}
	}
	return cleanWorkspacePath(dir)
}

// convAuthEnv returns the env vars that authenticate convID on /mcp through
// the sidecar token and an HMAC-signed X-Nectere-Conv-ID header (plus
// NECTERE_CONV_WORKSPACE when workDir is a usable absolute path). It returns
// nil when the driver has no sidecar token to send.
func (d *Driver) convAuthEnv(convID, workDir string) map[string]string {
	token := strings.TrimSpace(d.cfg.AuthToken)
	convID = strings.TrimSpace(convID)
	if token == "" || convID == "" {
		return nil
	}
	key, _ := d.cfg.Options["hmac_key"].(string)
	key = firstNonEmpty(strings.TrimSpace(key), token)
	env := map[string]string{
		envSidecarToken: token,
		envConvID:       convID,
		envConvSig:      activeconv.SignCaller(key, convID, 0, "mcp_conv_header"),
	}
	if ws := convWorkspaceHeaderValue(workDir); ws != "" {
		env[envConvWorkspace] = ws
	}
	return env
}

func hasScopedMemberTag(tags []string) bool {
	return harness.HasScopedMemberTag(tags)
}

func (d *Driver) workerConfigRoot() string {
	return harness.WorkerConfigRoot(d.cfg, claudeWorkersSubdir)
}

// prepareWorkerConfigDir stages a 0700 per-worker directory under
// <DataDir>/claude-workers/<slug>/ containing atomic 0600 mcp.json (pointing
// at MCPURL with type="http") and 0600 settings.json ({"disableAllHooks":true}).
// Swarm members authenticate with Authorization="Bearer ${NECTERE_EXEC_TOKEN}".
// Conversations without a member token (for example ones started from the
// dashboard) use the signed conversation headers when convAuth is true.
// Header values are env placeholders, so raw tokens never persist on disk.
// ~/.claude is left completely untouched.
func (d *Driver) prepareWorkerConfigDir(convID, execToken, mcpURL string, convAuth, includeWorkspace bool) (string, error) {
	workerDir, err := harness.PrepareWorkerConfigDir(d.cfg, claudeWorkersSubdir, convID)
	if err != nil {
		return "", fmt.Errorf("claude: %w", err)
	}

	mcpServers := map[string]any{}
	if mcpURL := strings.TrimSpace(mcpURL); mcpURL != "" {
		srv := map[string]any{
			"type": "http",
			"url":  mcpURL,
		}
		if strings.TrimSpace(execToken) != "" {
			srv["headers"] = map[string]any{
				"Authorization": "Bearer ${NECTERE_EXEC_TOKEN}",
			}
		} else if convAuth {
			headers := map[string]any{
				"X-Sidecar-Token":    "${" + envSidecarToken + "}",
				"X-Nectere-Conv-ID":  "${" + envConvID + "}",
				"X-Nectere-Conv-Sig": "${" + envConvSig + "}",
			}
			if includeWorkspace {
				headers["X-Nectere-Workspace"] = "${" + envConvWorkspace + "}"
			}
			srv["headers"] = headers
		}
		mcpServers["nectere"] = srv
	}
	if err := harness.WritePrivateJSONAtomic(filepath.Join(workerDir, "mcp.json"), map[string]any{
		"mcpServers": mcpServers,
	}); err != nil {
		return "", fmt.Errorf("claude: write worker mcp.json: %w", err)
	}

	if err := harness.WritePrivateJSONAtomic(filepath.Join(workerDir, "settings.json"), map[string]any{
		"disableAllHooks": true,
	}); err != nil {
		return "", fmt.Errorf("claude: write worker settings.json: %w", err)
	}

	return workerDir, nil
}

func cleanupWorkerConfigDir(dir string) {
	harness.CleanupWorkerConfigDir(dir, claudeWorkersSubdir)
}
