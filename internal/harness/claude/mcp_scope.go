package claude

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const claudeWorkersSubdir = "claude-workers"

// Env vars that carry conversation-scoped MCP credentials to the claude CLI,
// matching the names the Claude TUI uses.
const (
	envSidecarToken = "NECTERE_SIDECAR_TOKEN"
	envConvID       = "NECTERE_CONV_ID"
	envConvSig      = "NECTERE_CONV_SIG"
)

// convAuthEnv returns the env vars that authenticate convID on /mcp through
// the sidecar token and an HMAC-signed X-Nectere-Conv-ID header. It returns
// nil when the driver has no sidecar token to send.
func (d *Driver) convAuthEnv(convID string) map[string]string {
	token := strings.TrimSpace(d.cfg.AuthToken)
	convID = strings.TrimSpace(convID)
	if token == "" || convID == "" {
		return nil
	}
	key, _ := d.cfg.Options["hmac_key"].(string)
	key = firstNonEmpty(strings.TrimSpace(key), token)
	return map[string]string{
		envSidecarToken: token,
		envConvID:       convID,
		envConvSig:      activeconv.SignCaller(key, convID, 0, "mcp_conv_header"),
	}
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
func (d *Driver) prepareWorkerConfigDir(convID, execToken, mcpURL string, convAuth bool) (string, error) {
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
			srv["headers"] = map[string]any{
				"X-Sidecar-Token":    "${" + envSidecarToken + "}",
				"X-Nectere-Conv-ID":  "${" + envConvID + "}",
				"X-Nectere-Conv-Sig": "${" + envConvSig + "}",
			}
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
