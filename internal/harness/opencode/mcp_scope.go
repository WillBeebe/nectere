package opencode

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const opencodeWorkersSubdir = "opencode-workers"

func (d *Driver) workerConfigRoot() string {
	return harness.WorkerConfigRoot(d.cfg, opencodeWorkersSubdir)
}

func safeWorkerDirSlug(convID string) string {
	return harness.SafeWorkerDirSlug(convID)
}

// prepareWorkerConfigDir creates a 0700 per-worker directory under
// <DataDir>/opencode-workers/<slug>/ with symlink guards and atomically writes
// a 0600 opencode.json containing top-level mcp.nectere (referencing
// {env:NECTERE_EXEC_TOKEN}, never raw tokens on disk) and permission lockdown
// (edit/write/bash deny for read-only vs allow for yolo).
func (d *Driver) prepareWorkerConfigDir(convID, mcpURL string, readOnly bool) (string, error) {
	workerDir, err := harness.PrepareWorkerConfigDir(d.cfg, opencodeWorkersSubdir, convID)
	if err != nil {
		return "", fmt.Errorf("opencode: %w", err)
	}

	mcpMap := map[string]any{}
	if mcpURL = strings.TrimSpace(mcpURL); mcpURL != "" {
		mcpMap["nectere"] = map[string]any{
			"type":    "remote",
			"url":     mcpURL,
			"enabled": true,
			"oauth":   false,
			"headers": map[string]any{
				"Authorization": "Bearer {env:NECTERE_EXEC_TOKEN}",
			},
		}
	}

	permValue := "allow"
	if readOnly || isStrictPolicy(d.cfg.ApprovalPolicy) {
		permValue = "deny"
	} else if isAskPolicy(d.cfg.ApprovalPolicy) {
		permValue = "ask"
	}

	doc := map[string]any{
		"mcp": mcpMap,
		"permission": map[string]any{
			"edit":  permValue,
			"write": permValue,
			"bash":  permValue,
		},
	}

	cfgPath := filepath.Join(workerDir, "opencode.json")
	if err := harness.WritePrivateJSONAtomic(cfgPath, doc); err != nil {
		return "", fmt.Errorf("opencode: write worker opencode.json: %w", err)
	}
	return workerDir, nil
}

func cleanupWorkerConfigDir(dir string) {
	harness.CleanupWorkerConfigDir(dir, opencodeWorkersSubdir)
}
