package cursor

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const cursorWorkersSubdir = "cursor-workers"

var cursorAuthEntries = []string{
	"auth.json",
	"cli-config.json",
	"credentials.json",
	"auth",
	".auth",
}

func (d *Driver) workerConfigRoot() string {
	return harness.WorkerConfigRoot(d.cfg, cursorWorkersSubdir)
}

func (d *Driver) resolveSourceCursorConfigDir() string {
	if override := optionStr(d.cfg.Options, "cursor_auth_dir"); override != "" {
		return filepath.Clean(override)
	}
	if cfgDir := envVal(d.cfg, "CURSOR_CONFIG_DIR"); cfgDir != "" {
		clean := filepath.Clean(cfgDir)
		root := d.workerConfigRoot()
		if clean != root && !strings.HasPrefix(clean, root+string(filepath.Separator)) {
			return clean
		}
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		return filepath.Join(filepath.Clean(home), ".cursor")
	}
	return ""
}

// prepareWorkerConfigDir creates a 0700 per-worker CURSOR_CONFIG_DIR containing
// read-only auth symlinks from ~/.cursor and a scoped mcp.json referencing
// ${env:NECTERE_EXEC_TOKEN} (never writing any raw secret token to disk).
func (d *Driver) prepareWorkerConfigDir(convID, execToken string) (string, error) {
	workerDir, err := harness.PrepareWorkerConfigDir(d.cfg, cursorWorkersSubdir, convID)
	if err != nil {
		return "", fmt.Errorf("cursor: %w", err)
	}

	srcDir := d.resolveSourceCursorConfigDir()
	if srcDir != "" && srcDir != workerDir {
		for _, entry := range cursorAuthEntries {
			src := filepath.Join(srcDir, entry)
			if _, err := os.Stat(src); err != nil {
				continue
			}
			dst := filepath.Join(workerDir, entry)
			if info, err := os.Lstat(dst); err == nil {
				if info.Mode()&os.ModeSymlink != 0 {
					if target, rErr := os.Readlink(dst); rErr == nil && target == src {
						continue
					}
					_ = os.Remove(dst)
				} else {
					continue
				}
			}
			_ = os.Symlink(src, dst)
		}
	}

	mcpServers := map[string]any{}
	if mcpURL := strings.TrimSpace(d.cfg.MCPURL); mcpURL != "" {
		srv := map[string]any{
			"url": mcpURL,
		}
		if strings.TrimSpace(execToken) != "" {
			srv["headers"] = map[string]any{
				"Authorization": "Bearer ${env:NECTERE_EXEC_TOKEN}",
			}
		}
		mcpServers["nectere"] = srv
	}
	mcpPath := filepath.Join(workerDir, "mcp.json")
	if err := harness.WritePrivateJSONAtomic(mcpPath, map[string]any{
		"mcpServers": mcpServers,
	}); err != nil {
		return "", fmt.Errorf("cursor: write worker mcp.json: %w", err)
	}
	return workerDir, nil
}

func cleanupWorkerConfigDir(dir string) {
	harness.CleanupWorkerConfigDir(dir, cursorWorkersSubdir)
}
