package cursor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
)

var scopeTmpSeq atomic.Uint64

var cursorAuthEntries = []string{
	"auth.json",
	"cli-config.json",
	"credentials.json",
	"auth",
	".auth",
}

func (d *Driver) workerConfigRoot() string {
	base := firstNonEmpty(strings.TrimSpace(d.cfg.DataDir), strings.TrimSpace(d.cfg.PluginDataDir))
	if base == "" {
		base = os.TempDir()
	}
	return filepath.Join(filepath.Clean(base), "cursor-workers")
}

func safeWorkerDirSlug(convID string) string {
	trimmed := strings.TrimSpace(convID)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		sum := sha256.Sum256([]byte(convID))
		return "worker-" + hex.EncodeToString(sum[:8])
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	changed := false
	for _, r := range trimmed {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
			changed = true
		}
	}
	slug := b.String()
	if slug == "" || len(slug) > 64 || changed {
		sum := sha256.Sum256([]byte(trimmed))
		prefix := slug
		if len(prefix) > 32 {
			prefix = prefix[:32]
		}
		prefix = strings.Trim(prefix, "_")
		if prefix == "" {
			prefix = "worker"
		}
		return prefix + "-" + hex.EncodeToString(sum[:8])
	}
	return slug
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
	root := d.workerConfigRoot()
	if err := ensurePrivateDir(root); err != nil {
		return "", fmt.Errorf("cursor: prepare workers root: %w", err)
	}
	workerDir := filepath.Join(root, safeWorkerDirSlug(convID))
	if err := ensurePrivateDir(workerDir); err != nil {
		return "", fmt.Errorf("cursor: prepare worker config dir: %w", err)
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
	payload, err := json.MarshalIndent(map[string]any{
		"mcpServers": mcpServers,
	}, "", "  ")
	if err != nil {
		return "", fmt.Errorf("cursor: marshal worker mcp.json: %w", err)
	}
	payload = append(payload, '\n')
	mcpPath := filepath.Join(workerDir, "mcp.json")
	if err := writePrivateFileAtomic(mcpPath, payload); err != nil {
		return "", fmt.Errorf("cursor: write worker mcp.json: %w", err)
	}
	return workerDir, nil
}

func ensurePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return mkErr
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink directory %q", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("path %q is not a directory", dir)
	}
	_ = os.Chmod(dir, 0o700)
	return nil
}

func writePrivateFileAtomic(target string, data []byte) error {
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink target %q", target)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), scopeTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if cerr := f.Close(); werr != nil || cerr != nil {
		_ = os.Remove(tmp)
		if werr != nil {
			return werr
		}
		return cerr
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(target, 0o600)
	return nil
}

func cleanupWorkerConfigDir(dir string) {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == "/" {
		return
	}
	if filepath.Base(filepath.Dir(clean)) != "cursor-workers" {
		return
	}
	_ = os.RemoveAll(clean)
}
