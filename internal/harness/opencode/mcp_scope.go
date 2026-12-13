package opencode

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

func (d *Driver) workerConfigRoot() string {
	base := firstNonEmpty(strings.TrimSpace(d.cfg.DataDir), strings.TrimSpace(d.cfg.PluginDataDir))
	if base == "" {
		base = os.TempDir()
	}
	return filepath.Join(filepath.Clean(base), "opencode-workers")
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

// prepareWorkerConfigDir creates a 0700 per-worker directory under
// <DataDir>/opencode-workers/<slug>/ with symlink guards and atomically writes
// a 0600 opencode.json containing top-level mcp.nectere (referencing
// {env:NECTERE_EXEC_TOKEN}, never raw tokens on disk) and permission lockdown
// (edit/write/bash deny for read-only vs allow for yolo).
func (d *Driver) prepareWorkerConfigDir(convID, execToken string, readOnly bool) (string, error) {
	root := d.workerConfigRoot()
	if err := ensurePrivateDir(root); err != nil {
		return "", fmt.Errorf("opencode: prepare workers root: %w", err)
	}
	workerDir := filepath.Join(root, safeWorkerDirSlug(convID))
	if err := ensurePrivateDir(workerDir); err != nil {
		return "", fmt.Errorf("opencode: prepare worker config dir: %w", err)
	}

	_ = execToken // Kept in-memory and passed only via env NECTERE_EXEC_TOKEN; never written to disk.

	mcpMap := map[string]any{}
	if mcpURL := strings.TrimSpace(d.cfg.MCPURL); mcpURL != "" {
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

	payload, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return "", fmt.Errorf("opencode: marshal worker opencode.json: %w", err)
	}
	payload = append(payload, '\n')
	cfgPath := filepath.Join(workerDir, "opencode.json")
	if err := writePrivateFileAtomic(cfgPath, payload); err != nil {
		return "", fmt.Errorf("opencode: write worker opencode.json: %w", err)
	}
	return workerDir, nil
}

func ensurePrivateDir(dir string) error {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == "/" {
		return fmt.Errorf("invalid private directory %q", dir)
	}
	info, err := os.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(clean, 0o700); mkErr != nil {
			return mkErr
		}
		info, err = os.Lstat(clean)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink directory %q", clean)
	}
	if !info.IsDir() {
		return fmt.Errorf("path %q is not a directory", clean)
	}
	if err := os.Chmod(clean, 0o700); err != nil {
		return err
	}
	return nil
}

func writePrivateFileAtomic(target string, data []byte) error {
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink target %q", target)
		}
		if info.IsDir() {
			return fmt.Errorf("refusing directory target %q", target)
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
	if info, err := os.Lstat(tmp); err != nil || info.Mode()&os.ModeSymlink != 0 {
		_ = os.Remove(tmp)
		if err != nil {
			return err
		}
		return fmt.Errorf("refusing symlink temp file %q", tmp)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Chmod(target, 0o600)
}

func cleanupWorkerConfigDir(dir string) {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == "/" {
		return
	}
	if filepath.Base(filepath.Dir(clean)) != "opencode-workers" {
		return
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return
	}
	_ = os.RemoveAll(clean)
}
