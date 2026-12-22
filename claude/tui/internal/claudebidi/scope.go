package claudebidi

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

// TUIConfigRoot returns <DataDir>/claude-tui (falling back to os.TempDir when DataDir is empty).
func TUIConfigRoot(dataDir string) string {
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = os.TempDir()
	}
	return filepath.Join(filepath.Clean(base), "claude-tui")
}

// SafeTUISlug converts convID into a filesystem-safe, bounded directory slug.
func SafeTUISlug(convID string) string {
	trimmed := strings.TrimSpace(convID)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		sum := sha256.Sum256([]byte(convID))
		return "tui-" + hex.EncodeToString(sum[:8])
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
			prefix = "tui"
		}
		return prefix + "-" + hex.EncodeToString(sum[:8])
	}
	return slug
}

// workspaceHeaderValue returns the absolute, cleaned workspace directory to
// send as X-Nectere-Workspace, or "" when dir is unusable as a header value.
// Paths containing "${" are skipped because Claude expands that syntax in
// mcp.json header values. Any byte outside printable ASCII (0x20..0x7e) is
// rejected so Node/undici fetch headers do not fail with ByteString errors.
func workspaceHeaderValue(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" || !filepath.IsAbs(dir) || strings.Contains(dir, "${") {
		return ""
	}
	clean := filepath.Clean(dir)
	for i := 0; i < len(clean); i++ {
		if b := clean[i]; b < 0x20 || b > 0x7e {
			return ""
		}
	}
	return clean
}

// PrepareTUIConfigDir stages a 0700 <DataDir>/claude-tui/<slug>/ directory
// containing an atomic 0600 mcp.json referencing ${NECTERE_SIDECAR_TOKEN},
// ${NECTERE_CONV_ID}, and ${NECTERE_CONV_SIG} environment placeholders (never
// raw tokens on disk), plus an optional 0600 settings.json when DisableAllHooks
// is true. All path components under the active root and target files are
// checked against symlink traversal.
func PrepareTUIConfigDir(opts ConfigDirOptions) (StagedConfigDir, error) {
	baseDataDir := strings.TrimSpace(opts.DataDir)
	if baseDataDir == "" {
		baseDataDir = os.TempDir()
	}
	baseDataDir = filepath.Clean(baseDataDir)
	if baseDataDir != filepath.Clean(os.TempDir()) {
		if err := ensurePrivateDir(baseDataDir, baseDataDir, false); err != nil {
			return StagedConfigDir{}, fmt.Errorf("claudebidi: prepare data dir: %w", err)
		}
	}

	root := filepath.Join(baseDataDir, "claude-tui")
	if err := ensurePrivateDir(root, baseDataDir, true); err != nil {
		return StagedConfigDir{}, fmt.Errorf("claudebidi: prepare claude-tui root: %w", err)
	}

	slugDir := filepath.Join(root, SafeTUISlug(opts.ConvID))
	if err := ensurePrivateDir(slugDir, baseDataDir, true); err != nil {
		return StagedConfigDir{}, fmt.Errorf("claudebidi: prepare staged dir: %w", err)
	}

	mcpServers := map[string]any{}
	if mcpURL := strings.TrimSpace(opts.MCPURL); mcpURL != "" {
		headers := map[string]any{
			"X-Sidecar-Token":    "${NECTERE_SIDECAR_TOKEN}",
			"X-Nectere-Conv-ID":  "${NECTERE_CONV_ID}",
			"X-Nectere-Conv-Sig": "${NECTERE_CONV_SIG}",
		}
		if ws := workspaceHeaderValue(opts.WorkspaceDir); ws != "" {
			headers["X-Nectere-Workspace"] = ws
		}
		mcpServers["nectere"] = map[string]any{
			"type":    "http",
			"url":     mcpURL,
			"headers": headers,
		}
	}
	mcpPayload, err := json.MarshalIndent(map[string]any{
		"mcpServers": mcpServers,
	}, "", "  ")
	if err != nil {
		return StagedConfigDir{}, fmt.Errorf("claudebidi: marshal mcp.json: %w", err)
	}
	mcpPayload = append(mcpPayload, '\n')
	mcpPath := filepath.Join(slugDir, "mcp.json")
	if err := writePrivateFileAtomic(mcpPath, mcpPayload); err != nil {
		return StagedConfigDir{}, fmt.Errorf("claudebidi: write mcp.json: %w", err)
	}

	res := StagedConfigDir{
		Dir:       slugDir,
		MCPConfig: mcpPath,
	}

	if opts.DisableAllHooks {
		settingsPayload, err := json.MarshalIndent(map[string]any{
			"disableAllHooks": true,
		}, "", "  ")
		if err != nil {
			return StagedConfigDir{}, fmt.Errorf("claudebidi: marshal settings.json: %w", err)
		}
		settingsPayload = append(settingsPayload, '\n')
		settingsPath := filepath.Join(slugDir, "settings.json")
		if err := writePrivateFileAtomic(settingsPath, settingsPayload); err != nil {
			return StagedConfigDir{}, fmt.Errorf("claudebidi: write settings.json: %w", err)
		}
		res.SettingsPath = settingsPath
	}

	return res, nil
}

// CleanupStagedConfigDir safely removes a staged directory created by
// PrepareTUIConfigDir after verifying it is strictly a child of claude-tui.
func CleanupStagedConfigDir(dir string) error {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == "/" {
		return nil
	}
	parent := filepath.Dir(clean)
	if filepath.Base(parent) != "claude-tui" {
		return nil
	}
	if info, err := os.Lstat(clean); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("claudebidi: refusing to remove symlink staged dir %q", clean)
	}
	return os.RemoveAll(clean)
}

func ensurePrivateDir(dir, baseDataDir string, enforce0700 bool) error {
	clean := filepath.Clean(dir)
	if err := rejectSymlinkAncestors(clean, baseDataDir); err != nil {
		return err
	}
	info, err := os.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(clean, 0o700); mkErr != nil {
			return mkErr
		}
		_ = os.Chmod(clean, 0o700)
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
	if enforce0700 {
		if err := os.Chmod(clean, 0o700); err != nil {
			return err
		}
	}
	return nil
}

// rejectSymlinkAncestors verifies existing directories from the anchor root down
// to target are not symlinks, preventing symlink traversal attacks while
// tolerating platform-level root symlinks (e.g. macOS /tmp -> /private/tmp).
func rejectSymlinkAncestors(target, baseDataDir string) error {
	clean := filepath.Clean(target)
	anchor := computeCheckAnchor(baseDataDir)

	var chain []string
	cur := clean
	for {
		chain = append(chain, cur)
		if cur == anchor || cur == "/" || cur == "." {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}

	// Check top-down so any intermediate symlink created before mkdirAll is caught.
	for i := len(chain) - 1; i >= 0; i-- {
		p := chain[i]
		// Do not inspect OS root temp/home container itself if it is the anchor.
		if p == anchor && p != filepath.Clean(baseDataDir) {
			continue
		}
		info, err := os.Lstat(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink ancestor %q", p)
		}
		if !info.IsDir() {
			return fmt.Errorf("ancestor %q is not a directory", p)
		}
	}
	return nil
}

func computeCheckAnchor(baseDataDir string) string {
	cleanBase := filepath.Clean(baseDataDir)
	tmpRoot := filepath.Clean(os.TempDir())
	if isStrictSubpath(cleanBase, tmpRoot) {
		return tmpRoot
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		cleanHome := filepath.Clean(home)
		if isStrictSubpath(cleanBase, cleanHome) {
			return cleanHome
		}
	}
	parent := filepath.Dir(cleanBase)
	if parent != "" && parent != "." {
		return parent
	}
	return cleanBase
}

func isStrictSubpath(path, root string) bool {
	if path == root {
		return false
	}
	if root == string(filepath.Separator) {
		return strings.HasPrefix(path, root)
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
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
	if err := os.Chmod(target, 0o600); err != nil {
		return err
	}
	return nil
}
