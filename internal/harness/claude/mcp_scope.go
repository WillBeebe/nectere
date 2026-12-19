package claude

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

	"github.com/WillBeebe/nectere/internal/activeconv"
)

var scopeTmpSeq atomic.Uint64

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

// hasScopedMemberTag reports whether tags mark a swarm member or remote child
// coordinator that must authenticate only with its own scoped exec token (never
// falling back to the sidecar bearer token if the exec token is missing or revoked).
func hasScopedMemberTag(tags []string) bool {
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if strings.HasPrefix(t, "member:") ||
			strings.HasPrefix(t, "nexum-swarm:") ||
			t == "comlink-remote-child-coordinator" {
			return true
		}
	}
	return false
}

func (d *Driver) workerConfigRoot() string {
	base := firstNonEmpty(strings.TrimSpace(d.cfg.DataDir), strings.TrimSpace(d.cfg.PluginDataDir))
	if base == "" {
		base = os.TempDir()
	}
	return filepath.Join(filepath.Clean(base), "claude-workers")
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

// prepareWorkerConfigDir stages a 0700 per-worker directory under
// <DataDir>/claude-workers/<slug>/ containing atomic 0600 mcp.json (pointing
// at MCPURL with type="http") and 0600 settings.json ({"disableAllHooks":true}).
// Swarm members authenticate with Authorization="Bearer ${NECTERE_EXEC_TOKEN}".
// Conversations without a member token (for example ones started from the
// dashboard) use the signed conversation headers when convAuth is true.
// Header values are env placeholders, so raw tokens never persist on disk.
// ~/.claude is left completely untouched.
func (d *Driver) prepareWorkerConfigDir(convID, execToken, mcpURL string, convAuth bool) (string, error) {
	root := d.workerConfigRoot()
	if err := ensurePrivateDir(root); err != nil {
		return "", fmt.Errorf("claude: prepare workers root: %w", err)
	}
	workerDir := filepath.Join(root, safeWorkerDirSlug(convID))
	if err := ensurePrivateDir(workerDir); err != nil {
		return "", fmt.Errorf("claude: prepare worker config dir: %w", err)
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
	mcpPayload, err := json.MarshalIndent(map[string]any{
		"mcpServers": mcpServers,
	}, "", "  ")
	if err != nil {
		return "", fmt.Errorf("claude: marshal worker mcp.json: %w", err)
	}
	mcpPayload = append(mcpPayload, '\n')
	if err := writePrivateFileAtomic(filepath.Join(workerDir, "mcp.json"), mcpPayload); err != nil {
		return "", fmt.Errorf("claude: write worker mcp.json: %w", err)
	}

	settingsPayload, err := json.MarshalIndent(map[string]any{
		"disableAllHooks": true,
	}, "", "  ")
	if err != nil {
		return "", fmt.Errorf("claude: marshal worker settings.json: %w", err)
	}
	settingsPayload = append(settingsPayload, '\n')
	if err := writePrivateFileAtomic(filepath.Join(workerDir, "settings.json"), settingsPayload); err != nil {
		return "", fmt.Errorf("claude: write worker settings.json: %w", err)
	}

	return workerDir, nil
}

func ensurePrivateDir(dir string) error {
	clean := filepath.Clean(dir)
	if err := rejectSymlinkAncestors(clean); err != nil {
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
	_ = os.Chmod(clean, 0o700)
	return nil
}

// rejectSymlinkAncestors checks existing path prefixes under claude-workers (and
// the parent dir itself) to reject symlink traversal while tolerating platform
// temp roots such as /tmp -> /private/tmp.
func rejectSymlinkAncestors(clean string) error {
	parent := filepath.Dir(clean)
	if filepath.Base(clean) == "claude-workers" {
		if info, err := os.Lstat(parent); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink ancestor %q", parent)
		}
		return nil
	}
	if filepath.Base(parent) == "claude-workers" {
		if info, err := os.Lstat(parent); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink directory %q", parent)
		}
	}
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
	if filepath.Base(filepath.Dir(clean)) != "claude-workers" {
		return
	}
	_ = os.RemoveAll(clean)
}
