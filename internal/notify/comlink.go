// Package notify provides an optional opt-in Comlink terminal notification hook
// (invoking the user's installed `comlink-connect` CLI only when a pipeline
// explicitly configures `notify.comlink_contact`).
package notify

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

// SendComlink delivers a concise summary to an already-approved Comlink contact
// via `comlink-connect send --to <contact> --message-stdin`.
// It never prints credentials, never installs anything, and never passes message
// text on argv.
func SendComlink(ctx context.Context, contact, message string) error {
	contact = strings.TrimSpace(contact)
	if contact == "" {
		return nil
	}
	bin := resolveComlinkConnect()
	if bin == "" {
		return fmt.Errorf("comlink-connect binary not found on PATH or ~/.local/bin (skipping notification to %q)", contact)
	}
	// Enforce Comlink's 64 KiB single-packet say cap cleanly with headroom.
	if len(message) > 60000 {
		message = message[:60000] + "\n...[truncated]"
	}
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(callCtx, bin, "send", "--to", contact, "--message-stdin")
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), nil)
	cmd.Stdin = strings.NewReader(message)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("comlink-connect send to %q failed: %w (%s)", contact, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func resolveComlinkConnect() string {
	if explicit := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_CONNECT_BIN")); explicit != "" {
		if info, err := os.Stat(explicit); err == nil && !info.IsDir() {
			return explicit
		}
	}
	if root := strings.TrimSpace(os.Getenv("PLUGIN_ROOT")); root != "" {
		candidate := filepath.Join(root, "bin", "comlink-connect")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	if p, err := exec.LookPath("comlink-connect"); err == nil {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	candidate := filepath.Join(home, ".local", "bin", "comlink-connect")
	if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
		return candidate
	}
	return ""
}
