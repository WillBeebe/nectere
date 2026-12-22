// Package notify provides an optional opt-in Comlink terminal notification hook.
package notify

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

type cachedComlinkConnect struct {
	envBin     string
	pluginRoot string
	pathEnv    string
	homeEnv    string
	resolved   string
	checkedAt  time.Time
}

const comlinkConnectNegativeCacheTTL = 5 * time.Second

var comlinkConnectCache atomic.Pointer[cachedComlinkConnect]

func SendComlink(ctx context.Context, contact, message string) error {
	contact = strings.TrimSpace(contact)
	if contact == "" {
		return nil
	}
	bin := resolveComlinkConnect()
	if bin == "" {
		return fmt.Errorf("comlink-connect binary not found on PATH or ~/.local/bin (skipping notification to %q)", contact)
	}
	if len(message) > 60000 {
		message = message[:60000] + "\n...[truncated]"
	}
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(callCtx, bin, "send", "--to", contact, "--message-stdin")
	cmd.Env, cmd.Stdin = activeconv.SanitizedSubprocessEnv(os.Environ(), nil), strings.NewReader(message)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			comlinkConnectCache.Store(nil)
		}
		return fmt.Errorf("comlink-connect send to %q failed: %w (%s)", contact, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func resolveComlinkConnect() string {
	envBin := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_CONNECT_BIN"))
	pluginRoot := strings.TrimSpace(os.Getenv("PLUGIN_ROOT"))
	pathEnv := os.Getenv("PATH")
	homeEnv := os.Getenv("HOME")
	now := time.Now()
	if c := comlinkConnectCache.Load(); c != nil &&
		c.envBin == envBin &&
		c.pluginRoot == pluginRoot &&
		c.pathEnv == pathEnv &&
		c.homeEnv == homeEnv {
		if c.resolved != "" || now.Sub(c.checkedAt) < comlinkConnectNegativeCacheTTL {
			return c.resolved
		}
	}
	resolved := resolveComlinkConnectUncached(envBin, pluginRoot)
	comlinkConnectCache.Store(&cachedComlinkConnect{
		envBin:     envBin,
		pluginRoot: pluginRoot,
		pathEnv:    pathEnv,
		homeEnv:    homeEnv,
		resolved:   resolved,
		checkedAt:  now,
	})
	return resolved
}

func resolveComlinkConnectUncached(envBin, pluginRoot string) string {
	isFile := func(p string) bool {
		info, err := os.Stat(p)
		return p != "" && err == nil && !info.IsDir()
	}
	if isFile(envBin) {
		return envBin
	}
	if pluginRoot != "" {
		if p := filepath.Join(pluginRoot, "bin", "comlink-connect"); isFile(p) {
			return p
		}
	}
	if p, err := exec.LookPath("comlink-connect"); err == nil {
		return p
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		if p := filepath.Join(home, ".local", "bin", "comlink-connect"); isFile(p) {
			return p
		}
	}
	return ""
}
