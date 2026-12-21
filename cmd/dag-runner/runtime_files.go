package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func readPreviousRuntime(pluginDataDir, dataDir string) *mcp.RuntimeInfo {
	candidates := []string{filepath.Join(pluginDataDir, "runtime.json")}
	if filepath.Clean(pluginDataDir) != filepath.Clean(dataDir) {
		candidates = append(candidates, filepath.Join(dataDir, "runtime.json"))
	}
	var best *mcp.RuntimeInfo
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var rt mcp.RuntimeInfo
		if json.Unmarshal(raw, &rt) == nil && rt.Token != "" {
			if best == nil || rt.StartedAt.After(best.StartedAt) {
				cp := rt
				best = &cp
			}
		}
	}
	return best
}

func writeRuntimeFile(path string, data []byte) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		logDiskErr("write_runtime_mkdir", path, err)
		return
	}
	tmp := fmt.Sprintf("%s.tmp.%d", path, os.Getpid())
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		logDiskErr("write_runtime_tmp", tmp, err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		logDiskErr("write_runtime_rename", path, err)
	}
}

func logDiskErr(op, path string, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EIO) {
		log.Printf("[nectere/error] disk_error op=%s path=%q error=%q", op, path, err.Error())
		return
	}
	log.Printf("[dag-runner] warning: %s path=%q err=%v", op, path, err)
}

func watchSelfBinary(stop <-chan struct{}, runtimeVersionPath string, onTrigger func()) {
	exe := strings.TrimSpace(os.Getenv("NECTERE_WATCH_BINARY"))
	var exeErr error
	if exe == "" {
		exe, exeErr = os.Executable()
	}
	var initInfo os.FileInfo
	if exeErr == nil {
		initInfo, exeErr = os.Stat(exe)
	}
	initVer, initVerOK := readRuntimeVersionStamp(runtimeVersionPath)
	if exeErr != nil && !initVerOK {
		return
	}
	trigger := func() {
		if onTrigger != nil {
			onTrigger()
		}
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if exeErr == nil {
				cur, err := os.Stat(exe)
				if err == nil && (cur.ModTime() != initInfo.ModTime() || cur.Size() != initInfo.Size()) {
					log.Printf("[dag-runner] reload_trigger reason=binary_updated exe=%q old_size=%d new_size=%d old_mtime=%s new_mtime=%s",
						exe, initInfo.Size(), cur.Size(), initInfo.ModTime().UTC().Format(time.RFC3339), cur.ModTime().UTC().Format(time.RFC3339))
					trigger()
					return
				}
			}
			if runtimeVersionPath != "" {
				if curVer, ok := readRuntimeVersionStamp(runtimeVersionPath); ok && (!initVerOK || curVer != initVer) {
					log.Printf("[dag-runner] reload_trigger reason=runtime_version_updated path=%q old=%q new=%q",
						runtimeVersionPath, initVer, curVer)
					trigger()
					return
				}
			}
		}
	}
}

func readRuntimeVersionStamp(path string) (string, bool) {
	if strings.TrimSpace(path) == "" {
		return "", false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	if len(raw) > 64 {
		raw = raw[:64]
	}
	line := strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0])
	if line == "" {
		return "", false
	}
	return line, true
}

func nectereEnvCandidatePaths(pluginDataDir, dataDir string) []string {
	var paths []string
	seen := make(map[string]struct{}, 3)
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		paths = append(paths, clean)
	}
	if pluginDataDir != "" {
		add(filepath.Join(pluginDataDir, "nectere.env"))
	}
	if dataDir != "" {
		add(filepath.Join(dataDir, "nectere.env"))
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		add(filepath.Join(home, ".config", "antigravity", "hub.env"))
	}
	return paths
}

// peekHostFlag extracts an explicit --host/-host CLI value before
// registerProfileHostAliases runs so initial nectere.env discovery can resolve
// built-in hosts like Codex before modelprofile.Active() latches.
func peekHostFlag(args []string) string {
	host := harness.HostAuto
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if a == "--host" || a == "-host" {
			if i+1 < len(args) {
				host = args[i+1]
				i++
			}
			continue
		}
		if v, ok := strings.CutPrefix(a, "--host="); ok {
			host = v
		} else if v, ok := strings.CutPrefix(a, "-host="); ok {
			host = v
		}
	}
	return host
}

func loadUnseenNectereEnvFiles(pluginDataDir, dataDir string, seen map[string]struct{}) bool {
	candidates := nectereEnvCandidatePaths(pluginDataDir, dataDir)
	var unseen []string
	for _, p := range candidates {
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		unseen = append(unseen, p)
	}
	if len(unseen) == 0 {
		return false
	}
	loadNectereEnvFiles(unseen)
	return true
}

func isSafeNectereEnvKey(k string) bool {
	if !strings.HasPrefix(k, "NECTERE_") || len(k) <= len("NECTERE_") || len(k) > 96 {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

// loadNectereEnvFiles fills unset NECTERE_* environment variables from optional
// runtime env files (e.g. ~/.config/antigravity/hub.env or <pluginDataDir>/nectere.env)
// so binary hot-reloads pick up newly added Nectere settings without restarting
// the parent Antigravity hub service. Already-set process env vars always win.
func loadNectereEnvFiles(paths []string) {
	const maxEnvFileBytes = 64 * 1024
	hintTarget := "${PLUGIN_DATA}/nectere.env"
	if len(paths) > 0 && strings.TrimSpace(paths[0]) != "" {
		hintTarget = paths[0]
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
				target := hintTarget
				if target == p {
					target = "${PLUGIN_DATA}/nectere.env"
				}
				log.Printf("[dag-runner] sandbox_hint: cannot read %s (%v); place NECTERE_* overrides in %s instead", p, err, target)
			}
			continue
		}
		if len(raw) == 0 {
			continue
		}
		if len(raw) > maxEnvFileBytes {
			raw = raw[:maxEnvFileBytes]
		}
		var loaded []string
		for _, rawLine := range strings.Split(string(raw), "\n") {
			line := strings.TrimSpace(rawLine)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			if strings.HasPrefix(line, "export ") {
				line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
			}
			eq := strings.IndexByte(line, '=')
			if eq <= 0 {
				continue
			}
			key := strings.TrimSpace(line[:eq])
			if !isSafeNectereEnvKey(key) {
				continue
			}
			if _, exists := os.LookupEnv(key); exists {
				continue
			}
			val := strings.TrimSpace(line[eq+1:])
			if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
				val = val[1 : len(val)-1]
			}
			if val == "" {
				continue
			}
			if err := os.Setenv(key, val); err == nil {
				loaded = append(loaded, key)
			}
		}
		if len(loaded) > 0 {
			log.Printf("[dag-runner] loaded %d NECTERE_* env default(s) from %s: %s", len(loaded), p, strings.Join(loaded, ", "))
		}
	}
}
