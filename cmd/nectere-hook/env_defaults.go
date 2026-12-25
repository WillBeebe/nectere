package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	envPluginRoot    = "PLUGIN_ROOT"
	envPluginData    = "PLUGIN_DATA"
	envModelTapers   = "NECTERE_MODEL_TAPERS"
	envModelGuides   = "NECTERE_MODEL_GUIDES"
	maxLocalEnvBytes = 256 << 10
)

// loadDefaultHookEnv populates missing PLUGIN_ROOT, PLUGIN_DATA/local.env, and
// overlay model-profile/taper/guide defaults once at startup without invoking a
// shell. Existing caller environment entries (including explicit "") always win.
func loadDefaultHookEnv() {
	loadDefaultHookEnvWith(os.Executable, os.LookupEnv, os.Setenv)
}

func loadDefaultHookEnvWith(
	executableFn func() (string, error),
	lookupEnv func(string) (string, bool),
	setEnv func(string, string) error,
) {
	if lookupEnv == nil || setEnv == nil {
		return
	}

	if pluginData, ok := lookupEnv(envPluginData); ok {
		if trimmed := strings.TrimSpace(pluginData); trimmed != "" {
			loadLocalEnvFile(filepath.Join(trimmed, "local.env"), lookupEnv, setEnv)
		}
	}

	pluginRoot, hasPluginRoot := lookupEnv(envPluginRoot)
	if !hasPluginRoot {
		if derived := derivePluginRootFromExecutable(executableFn); derived != "" {
			if err := setEnv(envPluginRoot, derived); err == nil {
				pluginRoot = derived
			}
		}
	}
	pluginRoot = strings.TrimSpace(pluginRoot)
	if pluginRoot == "" {
		return
	}

	overlayDefaults := []struct {
		envKey string
		path   string
	}{
		{envKey: envModelProfileFile, path: filepath.Join(pluginRoot, "overlay", "profile.json")},
		{envKey: envModelTapers, path: filepath.Join(pluginRoot, "overlay", "model-tapers", "bundle.json")},
		{envKey: envModelGuides, path: filepath.Join(pluginRoot, "overlay", "model-guides", "bundle.json")},
	}
	for _, d := range overlayDefaults {
		if _, exists := lookupEnv(d.envKey); exists {
			continue
		}
		if isRegularNonSymlink(d.path) {
			_ = setEnv(d.envKey, d.path)
		}
	}
}

func derivePluginRootFromExecutable(executableFn func() (string, error)) string {
	if executableFn == nil {
		return ""
	}
	exe, err := executableFn()
	if err != nil || strings.TrimSpace(exe) == "" {
		return ""
	}
	cand := filepath.Dir(filepath.Dir(exe))
	if cand == "" || cand == "." || cand == filepath.Dir(cand) {
		return ""
	}
	if isRegularNonSymlink(filepath.Join(cand, "overlay", "profile.json")) ||
		isRegularNonSymlink(filepath.Join(cand, "plugin.json")) {
		return cand
	}
	return ""
}

func isRegularNonSymlink(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode().IsRegular()
}

func loadLocalEnvFile(path string, lookupEnv func(string) (string, bool), setEnv func(string, string) error) {
	f, err := openReadOnlyNoFollow(path)
	if err != nil {
		return
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Size() == 0 {
		return
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxLocalEnvBytes))
	if err != nil || len(raw) == 0 {
		return
	}

	content := strings.TrimPrefix(string(raw), "\ufeff")
	callerSet := make(map[string]bool)
	for _, rawLine := range strings.Split(content, "\n") {
		key, val, ok := parseLocalEnvLine(rawLine)
		if !ok || isBlockedHookEnvKey(key) {
			continue
		}
		known, checked := callerSet[key]
		if !checked {
			_, known = lookupEnv(key)
			callerSet[key] = known
		}
		if known {
			continue
		}
		_ = setEnv(key, val)
	}
}

func parseLocalEnvLine(rawLine string) (key, val string, ok bool) {
	line := strings.TrimSpace(rawLine)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", "", false
	}
	if strings.HasPrefix(line, "export") && len(line) > len("export") && (line[len("export")] == ' ' || line[len("export")] == '\t') {
		line = strings.TrimSpace(line[len("export"):])
	}
	eq := strings.IndexByte(line, '=')
	if eq <= 0 {
		return "", "", false
	}
	key = line[:eq]
	if !isValidEnvKey(key) {
		return "", "", false
	}
	val = parseLocalEnvValue(line[eq+1:])
	return key, val, true
}

func parseLocalEnvValue(raw string) string {
	v := strings.TrimSpace(raw)
	if len(v) == 0 {
		return ""
	}
	if v[0] == '"' || v[0] == '\'' {
		q := v[0]
		if len(v) >= 2 && v[len(v)-1] == q {
			return v[1 : len(v)-1]
		}
		if end := strings.IndexByte(v[1:], q); end >= 0 {
			rest := strings.TrimSpace(v[1+end+1:])
			if rest == "" || strings.HasPrefix(rest, "#") {
				return v[1 : 1+end]
			}
		}
		return v
	}
	for i := 0; i < len(v); i++ {
		if v[i] == '#' && i > 0 && (v[i-1] == ' ' || v[i-1] == '\t') {
			return strings.TrimSpace(v[:i])
		}
	}
	return v
}

func isValidEnvKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}

func isBlockedHookEnvKey(key string) bool {
	upper := strings.ToUpper(key)
	return strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_")
}
