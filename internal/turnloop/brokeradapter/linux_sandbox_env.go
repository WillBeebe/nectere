package brokeradapter

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

type resolvedLinuxSandboxEnv struct {
	effectiveSubset map[string]string
	extraEnv        map[string]string
	fariWireDir     string
}

func resolveLinuxSandboxEnv(wsDir string, callerEnv map[string]string) (resolvedLinuxSandboxEnv, error) {
	effectiveSubset := LinuxSandboxEnvSubset()
	var (
		extraEnv    map[string]string
		fariWireDir string
	)
	if len(callerEnv) == 0 {
		return resolvedLinuxSandboxEnv{effectiveSubset: effectiveSubset}, nil
	}
	fixed := LinuxSandboxEnvSubset()
	keys := make([]string, 0, len(callerEnv))
	for k := range callerEnv {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		v := callerEnv[k]
		if expected, ok := fixed[k]; ok {
			if v != expected {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q cannot be applied inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k)
			}
			continue
		}
		switch k {
		case "GOWORK":
			resolved, ok := resolveLinuxSandboxGoWork(wsDir, v)
			if !ok {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q value %q cannot be applied inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k, v)
			}
			if extraEnv == nil {
				extraEnv = make(map[string]string)
			}
			extraEnv[k] = resolved
			effectiveSubset[k] = resolved
		case "FARI_WIRE":
			subsetVal, extraVal, wireDir, ok := resolveLinuxSandboxFariWire(wsDir, v)
			if !ok {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q value %q cannot be applied inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k, v)
			}
			effectiveSubset[k] = subsetVal
			if extraVal != "" {
				if extraEnv == nil {
					extraEnv = make(map[string]string)
				}
				extraEnv[k] = extraVal
			}
			fariWireDir = wireDir
		case "GOPROXY":
			if v != "off" {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q only supports \"off\" inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k)
			}
			if extraEnv == nil {
				extraEnv = make(map[string]string)
			}
			extraEnv[k] = "off"
			effectiveSubset[k] = "off"
		case "GOENV":
			if v != "off" {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q only supports \"off\" inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k)
			}
			if extraEnv == nil {
				extraEnv = make(map[string]string)
			}
			extraEnv[k] = "off"
			effectiveSubset[k] = "off"
		case "GOTOOLCHAIN":
			if v != "local" {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q only supports \"local\" inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k)
			}
			if extraEnv == nil {
				extraEnv = make(map[string]string)
			}
			extraEnv[k] = "local"
			effectiveSubset[k] = "local"
		case "GOMAXPROCS":
			n, pErr := strconv.Atoi(strings.TrimSpace(v))
			if pErr != nil || n < 1 {
				return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: invalid %q value %q inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k, v)
			}
			if n > buildbroker.DefaultGOMAXPROCS {
				n = buildbroker.DefaultGOMAXPROCS
			}
			val := strconv.Itoa(n)
			if extraEnv == nil {
				extraEnv = make(map[string]string)
			}
			extraEnv[k] = val
			effectiveSubset[k] = val
		default:
			return resolvedLinuxSandboxEnv{}, fmt.Errorf("%w: %q cannot be applied inside Linux --clearenv systemd+bwrap sandbox", buildbroker.ErrUnsupportedManagedEnv, k)
		}
	}
	return resolvedLinuxSandboxEnv{
		effectiveSubset: effectiveSubset,
		extraEnv:        extraEnv,
		fariWireDir:     fariWireDir,
	}, nil
}

func resolveLinuxSandboxFariWire(wsDir, raw string) (subsetVal, extraEnvVal, fariWireDir string, ok bool) {
	if hasNULOrControl(raw) || hasNULOrControl(wsDir) {
		return "", "", "", false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.TrimSpace(wsDir) == "" {
		return "", "", "", false
	}
	cleanWS := filepath.Clean(wsDir)
	if !filepath.IsAbs(cleanWS) || cleanWS == "/" {
		return "", "", "", false
	}
	evalWS, err := filepath.EvalSymlinks(cleanWS)
	if err != nil || evalWS == "/" {
		return "", "", "", false
	}
	wsInfo, err := os.Stat(evalWS)
	if err != nil || !wsInfo.IsDir() {
		return "", "", "", false
	}

	cleanParent := filepath.Dir(cleanWS)
	evalParent := filepath.Dir(evalWS)
	evalCleanParent, cleanParentErr := filepath.EvalSymlinks(cleanParent)

	var joined string
	if filepath.IsAbs(trimmed) {
		joined = filepath.Clean(trimmed)
	} else {
		joined = filepath.Join(cleanWS, trimmed)
	}
	if !candidateWithinWSOrSibling(joined, cleanWS, cleanParent) && !candidateWithinWSOrSibling(joined, evalWS, evalParent) {
		return "", "", "", false
	}

	evalTarget, err := filepath.EvalSymlinks(joined)
	if err != nil || evalTarget == "/" || leaseworker.IsRuntimePath(evalTarget) {
		return "", "", "", false
	}
	info, err := os.Stat(evalTarget)
	if err != nil || !info.IsDir() {
		return "", "", "", false
	}

	if pathWithin(evalWS, evalTarget) {
		rel, rErr := filepath.Rel(evalWS, evalTarget)
		if rErr != nil || !filepath.IsLocal(rel) {
			return "", "", "", false
		}
		sandboxVal := "/workspace"
		if rel != "." {
			sandboxVal = path.Join("/workspace", filepath.ToSlash(rel))
		}
		return sandboxVal, sandboxVal, "", true
	}

	if cleanParent == "/" || cleanParent == cleanWS || evalParent == "/" || evalParent == evalWS || cleanParentErr != nil {
		return "", "", "", false
	}
	if evalTarget == evalParent || evalTarget == evalCleanParent {
		return "", "", "", false
	}
	if !pathWithin(evalParent, evalTarget) || !pathWithin(evalCleanParent, evalTarget) {
		return "", "", "", false
	}
	if pathWithin(evalTarget, evalWS) || pathWithin(cleanWS, evalTarget) || pathWithin(evalTarget, cleanWS) {
		return "", "", "", false
	}
	relToParent, err := filepath.Rel(evalParent, evalTarget)
	if err != nil || !filepath.IsLocal(relToParent) || relToParent == "." {
		return "", "", "", false
	}
	return evalTarget, "", evalTarget, true
}

func candidateWithinWSOrSibling(candidate, ws, parent string) bool {
	if pathWithin(ws, candidate) {
		return true
	}
	if parent == "" || parent == "/" || parent == ws {
		return false
	}
	rel, err := filepath.Rel(parent, candidate)
	return err == nil && filepath.IsLocal(rel) && rel != "."
}

func hasNULOrControl(s string) bool {
	if strings.IndexByte(s, 0) >= 0 {
		return true
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func resolveLinuxSandboxGoWork(wsDir, raw string) (string, bool) {
	if hasNULOrControl(raw) {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	switch trimmed {
	case "", "off", "auto":
		return trimmed, true
	}
	if !filepath.IsAbs(trimmed) {
		clean := filepath.Clean(trimmed)
		if !filepath.IsLocal(clean) {
			return "", false
		}
		return path.Clean(filepath.ToSlash(clean)), true
	}
	if wsDir == "" {
		return "", false
	}
	rel, err := filepath.Rel(filepath.Clean(wsDir), filepath.Clean(trimmed))
	if err != nil || !filepath.IsLocal(rel) {
		return "", false
	}
	return path.Join("/workspace", filepath.ToSlash(rel)), true
}

func resolveLinuxSandboxGoCaches(wsDir string, argv []string, specEnv []string) (goModCacheDir, goBuildCacheDir string) {
	if len(argv) == 0 {
		return "", ""
	}
	exe := filepath.Base(argv[0])
	if exe != "go" && exe != "make" {
		return "", ""
	}
	cleanWS := filepath.Clean(wsDir)
	evalWS, err := filepath.EvalSymlinks(cleanWS)
	if err != nil {
		evalWS = cleanWS
	}
	overlapsWS := func(p string) bool {
		return pathWithin(cleanWS, p) || pathWithin(p, cleanWS) || pathWithin(evalWS, p) || pathWithin(p, evalWS)
	}
	var rawGoCache, rawGoModCache string
	for _, kv := range specEnv {
		if v, ok := strings.CutPrefix(kv, "GOCACHE="); ok {
			rawGoCache = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(kv, "GOMODCACHE="); ok {
			rawGoModCache = strings.TrimSpace(v)
		}
	}
	if rawGoCache != "" && filepath.IsAbs(rawGoCache) {
		clean := filepath.Clean(rawGoCache)
		if clean != "/" && !overlapsWS(clean) && !leaseworker.IsRuntimePath(clean) {
			if mkErr := os.MkdirAll(clean, 0o700); mkErr == nil {
				if eval, sErr := filepath.EvalSymlinks(clean); sErr == nil {
					if info, stErr := os.Stat(eval); stErr == nil && info.IsDir() &&
						eval != "/" && !overlapsWS(eval) && !leaseworker.IsRuntimePath(eval) {
						goBuildCacheDir = eval
					}
				}
			}
		}
	}
	if rawGoModCache == "" {
		rawGoModCache = strings.TrimSpace(os.Getenv("GOMODCACHE"))
	}
	if rawGoModCache == "" {
		if gopath := strings.TrimSpace(os.Getenv("GOPATH")); gopath != "" {
			if first := strings.Split(gopath, string(os.PathListSeparator))[0]; first != "" {
				rawGoModCache = filepath.Join(first, "pkg", "mod")
			}
		}
	}
	if rawGoModCache == "" {
		if home, hErr := os.UserHomeDir(); hErr == nil && strings.TrimSpace(home) != "" {
			rawGoModCache = filepath.Join(home, "go", "pkg", "mod")
		}
	}
	if rawGoModCache != "" && filepath.IsAbs(rawGoModCache) {
		clean := filepath.Clean(rawGoModCache)
		if eval, sErr := filepath.EvalSymlinks(clean); sErr == nil {
			if info, stErr := os.Stat(eval); stErr == nil && info.IsDir() &&
				eval != "/" && !overlapsWS(eval) && !leaseworker.IsRuntimePath(eval) &&
				(goBuildCacheDir == "" || (!pathWithin(goBuildCacheDir, eval) && !pathWithin(eval, goBuildCacheDir))) {
				goModCacheDir = eval
			}
		}
	}
	return goModCacheDir, goBuildCacheDir
}
