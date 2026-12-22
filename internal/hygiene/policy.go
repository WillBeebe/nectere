package hygiene

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// Environment keys read by PolicyFromEnv and ResolveEnv.
const (
	EnvGoCacheMaxGB      = "NECTERE_GOCACHE_MAX_GB"
	EnvGoCacheMinAge     = "NECTERE_GOCACHE_MIN_AGE"
	EnvGoTmpMinAge       = "NECTERE_GOTMP_MIN_AGE"
	EnvAdvMemberTmp      = "NECTERE_ADV_MEMBER_TMP"
	EnvAdvRemoteGoCache  = "NECTERE_ADV_REMOTE_GOCACHE"
	EnvAdvGitObjects     = "NECTERE_ADV_GIT_OBJECTS"
	EnvAdvSwarmState     = "NECTERE_ADV_SWARM_STATE"
	EnvAdvDetectors      = "NECTERE_ADV_DETECTORS"
	EnvScratchRoot       = "NECTERE_SCRATCH_ROOT"
	EnvRemoteGoCacheRoot = "NECTERE_REMOTE_GOCACHE_ROOT"
	EnvPluginDataDir     = "NECTERE_PLUGIN_DATA_DIR"

	defaultGoCacheMaxBytes       = int64(20) << 30
	defaultGoCacheMinAge         = 3 * time.Hour
	defaultGoTmpMinAge           = 2 * time.Hour
	defaultRemoteGoCacheMaxBytes = int64(10) << 30
	defaultRemoteGoCacheUnused   = 14 * 24 * time.Hour
)

func resolveEnv(e Env) Env {
	if e.Home == "" {
		e.Home, _ = os.UserHomeDir()
	}
	if e.TempDir == "" {
		e.TempDir = os.TempDir()
	}
	if e.UID == 0 {
		e.UID = os.Getuid()
	}
	if e.GoCache == "" {
		e.GoCache = defaultGoCacheDir(e.Home)
	}
	if e.RemoteGoCache == "" {
		if v := strings.TrimSpace(os.Getenv(EnvRemoteGoCacheRoot)); v != "" {
			e.RemoteGoCache = v
		} else if e.Home != "" {
			e.RemoteGoCache = filepath.Join(e.Home, ".cache", "nectere-go-build")
		}
	}
	if e.ScratchRoot == "" {
		e.ScratchRoot = DefaultScratchRoot(e.UID)
	}
	if e.PluginDataDir == "" {
		e.PluginDataDir = strings.TrimSpace(os.Getenv(EnvPluginDataDir))
	}
	if e.ProcRoot == "" {
		e.ProcRoot = "/proc"
	}
	if e.Now == nil {
		e.Now = time.Now
	}
	return e
}

// DefaultScratchRoot is NECTERE_SCRATCH_ROOT or /tmp/nx-<uid>. The path is
// short on purpose: unix socket paths created inside it are limited to 108 bytes.
func DefaultScratchRoot(uid int) string {
	if v := strings.TrimSpace(os.Getenv(EnvScratchRoot)); v != "" {
		return filepath.Clean(v)
	}
	return filepath.Join("/tmp", "nx-"+strconv.Itoa(uid))
}

// defaultGoCacheDir mirrors `go env GOCACHE` without spawning go.
func defaultGoCacheDir(home string) string {
	return defaultGoCacheDirWith(runtime.GOOS, home, os.Getenv, os.UserHomeDir, os.UserCacheDir)
}

func defaultGoCacheDirWith(
	goos, home string,
	getenv func(string) string,
	userHomeDir, userCacheDir func() (string, error),
) string {
	if getenv != nil {
		if v := strings.TrimSpace(getenv("GOCACHE")); v != "" && v != "off" {
			return v
		}
		if v := strings.TrimSpace(getenv("XDG_CACHE_HOME")); v != "" {
			return filepath.Join(v, "go-build")
		}
	}
	sameAsEnvHome := home == ""
	if !sameAsEnvHome && userHomeDir != nil {
		if envHome, err := userHomeDir(); err == nil && strings.TrimSpace(envHome) != "" {
			sameAsEnvHome = filepath.Clean(envHome) == filepath.Clean(home)
		}
	}
	if sameAsEnvHome && userCacheDir != nil {
		if uc, err := userCacheDir(); err == nil && strings.TrimSpace(uc) != "" {
			return filepath.Join(uc, "go-build")
		}
	}
	if home == "" {
		return ""
	}
	if goos == "darwin" {
		return filepath.Join(home, "Library", "Caches", "go-build")
	}
	return filepath.Join(home, ".cache", "go-build")
}

func policyFromEnv() Policy {
	return Policy{
		GoCacheMode:           activeconv.ParseAdvisoryMode(activeconv.EnvAdvGoCache, activeconv.AdvisoryShadow),
		GoCacheMaxBytes:       envGiB(EnvGoCacheMaxGB, defaultGoCacheMaxBytes),
		GoCacheMinAge:         envDuration(EnvGoCacheMinAge, defaultGoCacheMinAge),
		GoTmpMode:             activeconv.ParseAdvisoryMode(activeconv.EnvAdvGoTmp, activeconv.AdvisoryShadow),
		GoTmpMinAge:           envDuration(EnvGoTmpMinAge, defaultGoTmpMinAge),
		MemberTmpMode:         activeconv.ParseAdvisoryMode(EnvAdvMemberTmp, activeconv.AdvisoryShadow),
		RemoteGoCacheMode:     activeconv.ParseAdvisoryMode(EnvAdvRemoteGoCache, activeconv.AdvisoryShadow),
		RemoteGoCacheMaxBytes: defaultRemoteGoCacheMaxBytes,
		RemoteGoCacheUnused:   defaultRemoteGoCacheUnused,
		GitObjectsMode:        activeconv.ParseAdvisoryMode(EnvAdvGitObjects, activeconv.AdvisoryShadow),
		SwarmStateMode:        activeconv.ParseAdvisoryMode(EnvAdvSwarmState, activeconv.AdvisoryShadow),
		DetectorsMode:         activeconv.ParseAdvisoryMode(EnvAdvDetectors, activeconv.AdvisoryShadow),
	}
}

func envGiB(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f <= 0 {
		return def
	}
	return int64(f * float64(int64(1)<<30))
}

func envDuration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return def
	}
	return d
}

// capMode returns the lower of m and ceiling (off < shadow < advisory < auto).
func capMode(m, ceiling Mode) Mode {
	if ceiling == "" {
		return m
	}
	if modeRank(m) > modeRank(ceiling) {
		return ceiling
	}
	return m
}

func modeRank(m Mode) int {
	s := string(m)
	if len(s) > 2048 || !isPrintableASCIIMode(s) {
		return 0
	}
	in := DefaultDecideHygieneModeRankInput()
	in.Mode = s
	res, err := DecideHygieneModeRank(in)
	if err != nil {
		return 0
	}
	switch res {
	case "1":
		return 1
	case "2":
		return 2
	case "3":
		return 3
	default:
		return 0
	}
}

func isPrintableASCIIMode(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
