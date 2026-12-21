// Command nectere-sup is the standalone Erlang/OTP-style two-tier fleet
// supervisor for dag-runner, integrating signed release pulls, staggered
// cohort rollouts, 180s graceful task draining, uniform probation health
// gating, atomic LKG rollback, and SQLite WAL orphan PGID reaping.
package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nectere/v2/internal/supervisor"
)

const (
	envDaemonized          = "NECTERE_SUP_DAEMONIZED"
	fallbackVersionMarker  = "__fallback__"
	defaultRolloutTickWait = 250 * time.Millisecond
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// Config configures the nectere-sup fleet supervisor.
type Config struct {
	Host           string
	DataDir        string
	PluginRoot     string
	ReleasesDir    string
	FallbackRunner string
	Channel        string
	Platform       string
	Sources        []string
	RootPubSpecs   []string

	RolloutMode         string
	DrainTimeout        time.Duration
	StartupTimeout      time.Duration
	MinStable           time.Duration
	PollInterval        time.Duration
	MaxRestarts         int
	RestartWindow       time.Duration
	Port                int
	HostLabel           string
	HostRole            string
	CanaryTag           bool
	Daemon              bool
	RolloutModeExplicit bool

	// Optional test/integration seams.
	DisableJitter    bool
	AllowStandalone  bool
	ShutdownGrace    time.Duration
	HealthTimeout    time.Duration
	HeartbeatTimeout time.Duration
	Backoff          supervisor.BackoffPolicy
	ExtraChildEnv    []string
	ChildStdout      io.Writer
	ChildStderr      io.Writer
	FleetPeersFunc   func(context.Context) ([]release.PeerStatus, error)
	Logger           func(format string, args ...any)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}

	cfg, showVersion, showHelp, err := parseConfig(args)
	if err != nil {
		fmt.Fprintf(stderr, "nectere-sup: %v\n", err)
		return 1
	}
	if showHelp {
		printUsage(stdout)
		return 0
	}
	if showVersion {
		fmt.Fprintf(stdout, "nectere-sup %s\n", activeconv.BinaryVersion)
		return 0
	}

	if cfg.Daemon && os.Getenv(envDaemonized) != "1" {
		pid, err := detachDaemon(args, cfg.DataDir, cfg.ReleasesDir)
		if err != nil {
			fmt.Fprintf(stderr, "nectere-sup: daemonize: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "nectere-sup started in background (pid=%d, data_dir=%s)\n", pid, cfg.DataDir)
		return 0
	}

	logger := log.New(stderr, "", log.LstdFlags)
	cfg.Logger = logger.Printf

	sup, err := NewFleetSupervisor(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "nectere-sup: init: %v\n", err)
		return 1
	}
	defer sup.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopSigCh := make(chan os.Signal, 2)
	signal.Notify(stopSigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(stopSigCh)

	hupSigCh := make(chan os.Signal, 4)
	signal.Notify(hupSigCh, syscall.SIGHUP)
	defer signal.Stop(hupSigCh)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-stopSigCh:
				logger.Printf("[nectere-sup] received %s; initiating graceful drain (%s) and shutdown", sig.String(), cfg.DrainTimeout)
				cancel()
				return
			case <-hupSigCh:
				logger.Printf("[nectere-sup] received SIGHUP; triggering immediate release check")
				sup.TriggerPull()
			}
		}
	}()

	if err := sup.Run(ctx); err != nil && ctx.Err() == nil {
		fmt.Fprintf(stderr, "nectere-sup: %v\n", err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage: nectere-sup [flags]

Flags (with environment variable fallbacks):
  --host string              Target host profile: auto|antigravity|codex|cursor (NECTERE_HOST, default "auto")
  --data-dir string          Mutable supervisor/daemon state directory (NECTERE_DATA_DIR)
  --plugin-root string       Nectere plugin root directory (PLUGIN_ROOT)
  --releases-dir string      Immutable staged releases directory (NECTERE_RELEASES_DIR, default "<data-dir>/releases")
  --runner string            Fallback dag-runner path before first staged release (NECTERE_DAG_RUNNER)
  --channel string           Release channel: stable|canary (NECTERE_RELEASE_CHANNEL, default "stable")
  --source string            Release source URI (https://, gs://, file://, /path); repeatable (NECTERE_RELEASE_SOURCES)
  --root-pub string          Trusted Ed25519 public key (hex/base64/PEM or file:<path>); repeatable (NECTERE_RELEASE_ROOT_PUBS)
  --rollout-mode string      graceful_then_requeue|opportunistic_idle|fast_requeue (NECTERE_ROLLOUT_MODE, default "graceful_then_requeue")
  --drain-timeout duration   Graceful task drain timeout (NECTERE_DRAIN_TIMEOUT / NECTERE_DRAIN_TIMEOUT_SEC, default 180s)
  --startup-timeout duration Child startup health timeout (NECTERE_SUP_STARTUP_TIMEOUT, default 15s)
  --min-stable duration      Probation window before LKG promotion (NECTERE_SUP_MIN_STABLE, default 30s)
  --poll-interval duration   Jittered release poll interval (NECTERE_RELEASE_POLL_INTERVAL, default 5m)
  --max-restarts int         OTP restart budget within restart-window (NECTERE_SUP_MAX_RESTARTS, default 4)
  --restart-window duration  OTP restart intensity window (NECTERE_SUP_RESTART_WINDOW, default 120s)
  --port int                 Preferred loopback port pinned across restarts (ANTIGRAVITY_SIDECAR_WEB_PORT, default 0)
  --host-label string        Host label for deterministic cohort hashing (NECTERE_HOST_LABEL)
  --host-role string         Host role: worker|edge (NECTERE_HOST_ROLE, default "worker")
  --daemon                   Detach into background session via Setsid
  --version                  Print nectere-sup version`)
}

func parseConfig(args []string) (Config, bool, bool, error) {
	if len(args) == 1 {
		switch args[0] {
		case "--version", "-version", "version":
			return Config{}, true, false, nil
		case "--help", "-help", "-h", "help":
			return Config{}, false, true, nil
		}
	}

	fs := flag.NewFlagSet("nectere-sup", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	hostFlag := fs.String("host", "", "target host profile (auto|antigravity|codex|cursor)")
	dataDirFlag := fs.String("data-dir", "", "mutable data directory")
	pluginRootFlag := fs.String("plugin-root", "", "plugin root directory")
	releasesDirFlag := fs.String("releases-dir", "", "staged releases directory")
	runnerFlag := fs.String("runner", "", "fallback dag-runner binary path")
	channelFlag := fs.String("channel", "", "release channel")
	var sourcesFlag stringSliceFlag
	fs.Var(&sourcesFlag, "source", "release source URI (repeatable)")
	var rootPubsFlag stringSliceFlag
	fs.Var(&rootPubsFlag, "root-pub", "trusted Ed25519 root public key (repeatable)")
	rolloutModeFlag := fs.String("rollout-mode", "", "rollout drain mode")
	drainTimeoutFlag := fs.Duration("drain-timeout", 0, "graceful drain timeout")
	startupTimeoutFlag := fs.Duration("startup-timeout", 0, "child startup readiness timeout")
	minStableFlag := fs.Duration("min-stable", 0, "probation stability window")
	pollIntervalFlag := fs.Duration("poll-interval", 0, "release poll interval")
	maxRestartsFlag := fs.Int("max-restarts", supervisor.DefaultMaxRestarts, "max restarts within restart window")
	restartWindowFlag := fs.Duration("restart-window", 0, "restart intensity window")
	portFlag := fs.Int("port", 0, "pinned loopback port")
	hostLabelFlag := fs.String("host-label", "", "host label for cohort bucketing")
	hostRoleFlag := fs.String("host-role", "", "host role (worker|edge)")
	daemonFlag := fs.Bool("daemon", false, "detach via Setsid")
	versionFlag := fs.Bool("version", false, "print version")
	helpFlag := fs.Bool("help", false, "print help")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return Config{}, false, true, nil
		}
		return Config{}, false, false, err
	}
	if *helpFlag {
		return Config{}, false, true, nil
	}
	if *versionFlag {
		return Config{}, true, false, nil
	}
	if fs.NArg() > 0 {
		return Config{}, false, false, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	hostRaw := firstNonEmpty(*hostFlag, os.Getenv("NECTERE_HOST"), daemon.HostAuto)
	normHost := daemon.NormalizeHost(hostRaw)
	switch normHost {
	case daemon.HostAuto, daemon.HostAntigravity, daemon.HostCodex, daemon.HostCursor:
	default:
		// Reject unknown hosts while preserving registered aliases recognized by daemon.
		if daemon.ResolveDataDir(daemon.Options{Host: hostRaw}) == "" {
			return Config{}, false, false, fmt.Errorf("unsupported --host %q", hostRaw)
		}
	}

	pluginRoot := firstNonEmpty(*pluginRootFlag, os.Getenv("PLUGIN_ROOT"), os.Getenv("CURSOR_PLUGIN_ROOT"))
	if pluginRoot != "" {
		if abs, err := filepath.Abs(filepath.Clean(pluginRoot)); err == nil {
			pluginRoot = abs
		}
	} else {
		pluginRoot = inferPluginRootFromExe()
	}

	fallbackRunner := firstNonEmpty(*runnerFlag, os.Getenv("NECTERE_DAG_RUNNER"))
	if fallbackRunner != "" {
		if abs, err := filepath.Abs(filepath.Clean(fallbackRunner)); err == nil {
			fallbackRunner = abs
		}
	}

	dataDir := firstNonEmpty(*dataDirFlag, os.Getenv("NECTERE_DATA_DIR"))
	if dataDir == "" {
		dataDir = daemon.ResolveDataDir(daemon.Options{
			Host:       normHost,
			PluginRoot: pluginRoot,
			RunnerPath: fallbackRunner,
		})
	}
	if dataDir == "" {
		return Config{}, false, false, errors.New("unable to resolve --data-dir")
	}
	absDataDir, err := filepath.Abs(filepath.Clean(dataDir))
	if err != nil {
		return Config{}, false, false, fmt.Errorf("resolve --data-dir %q: %w", dataDir, err)
	}
	dataDir = absDataDir

	releasesDir := firstNonEmpty(*releasesDirFlag, os.Getenv("NECTERE_RELEASES_DIR"))
	if releasesDir == "" {
		releasesDir = filepath.Join(dataDir, "releases")
	}
	absReleasesDir, err := filepath.Abs(filepath.Clean(releasesDir))
	if err != nil {
		return Config{}, false, false, fmt.Errorf("resolve --releases-dir %q: %w", releasesDir, err)
	}
	releasesDir = absReleasesDir

	channel := firstNonEmpty(*channelFlag, os.Getenv("NECTERE_RELEASE_CHANNEL"), release.DefaultChannel)

	sources := cleanListItems(sourcesFlag)
	if len(sources) == 0 {
		sources = splitCommaItems(os.Getenv("NECTERE_RELEASE_SOURCES"))
	}

	rootPubs := cleanListItems(rootPubsFlag)
	if len(rootPubs) == 0 {
		rootPubs = splitCommaItems(os.Getenv("NECTERE_RELEASE_ROOT_PUBS"))
	}

	rolloutModeEnv := strings.TrimSpace(os.Getenv("NECTERE_ROLLOUT_MODE"))
	rolloutModeExplicit := visited["rollout-mode"] || rolloutModeEnv != ""
	rolloutMode := firstNonEmpty(*rolloutModeFlag, rolloutModeEnv, release.RolloutModeGracefulThenRequeue)
	switch rolloutMode {
	case release.RolloutModeGracefulThenRequeue, release.RolloutModeOpportunisticIdle, release.RolloutModeFastRequeue:
	default:
		return Config{}, false, false, fmt.Errorf("unsupported --rollout-mode %q", rolloutMode)
	}

	drainTimeout := supervisor.DefaultFleetDrainTimeout
	if visited["drain-timeout"] {
		if *drainTimeoutFlag < 0 {
			return Config{}, false, false, errors.New("--drain-timeout must be non-negative")
		}
		drainTimeout = *drainTimeoutFlag
	} else if raw := strings.TrimSpace(os.Getenv("NECTERE_DRAIN_TIMEOUT")); raw != "" {
		d, derr := parseDurationOrSeconds(raw)
		if derr != nil || d < 0 {
			return Config{}, false, false, fmt.Errorf("invalid NECTERE_DRAIN_TIMEOUT %q", raw)
		}
		drainTimeout = d
	} else if rawSec := strings.TrimSpace(os.Getenv("NECTERE_DRAIN_TIMEOUT_SEC")); rawSec != "" {
		sec, serr := strconv.Atoi(rawSec)
		if serr != nil || sec < 0 {
			return Config{}, false, false, fmt.Errorf("invalid NECTERE_DRAIN_TIMEOUT_SEC %q", rawSec)
		}
		drainTimeout = time.Duration(sec) * time.Second
	}

	startupTimeout, err := resolveDurationFlag(visited["startup-timeout"], *startupTimeoutFlag, "NECTERE_SUP_STARTUP_TIMEOUT", supervisor.DefaultStartupTimeout, "--startup-timeout")
	if err != nil {
		return Config{}, false, false, err
	}
	minStable, err := resolveDurationFlag(visited["min-stable"], *minStableFlag, "NECTERE_SUP_MIN_STABLE", supervisor.DefaultMinStableWindow, "--min-stable")
	if err != nil {
		return Config{}, false, false, err
	}
	pollInterval, err := resolveDurationFlag(visited["poll-interval"], *pollIntervalFlag, "NECTERE_RELEASE_POLL_INTERVAL", release.DefaultPollInterval, "--poll-interval")
	if err != nil {
		return Config{}, false, false, err
	}
	restartWindow, err := resolveDurationFlag(visited["restart-window"], *restartWindowFlag, "NECTERE_SUP_RESTART_WINDOW", supervisor.DefaultRestartWindow, "--restart-window")
	if err != nil {
		return Config{}, false, false, err
	}

	maxRestarts := supervisor.DefaultMaxRestarts
	if visited["max-restarts"] {
		maxRestarts = *maxRestartsFlag
	} else if raw := strings.TrimSpace(os.Getenv("NECTERE_SUP_MAX_RESTARTS")); raw != "" {
		v, verr := strconv.Atoi(raw)
		if verr != nil {
			return Config{}, false, false, fmt.Errorf("invalid NECTERE_SUP_MAX_RESTARTS %q: %w", raw, verr)
		}
		maxRestarts = v
	}
	if maxRestarts < 0 {
		return Config{}, false, false, errors.New("--max-restarts must be non-negative")
	}

	port := 0
	if visited["port"] {
		port = *portFlag
	} else if raw := strings.TrimSpace(os.Getenv(supervisor.DefaultPortEnvVar)); raw != "" {
		p, perr := strconv.Atoi(raw)
		if perr != nil {
			return Config{}, false, false, fmt.Errorf("invalid %s %q: %w", supervisor.DefaultPortEnvVar, raw, perr)
		}
		port = p
	}
	if port < 0 || port > 65535 {
		return Config{}, false, false, fmt.Errorf("invalid --port %d", port)
	}

	hostLabel := firstNonEmpty(*hostLabelFlag, os.Getenv("NECTERE_HOST_LABEL"))
	if hostLabel == "" {
		if hn, hErr := os.Hostname(); hErr == nil && strings.TrimSpace(hn) != "" {
			hostLabel = strings.TrimSpace(hn)
		} else {
			hostLabel = "localhost"
		}
	}
	hostRole := firstNonEmpty(*hostRoleFlag, os.Getenv("NECTERE_HOST_ROLE"), "worker")

	canaryEnv := strings.TrimSpace(os.Getenv("NECTERE_RELEASE_CANARY"))
	canaryTag := canaryEnv == "1" || strings.EqualFold(canaryEnv, "true") || strings.EqualFold(channel, "canary")

	return Config{
		Host:                normHost,
		DataDir:             dataDir,
		PluginRoot:          pluginRoot,
		ReleasesDir:         releasesDir,
		FallbackRunner:      fallbackRunner,
		Channel:             channel,
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		Sources:             sources,
		RootPubSpecs:        rootPubs,
		RolloutMode:         rolloutMode,
		DrainTimeout:        drainTimeout,
		StartupTimeout:      startupTimeout,
		MinStable:           minStable,
		PollInterval:        pollInterval,
		MaxRestarts:         maxRestarts,
		RestartWindow:       restartWindow,
		Port:                port,
		HostLabel:           hostLabel,
		HostRole:            hostRole,
		CanaryTag:           canaryTag,
		Daemon:              *daemonFlag,
		RolloutModeExplicit: rolloutModeExplicit,
		AllowStandalone:     true,
	}, false, false, nil
}

func detachDaemon(args []string, dataDir, releasesDir string) (int, error) {
	if err := supervisor.VerifyNoDataDirSymlinks(dataDir, releasesDir); err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return 0, fmt.Errorf("mkdir data dir %q: %w", dataDir, err)
	}
	logPath := filepath.Join(dataDir, "nectere-sup.log")
	if info, err := os.Lstat(logPath); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("refused symlink at %q", logPath)
	}
	logF, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, fmt.Errorf("open daemon log %q: %w", logPath, err)
	}
	defer logF.Close()

	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return 0, err
	}
	defer devNull.Close()

	exe, err := os.Executable()
	if err != nil || strings.TrimSpace(exe) == "" {
		exe = os.Args[0]
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = append(os.Environ(), envDaemonized+"=1")
	cmd.Stdin = devNull
	cmd.Stdout = logF
	cmd.Stderr = logF
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := cmd.Process.Pid
	_ = cmd.Process.Release()
	return pid, nil
}

func sanitizedBaseEnv(base []string) []string {
	out := make([]string, 0, len(base))
	for _, kv := range base {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			k := strings.ToUpper(kv[:idx])
			if k == "NECTERE_RUNTIME_FILE" || k == "ANTIGRAVITY_DAG_RUNTIME_FILE" || k == envDaemonized {
				continue
			}
		}
		out = append(out, kv)
	}
	return out
}

func parseTrustedPublicKeys(specs []string) ([]ed25519.PublicKey, error) {
	var keys []ed25519.PublicKey
	for _, raw := range specs {
		for _, part := range strings.Split(raw, ",") {
			item := strings.TrimSpace(part)
			if item == "" {
				continue
			}
			if strings.HasPrefix(item, "file:") {
				k, err := release.LoadPublicKey(strings.TrimSpace(strings.TrimPrefix(item, "file:")))
				if err != nil {
					return nil, err
				}
				keys = append(keys, k)
				continue
			}
			if info, err := os.Stat(item); err == nil && !info.IsDir() {
				k, err := release.LoadPublicKey(item)
				if err != nil {
					return nil, err
				}
				keys = append(keys, k)
				continue
			}
			k, err := release.ParsePublicKey(item)
			if err != nil {
				return nil, err
			}
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: no trusted public keys configured", release.ErrInvalidKey)
	}
	return keys, nil
}

func inferPluginRootFromExe() string {
	exe, err := os.Executable()
	if err != nil || strings.TrimSpace(exe) == "" {
		return ""
	}
	cur := filepath.Dir(filepath.Clean(exe))
	for depth := 0; depth < 3; depth++ {
		for _, marker := range []string{
			"plugin.json",
			filepath.Join(".codex-plugin", "plugin.json"),
			filepath.Join(".cursor-plugin", "plugin.json"),
			"agents",
		} {
			if _, serr := os.Stat(filepath.Join(cur, marker)); serr == nil {
				return cur
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return ""
}

func resolveDurationFlag(visited bool, flagVal time.Duration, envName string, defVal time.Duration, flagName string) (time.Duration, error) {
	if visited {
		if flagVal <= 0 {
			return 0, fmt.Errorf("%s must be positive", flagName)
		}
		return flagVal, nil
	}
	if raw := strings.TrimSpace(os.Getenv(envName)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return 0, fmt.Errorf("invalid %s %q", envName, raw)
		}
		return d, nil
	}
	return defVal, nil
}

func parseDurationOrSeconds(raw string) (time.Duration, error) {
	if d, err := time.ParseDuration(raw); err == nil {
		return d, nil
	}
	sec, err := strconv.Atoi(raw)
	if err != nil {
		return 0, err
	}
	return time.Duration(sec) * time.Second, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func cleanListItems(list []string) []string {
	var out []string
	for _, raw := range list {
		out = append(out, splitCommaItems(raw)...)
	}
	return out
}

func splitCommaItems(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func sleepOrWake(ctx context.Context, d time.Duration, wakeCh <-chan struct{}) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wakeCh:
		return nil
	case <-timer.C:
		return nil
	}
}

func isRegularExecutable(p string) bool {
	info, err := os.Stat(p)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	return info.Mode()&0o111 != 0
}
