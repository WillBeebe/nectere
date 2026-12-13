// Command nectere-sup is the standalone Erlang/OTP-style two-tier fleet
// supervisor for dag-runner, integrating signed release pulls, staggered
// cohort rollouts, 180s graceful task draining, uniform probation health
// gating, atomic LKG rollback, and SQLite WAL orphan PGID reaping.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/daemon"
	"github.com/WillBeebe/nectere/internal/release"
	"github.com/WillBeebe/nectere/internal/supervisor"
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

// FleetSupervisor coordinates the two-tier OTP supervision tree (RootSup -> ChildSup +
// ReleasePuller + RolloutCoordinator), uniform probation HealthGate, and atomic LKG rollback.
type FleetSupervisor struct {
	cfg          Config
	resolvedHost string
	rollbackMgr  *supervisor.RollbackManager
	pgidStore    *supervisor.PGIDStore
	procChild    *supervisor.ProcChild
	puller       *release.Puller
	rolloutCtrl  *release.RolloutController
	rootTree     *supervisor.Tree
	childTreeRef atomic.Pointer[supervisor.Tree]

	resolvedMu      sync.Mutex
	lastResolvedVer string

	pendingMu     sync.Mutex
	pendingTarget *release.StagedRelease
	rolloutWakeCh chan struct{}

	inProbation                  atomic.Bool
	childEscalatedSinceProbation atomic.Bool
	probationExitCh              chan error

	closeOnce sync.Once
}

var httpLoopbackClient = &http.Client{
	Transport: &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 2,
		IdleConnTimeout:     30 * time.Second,
	},
}

// NewFleetSupervisor constructs and initializes all wave-1 supervision and release components.
func NewFleetSupervisor(cfg Config) (*FleetSupervisor, error) {
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("DataDir is required")
	}
	absData, err := filepath.Abs(filepath.Clean(cfg.DataDir))
	if err != nil {
		return nil, err
	}
	cfg.DataDir = absData

	if strings.TrimSpace(cfg.ReleasesDir) == "" {
		cfg.ReleasesDir = filepath.Join(cfg.DataDir, "releases")
	}
	absRel, err := filepath.Abs(filepath.Clean(cfg.ReleasesDir))
	if err != nil {
		return nil, err
	}
	cfg.ReleasesDir = absRel

	if cfg.Platform == "" {
		cfg.Platform = runtime.GOOS + "/" + runtime.GOARCH
	}
	if cfg.Channel == "" {
		cfg.Channel = release.DefaultChannel
	}
	if cfg.RolloutMode == "" {
		cfg.RolloutMode = release.RolloutModeGracefulThenRequeue
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = supervisor.DefaultStartupTimeout
	}
	if cfg.MinStable <= 0 {
		cfg.MinStable = supervisor.DefaultMinStableWindow
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = release.DefaultPollInterval
	}
	if cfg.RestartWindow <= 0 {
		cfg.RestartWindow = supervisor.DefaultRestartWindow
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = supervisor.DefaultProcShutdownGrace
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = supervisor.DefaultHealthProbeTimeout
	}
	if cfg.Backoff.Initial <= 0 {
		cfg.Backoff = supervisor.BackoffPolicy{
			Initial: 200 * time.Millisecond,
			Max:     5 * time.Second,
			Factor:  2.0,
		}
	}
	if cfg.HostLabel == "" {
		if hn, hErr := os.Hostname(); hErr == nil && strings.TrimSpace(hn) != "" {
			cfg.HostLabel = strings.TrimSpace(hn)
		} else {
			cfg.HostLabel = "localhost"
		}
	}
	if cfg.HostRole == "" {
		cfg.HostRole = "worker"
	}

	if err := supervisor.VerifyNoDataDirSymlinks(cfg.DataDir, cfg.ReleasesDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir %q: %w", cfg.DataDir, err)
	}

	rm, err := supervisor.NewRollbackManager(supervisor.RollbackConfig{
		ReleasesDir: cfg.ReleasesDir,
		DataDir:     cfg.DataDir,
	})
	if err != nil {
		return nil, err
	}

	pgidStore, err := supervisor.OpenPGIDStore(filepath.Join(cfg.DataDir, "child_procs.db"))
	if err != nil {
		return nil, err
	}
	reapCtx, reapCancel := context.WithTimeout(context.Background(), 10*time.Second)
	reapRep, reapErr := pgidStore.ReapOrphanPGIDs(reapCtx, supervisor.ReapOptions{})
	reapCancel()
	if reapErr != nil {
		_ = pgidStore.Close()
		return nil, fmt.Errorf("reap orphan pgids: %w", reapErr)
	}

	resolvedHost := daemon.ResolveHost(cfg.Host)
	if resolvedHost == "" {
		resolvedHost = daemon.HostAntigravity
	}

	sup := &FleetSupervisor{
		cfg:             cfg,
		resolvedHost:    resolvedHost,
		rollbackMgr:     rm,
		pgidStore:       pgidStore,
		rolloutWakeCh:   make(chan struct{}, 1),
		probationExitCh: make(chan error, 16),
	}
	if len(reapRep.Reaped) > 0 || len(reapRep.PrunedDead) > 0 {
		sup.logf("[nectere-sup] boot PGID hygiene: reaped=%d pruned_dead=%d skipped_live=%d",
			len(reapRep.Reaped), len(reapRep.PrunedDead), len(reapRep.SkippedLiveOwner))
	}

	if len(cfg.Sources) > 0 {
		trustedKeys, err := parseTrustedPublicKeys(cfg.RootPubSpecs)
		if err != nil {
			_ = pgidStore.Close()
			return nil, fmt.Errorf("release source configured without valid --root-pub: %w", err)
		}
		src, err := release.NewChainSourceFromURIs(cfg.Sources)
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		drainSec := int(cfg.DrainTimeout.Round(time.Second).Seconds())
		if cfg.DrainTimeout > 0 && drainSec <= 0 {
			drainSec = 1
		}
		policy := release.RolloutPolicy{
			Waves:           append([]int(nil), release.DefaultRolloutWaves...),
			SoakSeconds:     release.DefaultSoakSeconds,
			Mode:            cfg.RolloutMode,
			DrainTimeoutSec: drainSec,
		}
		if cfg.DrainTimeout == 0 {
			// Preserve explicit zero drain timeout only via RolloutController when requested,
			// otherwise default is 180s.
			policy.Mode = cfg.RolloutMode
		}
		rc, err := release.NewRolloutController(release.RolloutControllerConfig{
			Policy:          policy,
			DefaultWaves:    release.DefaultRolloutWaves,
			AllowStandalone: cfg.AllowStandalone,
		})
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		sup.rolloutCtrl = rc

		rmState := rm.State()
		puller, err := release.NewPuller(release.PullerConfig{
			Source:              src,
			TrustedKeys:         trustedKeys,
			Channel:             cfg.Channel,
			Platform:            cfg.Platform,
			ReleasesDir:         cfg.ReleasesDir,
			CurrentVersion:      rmState.Current,
			PollInterval:        cfg.PollInterval,
			DisableJitter:       cfg.DisableJitter,
			SupervisorStatePath: rm.StatePath(),
			IsBadVersion:        rm.IsBadVersion,
			OnVersionStaged:     sup.onVersionStaged,
			OnPollError: func(err error) {
				sup.logf("[nectere-sup] release poll error: %v", err)
			},
		})
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		sup.puller = puller
	}

	childEnv := sup.buildChildEnv()
	var logFile string
	if cfg.ChildStdout == nil && cfg.ChildStderr == nil {
		logFile = filepath.Join(cfg.DataDir, "dag-runner.log")
	}

	procChild, err := supervisor.NewProcChild(supervisor.ProcConfig{
		ID:               "dag-runner",
		Kind:             "dag-runner",
		ResolveBinary:    sup.resolveBinary,
		Args:             []string{"--host=" + resolvedHost},
		Dir:              cfg.DataDir,
		BaseEnv:          sanitizedBaseEnv(os.Environ()),
		Env:              childEnv,
		RuntimeFile:      sup.runtimeFilePath(),
		LogFile:          logFile,
		Stdout:           cfg.ChildStdout,
		Stderr:           cfg.ChildStderr,
		Port:             cfg.Port,
		PortEnvVar:       supervisor.DefaultPortEnvVar,
		ReadyMode:        supervisor.ReadyRuntimeHTTPHealth,
		HealthPath:       supervisor.DefaultHealthPath,
		DrainPath:        supervisor.DefaultDrainPath,
		StartupTimeout:   cfg.StartupTimeout,
		DrainTimeout:     cfg.DrainTimeout,
		ShutdownGrace:    cfg.ShutdownGrace,
		HealthTimeout:    cfg.HealthTimeout,
		HeartbeatTimeout: cfg.HeartbeatTimeout,
		PGIDStore:        pgidStore,
		Restart:          supervisor.RestartPermanent,
		Backoff:          cfg.Backoff,
	})
	if err != nil {
		_ = pgidStore.Close()
		return nil, err
	}
	sup.procChild = procChild

	return sup, nil
}

// Close releases supervisor resources such as the SQLite PGID store.
func (s *FleetSupervisor) Close() {
	s.closeOnce.Do(func() {
		if s.pgidStore != nil {
			_ = s.pgidStore.Close()
		}
	})
}

// RollbackManager exposes the supervisor's RollbackManager.
func (s *FleetSupervisor) RollbackManager() *supervisor.RollbackManager { return s.rollbackMgr }

// Puller exposes the configured ReleasePuller (nil if no sources were configured).
func (s *FleetSupervisor) Puller() *release.Puller { return s.puller }

// PinnedPort returns the loopback port pinned for dag-runner across restarts.
func (s *FleetSupervisor) PinnedPort() int { return s.procChild.PinnedPort() }

// TriggerPull wakes the ReleasePuller immediately (used on SIGHUP).
func (s *FleetSupervisor) TriggerPull() {
	if s.puller != nil {
		s.puller.TriggerPoll()
	}
}

// Run executes the two-tier OTP supervision tree until ctx is canceled or root escalates.
func (s *FleetSupervisor) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	// If neither fallback runner nor a staged release exists yet, perform one bounded
	// initial pull so a fresh host with only nectere-sup installed can bootstrap dag-runner.
	if s.puller != nil {
		if _, rerr := s.resolveBinary(ctx); rerr != nil {
			initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			staged, perr := s.puller.PollOnce(initCtx)
			cancel()
			if perr == nil && staged != nil {
				_ = s.rollbackMgr.Activate(staged.Manifest.Version, s.cfg.MinStable)
				s.clearPendingTarget(staged.Manifest.Version)
			}
		}
	}

	if _, ok := s.rollbackMgr.PendingProbation(); ok {
		s.inProbation.Store(true)
	}

	childTreeCfg := supervisor.TreeConfig{
		Name:          "child-sup",
		Strategy:      supervisor.StrategyOneForOne,
		MaxRestarts:   s.cfg.MaxRestarts,
		ZeroRestarts:  s.cfg.MaxRestarts == 0,
		MaxWindow:     s.cfg.RestartWindow,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 2*time.Second,
		OnEvent:       s.onChildTreeEvent,
	}

	childSupSpec := supervisor.ChildSpec{
		ID:            "child-sup",
		Type:          supervisor.ChildTypeSupervisor,
		Restart:       supervisor.RestartPermanent,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 3*time.Second,
		Start: func(startCtx context.Context) (supervisor.ChildInstance, error) {
			// If ChildSup previously escalated while a candidate was in probation,
			// automatically roll back to LKG before booting the fresh ChildSup.
			if s.childEscalatedSinceProbation.Swap(false) {
				if prob, ok := s.rollbackMgr.PendingProbation(); ok {
					s.performRollback(prob.Version, "child supervisor exceeded restart intensity during probation")
				}
			}

			sub, err := supervisor.NewTree(childTreeCfg, s.procChild.ChildSpec())
			if err != nil {
				return nil, err
			}
			if err := sub.Start(startCtx); err != nil {
				// If a resumed probation candidate fails immediately on initial boot,
				// roll back to LKG/fallback and retry starting ChildSup once.
				if startCtx.Err() == nil {
					if prob, ok := s.rollbackMgr.PendingProbation(); ok {
						s.performRollback(prob.Version, "startup failed during probation: "+err.Error())
						subRetry, rerr := supervisor.NewTree(childTreeCfg, s.procChild.ChildSpec())
						if rerr != nil {
							return nil, rerr
						}
						if serr := subRetry.Start(startCtx); serr != nil {
							return nil, serr
						}
						s.childTreeRef.Store(subRetry)
						return subRetry, nil
					}
				}
				return nil, err
			}
			s.childTreeRef.Store(sub)
			return sub, nil
		},
	}

	specs := []supervisor.ChildSpec{childSupSpec}
	if s.puller != nil || s.hasPendingProbation() {
		specs = append(specs, supervisor.ChildSpec{
			ID:            "rollout-coordinator",
			Type:          supervisor.ChildTypeWorker,
			Restart:       supervisor.RestartPermanent,
			ShutdownGrace: 5 * time.Second,
			Run:           s.runRolloutCoordinator,
		})
	}
	if s.puller != nil {
		specs = append(specs, supervisor.ChildSpec{
			ID:            "release-puller",
			Type:          supervisor.ChildTypeWorker,
			Restart:       supervisor.RestartPermanent,
			ShutdownGrace: 5 * time.Second,
			Run: func(runCtx context.Context) error {
				err := s.puller.Run(runCtx)
				if errors.Is(err, context.Canceled) && runCtx.Err() != nil {
					return nil
				}
				return err
			},
		})
	}

	rootMaxRestarts := s.cfg.MaxRestarts * 2
	if rootMaxRestarts < 8 {
		rootMaxRestarts = 8
	}
	rootTree, err := supervisor.NewTree(supervisor.TreeConfig{
		Name:          "root-sup",
		Strategy:      supervisor.StrategyOneForOne,
		MaxRestarts:   rootMaxRestarts,
		MaxWindow:     s.cfg.RestartWindow,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 10*time.Second,
		OnEvent: func(ev supervisor.TreeEvent) {
			if ev.Err != nil {
				s.logf("[nectere-sup] root tree event child=%s action=%s err=%v", ev.ChildID, ev.Action, ev.Err)
			}
		},
	}, specs...)
	if err != nil {
		return err
	}
	s.rootTree = rootTree

	return rootTree.Run(ctx)
}

func (s *FleetSupervisor) onChildTreeEvent(ev supervisor.TreeEvent) {
	if ev.Err != nil {
		s.logf("[nectere-sup] child-sup event child=%s action=%s err=%v", ev.ChildID, ev.Action, ev.Err)
	}
	if ev.Action == "escalate" {
		s.childEscalatedSinceProbation.Store(true)
	}
	if ev.ChildID == "dag-runner" && (ev.Action == "exit" || ev.Action == "panic" || ev.Action == "escalate") {
		if s.inProbation.Load() {
			err := ev.Err
			if err == nil {
				err = errors.New("child exited during probation")
			}
			select {
			case s.probationExitCh <- err:
			default:
			}
		}
	}
}

func (s *FleetSupervisor) onVersionStaged(_ context.Context, staged release.StagedRelease) error {
	s.pendingMu.Lock()
	s.pendingTarget = &staged
	s.pendingMu.Unlock()
	s.logf("[nectere-sup] staged verified release %s (%s)", staged.Manifest.Version, staged.Platform)
	select {
	case s.rolloutWakeCh <- struct{}{}:
	default:
	}
	return nil
}

func (s *FleetSupervisor) peekPendingTarget() (*release.StagedRelease, bool) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.pendingTarget == nil {
		return nil, false
	}
	cp := *s.pendingTarget
	return &cp, true
}

func (s *FleetSupervisor) clearPendingTarget(version string) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.pendingTarget != nil && s.pendingTarget.Manifest.Version == version {
		s.pendingTarget = nil
	}
}

func (s *FleetSupervisor) hasPendingProbation() bool {
	_, ok := s.rollbackMgr.PendingProbation()
	return ok
}

func (s *FleetSupervisor) runRolloutCoordinator(ctx context.Context) error {
	if prob, ok := s.rollbackMgr.PendingProbation(); ok {
		if err := s.runProbation(ctx, prob.Version); err != nil && ctx.Err() != nil {
			return nil
		}
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		target, ok := s.peekPendingTarget()
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-s.rolloutWakeCh:
				continue
			}
		}

		ver := target.Manifest.Version
		if s.rollbackMgr.IsBadVersion(ver) || s.rollbackMgr.State().Current == ver {
			s.clearPendingTarget(ver)
			continue
		}

		if s.rolloutCtrl != nil {
			policy := target.Manifest.Rollout.Clone()
			policy.ApplyDefaults()
			if s.cfg.RolloutMode != "" && (s.cfg.RolloutModeExplicit || s.cfg.RolloutMode != release.RolloutModeGracefulThenRequeue) {
				policy.Mode = s.cfg.RolloutMode
			}
			if s.cfg.DrainTimeout > 0 {
				sec := int(s.cfg.DrainTimeout.Round(time.Second).Seconds())
				if sec <= 0 {
					sec = 1
				}
				policy.DrainTimeoutSec = sec
			}
			if err := s.rolloutCtrl.SetTarget(ver, policy); err != nil {
				s.logf("[nectere-sup] invalid rollout target %s: %v", ver, err)
				s.clearPendingTarget(ver)
				continue
			}
		}

		baselineRollbacks := s.rollbackMgr.State().RollbackCount
		if err := s.driveRolloutForTarget(ctx, ver, baselineRollbacks); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.logf("[nectere-sup] rollout target %s ended: %v", ver, err)
		}
		s.clearPendingTarget(ver)
	}
}

func (s *FleetSupervisor) driveRolloutForTarget(ctx context.Context, targetVer string, baselineRollbacks int) error {
	var drainingSince time.Time
	var drainSent bool

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Abort if a newer staged target superseded this one.
		if latest, ok := s.peekPendingTarget(); ok && latest.Manifest.Version != targetVer {
			return nil
		}
		if s.rollbackMgr.IsBadVersion(targetVer) || s.rollbackMgr.State().Current == targetVer {
			return nil
		}

		if s.rolloutCtrl == nil {
			return s.activateAndVerify(ctx, targetVer)
		}

		rmState := s.rollbackMgr.State()
		activeTasks, idleDur := s.queryLocalWorkload(ctx)
		var tags []string
		if s.cfg.CanaryTag {
			tags = append(tags, "canary")
		}
		deltaRollbacks := rmState.RollbackCount - baselineRollbacks
		if deltaRollbacks < 0 {
			deltaRollbacks = 0
		}
		local := release.LocalWorkState{
			HostLabel:      s.cfg.HostLabel,
			Role:           s.cfg.HostRole,
			Tags:           tags,
			CurrentVersion: rmState.Current,
			RollbackCount:  deltaRollbacks,
			ActiveTasks:    activeTasks,
			IdleDuration:   idleDur,
			DrainingSince:  drainingSince,
		}
		var fleet []release.PeerStatus
		if s.cfg.FleetPeersFunc != nil {
			if peers, perr := s.cfg.FleetPeersFunc(ctx); perr == nil {
				fleet = peers
			}
		}

		decision := s.rolloutCtrl.Evaluate(local, fleet)
		switch decision.Action {
		case release.ActionNoop:
			return nil
		case release.ActionFreeze:
			s.logf("[nectere-sup] rollout frozen for %s: %s", targetVer, decision.Reason)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-s.rolloutWakeCh:
				return nil
			}
		case release.ActionWaitQuorum, release.ActionWaitCohort, release.ActionDeferBusy:
			waitDur := defaultRolloutTickWait
			if decision.SoakRemaining > 0 && decision.SoakRemaining < waitDur {
				waitDur = decision.SoakRemaining
			}
			if waitDur < 25*time.Millisecond {
				waitDur = 25 * time.Millisecond
			}
			if err := sleepOrWake(ctx, waitDur, s.rolloutWakeCh); err != nil {
				return err
			}
		case release.ActionDrain:
			if drainingSince.IsZero() {
				drainingSince = time.Now().UTC()
			}
			if !drainSent {
				s.sendDrainHook(ctx)
				drainSent = true
			}
			if err := sleepOrWake(ctx, defaultRolloutTickWait, nil); err != nil {
				return err
			}
		case release.ActionWaitDrain:
			waitDur := defaultRolloutTickWait
			if decision.DrainRemaining > 0 && decision.DrainRemaining < waitDur {
				waitDur = decision.DrainRemaining
			}
			if waitDur < 25*time.Millisecond {
				waitDur = 25 * time.Millisecond
			}
			if err := sleepOrWake(ctx, waitDur, nil); err != nil {
				return err
			}
		case release.ActionRequeueAndSwap, release.ActionSwapNow:
			return s.activateAndVerify(ctx, targetVer)
		}
	}
}

func (s *FleetSupervisor) activateAndVerify(ctx context.Context, targetVer string) error {
	if s.rollbackMgr.IsBadVersion(targetVer) {
		return fmt.Errorf("version %s is quarantined", targetVer)
	}
	if err := s.rollbackMgr.Activate(targetVer, s.cfg.MinStable); err != nil {
		return err
	}

	s.drainProbationExitCh()
	s.inProbation.Store(true)

	s.logf("[nectere-sup] activated %s in probation (%s); restarting dag-runner", targetVer, s.cfg.MinStable)
	if err := s.restartChildSafe(ctx); err != nil {
		if ctx.Err() != nil {
			s.inProbation.Store(false)
			return ctx.Err()
		}
		reason := fmt.Sprintf("startup failed for %s: %v", targetVer, err)
		s.inProbation.Store(false)
		rolledTo := s.performRollback(targetVer, reason)
		_ = s.ensureRunningAfterRollback(ctx, rolledTo)
		return errors.New(reason)
	}

	return s.runProbation(ctx, targetVer)
}

func (s *FleetSupervisor) runProbation(ctx context.Context, ver string) error {
	defer s.inProbation.Store(false)

	gate := supervisor.NewHealthGate(supervisor.HealthGateConfig{
		StartupTimeout:  s.cfg.StartupTimeout,
		MinStableWindow: s.cfg.MinStable,
		ProbeTimeout:    s.cfg.HealthTimeout,
		RuntimeFile:     s.runtimeFilePath(),
		HealthPath:      supervisor.DefaultHealthPath,
	})
	res := gate.Evaluate(ctx, s.probationExitCh)
	if ctx.Err() != nil {
		// Supervisor shutting down: do not falsely quarantine candidate on SIGTERM/SIGINT.
		return ctx.Err()
	}
	if res.Passed {
		if err := s.rollbackMgr.PromoteCurrent(ver); err != nil {
			return err
		}
		if s.puller != nil {
			_ = s.puller.SetCurrentVersion(ver)
		}
		s.logf("[nectere-sup] promoted %s to LKG after stable probation (%d probes)", ver, res.ProbeSuccesses)
		return nil
	}

	reason := res.Reason
	if reason == "" && res.Err != nil {
		reason = res.Err.Error()
	}
	rolledTo := s.performRollback(ver, reason)
	_ = s.ensureRunningAfterRollback(ctx, rolledTo)
	return fmt.Errorf("probation failed for %s: %s", ver, reason)
}

func (s *FleetSupervisor) performRollback(badVer, reason string) string {
	rolledTo, err := s.rollbackMgr.Rollback(reason)
	if err != nil && !errors.Is(err, supervisor.ErrNoLKG) {
		s.logf("[nectere-sup] rollback error for %s: %v", badVer, err)
	} else if rolledTo != "" {
		s.logf("[nectere-sup] rolled back %s -> LKG %s (reason: %s)", badVer, rolledTo, reason)
	} else {
		s.logf("[nectere-sup] quarantined %s and reverted to fallback runner (reason: %s)", badVer, reason)
	}
	if s.puller != nil {
		_ = s.puller.MarkBadVersion(badVer, reason)
		if rolledTo != "" {
			_ = s.puller.SetCurrentVersion(rolledTo)
		}
	}
	return rolledTo
}

func (s *FleetSupervisor) ensureRunningAfterRollback(ctx context.Context, expectedVer string) error {
	want := expectedVer
	if want == "" {
		want = fallbackVersionMarker
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ct := s.waitForChildTree(ctx, 500*time.Millisecond)
		if ct != nil {
			snap := ct.Snapshot()
			if snap.Status == supervisor.TreeRunning && len(snap.Children) > 0 &&
				snap.Children[0].Status == supervisor.ChildRunning &&
				s.currentResolvedVersion() == want {
				return nil
			}
			err := ct.RestartChild(ctx, "dag-runner")
			if err == nil {
				return nil
			}
			if !errors.Is(err, supervisor.ErrTreeNotRunning) {
				return err
			}
		}
		if time.Now().After(deadline) {
			return errors.New("timed out restoring child-sup after rollback")
		}
		if err := sleepOrWake(ctx, 50*time.Millisecond, nil); err != nil {
			return err
		}
	}
}

func (s *FleetSupervisor) restartChildSafe(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Second)
	for {
		ct := s.waitForChildTree(ctx, 500*time.Millisecond)
		if ct != nil {
			err := ct.RestartChild(ctx, "dag-runner")
			if err == nil || !errors.Is(err, supervisor.ErrTreeNotRunning) {
				return err
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return errors.New("child-sup unavailable for restart")
		}
		if err := sleepOrWake(ctx, 50*time.Millisecond, nil); err != nil {
			return err
		}
	}
}

func (s *FleetSupervisor) waitForChildTree(ctx context.Context, timeout time.Duration) *supervisor.Tree {
	deadline := time.Now().Add(timeout)
	for {
		if ct := s.childTreeRef.Load(); ct != nil {
			return ct
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func (s *FleetSupervisor) drainProbationExitCh() {
	for {
		select {
		case <-s.probationExitCh:
		default:
			return
		}
	}
}

func (s *FleetSupervisor) resolveBinary(_ context.Context) (string, error) {
	fallback := s.discoverFallbackRunner()
	// Try canonical bin/dag-runner layout inside staged releases first, then root dag-runner,
	// and finally fallback runner.
	if p, err := s.rollbackMgr.ResolveBinary("bin/dag-runner", ""); err == nil {
		s.recordResolvedVersionFromPath(p)
		return p, nil
	}
	p, err := s.rollbackMgr.ResolveBinary("dag-runner", fallback)
	if err != nil {
		return "", err
	}
	s.recordResolvedVersionFromPath(p)
	return p, nil
}

func (s *FleetSupervisor) recordResolvedVersionFromPath(binPath string) {
	ver := fallbackVersionMarker
	versionsDir := s.rollbackMgr.VersionsDir() + string(filepath.Separator)
	if strings.HasPrefix(binPath, versionsDir) {
		rest := strings.TrimPrefix(binPath, versionsDir)
		if idx := strings.IndexByte(rest, filepath.Separator); idx > 0 {
			ver = rest[:idx]
		}
	}
	s.resolvedMu.Lock()
	s.lastResolvedVer = ver
	s.resolvedMu.Unlock()
}

func (s *FleetSupervisor) currentResolvedVersion() string {
	s.resolvedMu.Lock()
	defer s.resolvedMu.Unlock()
	return s.lastResolvedVer
}

func (s *FleetSupervisor) discoverFallbackRunner() string {
	var cands []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" {
			cands = append(cands, filepath.Clean(p))
		}
	}
	add(s.cfg.FallbackRunner)
	add(os.Getenv("NECTERE_DAG_RUNNER"))
	if s.cfg.PluginRoot != "" {
		add(filepath.Join(s.cfg.PluginRoot, "sidecars", "dag_runner", "dag-runner"))
		add(filepath.Join(s.cfg.PluginRoot, "bin", "dag-runner"))
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		exeDir := filepath.Dir(filepath.Clean(exe))
		add(filepath.Join(exeDir, "dag-runner"))
		add(filepath.Join(exeDir, "..", "sidecars", "dag_runner", "dag-runner"))
	}
	if binDir := strings.TrimSpace(os.Getenv("NECTERE_BIN_DIR")); binDir != "" {
		add(filepath.Join(binDir, "dag-runner"))
	}
	for _, c := range cands {
		if isRegularExecutable(c) {
			return c
		}
	}
	if found, err := exec.LookPath("dag-runner"); err == nil && isRegularExecutable(found) {
		return found
	}
	return ""
}

func (s *FleetSupervisor) runtimeFilePath() string {
	return filepath.Join(s.cfg.DataDir, "runtime.json")
}

func (s *FleetSupervisor) queryLocalWorkload(ctx context.Context) (activeTasks int, idleDuration time.Duration) {
	rt, err := supervisor.ReadRuntimeInfo(s.runtimeFilePath())
	if err != nil || rt.Port <= 0 {
		return 0, 0
	}
	probeCtx, cancel := context.WithTimeout(ctx, s.cfg.HealthTimeout)
	defer cancel()

	url := fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, supervisor.DefaultHealthPath)
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, url, nil)
	if err != nil {
		return 0, 0
	}
	if rt.Token != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
		req.Header.Set("Authorization", "Bearer "+rt.Token)
	}
	resp, err := httpLoopbackClient.Do(req)
	if err != nil {
		return 0, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return 0, 0
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return 0, 0
	}
	var payload struct {
		ActiveTasks  *int `json:"active_tasks"`
		ActiveRuns   int  `json:"active_runs"`
		ActiveSwarms int  `json:"active_swarms"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(body), &payload); err != nil {
		return 0, 0
	}
	if payload.ActiveTasks != nil {
		return *payload.ActiveTasks, 0
	}
	return payload.ActiveRuns + payload.ActiveSwarms, 0
}

func (s *FleetSupervisor) sendDrainHook(ctx context.Context) {
	rt, err := supervisor.ReadRuntimeInfo(s.runtimeFilePath())
	if err != nil || rt.Port <= 0 {
		return
	}
	timeout := s.cfg.DrainTimeout
	if timeout <= 0 {
		timeout = supervisor.DefaultProcDrainTimeout
	}
	drainCtx, cancel := context.WithTimeout(ctx, min(timeout, 5*time.Second))
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, supervisor.DefaultDrainPath)
	req, err := http.NewRequestWithContext(drainCtx, http.MethodPost, endpoint, nil)
	if err != nil {
		return
	}
	if rt.Token != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
		req.Header.Set("Authorization", "Bearer "+rt.Token)
	}
	resp, err := httpLoopbackClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
	_ = resp.Body.Close()
}

func (s *FleetSupervisor) buildChildEnv() []string {
	drainSec := int(s.cfg.DrainTimeout.Round(time.Second).Seconds())
	env := []string{
		"NECTERE_HOST=" + s.resolvedHost,
		"NECTERE_DATA_DIR=" + s.cfg.DataDir,
		"PLUGIN_DATA=" + s.cfg.DataDir,
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + s.cfg.DataDir,
		"NECTERE_RELEASES_DIR=" + s.cfg.ReleasesDir,
		"NECTERE_HOST_LABEL=" + s.cfg.HostLabel,
		"NECTERE_HOST_ROLE=" + s.cfg.HostRole,
		"NECTERE_ROLLOUT_MODE=" + s.cfg.RolloutMode,
		"NECTERE_DRAIN_TIMEOUT=" + s.cfg.DrainTimeout.String(),
		"NECTERE_DRAIN_TIMEOUT_SEC=" + strconv.Itoa(drainSec),
	}
	if s.cfg.PluginRoot != "" {
		env = append(env, "PLUGIN_ROOT="+s.cfg.PluginRoot)
	}
	env = append(env, s.cfg.ExtraChildEnv...)
	return env
}

func (s *FleetSupervisor) logf(format string, args ...any) {
	if s.cfg.Logger != nil {
		s.cfg.Logger(format, args...)
	}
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
