package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker/speculumattest"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/claude"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/codex"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/cursor"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/opencode"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/metricmemory"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"gopkg.in/yaml.v3"
)

type runnerOptions struct {
	Host             string
	Experiment       string
	ExperimentID     string
	Category         string
	CheckpointGroup  string
	Since            string
	SinceTime        time.Time
	Source           string
	SwarmsDir        string
	Experiments      string
	Model            string
	ABModel          string
	DataDir          string
	Top              int
	Disagreements    int
	Limit            int
	Daemon           bool
	SwarmGraphs      bool
	JevReport        bool
	JevReplay        bool
	JevExperiments   bool
	Mutations        bool
	MutationsSet     bool
	DisagreementsSet bool
	DryRun           bool
	JSON             bool
}

func (o runnerOptions) isOfflineJevMode() bool {
	return o.SwarmGraphs || o.JevReport || o.JevReplay || o.JevExperiments
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func parseRunnerFlags(args []string) (runnerOptions, bool, error) {
	if len(args) == 1 && (args[0] == "--version" || args[0] == "-version") {
		return runnerOptions{}, true, nil
	}
	opts := runnerOptions{
		Host:          harness.HostAuto,
		Top:           swarm.DefaultGraphLeaderboardTopN,
		Disagreements: 20,
		Source:        "all",
	}
	fs := flag.NewFlagSet("dag-runner", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.Host, "host", harness.HostAuto, "host runtime driver (auto|antigravity|codex|cursor|claude|opencode)")
	fs.BoolVar(&opts.Daemon, "daemon", false, "run in self-managed daemon mode")
	fs.BoolVar(&opts.SwarmGraphs, "swarm-graphs", false, "print aggregated swarm DAG graph & mutation metrics JSON and exit")
	fs.BoolVar(&opts.JevReport, "jev-report", false, "print Jev Beyond Decisions shadow scorecard JSON and exit")
	fs.BoolVar(&opts.JevReplay, "jev-replay", false, "replay historical swarms through Jev shadow hooks as JSON and exit")
	fs.BoolVar(&opts.JevExperiments, "jev-experiments", false, "print category-isolated Jev dynamic tapering experiment report JSON and exit")
	fs.IntVar(&opts.Top, "top", swarm.DefaultGraphLeaderboardTopN, "top-K swarms per graph leaderboard")
	fs.BoolVar(&opts.Mutations, "mutations", false, "include/highlight mid-flight DAG mutation telemetry")
	fs.StringVar(&opts.Experiment, "experiment", "", "optional experiment/hook ID filter")
	fs.StringVar(&opts.ExperimentID, "experiment-id", "", "optional experiment ID filter for --jev-experiments (alias for --experiment)")
	fs.StringVar(&opts.Category, "category", "", "optional taper experiment category filter (thinking_effort|model_tier)")
	fs.StringVar(&opts.CheckpointGroup, "checkpoint-group", "", "optional taper experiment checkpoint group filter")
	fs.StringVar(&opts.Since, "since", "", "optional RFC3339 lower-bound timestamp filter for --jev-experiments")
	fs.IntVar(&opts.Disagreements, "disagreements", 20, "maximum disagreement samples to include")
	fs.StringVar(&opts.Source, "source", "all", "evaluation source filter (all|live|replay)")
	fs.StringVar(&opts.SwarmsDir, "swarms-dir", "", "swarms directory override for --swarm-graphs / --jev-replay")
	fs.StringVar(&opts.Experiments, "experiments", "", "comma-separated Jev hook names for --jev-replay")
	fs.IntVar(&opts.Limit, "limit", 0, "maximum historical swarms to replay (0 = default 40)")
	fs.StringVar(&opts.Model, "model", "", "primary Beyond Decisions model override")
	fs.StringVar(&opts.ABModel, "ab-model", "", "A/B baseline model override")
	fs.BoolVar(&opts.DryRun, "dry-run", false, "run --jev-replay without remote RPCs or SQLite writes")
	fs.StringVar(&opts.DataDir, "data-dir", "", "override Nectere data directory")
	fs.BoolVar(&opts.JSON, "json", false, "output JSON (offline commands always output JSON)")
	if err := fs.Parse(args); err != nil {
		return opts, false, err
	}
	if fs.NArg() > 0 {
		return opts, false, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}
	modeCount := 0
	for _, enabled := range []bool{opts.SwarmGraphs, opts.JevReport, opts.JevReplay, opts.JevExperiments} {
		if enabled {
			modeCount++
		}
	}
	if modeCount > 1 {
		return opts, false, errors.New("--swarm-graphs, --jev-report, --jev-replay, and --jev-experiments are mutually exclusive")
	}
	opts.MutationsSet = flagWasSet(fs, "mutations")
	opts.DisagreementsSet = flagWasSet(fs, "disagreements")
	if opts.Top < 0 {
		return opts, false, errors.New("--top must be non-negative")
	}
	if opts.Disagreements < 0 {
		return opts, false, errors.New("--disagreements must be non-negative")
	}
	if opts.Limit < 0 {
		return opts, false, errors.New("--limit must be non-negative")
	}
	exp := strings.TrimSpace(opts.Experiment)
	expID := strings.TrimSpace(opts.ExperimentID)
	if exp != "" && expID != "" && exp != expID {
		return opts, false, fmt.Errorf("conflicting --experiment %q and --experiment-id %q", exp, expID)
	}
	if exp == "" {
		exp = expID
	}
	opts.Experiment = exp
	opts.ExperimentID = exp
	opts.Category = strings.ToLower(strings.TrimSpace(opts.Category))
	if opts.Category != "" && opts.Category != decisions.CategoryThinkingEffort && opts.Category != decisions.CategoryModelTier {
		return opts, false, fmt.Errorf("unsupported --category %q (want %s|%s)", opts.Category, decisions.CategoryThinkingEffort, decisions.CategoryModelTier)
	}
	opts.CheckpointGroup = strings.ToLower(strings.TrimSpace(opts.CheckpointGroup))
	opts.Since = strings.TrimSpace(opts.Since)
	if opts.Since != "" {
		parsedSince, parseErr := time.Parse(time.RFC3339Nano, opts.Since)
		if parseErr != nil {
			return opts, false, fmt.Errorf("invalid --since %q (want RFC3339 timestamp): %w", opts.Since, parseErr)
		}
		opts.SinceTime = parsedSince.UTC()
	}
	opts.Source = strings.ToLower(strings.TrimSpace(opts.Source))
	switch opts.Source {
	case "", "all":
		opts.Source = "all"
	case "live", "replay":
	default:
		return opts, false, fmt.Errorf("unsupported --source %q (want all|live|replay)", opts.Source)
	}
	norm := harness.NormalizeHost(opts.Host)
	switch norm {
	case harness.HostAuto, harness.HostAntigravity, harness.HostCodex, harness.HostCursor, harness.HostClaude, harness.HostOpenCode, harness.HostVertexMaaS, "agent-plugins":
		opts.Host = norm
		return opts, false, nil
	default:
		return opts, false, fmt.Errorf("unsupported --host %q (want auto|antigravity|codex|cursor|claude|opencode|vertex-maas)", opts.Host)
	}
}

func inferPluginRoot(host, exePath string) string {
	if strings.TrimSpace(host) == "" {
		host = harness.ResolveHost("")
	}
	for _, envKey := range activeconv.PluginRootEnvKeys(host) {
		if envRoot := strings.TrimSpace(os.Getenv(envKey)); envRoot != "" {
			return filepath.Clean(envRoot)
		}
	}
	if strings.TrimSpace(exePath) != "" {
		cur := filepath.Dir(filepath.Clean(exePath))
		for depth := 0; depth < 3; depth++ {
			for _, marker := range []string{
				"plugin.json",
				filepath.Join(".codex-plugin", "plugin.json"),
				filepath.Join("codex", "plugin.json"),
				filepath.Join(".cursor-plugin", "plugin.json"),
				filepath.Join("cursor", ".cursor-plugin", "plugin.json"),
				filepath.Join(".claude-plugin", "plugin.json"),
				filepath.Join("claude", ".claude-plugin", "plugin.json"),
				filepath.Join("opencode", "opencode.json"),
				"opencode.json",
				"agents",
			} {
				if _, err := os.Stat(filepath.Join(cur, marker)); err == nil {
					return cur
				}
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		// Fallback matching sidecars/dag_runner/dag-runner -> ../..
		return filepath.Clean(filepath.Join(filepath.Dir(exePath), "..", ".."))
	}
	return ""
}

func resolveRunnerPaths(host, exePath string) (pluginRoot, dataDir, pluginDataDir, agentsDir string) {
	resolvedHost := harness.ResolveHost(host)
	pluginRoot = inferPluginRoot(resolvedHost, exePath)

	pluginDataDir = strings.TrimSpace(os.Getenv("PLUGIN_DATA"))
	dataDir = strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR"))
	}
	if dataDir == "" {
		if pluginDataDir != "" {
			dataDir = pluginDataDir
		} else {
			switch resolvedHost {
			case harness.HostCodex:
				if codexHome := strings.TrimSpace(os.Getenv("CODEX_HOME")); codexHome != "" {
					dataDir = filepath.Join(filepath.Clean(codexHome), "plugin_data", "codex-nectere")
				} else {
					home, _ := os.UserHomeDir()
					dataDir = activeconv.DefaultCodexDataDir(home)
				}
			case harness.HostCursor:
				if cursorCfg := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cursorCfg != "" {
					dataDir = filepath.Join(filepath.Clean(cursorCfg), "plugin_data", "cursor-nectere")
				} else {
					home, _ := os.UserHomeDir()
					dataDir = activeconv.DefaultCursorDataDir(home)
				}
			case harness.HostClaude:
				if claudePluginData := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); claudePluginData != "" {
					dataDir = filepath.Clean(claudePluginData)
				} else if claudeCfg := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); claudeCfg != "" {
					dataDir = filepath.Join(filepath.Clean(claudeCfg), "plugin_data", "claude-nectere")
				} else {
					home, _ := os.UserHomeDir()
					dataDir = activeconv.DefaultClaudeDataDir(home)
				}
			case harness.HostOpenCode:
				if openCodeCfg := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); openCodeCfg != "" {
					dataDir = filepath.Join(filepath.Clean(openCodeCfg), "plugin_data", "opencode-nectere")
				} else {
					home, _ := os.UserHomeDir()
					dataDir = activeconv.DefaultOpenCodeDataDir(home)
				}
			default:
				home, _ := os.UserHomeDir()
				dataDir = activeconv.DefaultSidecarDataDir(home)
			}
		}
	}
	if pluginDataDir == "" {
		pluginDataDir = dataDir
	}

	if pluginRoot != "" {
		var hostAgents string
		switch resolvedHost {
		case harness.HostCodex:
			hostAgents = filepath.Join(pluginRoot, "codex", "agents")
		case harness.HostCursor:
			hostAgents = filepath.Join(pluginRoot, "cursor", "agents")
		case harness.HostClaude:
			hostAgents = filepath.Join(pluginRoot, "claude", "agents")
		case harness.HostOpenCode:
			hostAgents = filepath.Join(pluginRoot, "opencode", "agents")
		}
		if hostAgents != "" {
			if info, err := os.Stat(hostAgents); err == nil && info.IsDir() {
				agentsDir = hostAgents
			}
		}
		if agentsDir == "" {
			agentsDir = filepath.Join(pluginRoot, "agents")
		}
	}
	return pluginRoot, dataDir, pluginDataDir, agentsDir
}

func resolveApprovalPolicy(host string) string {
	switch host {
	case harness.HostCodex:
		return strings.TrimSpace(os.Getenv("NECTERE_CODEX_APPROVAL_POLICY"))
	case harness.HostCursor:
		return strings.TrimSpace(os.Getenv("NECTERE_CURSOR_APPROVAL_POLICY"))
	case harness.HostClaude:
		return strings.TrimSpace(os.Getenv("NECTERE_CLAUDE_APPROVAL_POLICY"))
	case harness.HostOpenCode:
		return strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_APPROVAL_POLICY"))
	default:
		return ""
	}
}

func buildDriverOptions(hmacKey string) map[string]any {
	opts := make(map[string]any, 7)
	if strings.TrimSpace(hmacKey) != "" {
		opts["hmac_key"] = hmacKey
	}
	if v := strings.TrimSpace(os.Getenv("NECTERE_CLAUDE_BIN")); v != "" {
		opts["claude_bin"] = v
	}
	if v := strings.TrimSpace(os.Getenv("NECTERE_CLAUDE_EFFORT")); v != "" {
		opts["claude_effort"] = v
	}
	if v := strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_BIN")); v != "" {
		opts["opencode_bin"] = v
	}
	if v := strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_TRANSPORT")); v != "" {
		opts["opencode_transport"] = v
	}
	openCodeURL := strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_URL"))
	if openCodeURL != "" {
		opts["opencode_url"] = openCodeURL
	}
	if openCodeAttach := strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_ATTACH")); openCodeAttach != "" {
		opts["opencode_attach"] = openCodeAttach
	} else if openCodeURL != "" {
		opts["opencode_attach"] = openCodeURL
	}
	return opts
}

func buildDriverConfig(host, pluginRoot, dataDir, pluginDataDir, agentsDir, mcpURL, token, hmacKey string, swarmMgrRef *atomic.Pointer[swarm.Manager]) harness.Config {
	cfg := harness.Config{
		Host:           host,
		PluginRoot:     pluginRoot,
		DataDir:        dataDir,
		PluginDataDir:  pluginDataDir,
		AgentsDir:      agentsDir,
		CursorBin:      strings.TrimSpace(os.Getenv("NECTERE_CURSOR_BIN")),
		ClaudeBin:      strings.TrimSpace(os.Getenv("NECTERE_CLAUDE_BIN")),
		OpenCodeBin:    strings.TrimSpace(os.Getenv("NECTERE_OPENCODE_BIN")),
		MCPURL:         mcpURL,
		ApprovalPolicy: resolveApprovalPolicy(host),
		Options:        buildDriverOptions(hmacKey),
		AgentPromptResolver: func(agentName string) string {
			var sm *swarm.Manager
			if swarmMgrRef != nil {
				sm = swarmMgrRef.Load()
			}
			return resolveAgentPrompt(sm, pluginRoot, agentsDir, agentName)
		},
		FariTaskTokenResolver: func(scope string) string {
			if swarmMgrRef == nil {
				return ""
			}
			if sm := swarmMgrRef.Load(); sm != nil {
				return sm.FariTaskToken(scope)
			}
			return ""
		},
		ExecTokenResolver: func(convID string) string {
			if swarmMgrRef == nil {
				return ""
			}
			sm := swarmMgrRef.Load()
			if sm == nil {
				return ""
			}
			return comlinkbridge.NewChildCoordinatorExecTokenResolver(sm, func(cid string) string {
				tok, _ := sm.LookupExecTokenByConv(cid)
				return tok
			})(convID)
		},
		TurnObserver: newDagRunnerTurnObserver(swarmMgrRef),
	}
	if host == harness.HostCodex || host == harness.HostClaude {
		// Spawned Codex threads use this bearer for sidecar MCP. Claude
		// conversations without a member exec token send it with a signed
		// X-Nectere-Conv-ID header. Antigravity reads its language-server CSRF
		// token from ANTIGRAVITY_CSRF_TOKEN.
		cfg.AuthToken = token
	}
	return cfg
}

func registerProfileHostAliases() {
	aliases := modelprofile.Active().HostAliases
	if len(aliases) == 0 {
		return
	}
	keys := make([]string, 0, len(aliases))
	for k := range aliases {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, alias := range keys {
		trimmedAlias := strings.TrimSpace(alias)
		canonical := strings.TrimSpace(aliases[alias])
		if trimmedAlias == "" || canonical == "" {
			continue
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[dag-runner] warning: skip invalid modelprofile host alias %q -> %q: %v", trimmedAlias, canonical, r)
				}
			}()
			harness.RegisterAlias(trimmedAlias, canonical)
		}()
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "--inspect-operations" {
		if len(os.Args) != 3 {
			log.Fatal("usage: dag-runner --inspect-operations DATA_DIR")
		}
		if err := inspectOperations(os.Args[2], os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "--state-compatibility" {
		if err := json.NewEncoder(os.Stdout).Encode(statebackend.WriterCapabilities()); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("dag-runner %s\n", activeconv.BinaryVersion)
		return
	}
	exePath, _ := os.Executable()
	loadedEnvPaths := make(map[string]struct{}, 4)

	// Load NECTERE_* defaults from nectere.env / hub.env BEFORE
	// registerProfileHostAliases() and configureMemoryLimit() so
	// NECTERE_MODEL_PROFILE_FILE and NECTERE_MEM_LIMIT take effect before
	// modelprofile.Active() latches.
	preHost := peekHostFlag(os.Args[1:])
	_, initDataDir, initPluginDataDir, _ := resolveRunnerPaths(preHost, exePath)
	loadUnseenNectereEnvFiles(initPluginDataDir, initDataDir, loadedEnvPaths)
	// If initial nectere.env / hub.env set NECTERE_DATA_DIR or NECTERE_HOST
	// (e.g., selecting Codex), check newly discovered env paths before
	// modelprofile.Active() latches.
	_, preAliasDataDir, preAliasPluginDataDir, _ := resolveRunnerPaths(preHost, exePath)
	if filepath.Clean(preAliasDataDir) != filepath.Clean(initDataDir) || filepath.Clean(preAliasPluginDataDir) != filepath.Clean(initPluginDataDir) {
		loadUnseenNectereEnvFiles(preAliasPluginDataDir, preAliasDataDir, loadedEnvPaths)
	}

	registerProfileHostAliases()
	opts, showVersion, err := parseRunnerFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("invalid arguments: %v", err)
	}
	if showVersion {
		fmt.Printf("dag-runner %s\n", activeconv.BinaryVersion)
		return
	}
	if opts.isOfflineJevMode() {
		if err := runOfflineJevCLI(context.Background(), opts, exePath, os.Stdout); err != nil {
			log.Fatalf("%v", err)
		}
		return
	}

	pluginRoot, dataDir, pluginDataDir, agentsDir := resolveRunnerPaths(opts.Host, exePath)
	// Re-load newly discovered nectere.env paths if the resolved host (e.g.,
	// Codex via flag or modelprofile host alias) changed dataDir/pluginDataDir.
	if filepath.Clean(dataDir) != filepath.Clean(preAliasDataDir) || filepath.Clean(pluginDataDir) != filepath.Clean(preAliasPluginDataDir) {
		if loadUnseenNectereEnvFiles(pluginDataDir, dataDir, loadedEnvPaths) {
			pluginRoot, dataDir, pluginDataDir, agentsDir = resolveRunnerPaths(opts.Host, exePath)
		}
	}

	configureMemoryLimit()
	_, _ = reloadCogitoRuntime("", "")
	bootStart := time.Now()

	portStr := os.Getenv("ANTIGRAVITY_SIDECAR_WEB_PORT")
	if portStr == "" {
		portStr = "0"
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		log.Fatalf("invalid ANTIGRAVITY_SIDECAR_WEB_PORT %q: %v", portStr, err)
	}

	token := os.Getenv("ANTIGRAVITY_SIDECAR_UI_TOKEN")
	if token == "" {
		var b [16]byte
		_, _ = rand.Read(b[:])
		token = hex.EncodeToString(b[:])
	}

	if err := comlinkbridge.PreflightFederationState(context.Background(), dataDir, true); err != nil {
		log.Fatalf("sidecar data compatibility: %v", err)
	}
	if cfgErrs := comlinkbridge.NodeConfigErrors(); len(cfgErrs) > 0 {
		log.Fatalf("[dag-runner] invalid node scheduling config: %v", errors.Join(cfgErrs...))
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		log.Fatalf("create dataDir %q: %v", dataDir, err)
	}
	if err := os.MkdirAll(pluginDataDir, 0o700); err != nil {
		log.Fatalf("create pluginDataDir %q: %v", pluginDataDir, err)
	}
	host := harness.ResolveHost(opts.Host)

	// Load or create persisted 0600 HMAC key so binary restarts never invalidate
	// in-flight PreToolUse caller signatures.
	hmacKey, err := mcp.LoadOrCreateHMACKey(dataDir)
	if err != nil {
		log.Printf("[dag-runner] warning: load/create hmac key failed: %v (falling back to bearer token)", err)
		hmacKey = token
	}

	// Rotate previous runtime token into a 60s grace window across sidecar restarts.
	now := time.Now().UTC()
	prevRT := readPreviousRuntime(pluginDataDir, dataDir)
	prevToken, prevExpiresAt := mcp.RotateRuntimeTokens(prevRT, token, now)
	restarted := prevRT != nil && prevRT.PID > 0

	// Bind strictly to 127.0.0.1 loopback early so MCPURL is known before opening
	// the host driver.
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		log.Fatalf("listen 127.0.0.1:%d: %v", port, err)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port
	mcpURL := fmt.Sprintf("http://127.0.0.1:%d/mcp", actualPort)

	var swarmMgrRef atomic.Pointer[swarm.Manager]
	driverHost := resolveAgentPluginsWorkerHost(host)
	driverCfg := buildDriverConfig(driverHost, pluginRoot, dataDir, pluginDataDir, agentsDir, mcpURL, token, hmacKey, &swarmMgrRef)
	drvCtx, drvCancel := context.WithTimeout(context.Background(), 10*time.Second)
	drv := openRuntimeDriver(drvCtx, driverCfg)
	drvCancel()
	if drvMeta := drv.DriverMeta(); host != "agent-plugins" && strings.TrimSpace(drvMeta.Name) != "" {
		host = drvMeta.Name
	}
	driverWiring := inspectDagRunnerDriverWiring(host, driverHost, drv, driverCfg.TurnObserver != nil)

	wakeHub, wrappedLS, executionLS := prepareInteractiveWakeClients(drv)
	closeEarly := func() {
		wakeHub.Close()
		_ = drv.Close()
	}
	mgr, err := engine.NewManager(executionLS, dataDir)
	if err != nil {
		closeEarly()
		log.Fatalf("init DAG manager: %v", err)
	}
	hostLabel := comlinkbridge.DefaultHostLabel()
	turnloopCfg, tlCfgErr := loadDagRunnerTurnLoopConfig(dataDir, pluginDataDir, driverWiring.HostKind, hostLabel, os.Getenv)
	if tlCfgErr != nil {
		closeEarly()
		log.Fatalf("[dag-runner] invalid turnloop configuration: %v", tlCfgErr)
	}
	applyDagRunnerDriverWiring(&turnloopCfg, driverWiring)
	brokerPrivKey, keyErr := loadDagRunnerBrokerKey(dataDir)
	if keyErr != nil {
		log.Printf("[dag-runner] warning: preload buildbroker signing key failed: %v", keyErr)
	} else {
		if strings.TrimSpace(turnloopCfg.BrokerConfig.RunnerID) == "" {
			turnloopCfg.BrokerConfig.RunnerID = hostLabel
		}
		if len(turnloopCfg.BrokerConfig.SigningKey) == 0 {
			turnloopCfg.BrokerConfig.SigningKey = brokerPrivKey
		}
		if strings.TrimSpace(turnloopCfg.BrokerConfig.Identity.OperatorID) == "" {
			turnloopCfg.BrokerConfig.Identity = buildbroker.ProvenanceIdentity{
				OperatorID: hostLabel,
				HostID:     hostLabel,
			}
		}
		if turnloopCfg.BrokerConfig.AttestOnRun == nil {
			turnloopCfg.BrokerConfig.AttestOnRun = speculumattest.AttestReceipt
		}
	}

	vaultKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		closeEarly()
		log.Fatalf("load/create vault key: %v", err)
	}
	backendMode := strings.ToLower(strings.TrimSpace(os.Getenv(swarm.EnvStoreBackend)))
	if backendMode == "" {
		backendMode = swarm.StoreBackendSQLite
	}
	storeBackend, err := swarm.DefaultStoreBackendFromEnv(filepath.Join(dataDir, "swarms"), vaultKey)
	if err != nil {
		closeEarly()
		log.Fatalf("init store backend (%s=%q): %v", swarm.EnvStoreBackend, backendMode, err)
	}

	swarmMgr, err := swarm.NewManager(executionLS, dataDir, pluginDataDir, storeBackend)
	if err != nil {
		closeEarly()
		log.Fatalf("init Nexum swarm manager: %v", err)
	}
	swarmMgr.RetireChildCreation()
	if regErr := swarmMgr.LoadAgentRegistry(pluginRoot); regErr != nil {
		log.Printf("[dag-runner] warning: load agent registry from %q failed: %v", pluginRoot, regErr)
	}
	swarmMgrRef.Store(swarmMgr)
	wirePlacementPolicyProvider(swarmMgr, dataDir)
	wireRemoteAttachmentStore(swarmMgr, dataDir)
	impactRec := impact.New(time.Now().UTC())
	swarmMgr.SetImpactRecorder(impactRec)
	wtMgr := worktree.NewManager(filepath.Join(pluginDataDir, "worktrees"))
	bootHygieneCtx, bootHygieneCancel := context.WithTimeout(context.Background(), 10*time.Second)
	runDaemonBootHygiene(bootHygieneCtx, dataDir, pluginDataDir, wtMgr, swarmMgr, comlinkbridge.DefaultStaleChunkDirMaxAge, 24*time.Hour)
	bootHygieneCancel()
	wtHygieneCtx, wtHygieneCancel := context.WithTimeout(context.Background(), 5*time.Second)
	runWorktreeHygienePass(wtHygieneCtx, pluginDataDir, wtMgr, swarmMgr, "daemon_boot")
	wtHygieneCancel()

	lc := newComlinkLifecycle()
	defer lc.cancel()
	swarmMgr.SetFederationLifecycleStatusProvider(lc.status)
	refSweepCtx, refSweepCancel := context.WithCancel(context.Background())
	defer refSweepCancel()
	startPeriodicGitRefSweep(refSweepCtx, swarmMgr, 6*time.Hour, 24*time.Hour)
	startPeriodicWorktreeHygiene(refSweepCtx, pluginDataDir, wtMgr, swarmMgr, 60*time.Minute)

	var (
		turnloopStack *turnloopbootstrap.Stack
		broker        *buildbroker.Broker
		brokerErr     error
	)
	if turnloopCfg.Active() {
		tlCtx, tlCancel := context.WithTimeout(context.Background(), 180*time.Second)
		var tlReport turnloopbootstrap.StartReport
		turnloopStack, tlReport, err = startDagRunnerTurnLoop(tlCtx, swarmMgr, dataDir, turnloopCfg, newModeAHostCapacityProvider(dataDir, lc))
		tlCancel()
		if err != nil {
			swarmMgr.Close()
			_ = wtMgr.Close()
			closeEarly()
			log.Fatalf("[dag-runner] turnloop bootstrap failed closed: %v", err)
		}
		if turnloopStack.ManagedComputeEnrolled() {
			broker = turnloopStack.Broker()
			log.Printf("[dag-runner] turnloop enabled mode=managed_compute pool=%s inc=%s epoch=%d phase=%s enforcement=%s runtime=%s driver_hooks=%v cpu_milli=%d mem_mib=%d socket=%q",
				tlReport.PoolID, tlReport.PoolIncarnation, tlReport.OwnerEpoch, tlReport.Phase,
				tlReport.EnforcementMode, tlReport.HostRuntime, tlReport.DriverHooksWired,
				tlReport.Envelope.Effective.CPUMilli, tlReport.Envelope.Effective.MemoryMiB, tlReport.SocketPath)
		} else {
			if turnloopCfg.DefaultConfinementNote != "" {
				log.Printf("[dag-runner] turnloop enabled mode=reasoning_only runtime=%s driver_hooks=%v managed_compute=false reason=%q",
					tlReport.HostRuntime, tlReport.DriverHooksWired, turnloopCfg.DefaultConfinementNote)
			} else {
				log.Printf("[dag-runner] turnloop enabled mode=reasoning_only runtime=%s driver_hooks=%v managed_compute=false",
					tlReport.HostRuntime, tlReport.DriverHooksWired)
			}
		}
	}
	if broker == nil {
		broker, brokerErr = initBuildBrokerWithKey(dataDir, brokerPrivKey, newModeAHostCapacityProvider(dataDir, lc), swarmMgr)
		if brokerErr != nil {
			log.Printf("[dag-runner] warning: init Phase 0B buildbroker failed: %v (nex_verify_run / /api/verify/run disabled)", brokerErr)
		}
	}
	var cbFedRef atomic.Pointer[comlinkbridge.FederationBridge]
	var fabricaOwner comlinkbridge.FabricaComputeOwner
	isolationDomain := host
	if turnloopStack != nil && turnloopStack.ManagedComputeEnrolled() {
		if coord := turnloopStack.Coordinator(); coord != nil {
			if commonsSvc := coord.Owner(); commonsSvc != nil {
				fabricaOwner = commonsSvc
				mgr.SetPoolOwner(commonsSvc)
				if turnloopCfg.Clock != nil {
					mgr.SetPoolClock(turnloopCfg.Clock)
				} else {
					mgr.SetPoolClock(commons.NewSystemClock())
				}
				if stateDir := filepath.Dir(turnloopCfg.CommonsDBPath); stateDir != "" && stateDir != "." {
					mgr.SetPoolStateDirs(stateDir)
				}
			}
		}
		if em := strings.TrimSpace(string(turnloopStack.StartReport().EnforcementMode)); em != "" {
			isolationDomain = em
		}
	}
	if broker != nil && len(brokerPrivKey) == ed25519.PrivateKeySize {
		swarmMgr.SetSpeculumQuorumHostResolver(newDagRunnerSpeculumQuorumHostResolver(
			swarmMgr, &cbFedRef, broker, brokerPrivKey, hostLabel, isolationDomain,
		))
	}
	startHostHygiene(refSweepCtx, pluginDataDir, dataDir, broker, 60*time.Minute)
	jevRunner := wireJevShadowRunner(dataDir, swarmMgr, mgr)
	wireRuntimePolicies(swarmMgr, dataDir)
	policyRt := wirePolicyRuntime(refSweepCtx, dataDir, swarmMgr, jevRunner)

	metricsHistory := metricmemory.Start(dataDir, metricmemory.Roots{
		Read: swarm.ReadMetricRoot,
		Walk: swarm.WalkMetricRoots,
	})
	if metricsHistory != nil {
		swarmMgr.SetMetricNotify(metricsHistory.Notify)
	}
	var histSvc *comlinkbridge.RunHistoryService
	var closeOnce sync.Once
	shutdownSwarms := func(reason string) {
		closeOnce.Do(func() {
			t0 := time.Now()
			refSweepCancel()
			if histSvc != nil {
				histSvc.AttachBridge(nil)
			}
			policyRt.attachBridge(nil)
			lc.markClosedBeforeStart()
			lc.shutdownWith(func() {
				if turnloopStack != nil {
					closeDagRunnerTurnLoop(turnloopStack, 5*time.Second)
				}
				if broker != nil && (turnloopStack == nil || turnloopStack.Broker() != broker) {
					_ = broker.Close()
				}
				if wtMgr != nil {
					_ = wtMgr.Close()
				}
				if swarmMgr != nil {
					swarmMgr.SetSpeculumQuorumHostResolver(nil)
					swarmMgr.SetRemoteControlBridge(nil)
					swarmMgr.SetRemoteDecisionEvaluator(nil)
					swarmMgr.SetRemoteMidTaskTaperFunc(nil)
					swarmMgr.FlushDirty()
					swarmMgr.Close()
				}
				cbFedRef.Store(nil)
				clearSwarmAndEngineRunners(swarmMgr, mgr)
				if err := drv.Close(); err != nil {
					log.Printf("[dag-runner] warning: driver close failed: %v", err)
				}
			})
			metricsHistory.Close()
			closeJevShadowRunner(jevRunner)
			policyRt.close()
			if histSvc != nil {
				if err := histSvc.Close(); err != nil {
					log.Printf("[dag-runner] warning: shared run history close failed: %v", err)
				}
			}
			log.Printf("[dag-runner] swarm_shutdown reason=%s flush_close_ms=%d", reason, time.Since(t0).Milliseconds())
		})
	}
	defer shutdownSwarms("exit")
	mgr.SetSwarmManager(swarmMgr)

	var execIssuer *execauth.Issuer
	if iss, iErr := execauth.NewIssuer(hmacKey); iErr == nil {
		if prevToken != "" && !prevExpiresAt.IsZero() {
			iss.SetPreviousKey(prevToken, prevExpiresAt)
		}
		execIssuer = iss
		swarmMgr.SetExecAuthIssuer(execIssuer)
	} else {
		log.Printf("[dag-runner] warning: init NC-2 execauth issuer failed: %v", iErr)
	}

	mcpExec := &mcp.Executor{
		Swarms:                 swarmMgr,
		BuildBroker:            broker,
		LS:                     wrappedLS,
		DataDir:                dataDir,
		Host:                   host,
		DashboardBaseURL:       fmt.Sprintf("http://127.0.0.1:%d", actualPort),
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		ExecAuth:               execIssuer,
		ComputeConfigPath:      strings.TrimSpace(os.Getenv(exchange.ConfigEnv)),
		ComputeClient:          exchangeComputeClient{},
	}

	sup, supInProcess, reviewPortPrincipals, supErr := newDagRunnerSupervisor(pluginDataDir, token)
	if supErr != nil {
		log.Fatalf("[dag-runner] supervisor auth init failed: %v", supErr)
	}

	srv := server.New(server.Config{
		PluginRoot:                  pluginRoot,
		DataDir:                     dataDir,
		Token:                       token,
		HMACKey:                     hmacKey,
		PreviousToken:               prevToken,
		PreviousTokenExpiresAt:      prevExpiresAt,
		LS:                          wrappedLS,
		InteractiveWakes:            wakeHub,
		Manager:                     mgr,
		Swarms:                      swarmMgr,
		MCP:                         mcpExec,
		Jev:                         jevRunner,
		Events:                      policyRt.store,
		EventSink:                   policyRt.sink,
		Optimizer:                   policyRt.opt,
		ComlinkReconnect:            lc.triggerReconnect,
		ComlinkStatus:               lc.status,
		Supervisor:                  sup,
		HostLabel:                   hostLabel,
		HostKind:                    host,
		ReviewPortAllowedPrincipals: reviewPortPrincipals,
	})
	defer srv.Close()
	wireDagRunnerTurnLoopServer(turnloopStack, srv)
	if metricsHistory != nil {
		srv.SetMetricsHistory(metricsHistory.Query)
	}
	if rec := swarmMgr.Impact(); rec != nil {
		srv.SetImpactRecorder(rec)
	}
	if broker != nil {
		srv.SetBuildBroker(broker)
		swarmMgr.SetBuildBroker(broker)
		defer swarmMgr.SetBuildBroker(nil)
	}
	srv.SetWorktreeManager(wtMgr)

	_ = swarmMgr.SetSidecarURL(fmt.Sprintf("http://127.0.0.1:%d", actualPort))

	var eventumRec *eventumReviewReconciler
	if supInProcess && !eventumReconcilerDisabled() {
		rec, recErr := startEventumReviewReconciler(eventumReviewConfig{
			DataDir:     dataDir,
			BaseURL:     fmt.Sprintf("http://127.0.0.1:%d", actualPort),
			BearerToken: token,
			SwarmMgr:    swarmMgr,
		})
		if recErr != nil {
			log.Printf("[dag-runner] warning: eventum reviewwatch reconciler unavailable: %v", recErr)
		} else {
			eventumRec = rec
		}
	}
	var eventumProvRec *eventumProvenanceReconciler
	if !eventumReconcilerDisabled() {
		pRec, pErr := startEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir:     dataDir,
			SwarmMgr:    swarmMgr,
			BuildBroker: broker,
		})
		if pErr != nil {
			log.Printf("[dag-runner] warning: eventum provenance reconciler unavailable: %v", pErr)
		} else {
			eventumProvRec = pRec
		}
	}

	if err := swarmMgr.EnableExecutableRuntime(pluginRoot); err != nil {
		log.Fatalf("[dag-runner] executable process runtime unavailable: %v", err)
	}

	rt := mcp.RuntimeInfo{
		Port:                   actualPort,
		Token:                  token,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		Host:                   host,
		PID:                    os.Getpid(),
		PIDNamespaced:          os.Getpid() <= 2,
		StartedAt:              now,
	}
	// SECURITY: the daemon HMAC key is deliberately NOT written to runtime.json.
	// runtime.json lives in the plugin data directory, which every spawned
	// worker can read, and the sidecar token in the same file is already a
	// bearer credential handed to every worker. Publishing the HMAC key there
	// would let any worker sign requests as another member. The key lives in
	// the separate 0600 file <data_dir>/hmac.key.
	rtBytes, err := json.MarshalIndent(rt, "", "  ")
	if err != nil {
		log.Fatalf("marshal runtime.json: %v", err)
	}
	writeRuntimeFile(filepath.Join(pluginDataDir, "runtime.json"), rtBytes)
	if sup != nil && actualPort > 0 {
		if uErr := sup.WriteURL(fmt.Sprintf("http://127.0.0.1:%d", actualPort)); uErr != nil {
			log.Printf("[dag-runner] warning: write supervisor.url: %v", uErr)
		}
	}
	if filepath.Clean(pluginDataDir) != filepath.Clean(dataDir) {
		writeRuntimeFile(filepath.Join(dataDir, "runtime.json"), rtBytes)
	}

	// Pre-warm 3072-bit Paillier keys and boot Comlink asynchronously AFTER
	// net.Listen / SetSidecarURL / writeRuntimeFile so the sidecar serves HTTP immediately
	// while keeping Comlink fail-closed until connected.
	go swarm.WarmPaillierKeyPool()
	cbCfg, cbEnabled := comlinkbridge.ConfigFromEnv()
	histSvc = initSharedRunHistory(dataDir, hostLabel, host, swarmMgr, srv, cbCfg, cbEnabled)
	lc.startAsync(cbEnabled, cbCfg, swarmMgr, comlinkbridge.Start, func(cb *comlinkbridge.Bridge) {
		wireComlinkBridgeHandlers(cb, swarmMgr, mcpExec, jevRunner)
		if cb.Federation != nil {
			cbFedRef.Store(cb.Federation)
			cb.Federation.SetSpeculumExecHandler(newDagRunnerSpeculumExecHandler(
				swarmMgr, broker, brokerPrivKey, hostLabel, isolationDomain,
			))
		}
		if histSvc != nil {
			histSvc.AttachBridge(cb)
		}
		policyRt.attachBridge(cb)
		maybeStartDagRunnerExchangeServe(lc, cb, os.Getenv(exchange.ConfigEnv), turnloopStack, nil)
		cb.SetFabricaComputeOwner(fabricaOwner)
	})

	httpSrv := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Watch binary mtime/size and optional .runtime_version file so local rebuilds
	// and decoupled BinFS/release promotions trigger a graceful WAL drain & restart.
	stopWatcher := make(chan struct{})
	var stopWatcherOnce sync.Once
	closeWatcher := func() { stopWatcherOnce.Do(func() { close(stopWatcher) }) }
	var shutdownOnce sync.Once
	shutdownDone := make(chan struct{})
	initiateShutdown := func(reason string, timeout time.Duration) {
		shutdownOnce.Do(func() {
			defer close(shutdownDone)
			runWithShutdownWatchdog(reason, shutdownWatchdogConfig{
				HardDeadline: resolveShutdownHardDeadline(timeout),
			}, func() {
				closeWatcher()
				if eventumRec != nil {
					eventumRec.Stop()
				}
				if eventumProvRec != nil {
					eventumProvRec.Stop()
				}
				srv.Close()
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				if err := mgr.Shutdown(ctx); err != nil {
					log.Printf("[dag-runner] DAG shutdown: %v", err)
				}
				_ = httpSrv.Shutdown(ctx)
				shutdownSwarms(reason)
			})
		})
	}
	runtimeVersionPath := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_VERSION_FILE"))
	if runtimeVersionPath == "" && pluginRoot != "" {
		runtimeVersionPath = filepath.Join(pluginRoot, ".runtime_version")
	}
	go watchSelfBinary(stopWatcher, runtimeVersionPath, func() { initiateShutdown("binary_reload", 3*time.Second) })

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case sig := <-sigCh:
			log.Printf("[dag-runner] shutdown_signal signal=%s", sig.String())
			initiateShutdown("signal:"+sig.String(), 5*time.Second)
		case <-shutdownDone:
		}
	}()

	hupCh := make(chan os.Signal, 4)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)
	go runComlinkSIGHUPWatcher(hupCh, shutdownDone, lc.triggerReconnect,
		comlinkbridge.InvalidateNodeLabelsCache,
		func() {
			_, _ = reloadCogitoRuntime("", "")
		},
		func() {
			wireRuntimePolicies(swarmMgr, dataDir)
		},
		func() {
			if head, changed, err := swarmMgr.ReloadObligations(); err != nil {
				log.Printf("[dag-runner] sighup_obligations_reload_failed err=%v (keeping previous snapshot)", err)
			} else if changed {
				log.Printf("[dag-runner] sighup_obligations_reloaded head=%s", head)
			}
		},
		dagRunnerSupervisorSIGHUPCallback(sup, token),
	)

	bootMS := time.Since(bootStart).Milliseconds()
	prevPID := 0
	if prevRT != nil {
		prevPID = prevRT.PID
	}
	counts := swarmMgr.SwarmCounts()
	sqliteLayout := "n/a"
	if backendMode == swarm.StoreBackendSQLite {
		sqliteLayout = swarm.SQLiteLayoutFromEnv()
	}
	if restarted {
		rec := swarmMgr.ReconcileRestartedSwarms()
		if rec.Swarms > 0 {
			log.Printf("[dag-runner] restart_recovery swarms=%d local_members=%d coordinators=%d", rec.Swarms, rec.LocalMembers, rec.Coordinators)
		}
		if turnloopStack != nil {
			recCtx, recCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if tlRec, rErr := turnloopStack.Recover(recCtx); rErr != nil {
				log.Printf("[dag-runner] turnloop_restart_recovery warning err=%v phase=%s", rErr, tlRec.Admission.Phase)
			} else {
				log.Printf("[dag-runner] turnloop_restart_recovery epoch=%d phase=%s outbox_reconciled=%d", tlRec.Admission.OwnerEpoch, tlRec.Admission.Phase, tlRec.Outbox.DecisionsReconciled)
			}
			recCancel()
		}
	}
	if wokenSlots := swarmMgr.ReconcilePendingReviewSlotWakes(); wokenSlots > 0 {
		log.Printf("[dag-runner] review_slot_wake_recovery delivered=%d", wokenSlots)
	}
	log.Printf("[dag-runner] listening on http://127.0.0.1:%d host=%s daemon=%v boot_ms=%d backend=%s sqlite_layout=%s restarted=%v prev_pid=%d token_rotated=%v active_swarms=%d total_swarms=%d (plugin=%s data=%s plugin_data=%s)",
		actualPort, host, opts.Daemon, bootMS, backendMode, sqliteLayout, restarted, prevPID, prevToken != "", counts.Active, counts.Total, pluginRoot, dataDir, pluginDataDir)
	if err := httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
		initiateShutdown("serve_error", 5*time.Second)
		log.Fatalf("serve failed: %v", err)
	}
	initiateShutdown("server_closed", 5*time.Second)
	<-shutdownDone
}

func runComlinkSIGHUPWatcher(hupCh <-chan os.Signal, shutdownDone <-chan struct{}, trigger func() swarm.FederationLifecycleStatus, onHUP ...func()) {
	for {
		select {
		case <-hupCh:
			for _, fn := range onHUP {
				if fn != nil {
					fn()
				}
			}
			if trigger != nil {
				st := trigger()
				log.Printf("[dag-runner] sighup_comlink_reconnect configured=%v state=%s", st.Configured, st.State)
			}
		case <-shutdownDone:
			return
		}
	}
}

func resolveAgentPluginsWorkerHost(host string) string {
	if host != "agent-plugins" {
		return host
	}
	if configured := strings.TrimSpace(os.Getenv("NECTERE_WORKER_HOST")); configured != "" && !strings.EqualFold(configured, harness.HostAuto) {
		return harness.NormalizeHost(configured)
	}
	if prev, hadPrev := os.LookupEnv(harness.EnvHost); hadPrev && harness.NormalizeHost(prev) == "agent-plugins" {
		_ = os.Unsetenv(harness.EnvHost)
		defer func() {
			_ = os.Setenv(harness.EnvHost, prev)
		}()
	}
	return harness.ResolveHost(harness.HostAuto)
}

func openRuntimeDriver(ctx context.Context, cfg harness.Config) harness.Driver {
	drv, err := harness.Open(ctx, cfg)
	if err == nil && drv != nil {
		return drv
	}
	resolvedHost := harness.ResolveHost(cfg.Host)
	log.Printf("[dag-runner] warning: open %s driver failed (%v); starting in degraded offline mode", resolvedHost, err)
	return newOfflineDriver(resolvedHost)
}

// Unconfigured Antigravity supports local swarm membership with offline IDs.
// The HTTP server still uses the driver for metadata and file-backed transcripts.
func executionClient(drv harness.Driver) lsclient.API {
	if ag, ok := drv.(*antigravity.Driver); ok && ag.Client() == nil {
		return nil
	}
	return drv
}

// prepareInteractiveWakeClients creates one interactive wake hub before manager
// construction, checks offline Antigravity on the raw driver first so a nil
// execution client stays nil, and shares the decorated client across server,
// MCP, engine, and swarm managers.
func prepareInteractiveWakeClients(drv harness.Driver) (*server.InteractiveWakeHub, lsclient.API, lsclient.API) {
	wakeHub := server.NewInteractiveWakeHub()
	rawExecLS := executionClient(drv)
	sharedLS := wakeHub.WrapLS(drv)
	var execLS lsclient.API
	if rawExecLS != nil {
		execLS = sharedLS
	}
	return wakeHub, sharedLS, execLS
}

func resolveAgentPrompt(sm *swarm.Manager, pluginRoot, agentsDir, agentName string) string {
	name := strings.TrimSpace(agentName)
	if name == "" || name == "default" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return ""
	}
	if sm != nil {
		if reg := sm.AgentRegistry(); reg != nil {
			if desc, ok := reg.Get(name); ok {
				if kt := strings.TrimSpace(desc.KickoffTemplate); kt != "" {
					return kt
				}
			}
		}
	}
	// If a Codex agent TOML exists under agentsDir, return empty string so
	// internal/harness/codex reads its developer_instructions directly;
	// if a portable markdown subagent exists under agentsDir, use its body directly;
	// otherwise fall back to AgentRegistry config.yaml / portable agent.md.
	if agentsDir != "" {
		if info, err := os.Stat(filepath.Join(agentsDir, name+".toml")); err == nil && !info.IsDir() {
			return ""
		}
		if prompt := readPortableAgentMarkdownBody(filepath.Join(agentsDir, name+".md")); prompt != "" {
			return prompt
		}
	}
	if sm != nil {
		if reg := sm.AgentRegistry(); reg != nil {
			if desc, ok := reg.Get(name); ok {
				if desc.Dir != "" && desc.ConfigPath != "" {
					if prompt := readConfigYAMLCustomPrompt(filepath.Join(desc.Dir, desc.ConfigPath)); prompt != "" {
						return prompt
					}
				}
			}
		}
	}
	if pluginRoot != "" {
		if prompt := readConfigYAMLCustomPrompt(filepath.Join(pluginRoot, "agents", name, "config.yaml")); prompt != "" {
			return prompt
		}
		if prompt := readPortableAgentMarkdownBody(filepath.Join(pluginRoot, "agents", name, "agent.md")); prompt != "" {
			return prompt
		}
		if prompt := readPortableAgentMarkdownBody(filepath.Join(pluginRoot, "agents_portable", name, "agent.md")); prompt != "" {
			return prompt
		}
	}
	if sm != nil {
		if reg := sm.AgentRegistry(); reg != nil {
			if desc, ok := reg.Get(name); ok {
				return strings.TrimSpace(desc.Description)
			}
		}
	}
	return ""
}

func readConfigYAMLCustomPrompt(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var cfg struct {
		AgentConfig struct {
			MixinConfig struct {
				PromptSections []struct {
					Custom *struct {
						Title   string `yaml:"title"`
						Content string `yaml:"content"`
					} `yaml:"custom"`
				} `yaml:"prompt_sections"`
			} `yaml:"mixin_config"`
		} `yaml:"agent_config"`
	}
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return ""
	}
	var parts []string
	for _, ps := range cfg.AgentConfig.MixinConfig.PromptSections {
		if ps.Custom == nil || strings.TrimSpace(ps.Custom.Content) == "" {
			continue
		}
		body := strings.TrimSpace(ps.Custom.Content)
		if t := strings.TrimSpace(ps.Custom.Title); t != "" {
			parts = append(parts, "## "+t+"\n\n"+body)
		} else {
			parts = append(parts, body)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n"))
}

func readPortableAgentMarkdownBody(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	norm := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\xef\xbb\xbf"), "\r\n", "\n")
	if strings.HasPrefix(norm, "---\n") {
		rest := norm[len("---\n"):]
		if endIdx := strings.Index(rest, "\n---\n"); endIdx >= 0 {
			return strings.TrimSpace(rest[endIdx+len("\n---\n"):])
		}
		if strings.HasSuffix(rest, "\n---") {
			return ""
		}
	}
	return strings.TrimSpace(norm)
}

type offlineDriver struct {
	host   string
	closed atomic.Bool
}

func newOfflineDriver(host string) *offlineDriver {
	if strings.TrimSpace(host) == "" {
		host = harness.HostAntigravity
	}
	return &offlineDriver{host: host}
}

func (d *offlineDriver) DriverMeta() harness.Meta {
	display := "Antigravity (offline)"
	auxPane := true
	proactiveQuota := true
	crossFamily := true
	streamHTTP := false
	threadFork := true
	switch d.host {
	case "agent-plugins":
		display = "Agent Plugins (offline)"
		auxPane = false
		proactiveQuota = false
		crossFamily = false
		threadFork = false
	case harness.HostCodex:
		display = "OpenAI Codex (offline)"
		auxPane = false
		proactiveQuota = false
		crossFamily = false
		streamHTTP = true
	case harness.HostCursor:
		display = "Cursor Agent (offline)"
		auxPane = false
		proactiveQuota = false
		crossFamily = true
		streamHTTP = true
		threadFork = true
	case harness.HostClaude:
		display = "Claude Code (offline)"
		auxPane = false
		proactiveQuota = false
		crossFamily = false
		streamHTTP = true
		threadFork = true
	case harness.HostOpenCode:
		display = "OpenCode (offline)"
		auxPane = false
		proactiveQuota = false
		crossFamily = true
		streamHTTP = true
		threadFork = true
	}
	return harness.Meta{
		Name:        d.host,
		DisplayName: display,
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           auxPane,
			SupportsProactiveQuota:    proactiveQuota,
			SupportsStreamableHTTPMCP: streamHTTP,
			SupportsThreadFork:        threadFork,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         crossFamily,
			ModelProfile:              d.host,
		},
	}
}

func (d *offlineDriver) Close() error {
	d.closed.Store(true)
	return nil
}

func (d *offlineDriver) offlineErr() error {
	if d != nil && d.closed.Load() {
		return harness.ErrClosed
	}
	return harness.ErrOffline
}

func (d *offlineDriver) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return nil, d.offlineErr()
}
func (d *offlineDriver) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{}, d.offlineErr()
}
func (d *offlineDriver) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "", d.offlineErr()
}
func (d *offlineDriver) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return d.offlineErr()
}
func (d *offlineDriver) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, d.offlineErr()
}
func (d *offlineDriver) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return nil, d.offlineErr()
}
func (d *offlineDriver) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return nil, d.offlineErr()
}
func (d *offlineDriver) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return d.offlineErr()
}
func (d *offlineDriver) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return d.offlineErr()
}
func (d *offlineDriver) CancelCascadeInvocation(context.Context, string, bool) error {
	return d.offlineErr()
}

func wirePlacementPolicyProvider(swarmMgr *swarm.Manager, dataDir string) {
	if swarmMgr == nil {
		return
	}
	swarmMgr.SetPlacementPolicyProvider(func() string {
		return mcp.LoadUIPrefs(dataDir).EffectiveMeshPlacementPolicy()
	})
}

func newModeAHostCapacityProvider(dataDir string, lc *comlinkLifecycle) buildbroker.HostCapacityProvider {
	collector := comlinkbridge.NewHostMetricsCollector(comlinkbridge.HostMetricsOptions{
		DiskPath:               dataDir,
		DisableDefaultRepoScan: true,
		GoEnvFn:                func(context.Context) (string, string, string) { return "", "", "" },
	})
	return func(ctx context.Context) (buildbroker.HostCapacity, error) {
		if lc != nil {
			if capInfo, ok := lc.localCapacity(); ok && capInfo.CPUCores > 0 {
				return buildbroker.HostCapacity{
					CPUCores:      capInfo.CPUCores,
					LoadAvg1m:     float64(capInfo.Load1mMilli) / 1000.0,
					FreeRAMBytes:  capInfo.MemAvailBytes,
					TotalRAMBytes: capInfo.MemTotalBytes,
				}, nil
			}
		}
		snap := collector.Collect(ctx)
		return buildbroker.HostCapacity{
			CPUCores:      snap.CPUCores,
			LoadAvg1m:     float64(snap.Load1mMilli) / 1000.0,
			FreeRAMBytes:  snap.MemAvailBytes,
			TotalRAMBytes: snap.MemTotalBytes,
		}, nil
	}
}

func defaultReviewPortAllowedPrincipals() map[string][]string {
	return map[string][]string{defaultEventumReviewPrincipal: {"*"}, "local-operator": {"*"}}
}

func scopeMatchesSwarm(scope, swarmID string) bool {
	s, sid := strings.TrimSpace(scope), strings.TrimSpace(swarmID)
	return s != "" && sid != "" && (s == sid || s == "swarm:"+sid)
}

func newBuildBrokerAuthorizer(swarmMgr *swarm.Manager) buildbroker.Authorizer {
	verifyActiveMember := func(swarmID, memberName string) error {
		if swarmMgr == nil {
			return nil
		}
		snap, ok := swarmMgr.GetSwarm(swarmID)
		if !ok || snap == nil || snap.Status != swarm.SwarmStatusActive {
			return fmt.Errorf("swarm %q is not active", swarmID)
		}
		if memberName != swarm.RoleCoordinator {
			if mem := snap.Members[memberName]; mem == nil || mem.State == swarm.MemberStateKilled {
				return fmt.Errorf("member %q is not active in swarm %q", memberName, swarmID)
			}
		}
		return nil
	}
	return func(ctx context.Context, req buildbroker.AuthCheckRequest) error {
		scope, principal := strings.TrimSpace(req.Scope), strings.TrimSpace(req.Principal)
		scopeRequired := req.Action == buildbroker.AuthActionCacheRead || req.Action == buildbroker.AuthActionFlightJoin ||
			req.RunClass == buildbroker.RunClassPurePinned || req.RunClass == buildbroker.RunClassMutableBounded
		if vc, hasVC := buildbroker.VerifiedCallerFromContext(ctx); hasVC {
			if vc.SwarmID != "" || vc.RequireScope {
				if scope == "" || (vc.SwarmID != "" && !scopeMatchesSwarm(scope, vc.SwarmID)) {
					return fmt.Errorf("execution scope %q invalid for verified swarm %q", scope, vc.SwarmID)
				}
				exp := strings.TrimSpace(vc.Principal)
				if principal == "" || (exp != "" && principal != exp && (vc.MemberName == "" || principal != vc.MemberName)) {
					return fmt.Errorf("principal %q does not match verified caller %q", principal, exp)
				}
				if vc.SwarmID != "" && vc.MemberName != "" {
					return verifyActiveMember(vc.SwarmID, vc.MemberName)
				}
				return nil
			}
			if vc.IsOperator && principal != "" {
				if scopeRequired && scope == "" {
					return fmt.Errorf("explicit scope is required for %s (%s)", req.Action, req.RunClass)
				}
				return nil
			}
			// Solo non-swarm conversation caller (conv:<id>): strictly self-scoped, never wildcard operator.
			if exp := strings.TrimSpace(vc.Principal); strings.HasPrefix(exp, "conv:") && principal == exp {
				if scope == "" && !scopeRequired {
					return nil
				}
				if scope == exp {
					return nil
				}
				return fmt.Errorf("solo conversation %q cannot access scope %q", exp, scope)
			}
			return fmt.Errorf("unverified caller principal %q", principal)
		}
		if req.Action == buildbroker.AuthActionExecute && req.RunClass == buildbroker.RunClassUnclassified && scope == "" && principal == "" {
			return nil
		}
		if principal == "" || (scopeRequired && scope == "") {
			return fmt.Errorf("caller principal and scope are required for %s (%s)", req.Action, req.RunClass)
		}
		if rest, ok := strings.CutPrefix(principal, "member:"); ok {
			sid, mem, hasSep := strings.Cut(rest, "/")
			if !hasSep || strings.TrimSpace(sid) == "" || strings.TrimSpace(mem) == "" || !scopeMatchesSwarm(scope, sid) {
				return fmt.Errorf("execution scope %q invalid for member principal %q", scope, principal)
			}
			return verifyActiveMember(strings.TrimSpace(sid), strings.TrimSpace(mem))
		}
		if principal == "local-operator" || principal == "daemon" {
			return nil
		}
		return fmt.Errorf("unrecognized principal %q", principal)
	}
}

func loadDagRunnerBrokerKey(dataDir string) (ed25519.PrivateKey, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create buildbroker dataDir: %w", err)
	}
	privKey, _, err := buildbroker.LoadOrCreateSigningKey(filepath.Join(dataDir, "build_broker_ed25519.key"))
	if err != nil {
		return nil, fmt.Errorf("load/create buildbroker signing key: %w", err)
	}
	return privKey, nil
}

func initBuildBroker(dataDir string, hostCap buildbroker.HostCapacityProvider, swarmMgr *swarm.Manager) (*buildbroker.Broker, error) {
	return initBuildBrokerWithKey(dataDir, nil, hostCap, swarmMgr)
}

func initBuildBrokerWithKey(dataDir string, privKey ed25519.PrivateKey, hostCap buildbroker.HostCapacityProvider, swarmMgr *swarm.Manager) (*buildbroker.Broker, error) {
	if len(privKey) != ed25519.PrivateKeySize {
		var err error
		privKey, err = loadDagRunnerBrokerKey(dataDir)
		if err != nil {
			return nil, err
		}
	}
	maxConc := 0
	if raw := strings.TrimSpace(os.Getenv("NECTERE_BUILD_BROKER_MAX_CONCURRENT")); raw != "" {
		if n, pErr := strconv.Atoi(raw); pErr == nil && n > 0 {
			maxConc = n
		}
	}
	hostLabel := comlinkbridge.DefaultHostLabel()
	return buildbroker.NewBroker(buildbroker.Config{
		RunnerID:             hostLabel,
		SigningKey:           privKey,
		MaxConcurrent:        maxConc,
		CacheDBPath:          filepath.Join(dataDir, "build_broker_receipts.db"),
		HostCapacityProvider: hostCap,
		Authorizer:           newBuildBrokerAuthorizer(swarmMgr),
		Identity: buildbroker.ProvenanceIdentity{
			OperatorID: hostLabel,
			HostID:     hostLabel,
		},
		AttestOnRun: speculumattest.AttestReceipt,
	})
}

func collectActiveSwarmIDs(swarmMgr *swarm.Manager) map[string]bool {
	active := make(map[string]bool)
	if swarmMgr == nil {
		return active
	}
	for _, sum := range swarmMgr.ListSwarmSummaries() {
		if sum.Status == swarm.SwarmStatusActive && strings.TrimSpace(sum.SwarmID) != "" {
			active[sum.SwarmID] = true
		}
	}
	return active
}

func runDaemonBootHygiene(
	ctx context.Context,
	dataDir, pluginDataDir string,
	wtMgr *worktree.Manager,
	swarmMgr *swarm.Manager,
	chunkMaxAge, wtMaxAge time.Duration,
) (int, *worktree.PruneResult) {
	if ctx == nil {
		ctx = context.Background()
	}
	if chunkMaxAge <= 0 {
		chunkMaxAge = comlinkbridge.DefaultStaleChunkDirMaxAge
	}
	if wtMaxAge <= 0 {
		wtMaxAge = 24 * time.Hour
	}

	sweepDirs := []string{""}
	seen := map[string]struct{}{filepath.Clean(os.TempDir()): {}}
	for _, dir := range []string{dataDir, pluginDataDir} {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		clean := filepath.Clean(dir)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		sweepDirs = append(sweepDirs, clean)
	}
	totalChunks := 0
	for _, dir := range sweepDirs {
		n, err := comlinkbridge.SweepStaleChunkDirs(dir, chunkMaxAge)
		totalChunks += n
		if err != nil {
			log.Printf("[dag-runner] warning: boot chunk sweep dir=%q err=%v", dir, err)
		}
	}

	activeSwarms := collectActiveSwarmIDs(swarmMgr)
	var wtRes *worktree.PruneResult
	if wtMgr != nil {
		var wtErr error
		wtRes, wtErr = wtMgr.PruneOrphanWorktrees(ctx, activeSwarms, wtMaxAge)
		if wtErr != nil {
			log.Printf("[dag-runner] warning: boot orphan worktree gc err=%v", wtErr)
		}
	}

	sweptRefs := sweepOrphanGitRefsAcrossRoots(ctx, "", 24*time.Hour, activeSwarms)

	wtPruned, wtMeta, wtEmpty := 0, 0, 0
	if wtRes != nil {
		wtPruned = len(wtRes.Pruned)
		wtMeta = len(wtRes.StaleMetaRemoved)
		wtEmpty = len(wtRes.EmptyDirsRemoved)
	}
	if totalChunks > 0 || wtPruned > 0 || wtMeta > 0 || wtEmpty > 0 || sweptRefs > 0 {
		log.Printf("[dag-runner] boot_hygiene swept_chunk_dirs=%d pruned_worktrees=%d stale_meta=%d empty_swarm_dirs=%d swept_git_refs=%d",
			totalChunks, wtPruned, wtMeta, wtEmpty, sweptRefs)
	}
	return totalChunks, wtRes
}

func sweepOrphanGitRefsAcrossRoots(ctx context.Context, remoteName string, ttl time.Duration, activeSwarms map[string]bool) int {
	const maxRepos = 64
	scanned, total := 0, 0
	for _, root := range comlinkbridge.RepoSearchRootsFromEnv() {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if ctx.Err() != nil || scanned >= maxRepos {
				return total
			}
			if !ent.IsDir() {
				continue
			}
			repoDir := filepath.Join(root, ent.Name())
			// Only sweep primary repos (skip linked worktrees where .git is a file).
			gitInfo, statErr := os.Stat(filepath.Join(repoDir, ".git"))
			if statErr != nil || !gitInfo.IsDir() {
				continue
			}
			scanned++
			deleted, sweepErr := comlinkbridge.SweepOrphanGitRefsWithActive(ctx, repoDir, remoteName, ttl, time.Time{}, activeSwarms)
			if sweepErr != nil {
				if !errors.Is(sweepErr, comlinkbridge.ErrInvalidGitSpec) && ctx.Err() == nil {
					log.Printf("[dag-runner] warning: orphan git ref sweep repo=%q err=%v", repoDir, sweepErr)
				}
				continue
			}
			total += len(deleted)
		}
	}
	return total
}

func startPeriodicGitRefSweep(ctx context.Context, swarmMgr *swarm.Manager, interval, ttl time.Duration) {
	if interval <= 0 {
		return
	}
	go func() {
		runOnce := func() {
			remote := strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkGitRemote))
			sweepCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			if n := sweepOrphanGitRefsAcrossRoots(sweepCtx, remote, ttl, collectActiveSwarmIDs(swarmMgr)); n > 0 {
				log.Printf("[dag-runner] periodic_git_ref_sweep remote=%q swept=%d", remote, n)
			}
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()
}

// reloadCogitoRuntime atomically reloads Fari model tapers first and then
// reloads and verifies the private signed Cogito weight overlay against the
// resulting trust anchors. Any invalid taper or trust-anchor failure fails
// closed back onto embedded public baselines.
func reloadCogitoRuntime(taperPath, overlayPath string) (*overlay.Catalog, error) {
	failClosed := func(label string, err error) (*overlay.Catalog, error) {
		cat, _ := overlay.Reload(overlayPath, overlay.WithForceBuiltin(true))
		log.Printf("[dag-runner] %s err=%v (forced builtin cogito overlay)", label, err)
		return cat, err
	}
	if _, err := modeltaper.Reload(taperPath); err != nil {
		return failClosed("cogito_taper_reload_failed", err)
	}
	pubkeyHex, keyID, pinSHA256, anchorErr := decisions.CogitoTrustAnchors()
	if anchorErr != nil {
		return failClosed("cogito_trust_anchors_invalid", anchorErr)
	}
	if strings.EqualFold(strings.TrimSpace(pinSHA256), "builtin") {
		cat, err := overlay.Reload(overlayPath, overlay.WithForceBuiltin(true))
		st := cat.Status()
		log.Printf("[dag-runner] cogito_overlay_forced_builtin source=%s fallback=%s", st.Source, st.FallbackReason)
		return cat, err
	}
	opts := []overlay.VerifyOption{overlay.WithForceBuiltin(false)}
	if pubkeyHex != "" {
		opts = append(opts, overlay.WithTrustedKeyHex(keyID, pubkeyHex))
	}
	if pinSHA256 != "" {
		opts = append(opts, overlay.WithPinnedDigest(pinSHA256))
	}
	cat, err := overlay.Reload(overlayPath, opts...)
	st := cat.Status()
	if err != nil {
		log.Printf("[dag-runner] cogito_overlay_fallback source=%s fallback=%s detail=%q", st.Source, st.FallbackReason, st.LastErrorRedacted)
		return cat, err
	}
	if st.UsingOverlay {
		log.Printf("[dag-runner] cogito_overlay_loaded source=%s version=%s digest=%s", st.Source, st.BundleVersion, st.BundleSHA256)
	}
	return cat, nil
}
