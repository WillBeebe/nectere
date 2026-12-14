package main

import (
	"context"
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

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/exchange"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/harness/antigravity"
	_ "github.com/WillBeebe/nectere/internal/harness/claude"
	_ "github.com/WillBeebe/nectere/internal/harness/codex"
	_ "github.com/WillBeebe/nectere/internal/harness/cursor"
	_ "github.com/WillBeebe/nectere/internal/harness/opencode"
	"github.com/WillBeebe/nectere/internal/leaseworker"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	statebackend "github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/internal/worktree"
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
	case harness.HostAuto, harness.HostAntigravity, harness.HostCodex, harness.HostCursor, harness.HostClaude, harness.HostOpenCode:
		opts.Host = norm
		return opts, false, nil
	default:
		return opts, false, fmt.Errorf("unsupported --host %q (want auto|antigravity|codex|cursor|claude|opencode)", opts.Host)
	}
}

func inferPluginRoot(exePath string) string {
	for _, envKey := range []string{"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT"} {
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
	pluginRoot = inferPluginRoot(exePath)
	resolvedHost := harness.ResolveHost(host)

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
				if claudeCfg := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); claudeCfg != "" {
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
	}
	if host == harness.HostCodex {
		// Spawned Codex threads use this bearer for sidecar MCP. Antigravity reads
		// its language-server CSRF token from ANTIGRAVITY_CSRF_TOKEN.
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
	driverCfg := buildDriverConfig(host, pluginRoot, dataDir, pluginDataDir, agentsDir, mcpURL, token, hmacKey, &swarmMgrRef)
	drvCtx, drvCancel := context.WithTimeout(context.Background(), 10*time.Second)
	drv := openRuntimeDriver(drvCtx, driverCfg)
	drvCancel()
	if drvMeta := drv.DriverMeta(); strings.TrimSpace(drvMeta.Name) != "" {
		host = drvMeta.Name
	}

	rawExecLS := executionClient(drv)
	lateDrv, setLateDrv := wrapMutableLS(drv)
	executionLS := rawExecLS
	var setLateExec func(lsclient.API)
	if rawExecLS != nil {
		executionLS, setLateExec = wrapMutableLS(rawExecLS)
	}
	mgr, err := engine.NewManager(executionLS, dataDir)
	if err != nil {
		_ = drv.Close()
		log.Fatalf("init DAG manager: %v", err)
	}
	fabricaAdmitter, err := fabricaadmit.OpenFromEnv(dataDir)
	if err != nil {
		_ = drv.Close()
		log.Fatalf("init fabrica admitter: %v", err)
	}
	if fabricaAdmitter != nil {
		rec, rErr := fabricaAdmitter.Reconcile(context.Background(), leaseworker.UnitActive, nil)
		if rErr != nil {
			_ = drv.Close()
			log.Fatalf("reconcile fabrica state: %v", rErr)
		}
		log.Printf("[fabrica] enabled state=%s expired=%d released=%d retained=%d",
			fabricaAdmitter.StatePath(), len(rec.Expired), len(rec.Released), len(rec.Retained))
		mgr.SetFabricaAdmitter(fabricaAdmitter)
	}

	vaultKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		_ = drv.Close()
		log.Fatalf("load/create vault key: %v", err)
	}
	backendMode := strings.ToLower(strings.TrimSpace(os.Getenv(swarm.EnvStoreBackend)))
	if backendMode == "" {
		backendMode = swarm.StoreBackendSQLite
	}
	storeBackend, err := swarm.DefaultStoreBackendFromEnv(filepath.Join(dataDir, "swarms"), vaultKey)
	if err != nil {
		_ = drv.Close()
		log.Fatalf("init store backend (%s=%q): %v", swarm.EnvStoreBackend, backendMode, err)
	}

	swarmMgr, err := swarm.NewManager(executionLS, dataDir, pluginDataDir, storeBackend)
	if err != nil {
		_ = drv.Close()
		log.Fatalf("init Nexum swarm manager: %v", err)
	}
	if regErr := swarmMgr.LoadAgentRegistry(pluginRoot); regErr != nil {
		log.Printf("[dag-runner] warning: load agent registry from %q failed: %v", pluginRoot, regErr)
	}
	swarmMgrRef.Store(swarmMgr)
	wirePlacementPolicyProvider(swarmMgr, dataDir)
	wireRemoteAttachmentStore(swarmMgr, dataDir)
	wtMgr := worktree.NewManager(filepath.Join(pluginDataDir, "worktrees"))
	bootHygieneCtx, bootHygieneCancel := context.WithTimeout(context.Background(), 10*time.Second)
	runDaemonBootHygiene(bootHygieneCtx, dataDir, pluginDataDir, wtMgr, swarmMgr, comlinkbridge.DefaultStaleChunkDirMaxAge, 24*time.Hour)
	bootHygieneCancel()

	lc := newComlinkLifecycle()
	defer lc.cancel()
	refSweepCtx, refSweepCancel := context.WithCancel(context.Background())
	defer refSweepCancel()
	startPeriodicGitRefSweep(refSweepCtx, swarmMgr, 6*time.Hour, 24*time.Hour)

	broker, brokerErr := initBuildBroker(dataDir, newModeAHostCapacityProvider(dataDir, lc))
	if brokerErr != nil {
		log.Printf("[dag-runner] warning: init Phase 0B buildbroker failed: %v (nex_verify_run / /api/verify/run disabled)", brokerErr)
	}
	jevRunner := wireJevShadowRunner(dataDir, swarmMgr, mgr)
	wireDynamicModelPolicy(swarmMgr)

	var closeOnce sync.Once
	shutdownSwarms := func(reason string) {
		closeOnce.Do(func() {
			t0 := time.Now()
			refSweepCancel()
			lc.markClosedBeforeStart()
			lc.shutdownWith(func() {
				if broker != nil {
					_ = broker.Close()
				}
				if wtMgr != nil {
					_ = wtMgr.Close()
				}
				if swarmMgr != nil {
					swarmMgr.SetRemoteControlBridge(nil)
					swarmMgr.SetRemoteDecisionEvaluator(nil)
					swarmMgr.SetRemoteMidTaskTaperFunc(nil)
					swarmMgr.FlushDirty()
					swarmMgr.Close()
				}
				clearSwarmAndEngineRunners(swarmMgr, mgr)
				if err := drv.Close(); err != nil {
					log.Printf("[dag-runner] warning: driver close failed: %v", err)
				}
			})
			closeJevShadowRunner(jevRunner)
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
		LS:                     lateDrv,
		DataDir:                dataDir,
		Host:                   host,
		DashboardBaseURL:       fmt.Sprintf("http://127.0.0.1:%d", actualPort),
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		ExecAuth:               execIssuer,
	}

	srv := server.New(server.Config{
		PluginRoot:             pluginRoot,
		DataDir:                dataDir,
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		LS:                     lateDrv,
		Manager:                mgr,
		Swarms:                 swarmMgr,
		MCP:                    mcpExec,
		Jev:                    jevRunner,
	})
	wrappedLS := srv.WrapLSWithInteractiveWakes(drv)
	setLateDrv(wrappedLS)
	if setLateExec != nil {
		setLateExec(wrappedLS)
	}
	if broker != nil {
		srv.SetBuildBroker(broker)
	}
	srv.SetWorktreeManager(wtMgr)

	_ = swarmMgr.SetSidecarURL(fmt.Sprintf("http://127.0.0.1:%d", actualPort))

	if err := swarmMgr.EnableExecutableRuntime(pluginRoot); err != nil {
		log.Fatalf("[dag-runner] executable process runtime unavailable: %v", err)
	}

	rt := mcp.RuntimeInfo{
		Port:                   actualPort,
		Token:                  token,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		HMACKey:                hmacKey,
		Host:                   host,
		PID:                    os.Getpid(),
		PIDNamespaced:          os.Getpid() <= 2,
		StartedAt:              now,
	}
	rtBytes, err := json.MarshalIndent(rt, "", "  ")
	if err != nil {
		log.Fatalf("marshal runtime.json: %v", err)
	}
	writeRuntimeFile(filepath.Join(pluginDataDir, "runtime.json"), rtBytes)
	if filepath.Clean(pluginDataDir) != filepath.Clean(dataDir) {
		writeRuntimeFile(filepath.Join(dataDir, "runtime.json"), rtBytes)
	}

	// Pre-warm 3072-bit Paillier keys and boot Comlink asynchronously AFTER
	// net.Listen / SetSidecarURL / writeRuntimeFile so the sidecar serves HTTP immediately
	// while keeping Comlink fail-closed until connected.
	go swarm.WarmPaillierKeyPool()
	cbCfg, cbEnabled := comlinkbridge.ConfigFromEnv()
	lc.startAsync(cbEnabled, cbCfg, swarmMgr, comlinkbridge.Start, func(cb *comlinkbridge.Bridge) {
		wireComlinkBridgeHandlers(cb, swarmMgr, mcpExec, jevRunner)
		if path := strings.TrimSpace(os.Getenv(exchange.ConfigEnv)); path != "" {
			lc.computeDone = make(chan struct{})
			go func() {
				defer close(lc.computeDone)
				if err := exchange.Serve(lc.ctx, cb, path); err != nil {
					log.Printf("[dag-runner] compute provider unavailable: %v", err)
				}
			}()
		}
		cb.SetFabricaAdmitter(fabricaAdmitter)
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
			closeWatcher()
			srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if err := mgr.Shutdown(ctx); err != nil {
				log.Printf("[dag-runner] DAG shutdown: %v", err)
			}
			_ = httpSrv.Shutdown(ctx)
			shutdownSwarms(reason)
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
	log.Printf("[dag-runner] listening on http://127.0.0.1:%d host=%s daemon=%v boot_ms=%d backend=%s sqlite_layout=%s restarted=%v prev_pid=%d token_rotated=%v active_swarms=%d total_swarms=%d (plugin=%s data=%s plugin_data=%s)",
		actualPort, host, opts.Daemon, bootMS, backendMode, sqliteLayout, restarted, prevPID, prevToken != "", counts.Active, counts.Total, pluginRoot, dataDir, pluginDataDir)
	if err := httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
		initiateShutdown("serve_error", 5*time.Second)
		log.Fatalf("serve failed: %v", err)
	}
	initiateShutdown("server_closed", 5*time.Second)
	<-shutdownDone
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
		threadFork = false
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

func initBuildBroker(dataDir string, hostCap buildbroker.HostCapacityProvider) (*buildbroker.Broker, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create buildbroker dataDir: %w", err)
	}
	privKey, _, err := buildbroker.LoadOrCreateSigningKey(filepath.Join(dataDir, "build_broker_ed25519.key"))
	if err != nil {
		return nil, fmt.Errorf("load/create buildbroker signing key: %w", err)
	}
	maxConc := 0
	if raw := strings.TrimSpace(os.Getenv("NECTERE_BUILD_BROKER_MAX_CONCURRENT")); raw != "" {
		if n, pErr := strconv.Atoi(raw); pErr == nil && n > 0 {
			maxConc = n
		}
	}
	return buildbroker.NewBroker(buildbroker.Config{
		RunnerID:             comlinkbridge.DefaultHostLabel(),
		SigningKey:           privKey,
		MaxConcurrent:        maxConc,
		CacheDBPath:          filepath.Join(dataDir, "build_broker_receipts.db"),
		HostCapacityProvider: hostCap,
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

type comlinkLifecycle struct {
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	bridge      *comlinkbridge.Bridge
	started     bool
	closed      bool
	bootOnce    sync.Once
	bootDone    chan struct{}
	computeDone chan struct{}
	retryDelay  time.Duration
	maxRetries  int
}

const (
	defaultComlinkHandsetRetryDelay = 2 * time.Second
	defaultComlinkHandsetMaxRetries = 15
)

func isLiveHandsetConflict(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "already has a live handset")
}

func newComlinkLifecycle() *comlinkLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &comlinkLifecycle{
		ctx:      ctx,
		cancel:   cancel,
		bootDone: make(chan struct{}),
	}
}

func (l *comlinkLifecycle) finishBoot() {
	l.bootOnce.Do(func() {
		close(l.bootDone)
	})
}

func (l *comlinkLifecycle) markClosedBeforeStart() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.closed = true
	started := l.started
	l.mu.Unlock()
	if !started {
		l.finishBoot()
	}
}

func (l *comlinkLifecycle) startAsync(
	enabled bool,
	cfg comlinkbridge.Config,
	swarmMgr *swarm.Manager,
	starter func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error),
	onStarted ...func(*comlinkbridge.Bridge),
) {
	if !enabled || starter == nil {
		l.finishBoot()
		return
	}
	l.mu.Lock()
	if l.closed || l.ctx.Err() != nil {
		l.mu.Unlock()
		l.finishBoot()
		return
	}
	l.started = true
	l.mu.Unlock()

	go func() {
		defer l.finishBoot()
		retryDelay := l.retryDelay
		if retryDelay <= 0 {
			retryDelay = defaultComlinkHandsetRetryDelay
		}
		maxRetries := l.maxRetries
		if maxRetries <= 0 {
			maxRetries = defaultComlinkHandsetMaxRetries
		}
		var (
			cb    *comlinkbridge.Bridge
			cbErr error
		)
		for attempt := 0; ; attempt++ {
			cb, cbErr = starter(l.ctx, cfg, swarmMgr)
			if cbErr == nil || l.ctx.Err() != nil || !isLiveHandsetConflict(cbErr) || attempt >= maxRetries {
				break
			}
			if attempt == 0 {
				log.Printf("[dag-runner] comlink handset still held by exiting process (%v); retrying up to %d times every %s", cbErr, maxRetries, retryDelay)
			}
			timer := time.NewTimer(retryDelay)
			select {
			case <-l.ctx.Done():
				timer.Stop()
				cbErr = l.ctx.Err()
			case <-timer.C:
			}
			if l.ctx.Err() != nil {
				break
			}
		}
		if cbErr != nil {
			if l.ctx.Err() == nil {
				log.Printf("[dag-runner] warning: comlink bridge unavailable (%v); continuing without Comlink federation/escalation", cbErr)
			}
			return
		}
		l.mu.Lock()
		if l.closed || l.ctx.Err() != nil {
			l.mu.Unlock()
			if cb != nil {
				cb.Close()
			}
			return
		}
		l.bridge = cb
		l.mu.Unlock()
		if cb != nil {
			for _, hook := range onStarted {
				if hook != nil {
					hook(cb)
				}
			}
			gitRefRemote := strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkGitRemote))
			log.Printf("[dag-runner] comlink_bridge connected number=%.16s... max_calls=%d owner_escalation=%v git_ref_remote=%q",
				cb.Number, cb.MaxCalls, cfg.OwnerContact != "", gitRefRemote)
		}
	}()
}

func (l *comlinkLifecycle) localCapacity() (comlinkbridge.HostCapacity, bool) {
	if l == nil {
		return comlinkbridge.HostCapacity{}, false
	}
	l.mu.Lock()
	var dh *comlinkbridge.InboundDaemonHandler
	if !l.closed && l.bridge != nil {
		dh = l.bridge.DaemonHandler
	}
	l.mu.Unlock()
	if dh == nil {
		return comlinkbridge.HostCapacity{}, false
	}
	return dh.LocalCapacity(), true
}

func (l *comlinkLifecycle) closeBridge() {
	l.cancel()
	<-l.bootDone
	if l.computeDone != nil {
		<-l.computeDone
	}
	l.mu.Lock()
	l.closed = true
	cb := l.bridge
	l.bridge = nil
	l.mu.Unlock()
	if cb != nil {
		cb.SetSwarmRPCHandler(nil)
		cb.SetOperatorReadHandler(nil)
		cb.SetDecisionsRunner(nil)
		cb.SetFabricaAdmitter(nil)
		cb.Close()
	}
}

func (l *comlinkLifecycle) shutdownWith(swarmFlushAndClose func()) {
	l.cancel()
	shutdownParallel(l.closeBridge, swarmFlushAndClose)
}

func shutdownParallel(fns ...func()) {
	var wg sync.WaitGroup
	for _, fn := range fns {
		if fn == nil {
			continue
		}
		wg.Add(1)
		go func(run func()) {
			defer wg.Done()
			run()
		}(fn)
	}
	wg.Wait()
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

func wireRemoteAttachmentStore(swarmMgr *swarm.Manager, dataDir string) *swarm.RemoteAttachmentStore {
	if swarmMgr == nil || strings.TrimSpace(dataDir) == "" {
		return nil
	}
	path := filepath.Join(dataDir, "remote_attachments.json")
	store, err := swarm.NewRemoteAttachmentStore(path)
	if err != nil {
		log.Printf("[dag-runner] warning: init remote attachment store %q failed: %v", path, err)
		return nil
	}
	swarmMgr.SetRemoteAttachmentStore(store)
	return store
}

func resolveComlinkRPCConvID(swarmMgr *swarm.Manager, req swarm.RemoteSwarmRPCRequest) string {
	sid := strings.TrimSpace(req.SwarmID)
	normMember := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.MemberName), "@")))
	if swarmMgr != nil && sid != "" {
		if snap, ok := swarmMgr.GetSwarmReadOnly(sid); ok && snap != nil {
			if normMember != "" {
				for _, m := range snap.Members {
					if m == nil {
						continue
					}
					if strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(m.Name), "@"))) == normMember {
						if cid := strings.TrimSpace(m.ConversationID); cid != "" {
							return cid
						}
					}
				}
			}
			if (normMember == "" || normMember == swarm.RoleCoordinator) && strings.TrimSpace(snap.CoordinatorConvID) != "" {
				return strings.TrimSpace(snap.CoordinatorConvID)
			}
		}
	}
	return strings.TrimSpace(req.ConvID)
}

func newComlinkSwarmRPCHandler(swarmMgr *swarm.Manager, mcpExec *mcp.Executor) comlinkbridge.SwarmRPCHandler {
	var stepSeq atomic.Int64
	return func(ctx context.Context, _ comlinkbridge.InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		if mcpExec == nil {
			return swarm.RemoteSwarmRPCResult{}, errors.New("mcp executor unavailable")
		}
		args := make(map[string]any)
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("decode swarm RPC params: %w", err)
			}
		}
		if args == nil {
			args = make(map[string]any)
		}
		for k := range args {
			if strings.HasPrefix(k, "_caller_") {
				delete(args, k)
			}
		}
		if sid := strings.TrimSpace(req.SwarmID); sid != "" {
			args["swarm_id"] = sid
		}
		convID := resolveComlinkRPCConvID(swarmMgr, req)
		signingKey := strings.TrimSpace(mcpExec.HMACKey)
		if signingKey == "" {
			signingKey = strings.TrimSpace(mcpExec.Token)
		}
		if convID != "" && signingKey != "" {
			step := int(stepSeq.Add(1))
			args[mcp.CallerConvField] = convID
			args[mcp.CallerStepField] = step
			args[mcp.CallerSigField] = mcp.SignCaller(signingKey, convID, step, req.Method)
		}
		res := mcpExec.Execute(ctx, req.Method, args)
		raw, mErr := json.Marshal(res)
		if mErr != nil {
			return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("marshal MCP RPC result: %w", mErr)
		}
		if res.IsError {
			errMsg := "remote MCP tool error"
			if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
				errMsg = strings.TrimSpace(res.Content[0].Text)
			}
			return swarm.RemoteSwarmRPCResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Result:  raw,
				Error:   errMsg,
			}, nil
		}
		return swarm.RemoteSwarmRPCResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  raw,
		}, nil
	}
}

func newComlinkOperatorReadHandler(mcpExec *mcp.Executor) comlinkbridge.OperatorReadHandler {
	return func(ctx context.Context, _ comlinkbridge.InboundMessageContext, req comlinkbridge.OperatorReadRequest) (comlinkbridge.OperatorReadResult, error) {
		if mcpExec == nil {
			return comlinkbridge.OperatorReadResult{}, errors.New("mcp executor unavailable")
		}
		if strings.EqualFold(strings.TrimSpace(req.Method), "nex_decision_eval") || !comlinkbridge.IsAllowedOperatorRead(req.Method, req.Params) {
			return comlinkbridge.OperatorReadResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Error:   fmt.Sprintf("%s: %s", comlinkbridge.ErrOperatorReadDenied.Error(), req.Method),
			}, fmt.Errorf("%w: method %q is rejected on OpOperatorRead", comlinkbridge.ErrOperatorReadDenied, req.Method)
		}
		args := make(map[string]any)
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return comlinkbridge.OperatorReadResult{}, fmt.Errorf("decode operator read params: %w", err)
			}
		}
		if args == nil {
			args = make(map[string]any)
		}
		for k := range args {
			if strings.HasPrefix(k, "_caller_") {
				delete(args, k)
			}
		}
		if sid := strings.TrimSpace(req.SwarmID); sid != "" {
			args["swarm_id"] = sid
		}
		res := mcpExec.Execute(ctx, req.Method, args)
		raw, mErr := json.Marshal(res)
		if mErr != nil {
			return comlinkbridge.OperatorReadResult{}, fmt.Errorf("marshal operator read result: %w", mErr)
		}
		if res.IsError {
			errMsg := "remote MCP read error"
			if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
				errMsg = strings.TrimSpace(res.Content[0].Text)
			}
			return comlinkbridge.OperatorReadResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Result:  raw,
				Error:   errMsg,
			}, nil
		}
		return comlinkbridge.OperatorReadResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  raw,
		}, nil
	}
}

func wireComlinkBridgeHandlers(cb *comlinkbridge.Bridge, swarmMgr *swarm.Manager, mcpExec *mcp.Executor, jevRunner *decisions.ShadowRunner) {
	if cb == nil {
		return
	}
	cb.SetDecisionsRunner(jevRunner)
	if swarmMgr != nil && cb.Federation != nil {
		swarmMgr.SetRemoteControlBridge(cb.Federation)
		swarmMgr.SetRemoteDecisionEvaluator(cb.Federation)
		swarmMgr.SetRemoteMidTaskTaperFunc(comlinkbridge.NewRemoteMidTaskTaperFunc(cb.Federation))
	}
	if mcpExec != nil {
		cb.SetSwarmRPCHandler(newComlinkSwarmRPCHandler(swarmMgr, mcpExec))
		cb.SetOperatorReadHandler(newComlinkOperatorReadHandler(mcpExec))
	} else {
		cb.SetSwarmRPCHandler(nil)
		cb.SetOperatorReadHandler(nil)
	}
}

type mutableLSCore struct {
	target atomic.Pointer[lsclient.API]
}

func (m *mutableLSCore) setTarget(ls lsclient.API) {
	if m != nil && ls != nil {
		m.target.Store(&ls)
	}
}

func (m *mutableLSCore) current() lsclient.API {
	if p := m.target.Load(); p != nil {
		return *p
	}
	return nil
}

func (m *mutableLSCore) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	return m.current().GetModels(ctx)
}
func (m *mutableLSCore) ResolveModel(ctx context.Context, q string) (lsclient.ResolvedModel, error) {
	return m.current().ResolveModel(ctx, q)
}
func (m *mutableLSCore) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	return m.current().StartCascade(ctx, p)
}
func (m *mutableLSCore) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	return m.current().SendUserCascadeMessage(ctx, p)
}
func (m *mutableLSCore) WaitForConversationFullyIdle(ctx context.Context, id string, onErr bool) (bool, error) {
	return m.current().WaitForConversationFullyIdle(ctx, id, onErr)
}
func (m *mutableLSCore) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return m.current().GetAllCascadeTrajectories(ctx)
}
func (m *mutableLSCore) GetCascadeTrajectory(ctx context.Context, id string) (*lsclient.TrajectorySnapshot, error) {
	return m.current().GetCascadeTrajectory(ctx, id)
}
func (m *mutableLSCore) HandleAskQuestion(ctx context.Context, cid, tid string, step uint32, resps []lsclient.AskQuestionEntry) error {
	return m.current().HandleAskQuestion(ctx, cid, tid, step, resps)
}
func (m *mutableLSCore) HandlePermission(ctx context.Context, cid, tid string, step uint32, allow bool, scope, deny string) error {
	return m.current().HandlePermission(ctx, cid, tid, step, allow, scope, deny)
}
func (m *mutableLSCore) CancelCascadeInvocation(ctx context.Context, cid string, killBg bool) error {
	return m.current().CancelCascadeInvocation(ctx, cid, killBg)
}

type mutDrvCap struct{ core *mutableLSCore }

func (a mutDrvCap) DriverMeta() harness.Meta {
	if d, ok := a.core.current().(harness.Driver); ok {
		return d.DriverMeta()
	}
	return harness.Meta{}
}
func (a mutDrvCap) Close() error {
	if d, ok := a.core.current().(harness.Driver); ok {
		return d.Close()
	}
	return nil
}

type mutTranscriptCap struct{ core *mutableLSCore }

func (a mutTranscriptCap) GetTranscript(ctx context.Context, cid string) (*harness.Transcript, error) {
	if tp, ok := a.core.current().(harness.TranscriptProvider); ok {
		return tp.GetTranscript(ctx, cid)
	}
	return nil, harness.ErrUnsupported
}

type mutTailCap struct{ core *mutableLSCore }

func (a mutTailCap) GetTranscriptTail(ctx context.Context, cid string, limit int) (*harness.Transcript, error) {
	if ttp, ok := a.core.current().(harness.TailTranscriptProvider); ok {
		return ttp.GetTranscriptTail(ctx, cid, limit)
	}
	if tp, ok := a.core.current().(harness.TranscriptProvider); ok {
		return tp.GetTranscript(ctx, cid)
	}
	return nil, harness.ErrUnsupported
}

type mutTokenCap struct{ core *mutableLSCore }

func (a mutTokenCap) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	if p, ok := a.core.current().(lsclient.TokenUsageProvider); ok {
		return p.GetCascadeTokenUsage(ctx, cid)
	}
	return nil, harness.ErrUnsupported
}

type mutSessionStateCap struct{ core *mutableLSCore }

func (a mutSessionStateCap) GetCascadeSessionState(ctx context.Context, cid string) (*lsclient.SessionState, error) {
	if p, ok := a.core.current().(lsclient.SessionStateProvider); ok {
		return p.GetCascadeSessionState(ctx, cid)
	}
	return nil, harness.ErrUnsupported
}

type mutFreshCap struct{ core *mutableLSCore }

func (a mutFreshCap) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if p, ok := a.core.current().(lsclient.FreshTrajectoriesProvider); ok {
		return p.GetAllCascadeTrajectoriesFresh(ctx)
	}
	return a.core.current().GetAllCascadeTrajectories(ctx)
}

type mutInvalidatorCap struct{ core *mutableLSCore }

func (a mutInvalidatorCap) InvalidateModelsCache() {
	if p, ok := a.core.current().(lsclient.ModelsCacheInvalidator); ok {
		p.InvalidateModelsCache()
	}
}

type mutRateLimitCap struct{ core *mutableLSCore }

func (a mutRateLimitCap) SetOnRateLimit(fn func(string, int)) {
	if p, ok := a.core.current().(lsclient.RateLimitHookSetter); ok {
		p.SetOnRateLimit(fn)
	}
}

type mutModelStatusCap struct{ core *mutableLSCore }

func (a mutModelStatusCap) CachedModelStatus() (int, bool) {
	if p, ok := a.core.current().(lsclient.ModelStatusProvider); ok {
		return p.CachedModelStatus()
	}
	return 0, false
}

type mutWrapDrvTranscriptC5 struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
	mutTokenCap
	mutFreshCap
	mutInvalidatorCap
	mutRateLimitCap
	mutModelStatusCap
}
type mutWrapDrvTranscriptC6 struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
	mutTokenCap
	mutSessionStateCap
	mutFreshCap
	mutInvalidatorCap
	mutRateLimitCap
	mutModelStatusCap
}
type mutWrapDrvTranscriptTailC5 struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
	mutTailCap
	mutTokenCap
	mutFreshCap
	mutInvalidatorCap
	mutRateLimitCap
	mutModelStatusCap
}
type mutWrapDrvTranscriptTailC6 struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
	mutTailCap
	mutTokenCap
	mutSessionStateCap
	mutFreshCap
	mutInvalidatorCap
	mutRateLimitCap
	mutModelStatusCap
}
type mutWrapDrv struct {
	*mutableLSCore
	mutDrvCap
}
type mutWrapDrvTranscript struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
}
type mutWrapDrvTranscriptTail struct {
	*mutableLSCore
	mutDrvCap
	mutTranscriptCap
	mutTailCap
}

func wrapMutableLS(initial lsclient.API) (lsclient.API, func(lsclient.API)) {
	if initial == nil {
		return nil, func(lsclient.API) {}
	}
	core := &mutableLSCore{}
	core.setTarget(initial)

	_, hasDrv := initial.(harness.Driver)
	_, hasTP := initial.(harness.TranscriptProvider)
	_, hasTTP := initial.(harness.TailTranscriptProvider)
	_, hasTUP := initial.(lsclient.TokenUsageProvider)
	_, hasSSP := initial.(lsclient.SessionStateProvider)
	_, hasFTP := initial.(lsclient.FreshTrajectoriesProvider)
	_, hasMCI := initial.(lsclient.ModelsCacheInvalidator)
	_, hasRLH := initial.(lsclient.RateLimitHookSetter)
	_, hasMSP := initial.(lsclient.ModelStatusProvider)
	hasC5 := hasTUP && hasFTP && hasMCI && hasRLH && hasMSP

	var out lsclient.API
	switch {
	case hasDrv && hasTP && hasTTP && hasC5 && hasSSP:
		out = &mutWrapDrvTranscriptTailC6{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTailCap{core}, mutTokenCap{core}, mutSessionStateCap{core}, mutFreshCap{core}, mutInvalidatorCap{core}, mutRateLimitCap{core}, mutModelStatusCap{core}}
	case hasDrv && hasTP && hasTTP && hasC5:
		out = &mutWrapDrvTranscriptTailC5{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTailCap{core}, mutTokenCap{core}, mutFreshCap{core}, mutInvalidatorCap{core}, mutRateLimitCap{core}, mutModelStatusCap{core}}
	case hasDrv && hasTP && hasC5 && hasSSP:
		out = &mutWrapDrvTranscriptC6{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTokenCap{core}, mutSessionStateCap{core}, mutFreshCap{core}, mutInvalidatorCap{core}, mutRateLimitCap{core}, mutModelStatusCap{core}}
	case hasDrv && hasTP && hasC5:
		out = &mutWrapDrvTranscriptC5{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTokenCap{core}, mutFreshCap{core}, mutInvalidatorCap{core}, mutRateLimitCap{core}, mutModelStatusCap{core}}
	case hasDrv && hasTP && hasTTP:
		out = &mutWrapDrvTranscriptTail{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTailCap{core}}
	case hasDrv && hasTP:
		out = &mutWrapDrvTranscript{core, mutDrvCap{core}, mutTranscriptCap{core}}
	case hasDrv && !hasTP && !hasTTP && !hasC5 && !hasSSP:
		out = &mutWrapDrv{core, mutDrvCap{core}}
	case !hasDrv && !hasTP && !hasTTP && !hasC5 && !hasSSP && !hasTUP && !hasFTP && !hasMCI && !hasRLH && !hasMSP:
		out = core
	default:
		out = &mutWrapDrvTranscriptTailC6{core, mutDrvCap{core}, mutTranscriptCap{core}, mutTailCap{core}, mutTokenCap{core}, mutSessionStateCap{core}, mutFreshCap{core}, mutInvalidatorCap{core}, mutRateLimitCap{core}, mutModelStatusCap{core}}
	}
	return out, core.setTarget
}

func clearSwarmAndEngineRunners(swarmMgr *swarm.Manager, engineMgr *engine.Manager) {
	if swarmMgr != nil {
		swarmMgr.SetRemoteControlBridge(nil)
		swarmMgr.SetRemoteDecisionEvaluator(nil)
		swarmMgr.SetRemoteMidTaskTaperFunc(nil)
		swarmMgr.SetDecisionsRunner(nil)
		swarmMgr.SetJevRunner(nil)
	}
	if engineMgr != nil {
		engineMgr.SetJevRunner(nil)
	}
}

func wireJevShadowRunner(dataDir string, swarmMgr *swarm.Manager, engineMgr *engine.Manager) *decisions.ShadowRunner {
	jevRunner := decisions.NewShadowRunnerFromEnv(dataDir)
	if swarmMgr != nil {
		swarmMgr.SetJevRunner(jevRunner)
		swarmMgr.SetDecisionsRunner(jevRunner)
	}
	if engineMgr != nil {
		engineMgr.SetJevRunner(jevRunner)
	}
	return jevRunner
}

func wireDynamicModelPolicy(swarmMgr *swarm.Manager) swarm.DynamicModelPolicy {
	pol := swarm.DynamicModelPolicyFromEnv()
	if swarmMgr != nil {
		swarmMgr.SetDynamicModelPolicy(&pol)
	}
	return pol
}

func closeJevShadowRunner(jevRunner *decisions.ShadowRunner) {
	if jevRunner == nil {
		return
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_ = jevRunner.Flush(flushCtx)
	cancel()
	if err := jevRunner.Close(); err != nil {
		log.Printf("[dag-runner] warning: jev shadow runner close failed: %v", err)
	}
}

func runOfflineJevCLI(ctx context.Context, opts runnerOptions, exePath string, stdout io.Writer) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	_, dataDir, pluginDataDir, _ := resolveRunnerPaths(opts.Host, exePath)
	if explicitDir := strings.TrimSpace(opts.DataDir); explicitDir != "" {
		if abs, err := filepath.Abs(explicitDir); err == nil {
			explicitDir = abs
		}
		dataDir = explicitDir
		pluginDataDir = explicitDir
	}
	loadNectereEnvFiles(nectereEnvCandidatePaths(pluginDataDir, dataDir))

	switch {
	case opts.SwarmGraphs:
		return runOfflineSwarmGraphs(opts, dataDir, stdout)
	case opts.JevReport:
		return runOfflineJevReport(ctx, opts, dataDir, stdout)
	case opts.JevReplay:
		return runOfflineJevReplay(ctx, opts, dataDir, stdout)
	case opts.JevExperiments:
		return runOfflineJevExperiments(ctx, opts, dataDir, stdout)
	default:
		return errors.New("no offline Jev command specified")
	}
}

func runOfflineSwarmGraphs(opts runnerOptions, dataDir string, stdout io.Writer) error {
	swarmsDir := strings.TrimSpace(opts.SwarmsDir)
	if swarmsDir == "" {
		swarmsDir = filepath.Join(dataDir, "swarms")
	}
	var lb *swarm.GraphMetricsLeaderboard
	if fi, err := os.Stat(swarmsDir); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("swarm-graphs: stat %q: %w", swarmsDir, err)
		}
		lb = swarm.AggregateGraphMetrics(nil, opts.Top)
		lb.SwarmsDir = swarmsDir
	} else if !fi.IsDir() {
		return fmt.Errorf("swarm-graphs: %q is not a directory", swarmsDir)
	} else {
		lb, err = swarm.ScanSwarmsGraphLeaderboard(swarmsDir, opts.Top)
		if err != nil {
			return err
		}
	}

	if opts.MutationsSet && !opts.Mutations {
		lb.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	if lb.TopLargest == nil {
		lb.TopLargest = []swarm.SwarmGraphRecord{}
	}
	if lb.TopDeepest == nil {
		lb.TopDeepest = []swarm.SwarmGraphRecord{}
	}
	if lb.TopMostMutated == nil {
		lb.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	return writeIndentedJSON(stdout, lb)
}

func runOfflineJevReport(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	target := dataDir
	if strings.TrimSpace(opts.DataDir) == "" {
		if envDB := strings.TrimSpace(decisions.ConfigFromEnv(dataDir).DBPath); envDB != "" {
			target = envDB
		}
	}
	rep, err := server.BuildTelemetryJevReport(ctx, nil, target, server.JevReportFilter{
		Source:            opts.Source,
		Experiment:        strings.TrimSpace(opts.Experiment),
		DisagreementLimit: opts.Disagreements,
		HideDisagreements: opts.DisagreementsSet && opts.Disagreements == 0,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, rep)
}

func runOfflineJevExperiments(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	target := dataDir
	if strings.TrimSpace(opts.DataDir) == "" {
		if envDB := strings.TrimSpace(decisions.ConfigFromEnv(dataDir).DBPath); envDB != "" {
			target = envDB
		}
	}
	rep, err := server.BuildTelemetryJevExperimentsReport(ctx, nil, target, decisions.TaperExperimentFilter{
		ExperimentID:    strings.TrimSpace(opts.Experiment),
		Category:        opts.Category,
		CheckpointGroup: opts.CheckpointGroup,
		Since:           opts.SinceTime,
		Limit:           opts.Limit,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, rep)
}

func runOfflineJevReplay(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	var exps []string
	for _, part := range strings.Split(opts.Experiments, ",") {
		if h := strings.ToLower(strings.TrimSpace(part)); h != "" {
			if !slices.Contains(server.DefaultReplayHooks, h) {
				return fmt.Errorf("unsupported --experiments hook %q (want one of %s)", part, strings.Join(server.DefaultReplayHooks, ", "))
			}
			if !slices.Contains(exps, h) {
				exps = append(exps, h)
			}
		}
	}

	explicitDir := strings.TrimSpace(opts.SwarmsDir)
	swarmsDir := explicitDir
	if swarmsDir == "" {
		swarmsDir = filepath.Join(dataDir, "swarms")
		if _, err := os.Stat(swarmsDir); errors.Is(err, os.ErrNotExist) {
			if len(exps) == 0 {
				exps = slices.Clone(server.DefaultReplayHooks)
			}
			model := strings.TrimSpace(opts.Model)
			if model == "" {
				model = decisions.DefaultModel
			}
			abModel := strings.TrimSpace(opts.ABModel)
			if abModel == "" {
				abModel = decisions.DefaultABModel
			}
			emptySC := decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{}, decisions.DefaultScorecardThresholds())
			emptyExps := make([]decisions.Scorecard, 0, len(exps))
			for _, h := range exps {
				emptyExps = append(emptyExps, decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{Hook: h}, decisions.DefaultScorecardThresholds()))
			}
			return writeIndentedJSON(stdout, &server.ReplayResult{
				Model:         model,
				ABModel:       abModel,
				Scorecard:     emptySC,
				Experiments:   emptyExps,
				Disagreements: []decisions.DisagreementRecord{},
				DryRun:        opts.DryRun,
			})
		}
	}

	var runner *decisions.ShadowRunner
	if !opts.DryRun {
		cfg := decisions.ConfigFromEnv(dataDir)
		cfg.Mode = decisions.ModeShadow
		if m := strings.TrimSpace(opts.Model); m != "" {
			cfg.Model = m
		}
		if ab := strings.TrimSpace(opts.ABModel); ab != "" {
			cfg.ABModel = ab
		}
		var err error
		runner, err = decisions.NewShadowRunner(cfg)
		if err != nil {
			return fmt.Errorf("init jev shadow runner for replay: %w", err)
		}
		defer closeJevShadowRunner(runner)
	}

	res, err := server.ReplayHistoricalSwarms(ctx, swarmsDir, runner, server.ReplayOptions{
		Experiments:       exps,
		Model:             opts.Model,
		ABModel:           opts.ABModel,
		Limit:             opts.Limit,
		DisagreementLimit: opts.Disagreements,
		DryRun:            opts.DryRun,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, res)
}

func writeIndentedJSON(w io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(raw))
	return err
}
