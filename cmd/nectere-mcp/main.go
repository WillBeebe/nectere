// Command nectere-mcp is a zero-dependency MCP 2025-03-26 JSON-RPC 2.0 stdio
// bridge that advertises Nectere's Nexum Swarm tools and forwards tools/call
// requests concurrently over a pooled authenticated loopback HTTP client to the
// running dag-runner sidecar.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const (
	maxConcurrentRequests  = 256
	maxMCPFrameBytes       = 8 * 1024 * 1024
	maxMCPResponseBytes    = 16 << 20
	maxPooledScratchCap    = 64 * 1024
	envMCPComlinkProbe     = "NECTERE_MCP_COMLINK_PROBE"
	envMCPAutoDaemon       = "NECTERE_AUTO_DAEMON"
	envNectereHost         = "NECTERE_HOST"
	defaultComlinkProbeTTL = 1500 * time.Millisecond
	maxToolReplyBytes      = 16 << 20
)

var scratchBufferPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

func getScratchBuffer() *bytes.Buffer {
	buf := scratchBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putScratchBuffer(buf *bytes.Buffer) {
	if buf != nil && buf.Cap() <= maxPooledScratchCap {
		buf.Reset()
		scratchBufferPool.Put(buf)
	}
}

// ComlinkProbeStatus summarizes optional Comlink federation bridge configuration
// and live loopback sidecar health without adding boot latency when unconfigured.
type ComlinkProbeStatus struct {
	Configured         bool      `json:"configured"`
	MaxCalls           int       `json:"max_calls,omitempty"`
	DualLane           bool      `json:"dual_lane,omitempty"`
	SidecarReachable   bool      `json:"sidecar_reachable,omitempty"`
	SelfNumber         string    `json:"self_number,omitempty"`
	OutcomesNegotiated bool      `json:"outcomes_negotiated,omitempty"`
	PeerCount          int       `json:"peer_count,omitempty"`
	EligibleCount      int       `json:"eligible_count,omitempty"`
	CheckedAt          time.Time `json:"checked_at"`
	Error              string    `json:"error,omitempty"`
}

func effectiveMaxConcurrentRequests() int {
	limit := maxConcurrentRequests
	if raw := strings.TrimSpace(os.Getenv("NECTERE_MAX_LOCAL_ACTIVE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 128 {
			if n > 1000 {
				n = 1000
			}
			if scaled := n * 2; scaled > limit {
				limit = scaled
			}
		}
	}
	return limit
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type mcpBridge struct {
	httpClient      *http.Client
	discover        func() (*mcp.RuntimeInfo, string, error)
	ensureDaemon    func(context.Context, daemon.Options) (*mcp.RuntimeInfo, bool, error)
	autoDaemonFn    func() bool
	comlinkConfigFn func() (comlinkbridge.Config, bool)
	retryBase       time.Duration
	probeTimeout    time.Duration

	rtMu         sync.Mutex
	cachedRT     *mcp.RuntimeInfo
	runtimeStale bool
	probeMu      sync.RWMutex
	lastProbe    *ComlinkProbeStatus

	// sessionID is the hook-less caller identity forwarded as
	// mcp.HeaderBridgeSession (see resolveBridgeSessionID). Empty disables it.
	sessionID string

	profileMu  sync.RWMutex
	mcpProfile string
	notifyFn   func(any)
}

func (b *mcpBridge) effectiveMCPProfile() string {
	b.profileMu.RLock()
	p := b.mcpProfile
	b.profileMu.RUnlock()
	if strings.TrimSpace(p) != "" {
		return mcp.NormalizeMCPProfile(p)
	}
	return mcp.MCPProfileFromEnv()
}

func (b *mcpBridge) setNotifyFn(fn func(any)) {
	b.profileMu.Lock()
	b.notifyFn = fn
	b.profileMu.Unlock()
}

// SetMCPProfile updates the active role-scoped tool profile on this stdio bridge
// and emits a JSON-RPC notifications/tools/list_changed notification when changed.
func (b *mcpBridge) SetMCPProfile(profile string) bool {
	next := mcp.NormalizeMCPProfile(profile)
	b.profileMu.Lock()
	prev := b.mcpProfile
	if strings.TrimSpace(prev) == "" {
		prev = mcp.MCPProfileFromEnv()
	} else {
		prev = mcp.NormalizeMCPProfile(prev)
	}
	b.mcpProfile = next
	fn := b.notifyFn
	b.profileMu.Unlock()
	if prev != next && fn != nil {
		fn(map[string]any{
			"jsonrpc": "2.0",
			"method":  "notifications/tools/list_changed",
		})
		return true
	}
	return prev != next
}

func newMCPBridge() *mcpBridge {
	// Plain-HTTP loopback Transport (avoid cloning http.DefaultTransport TLS/HTTP2 config).
	tr := &http.Transport{
		Proxy: nil, // Strictly loopback 127.0.0.1 daemon calls must never traverse HTTP_PROXY.
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     15 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	maxPerHost := effectiveMaxConcurrentRequests()
	maxIdle := 512
	if maxPerHost*2 > maxIdle {
		maxIdle = maxPerHost * 2
	}
	tr.Proxy = nil // Strictly loopback 127.0.0.1 daemon calls must never traverse HTTP_PROXY.
	tr.MaxIdleConns = maxIdle
	tr.MaxIdleConnsPerHost = maxPerHost
	tr.IdleConnTimeout = 90 * time.Second
	discover := mcp.DiscoverRuntime
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envNectereHost))) {
	case daemon.HostAgentPlugins:
		discover = activeconv.DiscoverAgentPluginsRuntime
	case daemon.HostCodex, "openai-codex":
		discover = activeconv.DiscoverCodexRuntime
	case daemon.HostClaude, "claude-code", "claude-cli":
		discover = activeconv.DiscoverClaudeRuntime
	case daemon.HostOpenCode, "opencode-cli":
		discover = activeconv.DiscoverOpenCodeRuntime
	case daemon.HostAntigravity, "agy", "antigravity":
		discover = activeconv.DiscoverAntigravityRuntime
	case "":
		if hasAntigravityRuntimeMarkers() {
			discover = activeconv.DiscoverAntigravityRuntime
		}
	}
	return &mcpBridge{
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   300 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				// Keep the tool payload and sidecar token on the original request.
				return http.ErrUseLastResponse
			},
		},
		discover:        discover,
		ensureDaemon:    daemon.EnsureRunning,
		autoDaemonFn:    shouldAutoStartDaemon,
		comlinkConfigFn: comlinkbridge.ConfigFromEnv,
		retryBase:       400 * time.Millisecond,
		probeTimeout:    defaultComlinkProbeTTL,
		sessionID:       resolveBridgeSessionID(),
	}
}

func hasAntigravityRuntimeMarkers() bool {
	for _, key := range []string{
		"ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	if d := strings.TrimSpace(os.Getenv("PLUGIN_DATA")); d != "" {
		sl := filepath.ToSlash(d)
		if strings.Contains(sl, "/.gemini/") {
			return true
		}
	}
	if exe, err := os.Executable(); err == nil {
		if strings.Contains(filepath.ToSlash(exe), "/.gemini/") {
			return true
		}
	}
	return false
}

func isCallerIdentityRejection(out mcp.CallResult) bool {
	if !out.IsError {
		return false
	}
	for _, blk := range out.Content {
		if strings.Contains(blk.Text, "caller identity verification failed") {
			return true
		}
	}
	return false
}

func shouldAutoStartDaemon() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envMCPAutoDaemon))) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	if raw := strings.TrimSpace(os.Getenv(envNectereHost)); raw != "" {
		norm := daemon.NormalizeHost(raw)
		return norm == daemon.HostCodex || norm == daemon.HostCursor || norm == daemon.HostClaude || norm == daemon.HostOpenCode
	}
	return false
}

func (b *mcpBridge) autoDaemonEnabled() bool {
	if b != nil && b.autoDaemonFn != nil {
		return b.autoDaemonFn()
	}
	return shouldAutoStartDaemon()
}

func (b *mcpBridge) comlinkConfigured() bool {
	cfgFn := comlinkbridge.ConfigFromEnv
	if b != nil && b.comlinkConfigFn != nil {
		cfgFn = b.comlinkConfigFn
	}
	_, ok := cfgFn()
	return ok
}

func inferPluginRoot(host string) string {
	if strings.TrimSpace(host) == "" {
		host = daemon.ResolveHost("")
	}
	for _, k := range activeconv.PluginRootEnvKeys(host) {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return filepath.Clean(v)
		}
	}
	return ""
}

func (b *mcpBridge) ensureDaemonRunning() (*mcp.RuntimeInfo, error) {
	if b == nil || b.ensureDaemon == nil {
		return nil, errors.New("daemon auto-start unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	host := strings.TrimSpace(os.Getenv(envNectereHost))
	normHost := daemon.NormalizeHost(host)
	dataDir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
	if dataDir == "" {
		switch normHost {
		case "", daemon.HostAuto:
			if claudeData := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); claudeData != "" {
				dataDir = claudeData
				host = daemon.HostClaude
				normHost = daemon.HostClaude
			}
		case daemon.HostClaude:
			dataDir = strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA"))
		}
	}
	resolvedHost := daemon.ResolveHost(host)
	pluginRoot := inferPluginRoot(resolvedHost)
	opts := daemon.Options{
		Host:       host,
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
	}
	switch daemon.NormalizeHost(opts.Host) {
	case daemon.HostCodex:
		opts.RuntimeFile = strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE"))
	}
	rt, _, err := b.ensureDaemon(ctx, opts)
	if err != nil {
		return nil, err
	}
	if rt == nil {
		return nil, errors.New("daemon.EnsureRunning returned nil runtime")
	}
	return rt, nil
}

func comlinkProbeEnvEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envMCPComlinkProbe))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func comlinkDualLaneEnvEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkDualLane))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// ProbeComlink runs a fast, bounded Comlink federation status check.
// When Comlink is unconfigured, it returns immediately with zero I/O or network traffic.
func (b *mcpBridge) ProbeComlink(ctx context.Context) ComlinkProbeStatus {
	now := time.Now().UTC()
	cfgFn := b.comlinkConfigFn
	if cfgFn == nil {
		cfgFn = comlinkbridge.ConfigFromEnv
	}
	cfg, configured := cfgFn()
	if !configured {
		st := ComlinkProbeStatus{
			Configured: false,
			CheckedAt:  now,
		}
		b.probeMu.Lock()
		cp := st
		b.lastProbe = &cp
		b.probeMu.Unlock()
		return st
	}
	st := ComlinkProbeStatus{
		Configured: true,
		MaxCalls:   cfg.MaxCalls,
		DualLane:   comlinkDualLaneEnvEnabled(),
		CheckedAt:  now,
	}
	timeout := b.probeTimeout
	if timeout <= 0 {
		timeout = defaultComlinkProbeTTL
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	rt, err := b.getRuntime()
	if err != nil {
		st.Error = err.Error()
		b.storeProbeStatus(st)
		return st
	}
	payload, _ := json.Marshal(map[string]any{
		"name":      "nex_federation_peers",
		"arguments": map[string]any{"include_offline": true},
	})
	url := fmt.Sprintf("http://127.0.0.1:%d/api/mcp/call", rt.Port)
	httpReq, err := http.NewRequestWithContext(probeCtx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		st.Error = err.Error()
		b.storeProbeStatus(st)
		return st
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Sidecar-Token", rt.Token)

	resp, err := b.httpClient.Do(httpReq)
	if err != nil {
		st.Error = err.Error()
		b.storeProbeStatus(st)
		return st
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		st.Error = fmt.Sprintf("sidecar HTTP %d", resp.StatusCode)
		b.storeProbeStatus(st)
		return st
	}
	st.SidecarReachable = true
	var callRes struct {
		IsError           bool `json:"isError"`
		StructuredContent struct {
			Configured         bool   `json:"configured"`
			SelfNumber         string `json:"self_number"`
			DualLaneEnabled    bool   `json:"dual_lane_enabled"`
			OutcomesNegotiated bool   `json:"outcomes_negotiated"`
			MaxCalls           int    `json:"max_calls"`
			Count              int    `json:"count"`
			EligibleCount      int    `json:"eligible_count"`
		} `json:"structuredContent"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&callRes); err != nil {
		st.Error = "decode probe response: " + err.Error()
		b.storeProbeStatus(st)
		return st
	}
	if !callRes.IsError {
		sc := callRes.StructuredContent
		if sc.MaxCalls > 0 {
			st.MaxCalls = sc.MaxCalls
		}
		st.DualLane = sc.DualLaneEnabled || st.DualLane
		st.SelfNumber = sc.SelfNumber
		st.OutcomesNegotiated = sc.OutcomesNegotiated
		st.PeerCount = sc.Count
		st.EligibleCount = sc.EligibleCount
	}
	b.storeProbeStatus(st)
	return st
}

func (b *mcpBridge) storeProbeStatus(st ComlinkProbeStatus) {
	b.probeMu.Lock()
	cp := st
	b.lastProbe = &cp
	b.probeMu.Unlock()
}

func (b *mcpBridge) LastComlinkProbe() *ComlinkProbeStatus {
	b.probeMu.RLock()
	defer b.probeMu.RUnlock()
	if b.lastProbe == nil {
		return nil
	}
	cp := *b.lastProbe
	return &cp
}

func (b *mcpBridge) discoverRuntime() (*mcp.RuntimeInfo, error) {
	if b.discover == nil {
		return nil, errors.New("runtime discovery unavailable")
	}
	rt, _, err := b.discover()
	if err == nil && rt == nil {
		err = errors.New("runtime discovery returned no endpoint")
	}
	return rt, err
}

// Resolve a cold or invalidated endpoint once for concurrent callers. HTTP
// forwarding proceeds after releasing the cache lock.
func (b *mcpBridge) getRuntime() (*mcp.RuntimeInfo, error) {
	b.rtMu.Lock()
	defer b.rtMu.Unlock()
	if b.cachedRT != nil {
		return b.cachedRT, nil
	}

	lookup := b.discoverRuntime
	var fallback func() (*mcp.RuntimeInfo, error)
	if b.autoDaemonEnabled() && b.ensureDaemon != nil {
		fallback = b.ensureDaemonRunning
		if b.runtimeStale {
			// A runtime file can still describe an endpoint that just failed.
			// Let the daemon health check repair it before reading it again.
			lookup, fallback = fallback, lookup
		}
	}
	rt, err := lookup()
	if err != nil && fallback != nil {
		firstErr := err
		rt, err = fallback()
		if err != nil {
			err = errors.Join(firstErr, err)
		}
	}
	b.runtimeStale = err != nil
	if err != nil {
		return nil, err
	}
	b.cachedRT = rt
	return rt, nil
}

func (b *mcpBridge) invalidateRuntime(stale *mcp.RuntimeInfo) {
	b.rtMu.Lock()
	if b.cachedRT == stale {
		b.cachedRT = nil
		b.runtimeStale = true
	}
	b.rtMu.Unlock()
}

func registerProfileHostAliases() {
	p := modelprofile.Active()
	if len(p.HostAliases) == 0 {
		return
	}
	keys := make([]string, 0, len(p.HostAliases))
	for k := range p.HostAliases {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, alias := range keys {
		trimmedAlias := strings.TrimSpace(alias)
		canonical := strings.TrimSpace(p.HostAliases[alias])
		if trimmedAlias == "" || canonical == "" {
			continue
		}
		dataDir := strings.TrimSpace(p.HostDataDirs[alias])
		if dataDir == "" {
			dataDir = strings.TrimSpace(p.HostDataDirs[strings.ToLower(trimmedAlias)])
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[nectere-mcp] warning: skip invalid modelprofile daemon host alias %q -> %q: %v", trimmedAlias, canonical, r)
				}
			}()
			daemon.RegisterHostAlias(trimmedAlias, canonical, dataDir)
		}()
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[nectere-mcp] warning: skip invalid modelprofile harness host alias %q -> %q: %v", trimmedAlias, canonical, r)
				}
			}()
			harness.RegisterAlias(trimmedAlias, canonical)
		}()
	}
}

func main() {
	registerProfileHostAliases()
	if len(os.Args) == 2 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("nectere-mcp %s\n", activeconv.BinaryVersion)
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "--probe-comlink" || os.Args[1] == "--comlink-status") {
		st := newMCPBridge().ProbeComlink(context.Background())
		_ = json.NewEncoder(os.Stdout).Encode(st)
		return
	}
	serveStdio(os.Stdin, os.Stdout, newMCPBridge())
}

var errFrameTooLarge = errors.New("stdio frame exceeds max size")

// readStdioFrame reads one newline-delimited frame from br without retaining a
// permanently grown 8 MiB scanner buffer across the lifetime of the process.
func readStdioFrame(br *bufio.Reader, maxBytes int) ([]byte, func(), error) {
	frag, err := br.ReadSlice('\n')
	if err != bufio.ErrBufferFull {
		return bytes.TrimSpace(frag), nil, err
	}
	buf := getScratchBuffer()
	tooLarge := false
	for {
		if !tooLarge {
			if buf.Len()+len(frag) > maxBytes {
				tooLarge = true
				buf.Reset()
			} else {
				_, _ = buf.Write(frag)
			}
		}
		if err != bufio.ErrBufferFull {
			if tooLarge {
				putScratchBuffer(buf)
				if err == nil || errors.Is(err, io.EOF) {
					return nil, nil, errFrameTooLarge
				}
				return nil, nil, err
			}
			trimmed := bytes.TrimSpace(buf.Bytes())
			return trimmed, func() { putScratchBuffer(buf) }, err
		}
		frag, err = br.ReadSlice('\n')
	}
}

func serveStdio(r io.Reader, w io.Writer, bridge *mcpBridge) {
	br := bufio.NewReaderSize(r, 16*1024)
	enc := json.NewEncoder(w)

	var writeMu sync.Mutex
	writeResp := func(resp rpcResponse) {
		writeMu.Lock()
		_ = enc.Encode(resp)
		writeMu.Unlock()
	}
	bridge.setNotifyFn(func(msg any) {
		writeMu.Lock()
		_ = enc.Encode(msg)
		writeMu.Unlock()
	})
	defer bridge.setNotifyFn(nil)

	sem := make(chan struct{}, effectiveMaxConcurrentRequests())
	var allWG sync.WaitGroup

	type callerBarrier struct {
		curWG  *sync.WaitGroup
		active int
	}
	var callersMu sync.Mutex
	callers := make(map[string]*callerBarrier)
	getCallerLocked := func(key string) *callerBarrier {
		cb := callers[key]
		if cb == nil {
			cb = &callerBarrier{curWG: &sync.WaitGroup{}}
			callers[key] = cb
		}
		cb.active++
		return cb
	}
	releaseCaller := func(key string) {
		callersMu.Lock()
		if cb := callers[key]; cb != nil {
			cb.active--
			if cb.active <= 0 {
				delete(callers, key)
			}
		}
		callersMu.Unlock()
	}

	var cancelMu sync.Mutex
	activeCancels := make(map[string]context.CancelFunc)
	registerCancel := func(idKey string) (context.Context, func()) {
		ctx, cancel := context.WithCancel(context.Background())
		cancelMu.Lock()
		activeCancels[idKey] = cancel
		cancelMu.Unlock()
		return ctx, func() {
			cancelMu.Lock()
			delete(activeCancels, idKey)
			cancelMu.Unlock()
			cancel()
		}
	}
	cancelByID := func(idKey string) {
		cancelMu.Lock()
		cancel := activeCancels[idKey]
		delete(activeCancels, idKey)
		cancelMu.Unlock()
		if cancel != nil {
			cancel()
		}
	}

	for {
		trimmed, release, readErr := readStdioFrame(br, maxMCPFrameBytes)
		if errors.Is(readErr, errFrameTooLarge) {
			writeResp(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: frame exceeds 8 MiB limit"},
			})
			continue
		}
		if len(trimmed) > 0 {
			var req rpcRequest
			unmarshalErr := json.Unmarshal(trimmed, &req)
			if release != nil {
				release()
			}
			if unmarshalErr != nil {
				writeResp(rpcResponse{
					JSONRPC: "2.0",
					Error:   &rpcError{Code: -32700, Message: "parse error: " + unmarshalErr.Error()},
				})
				if readErr != nil {
					break
				}
				continue
			}
			// Notifications have no id and expect no reply. Handle MCP cancellation
			// notifications so canceled tool calls abort while waiting behind barriers
			// or in-flight rather than executing after client cancellation.
			idKey := string(bytes.TrimSpace(req.ID))
			if len(idKey) == 0 || idKey == "null" {
				if req.Method == "notifications/cancelled" {
					var cp struct {
						RequestID json.RawMessage `json:"requestId"`
					}
					if json.Unmarshal(req.Params, &cp) == nil {
						if targetID := string(bytes.TrimSpace(cp.RequestID)); targetID != "" && targetID != "null" {
							cancelByID(targetID)
						}
					}
				}
			} else if req.Method != "tools/call" {
				// Local non-I/O protocol control methods execute inline to preserve handshake ordering.
				writeResp(bridge.handleRequestContext(context.Background(), req))
			} else {
				callerKey, isWait := parseToolCallRouting(req.Params)
				reqCtx, cleanupCancel := registerCancel(idKey)
				if isWait {
					// nex_wait acts as a per-caller ordering barrier for previously pipelined
					// tool calls from the same _caller_conv_id so unrelated conversations
					// cannot stall one another. Acquire sem only after waitPrev finishes so
					// blocked waits cannot starve the shared concurrency pool.
					callersMu.Lock()
					cb := getCallerLocked(callerKey)
					prevWG := cb.curWG
					cb.curWG = &sync.WaitGroup{}
					callersMu.Unlock()
					allWG.Add(1)
					go func(r rpcRequest, key string, waitPrev *sync.WaitGroup, ctx context.Context, cleanup func()) {
						defer allWG.Done()
						defer cleanup()
						defer releaseCaller(key)
						done := make(chan struct{})
						go func() {
							waitPrev.Wait()
							close(done)
						}()
						select {
						case <-done:
						case <-ctx.Done():
							return
						}
						select {
						case sem <- struct{}{}:
							defer func() { <-sem }()
						case <-ctx.Done():
							return
						}
						if ctx.Err() != nil {
							return
						}
						resp := bridge.handleRequestContext(ctx, r)
						if ctx.Err() != nil {
							return
						}
						writeResp(resp)
					}(req, callerKey, prevWG, reqCtx, cleanupCancel)
				} else {
					callersMu.Lock()
					cb := getCallerLocked(callerKey)
					batchWG := cb.curWG
					batchWG.Add(1)
					callersMu.Unlock()
					allWG.Add(1)
					go func(r rpcRequest, key string, w *sync.WaitGroup, ctx context.Context, cleanup func()) {
						defer allWG.Done()
						defer w.Done()
						defer cleanup()
						defer releaseCaller(key)
						select {
						case sem <- struct{}{}:
							defer func() { <-sem }()
						case <-ctx.Done():
							return
						}
						if ctx.Err() != nil {
							return
						}
						resp := bridge.handleRequestContext(ctx, r)
						if ctx.Err() != nil {
							return
						}
						writeResp(resp)
					}(req, callerKey, batchWG, reqCtx, cleanupCancel)
				}
			}
		} else if release != nil {
			release()
		}
		if readErr != nil {
			break
		}
	}
	allWG.Wait()
}

func parseToolCallRouting(rawParams json.RawMessage) (callerKey string, isWait bool) {
	if len(rawParams) == 0 {
		return "", false
	}
	var p struct {
		Name      string `json:"name"`
		Arguments struct {
			CallerConvID string `json:"_caller_conv_id"`
		} `json:"arguments"`
	}
	if err := json.Unmarshal(rawParams, &p); err != nil {
		return "", false
	}
	return strings.TrimSpace(p.Arguments.CallerConvID), mcp.NormalizeToolName(p.Name) == "nex_wait"
}

func (b *mcpBridge) handleRequest(req rpcRequest) rpcResponse {
	return b.handleRequestContext(context.Background(), req)
}

func (b *mcpBridge) handleRequestContext(ctx context.Context, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		caps := map[string]any{
			"tools": map[string]any{"listChanged": true},
			"resources": map[string]any{
				"subscribe":   false,
				"listChanged": false,
			},
			"extensions": map[string]any{
				"io.modelcontextprotocol/ui": map[string]any{
					"mimeTypes": []string{mcp.MCPAppMimeType},
				},
			},
		}
		cfgFn := b.comlinkConfigFn
		if cfgFn == nil {
			cfgFn = comlinkbridge.ConfigFromEnv
		}
		if cfg, ok := cfgFn(); ok {
			caps["experimental"] = map[string]any{
				"comlink.fyi/bridge": map[string]any{
					"configured": true,
					"max_calls":  cfg.MaxCalls,
					"dual_lane":  comlinkDualLaneEnvEnabled(),
				},
			}
			if comlinkProbeEnvEnabled() {
				go func() {
					_ = b.ProbeComlink(context.Background())
				}()
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities":    caps,
				"serverInfo": map[string]any{
					"name":    "nectere",
					"version": activeconv.BinaryVersion,
				},
			},
		}

	case "nectere/comlink_probe", "comlink/status":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  b.ProbeComlink(context.Background()),
		}

	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}

	case "tools/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  mcp.ToolDefinitionsListJSONWithOptions(b.effectiveMCPProfile(), b.comlinkConfigured()),
		}

	case "resources/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  mcp.MCPAppResourceDefinitionsListJSONForMesh(b.comlinkConfigured()),
		}

	case "resources/read":
		var params struct {
			URI string `json:"uri"`
		}
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return rpcResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &rpcError{Code: -32602, Message: "invalid resources/read params: " + err.Error()},
				}
			}
		}
		if strings.TrimSpace(params.URI) == "" {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid resources/read params: uri is required"},
			}
		}
		content, err := mcp.ReadMCPAppResource(params.URI)
		if err != nil {
			code := -32603
			if errors.Is(err, mcp.ErrResourceNotFound) {
				code = -32002
			}
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: code, Message: err.Error()},
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"contents": []mcp.ResourceContent{content},
			},
		}

	case "tools/call":
		trimmed := bytes.TrimSpace(req.Params)
		if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' || !json.Valid(trimmed) {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"},
			}
		}
		// Forward raw json.RawMessage params and pass 2xx json.RawMessage verbatim
		// without unmarshaling into mcp.CallResult/map[string]any and re-marshaling.
		rawRes := b.forwardToolPayloadRawWithContext(ctx, trimmed)
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  rawRes,
		}

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (b *mcpBridge) forwardToolCall(toolName string, args map[string]any) mcp.CallResult {
	payload, err := json.Marshal(map[string]any{
		"name":      toolName,
		"arguments": args,
	})
	if err != nil {
		return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error marshaling request: " + err.Error()}}}
	}
	raw := b.forwardToolPayloadRaw(payload)
	var out mcp.CallResult
	if err := json.Unmarshal(raw, &out); err != nil {
		return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error decoding sidecar response: " + err.Error()}}}
	}
	return out
}

func errorCallResultJSON(msg string) json.RawMessage {
	raw, err := json.Marshal(mcp.CallResult{
		IsError: true,
		Content: []mcp.ContentBlock{{Type: "text", Text: msg}},
	})
	if err != nil {
		return json.RawMessage(`{"isError":true,"content":[{"type":"text","text":"internal error"}]}`)
	}
	return json.RawMessage(raw)
}

func (b *mcpBridge) forwardToolPayloadRaw(payload []byte) json.RawMessage {
	return b.forwardToolPayloadRawWithContext(context.Background(), payload)
}

func (b *mcpBridge) forwardToolPayloadRawWithContext(ctx context.Context, payload []byte) json.RawMessage {
	raw, err := json.Marshal(b.forwardToolPayloadWithContext(ctx, payload))
	if err != nil {
		return errorCallResultJSON("Error encoding sidecar response: " + err.Error())
	}
	return json.RawMessage(raw)
}

func (b *mcpBridge) forwardToolPayload(payload []byte) mcp.CallResult {
	return b.forwardToolPayloadWithContext(context.Background(), payload)
}

func (b *mcpBridge) forwardToolPayloadWithContext(ctx context.Context, payload []byte) mcp.CallResult {
	tool, replaySafe := mcp.ToolReplayPolicy(payload)
	retryBase := b.retryBase
	if retryBase <= 0 {
		retryBase = 400 * time.Millisecond
	}

	var lastErr error
	// Recover from sidecar restarts without repeating a possibly applied call.
	for attempt := 0; attempt < 4; attempt++ {
		if ctx.Err() != nil {
			return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error: request canceled"}}}
		}
		if attempt > 0 {
			timer := time.NewTimer(time.Duration(attempt) * retryBase)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error: request canceled"}}}
			}
		}
		rt, err := b.getRuntime()
		if err != nil {
			lastErr = err
			continue
		}
		url := fmt.Sprintf("http://127.0.0.1:%d/api/mcp/call", rt.Port)
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			lastErr = err
			continue
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("X-Sidecar-Token", rt.Token)
		if b.sessionID != "" {
			httpReq.Header.Set(mcp.HeaderBridgeSession, b.sessionID)
		}
		var gotConn atomic.Bool
		httpReq = httpReq.WithContext(httptrace.WithClientTrace(httpReq.Context(), &httptrace.ClientTrace{
			GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) },
		}))

		resp, err := b.httpClient.Do(httpReq)
		if err != nil {
			if ctx.Err() != nil {
				return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error: request canceled"}}}
			}
			b.invalidateRuntime(rt)
			// A failed dial before any connection was assigned cannot have sent the call.
			var opErr *net.OpError
			dialFailed := !gotConn.Load() && errors.As(err, &opErr) && opErr.Op == "dial"
			if !replaySafe && !dialFailed {
				return unknownToolOutcome(tool, err)
			}
			lastErr = err
			continue
		}
		// The sidecar rejects an invalid envelope before dispatch.
		if resp.StatusCode == http.StatusBadRequest {
			var rejection struct {
				Error string `json:"error"`
			}
			_ = json.NewDecoder(io.LimitReader(resp.Body, 1024)).Decode(&rejection)
			resp.Body.Close()
			message := "Sidecar rejected the tool request (HTTP 400)"
			if rejection.Error != "" {
				message += ": " + rejection.Error
			}
			return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: message}}}
		}
		out, err := readToolReply(resp)
		if err == nil {
			// Caller HMAC identity rejection happens pre-dispatch; invalidate
			// any stale/wrong-daemon cached runtime so sidecar restarts or key
			// rotations recover immediately instead of staying wedged.
			if isCallerIdentityRejection(out) {
				b.invalidateRuntime(rt)
				if attempt < 3 {
					lastErr = errors.New("caller identity verification failed")
					continue
				}
			}
			return out
		}
		b.invalidateRuntime(rt)
		// On this endpoint authentication and binding reject the request before tool dispatch.
		authRejected := resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden
		if !replaySafe && !authRejected {
			return unknownToolOutcome(tool, err)
		}
		lastErr = err
	}
	return mcp.CallResult{
		IsError: true,
		Content: []mcp.ContentBlock{{Type: "text", Text: fmt.Sprintf("Nectere sidecar unavailable (%v). Ensure the Nectere plugin is enabled in Antigravity Hub.", lastErr)}},
	}
}

func readToolReply(resp *http.Response) (mcp.CallResult, error) {
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return mcp.CallResult{}, fmt.Errorf("sidecar HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxToolReplyBytes+1))
	if err != nil {
		return mcp.CallResult{}, fmt.Errorf("read sidecar response: %w", err)
	}
	if len(body) > maxToolReplyBytes {
		return mcp.CallResult{}, fmt.Errorf("sidecar response exceeds %d bytes", maxToolReplyBytes)
	}
	var reply struct {
		mcp.CallResult
		Content []struct {
			Type string  `json:"type"`
			Text *string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return mcp.CallResult{}, fmt.Errorf("decode sidecar response: %w", err)
	}
	if reply.Content == nil {
		return mcp.CallResult{}, errors.New("invalid sidecar response: missing content array")
	}
	out := reply.CallResult
	out.Content = make([]mcp.ContentBlock, len(reply.Content))
	for i, block := range reply.Content {
		if block.Type != "text" || block.Text == nil {
			return mcp.CallResult{}, errors.New("invalid sidecar response: expected text content")
		}
		out.Content[i] = mcp.ContentBlock{Type: block.Type, Text: *block.Text}
	}
	return out, nil
}

func unknownToolOutcome(name string, cause error) mcp.CallResult {
	if name == "" {
		name = "tools/call"
	}
	return mcp.CallResult{
		IsError:           true,
		StructuredContent: map[string]any{"code": "outcome_unknown"},
		Content: []mcp.ContentBlock{{Type: "text", Text: fmt.Sprintf(
			"Outcome unknown for %q (%v). The sidecar may have applied the call. Verify the resulting state before retrying.", name, cause)}},
	}
}
