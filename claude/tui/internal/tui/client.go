package tui

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

func trimSpace(s string) string { return strings.TrimSpace(s) }

// DaemonConfig configures daemon discovery / ensure and SSE backoff behavior.
type DaemonConfig struct {
	Host             string
	DataDir          string
	RuntimeFile      string
	NoDaemon         bool
	DagCtlBin        string
	SwarmID          string
	EventBaseBackoff time.Duration
	EventMaxBackoff  time.Duration
	RecycleBackoff   time.Duration
	EvictedBackoff   time.Duration
}

// DaemonClient manages loopback HTTP REST calls and dual SSE streams to dag-runner.
type DaemonClient struct {
	baseURL      string
	dashboardURL string
	dataDir      string
	token        string
	hmacKey      string
	host         string
	pid          int
	port         int

	httpClient *http.Client
	sseClient  *http.Client

	eventBaseBackoff time.Duration
	eventMaxBackoff  time.Duration
	recycleBackoff   time.Duration
	evictedBackoff   time.Duration

	cfg              DaemonConfig
	canRediscover    bool
	dashboardSwarmID string
	rediscoverMu     sync.Mutex

	mu sync.RWMutex
}

// NewLoopbackTransport returns an http.Transport strictly bound to loopback with
// Proxy disabled so HTTP_PROXY/HTTPS_PROXY never intercept daemon credentials.
func NewLoopbackTransport() *http.Transport {
	return &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     30 * time.Second,
		ForceAttemptHTTP2:   false,
	}
}

// NewDaemonClientWithURL constructs a DaemonClient targeting an explicit loopback
// URL (primarily for tests using httptest.Server).
func NewDaemonClientWithURL(baseURL, token, hmacKey string, cfg DaemonConfig) (*DaemonClient, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if !IsLoopbackURL(trimmed) {
		return nil, fmt.Errorf("tui: refusing non-loopback daemon URL %q", baseURL)
	}
	if strings.TrimSpace(hmacKey) == "" {
		hmacKey = strings.TrimSpace(token)
	}
	trimmedTok := strings.TrimSpace(token)
	swarmID := strings.TrimSpace(cfg.SwarmID)
	dashURL := trimmed + "/?token=" + url.QueryEscape(trimmedTok)
	if swarmID != "" {
		dashURL += "&swarm=" + url.QueryEscape(swarmID)
	}
	resolvedHost := firstNonEmptyStr(cfg.Host, "claude")
	savedCfg := DaemonConfig{
		Host:             resolvedHost,
		DataDir:          strings.TrimSpace(cfg.DataDir),
		RuntimeFile:      strings.TrimSpace(cfg.RuntimeFile),
		NoDaemon:         cfg.NoDaemon,
		DagCtlBin:        strings.TrimSpace(cfg.DagCtlBin),
		SwarmID:          swarmID,
		EventBaseBackoff: cfg.EventBaseBackoff,
		EventMaxBackoff:  cfg.EventMaxBackoff,
		RecycleBackoff:   cfg.RecycleBackoff,
		EvictedBackoff:   cfg.EvictedBackoff,
	}
	c := &DaemonClient{
		baseURL:      trimmed,
		dashboardURL: dashURL,
		dataDir:      savedCfg.DataDir,
		token:        trimmedTok,
		hmacKey:      strings.TrimSpace(hmacKey),
		host:         resolvedHost,
		httpClient: &http.Client{
			Transport: NewLoopbackTransport(),
			Timeout:   30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		sseClient: &http.Client{
			Transport: NewLoopbackTransport(),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		eventBaseBackoff: defaultDuration(cfg.EventBaseBackoff, 1500*time.Millisecond),
		eventMaxBackoff:  defaultDuration(cfg.EventMaxBackoff, 12*time.Second),
		recycleBackoff:   defaultDuration(cfg.RecycleBackoff, 300*time.Millisecond),
		evictedBackoff:   defaultDuration(cfg.EvictedBackoff, 15*time.Second),
		cfg:              savedCfg,
		canRediscover:    savedCfg.RuntimeFile != "" || savedCfg.DataDir != "" || savedCfg.DagCtlBin != "",
		dashboardSwarmID: swarmID,
	}
	if u, err := url.Parse(trimmed); err == nil {
		if p, err := strconv.Atoi(u.Port()); err == nil {
			c.port = p
		}
	}
	return c, nil
}

func defaultDuration(v, d time.Duration) time.Duration {
	if v > 0 {
		return v
	}
	return d
}

// ConnectDaemon discovers or starts the Nectere daemon using `dag-ctl daemon
// ensure --host <host> --json`, or reads `runtime.json` directly when
// cfg.NoDaemon is true, and loads the HMAC signing key from `<data_dir>/hmac_key`
// (or `<data_dir>/hmac.key` / `runtime.hmac_key` / fallback `runtime.token`).
func ConnectDaemon(ctx context.Context, cfg DaemonConfig) (*DaemonClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	host := firstNonEmptyStr(cfg.Host, "claude")

	var (
		baseURL      string
		dashURL      string
		dataDir      string
		rt           *RuntimeInfo
		resolvedHost = host
	)

	if cfg.NoDaemon {
		loadedRT, rtPath, err := discoverRuntimeDirect(host, cfg.DataDir, cfg.RuntimeFile)
		if err != nil {
			return nil, err
		}
		rt = loadedRT
		dataDir = firstNonEmptyStr(cfg.DataDir, filepath.Dir(rtPath))
		baseURL = fmt.Sprintf("http://127.0.0.1:%d", rt.Port)
		dashURL = formatDashboardURL(rt, cfg.SwarmID)
		resolvedHost = firstNonEmptyStr(rt.Host, host)
	} else {
		ens, err := runDagCtlEnsure(ctx, cfg)
		if err != nil {
			return nil, err
		}
		rt = ens.Runtime
		if rt == nil {
			rt = &RuntimeInfo{Port: ens.Port, PID: ens.PID, Host: ens.Host}
		}
		if rt.Port <= 0 {
			rt.Port = ens.Port
		}
		if rt.PID <= 0 {
			rt.PID = ens.PID
		}
		dataDir = firstNonEmptyStr(ens.DataDir, cfg.DataDir)
		if dataDir == "" && strings.TrimSpace(cfg.RuntimeFile) != "" {
			dataDir = filepath.Dir(filepath.Clean(cfg.RuntimeFile))
		}
		baseURL = firstNonEmptyStr(strings.TrimSpace(ens.URL), fmt.Sprintf("http://127.0.0.1:%d", rt.Port))
		dashURL = firstNonEmptyStr(strings.TrimSpace(ens.DashboardURL), formatDashboardURL(rt, cfg.SwarmID))
		resolvedHost = firstNonEmptyStr(ens.Host, rt.Host, host)
	}

	if rt == nil || rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
		return nil, errors.New("tui: daemon runtime missing port or token")
	}
	if !IsLoopbackURL(baseURL) {
		return nil, fmt.Errorf("tui: refusing non-loopback daemon URL %q", baseURL)
	}

	hmacKey := loadHMACKey(dataDir, rt)
	c, err := NewDaemonClientWithURL(baseURL, rt.Token, hmacKey, DaemonConfig{
		Host:             resolvedHost,
		DataDir:          dataDir,
		RuntimeFile:      cfg.RuntimeFile,
		NoDaemon:         cfg.NoDaemon,
		DagCtlBin:        cfg.DagCtlBin,
		SwarmID:          cfg.SwarmID,
		EventBaseBackoff: cfg.EventBaseBackoff,
		EventMaxBackoff:  cfg.EventMaxBackoff,
		RecycleBackoff:   cfg.RecycleBackoff,
		EvictedBackoff:   cfg.EvictedBackoff,
	})
	if err != nil {
		return nil, err
	}
	c.canRediscover = true
	c.pid = rt.PID
	c.port = rt.Port
	if dashURL != "" {
		c.dashboardURL = dashURL
	}
	return c, nil
}

func runDagCtlEnsure(ctx context.Context, cfg DaemonConfig) (*EnsureDaemonResponse, error) {
	bin, err := resolveDagCtlBinary(cfg.DagCtlBin)
	if err != nil {
		return nil, err
	}
	host := firstNonEmptyStr(cfg.Host, "claude")
	args := []string{"daemon", "ensure", "--host", host, "--json"}
	if dd := strings.TrimSpace(cfg.DataDir); dd != "" {
		args = append(args, "--data-dir", dd)
	}
	if rf := strings.TrimSpace(cfg.RuntimeFile); rf != "" {
		args = append(args, "--runtime-file", rf)
	}
	if sw := strings.TrimSpace(cfg.SwarmID); sw != "" {
		args = append(args, "--swarm", sw)
	}

	ensCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ensCtx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		if msg != "" {
			return nil, fmt.Errorf("dag-ctl daemon ensure failed (%w): %s", err, msg)
		}
		return nil, fmt.Errorf("dag-ctl daemon ensure failed: %w", err)
	}
	var out EnsureDaemonResponse
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		return nil, fmt.Errorf("parse dag-ctl daemon ensure JSON: %w", err)
	}
	return &out, nil
}

func resolveDagCtlBinary(explicit string) (string, error) {
	if ex := strings.TrimSpace(explicit); ex != "" {
		resolved, err := exec.LookPath(ex)
		if err != nil {
			return "", fmt.Errorf("tui: dag-ctl binary %q not executable: %w", ex, err)
		}
		return resolved, nil
	}
	if resolved, err := exec.LookPath("dag-ctl"); err == nil {
		return resolved, nil
	}
	var cands []string
	if exe, err := os.Executable(); err == nil && exe != "" {
		exeDir := filepath.Dir(filepath.Clean(exe))
		cands = append(cands,
			filepath.Join(exeDir, "dag-ctl"),
			filepath.Join(exeDir, "..", "bin", "dag-ctl"),
		)
	}
	for _, k := range []string{"CLAUDE_PLUGIN_ROOT", "PLUGIN_ROOT"} {
		if root := strings.TrimSpace(os.Getenv(k)); root != "" {
			cands = append(cands, filepath.Join(filepath.Clean(root), "bin", "dag-ctl"))
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		cands = append(cands,
			filepath.Join(home, ".claude", "plugins", "local", "claude-nectere", "bin", "dag-ctl"),
			filepath.Join(home, ".local", "bin", "dag-ctl"),
		)
	}
	for _, cand := range cands {
		if info, err := os.Stat(cand); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return cand, nil
		}
	}
	return "", errors.New("tui: unable to locate dag-ctl binary (use --no-daemon or add dag-ctl to PATH)")
}

func discoverRuntimeDirect(host, dataDir, runtimeFile string) (*RuntimeInfo, string, error) {
	var candidates []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		p = filepath.Clean(p)
		for _, ex := range candidates {
			if ex == p {
				return
			}
		}
		candidates = append(candidates, p)
	}

	if rf := strings.TrimSpace(runtimeFile); rf != "" {
		add(rf)
	} else if dd := strings.TrimSpace(dataDir); dd != "" {
		add(filepath.Join(dd, "runtime.json"))
	} else {
		for _, k := range []string{"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
			add(os.Getenv(k))
		}
		for _, k := range []string{"NECTERE_DATA_DIR", "CLAUDE_PLUGIN_DATA", "PLUGIN_DATA"} {
			if d := strings.TrimSpace(os.Getenv(k)); d != "" {
				add(filepath.Join(d, "runtime.json"))
			}
		}
		if cc := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); cc != "" {
			add(filepath.Join(cc, "plugin_data", "claude-nectere", "runtime.json"))
		}
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			switch strings.ToLower(strings.TrimSpace(host)) {
			case "", "claude", "claude-code", "claude-cli":
				add(filepath.Join(home, ".claude", "plugin_data", "claude-nectere", "runtime.json"))
			case "codex", "openai-codex":
				add(filepath.Join(home, ".codex", "plugin_data", "codex-nectere", "runtime.json"))
			case "cursor", "cursor-cli", "cursor-agent":
				add(filepath.Join(home, ".cursor", "plugin_data", "cursor-nectere", "runtime.json"))
			case "opencode", "opencode-cli":
				add(filepath.Join(home, ".local", "share", "opencode", "plugin_data", "opencode-nectere", "runtime.json"))
			}
			for _, app := range []string{"antigravity", "antigravity-ide", "antigravity-cli"} {
				add(filepath.Join(home, ".gemini", app, "plugin_data", "nectere", "runtime.json"))
				add(filepath.Join(home, ".gemini", app, "sidecar_data", "nectere", "dag_runner", "data", "runtime.json"))
			}
		}
	}

	var bestLive, bestAny *RuntimeInfo
	var bestLivePath, bestAnyPath string
	var lastErr error
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			lastErr = err
			continue
		}
		var rt RuntimeInfo
		if err := json.Unmarshal(raw, &rt); err != nil || rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
			lastErr = fmt.Errorf("invalid runtime.json at %q", p)
			continue
		}
		alive := isRuntimeAlive(rt, isProcessAlive)
		if alive {
			if bestLive == nil || rt.StartedAt.After(bestLive.StartedAt) {
				cp := rt
				bestLive, bestLivePath = &cp, p
			}
		} else if bestAny == nil || rt.StartedAt.After(bestAny.StartedAt) {
			cp := rt
			bestAny, bestAnyPath = &cp, p
		}
	}
	if bestLive != nil {
		return bestLive, bestLivePath, nil
	}
	if bestAny != nil {
		return bestAny, bestAnyPath, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no runtime.json candidate paths available")
	}
	return nil, "", fmt.Errorf("tui: discover daemon runtime: %w", lastErr)
}

func loadHMACKey(dataDir string, rt *RuntimeInfo) string {
	if dd := strings.TrimSpace(dataDir); dd != "" {
		for _, name := range []string{"hmac_key", "hmac.key"} {
			p := filepath.Join(dd, name)
			if key, ok := readRegularSecretFile(p); ok {
				return key
			}
		}
	}
	if rt != nil {
		// SECURITY: the key is no longer published in runtime.json. Prefer the
		// persisted 0600 key file; fall back to an in-memory value only (never
		// to the worker-distributed sidecar token).
		if k := strings.TrimSpace(rt.HMACKey); k != "" {
			return k
		}
	}
	return ""
}

func isRuntimeAlive(rt RuntimeInfo, checkPID func(int) bool) bool {
	if rt.PIDNamespaced {
		return rt.PID > 0
	}
	if rt.PID <= 2 {
		return false
	}
	if checkPID == nil {
		checkPID = isProcessAlive
	}
	return checkPID(rt.PID)
}

func readRegularSecretFile(path string) (string, bool) {
	f, err := openRegularSecretFile(path)
	if err != nil {
		return "", false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return "", false
	}
	s := strings.TrimSpace(string(raw))
	return s, s != ""
}

func formatDashboardURL(rt *RuntimeInfo, swarmID string) string {
	if rt == nil || rt.Port <= 0 {
		return ""
	}
	base := fmt.Sprintf("http://127.0.0.1:%d/", rt.Port)
	var params []string
	if tok := strings.TrimSpace(rt.Token); tok != "" {
		params = append(params, "token="+url.QueryEscape(tok))
	}
	if sid := strings.TrimSpace(swarmID); sid != "" {
		params = append(params, "swarm="+url.QueryEscape(sid))
	}
	if len(params) == 0 {
		return base
	}
	return base + "?" + strings.Join(params, "&")
}

// Accessors for connection metadata.
func (c *DaemonClient) BaseURL() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.baseURL
}

func (c *DaemonClient) MCPURL() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.baseURL + "/mcp"
}

func (c *DaemonClient) DashboardURL() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.dashboardURL
}

func (c *DaemonClient) DataDir() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.dataDir
}

func (c *DaemonClient) Token() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

func (c *DaemonClient) HMACKey() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.hmacKey
}

func (c *DaemonClient) Host() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.host
}

func (c *DaemonClient) PID() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.pid
}

func (c *DaemonClient) Port() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.port
}

func (c *DaemonClient) connectionSnapshot() (baseURL, token string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.baseURL, c.token
}

// SetDashboardURL updates the cached dashboard URL (for example with a newly selected swarm).
func (c *DaemonClient) SetDashboardURL(swarmID string) string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.baseURL == "" {
		return ""
	}
	c.dashboardSwarmID = strings.TrimSpace(swarmID)
	u := c.baseURL + "/?token=" + url.QueryEscape(c.token)
	if c.dashboardSwarmID != "" {
		u += "&swarm=" + url.QueryEscape(c.dashboardSwarmID)
	}
	c.dashboardURL = u
	return u
}

func isRediscoverableTransportErr(method string, err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	if method == http.MethodGet && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
		return true
	}
	return false
}

// rediscover refreshes daemon connection metadata (port, token, hmacKey, dashboardURL)
// after a 401 Unauthorized or dial failure caused by a daemon restart or token rotation.
func (c *DaemonClient) rediscover(ctx context.Context, failedBaseURL, failedToken string) bool {
	if c == nil || !c.canRediscover {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.rediscoverMu.Lock()
	defer c.rediscoverMu.Unlock()

	curBase, curTok := c.connectionSnapshot()
	if curBase != failedBaseURL || curTok != failedToken {
		return true
	}

	c.mu.RLock()
	cfg := c.cfg
	curDataDir := c.dataDir
	curHost := c.host
	curPID := c.pid
	c.mu.RUnlock()

	apply := func(newBaseURL, newDashURL, newDataDir, newHost string, rt *RuntimeInfo) bool {
		if rt == nil || rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
			return false
		}
		trimmedBase := strings.TrimRight(strings.TrimSpace(newBaseURL), "/")
		if !IsLoopbackURL(trimmedBase) {
			return false
		}
		newTok := strings.TrimSpace(rt.Token)
		if trimmedBase == failedBaseURL && newTok == failedToken && (rt.PID <= 0 || rt.PID == curPID) {
			return false
		}
		newHMAC := loadHMACKey(newDataDir, rt)
		c.mu.Lock()
		c.baseURL = trimmedBase
		c.token = newTok
		c.hmacKey = newHMAC
		if newDataDir != "" {
			c.dataDir = newDataDir
		}
		if newHost != "" {
			c.host = newHost
		}
		c.pid = rt.PID
		c.port = rt.Port
		if c.dashboardSwarmID != "" {
			c.dashboardURL = trimmedBase + "/?token=" + url.QueryEscape(newTok) + "&swarm=" + url.QueryEscape(c.dashboardSwarmID)
		} else if newDashURL != "" {
			c.dashboardURL = newDashURL
		} else {
			c.dashboardURL = trimmedBase + "/?token=" + url.QueryEscape(newTok)
		}
		c.mu.Unlock()
		return true
	}

	if rt, rtPath, err := discoverRuntimeDirect(curHost, firstNonEmptyStr(cfg.DataDir, curDataDir), cfg.RuntimeFile); err == nil && rt != nil {
		newDataDir := firstNonEmptyStr(cfg.DataDir, filepath.Dir(rtPath), curDataDir)
		newBase := fmt.Sprintf("http://127.0.0.1:%d", rt.Port)
		newDash := formatDashboardURL(rt, cfg.SwarmID)
		newHost := firstNonEmptyStr(rt.Host, curHost)
		if apply(newBase, newDash, newDataDir, newHost, rt) {
			return true
		}
	}

	if !cfg.NoDaemon {
		if ens, err := runDagCtlEnsure(ctx, cfg); err == nil && ens != nil {
			rt := ens.Runtime
			if rt == nil {
				rt = &RuntimeInfo{Port: ens.Port, PID: ens.PID, Host: ens.Host}
			}
			if rt.Port <= 0 {
				rt.Port = ens.Port
			}
			if rt.PID <= 0 {
				rt.PID = ens.PID
			}
			newDataDir := firstNonEmptyStr(ens.DataDir, cfg.DataDir, curDataDir)
			newBase := firstNonEmptyStr(strings.TrimSpace(ens.URL), fmt.Sprintf("http://127.0.0.1:%d", rt.Port))
			newDash := firstNonEmptyStr(strings.TrimSpace(ens.DashboardURL), formatDashboardURL(rt, cfg.SwarmID))
			newHost := firstNonEmptyStr(ens.Host, rt.Host, curHost)
			if apply(newBase, newDash, newDataDir, newHost, rt) {
				return true
			}
		}
	}

	return false
}

func (c *DaemonClient) doJSON(ctx context.Context, method, path string, body any, dst any) error {
	if c == nil {
		return errors.New("tui: daemon client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var rawBody []byte
	if body != nil {
		var err error
		rawBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal %s %s: %w", method, path, err)
		}
	}

	for attempt := 0; attempt < 2; attempt++ {
		var reqBody io.Reader
		if rawBody != nil {
			reqBody = bytes.NewReader(rawBody)
		}
		baseURL, token := c.connectionSnapshot()
		req, err := http.NewRequestWithContext(ctx, method, baseURL+path, reqBody)
		if err != nil {
			return err
		}
		req.Header.Set("X-Sidecar-Token", token)
		if rawBody != nil {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if attempt == 0 && ctx.Err() == nil && isRediscoverableTransportErr(method, err) && c.rediscover(ctx, baseURL, token) {
				continue
			}
			return err
		}
		rawResp, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("read %s %s: %w", method, path, readErr)
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 && ctx.Err() == nil && c.rediscover(ctx, baseURL, token) {
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			var errEnv struct {
				Error string `json:"error"`
			}
			if json.Unmarshal(rawResp, &errEnv) == nil && strings.TrimSpace(errEnv.Error) != "" {
				return fmt.Errorf("daemon %s %s (HTTP %d): %s", method, path, resp.StatusCode, errEnv.Error)
			}
			return fmt.Errorf("daemon %s %s returned HTTP %d", method, path, resp.StatusCode)
		}
		if dst != nil && len(bytes.TrimSpace(rawResp)) > 0 {
			if err := json.Unmarshal(rawResp, dst); err != nil {
				return fmt.Errorf("decode %s %s: %w", method, path, err)
			}
		}
		return nil
	}
	return fmt.Errorf("daemon %s %s failed after retry", method, path)
}

// Health queries GET /api/health.
func (c *DaemonClient) Health(ctx context.Context) (*HealthResponse, error) {
	var out HealthResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/health", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetDriver queries GET /api/driver.
func (c *DaemonClient) GetDriver(ctx context.Context) (*DriverMeta, error) {
	var out DriverMeta
	if err := c.doJSON(ctx, http.MethodGet, "/api/driver", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSwarms queries GET /api/swarms.
func (c *DaemonClient) ListSwarms(ctx context.Context) ([]SwarmSummary, error) {
	var out struct {
		Swarms []SwarmSummary `json:"swarms"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/swarms", nil, &out); err != nil {
		return nil, err
	}
	return out.Swarms, nil
}

// GetSwarm queries GET /api/swarms/{id}.
func (c *DaemonClient) GetSwarm(ctx context.Context, swarmID string) (*SwarmDetailResponse, error) {
	var out SwarmDetailResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(swarmID), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetSwarmByConversation queries GET /api/conversations/{convId}/swarm.
func (c *DaemonClient) GetSwarmByConversation(ctx context.Context, convID string) (*SwarmDetailResponse, error) {
	var out SwarmDetailResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/conversations/"+url.PathEscape(convID)+"/swarm", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// BoardQuery configures GET /api/swarms/{id}/board.
type BoardQuery struct {
	Since   uint64
	Limit   int
	Kind    string
	Channel string
	Thread  string
	Intent  string
	Tail    bool
}

// GetBoard queries GET /api/swarms/{id}/board.
func (c *DaemonClient) GetBoard(ctx context.Context, swarmID string, q BoardQuery) (*BoardWindowResult, error) {
	params := url.Values{}
	if q.Since > 0 {
		params.Set("since", strconv.FormatUint(q.Since, 10))
	}
	if q.Limit > 0 {
		params.Set("limit", strconv.Itoa(q.Limit))
	}
	if q.Kind != "" && q.Kind != "all" {
		params.Set("kind", q.Kind)
	}
	if q.Channel != "" {
		params.Set("channel", q.Channel)
	}
	if q.Thread != "" {
		params.Set("thread_id", q.Thread)
	}
	if q.Intent != "" {
		params.Set("intent", q.Intent)
	}
	if q.Tail {
		params.Set("tail", "1")
	}
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/board"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out BoardWindowResult
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetBlackboard queries GET /api/swarms/{id}/blackboard.
func (c *DaemonClient) GetBlackboard(ctx context.Context, swarmID string) ([]BlackboardEntry, error) {
	var out struct {
		SwarmID string            `json:"swarm_id"`
		Entries []BlackboardEntry `json:"entries"`
	}
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/blackboard?include_ancestors=1"
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return out.Entries, nil
}

// GetTranscript queries GET /api/transcripts/{conv_id}.
func (c *DaemonClient) GetTranscript(ctx context.Context, convID string, limit int) (*TranscriptPayload, error) {
	path := "/api/transcripts/" + url.PathEscape(convID)
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var out TranscriptPayload
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetWorkspaceGraph queries GET /api/workspaces/graph.
func (c *DaemonClient) GetWorkspaceGraph(ctx context.Context, wsKey, swarmID string) (*WorkspaceGraphResponse, error) {
	params := url.Values{}
	if nk := NormalizeWorkspaceKey(wsKey); nk != "" {
		params.Set("ws", nk)
	}
	if sid := strings.TrimSpace(swarmID); sid != "" {
		params.Set("swarm_id", sid)
	}
	path := "/api/workspaces/graph"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out WorkspaceGraphResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// VerifySwarm runs POST /api/swarms/{id}/verify.
func (c *DaemonClient) VerifySwarm(ctx context.Context, swarmID string, raw, recursive bool) (*SwarmProofReport, error) {
	var out SwarmProofReport
	err := c.doJSON(ctx, http.MethodPost, "/api/swarms/"+url.PathEscape(swarmID)+"/verify", map[string]any{
		"raw":       raw,
		"recursive": recursive,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// HoldTask calls POST /api/swarms/{id}/tasks/{name}/hold.
func (c *DaemonClient) HoldTask(ctx context.Context, swarmID, taskName, reason string) (*TaskSurgeryResponse, error) {
	var out TaskSurgeryResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/tasks/" + url.PathEscape(taskName) + "/hold"
	if err := c.doJSON(ctx, http.MethodPost, path, map[string]any{"reason": reason}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ResumeTask calls POST /api/swarms/{id}/tasks/{name}/resume.
func (c *DaemonClient) ResumeTask(ctx context.Context, swarmID, taskName, reason string) (*TaskSurgeryResponse, error) {
	var out TaskSurgeryResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/tasks/" + url.PathEscape(taskName) + "/resume"
	if err := c.doJSON(ctx, http.MethodPost, path, map[string]any{"reason": reason}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SkipTask calls POST /api/swarms/{id}/tasks/{name}/skip.
func (c *DaemonClient) SkipTask(ctx context.Context, swarmID, taskName, reason string, cascade bool, supersededBy []string) (*TaskSurgeryResponse, error) {
	var out TaskSurgeryResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/tasks/" + url.PathEscape(taskName) + "/skip"
	err := c.doJSON(ctx, http.MethodPost, path, map[string]any{
		"reason":        reason,
		"cascade":       cascade,
		"superseded_by": supersededBy,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// CancelTask calls POST /api/swarms/{id}/tasks/{name}/cancel.
func (c *DaemonClient) CancelTask(ctx context.Context, swarmID, taskName, reason string, cascade bool) (*TaskSurgeryResponse, error) {
	var out TaskSurgeryResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/tasks/" + url.PathEscape(taskName) + "/cancel"
	err := c.doJSON(ctx, http.MethodPost, path, map[string]any{
		"reason":  reason,
		"cascade": cascade,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// KillMember calls POST /api/swarms/{id}/members/{name}/kill.
func (c *DaemonClient) KillMember(ctx context.Context, swarmID, memberName string, force bool) error {
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/members/" + url.PathEscape(memberName) + "/kill"
	return c.doJSON(ctx, http.MethodPost, path, map[string]any{"force": force}, nil)
}

// FinishSwarm calls POST /api/swarms/{id}/finish.
func (c *DaemonClient) FinishSwarm(ctx context.Context, swarmID, status string, killMembers, force bool) (*SwarmSnapshot, error) {
	detail, err := c.finishSwarmDetail(ctx, swarmID, status, killMembers, force)
	if err != nil {
		return nil, err
	}
	return detail.Swarm, nil
}

func (c *DaemonClient) finishSwarmDetail(ctx context.Context, swarmID, status string, killMembers, force bool) (*SwarmDetailResponse, error) {
	if status == "" {
		status = "completed"
	}
	var out SwarmDetailResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/finish"
	err := c.doJSON(ctx, http.MethodPost, path, map[string]any{
		"status":       status,
		"kill_members": killMembers,
		"force":        force,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ResolveAttention calls POST /api/swarms/{id}/attention/{eventId}.
func (c *DaemonClient) ResolveAttention(ctx context.Context, swarmID, eventID string, req ResolveAttentionRequest) (*ResolveAttentionResponse, error) {
	var out ResolveAttentionResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/attention/" + url.PathEscape(eventID)
	if err := c.doJSON(ctx, http.MethodPost, path, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PostToolUse forwards tool completion to POST /api/hooks/post-tool-use.
func (c *DaemonClient) PostToolUse(ctx context.Context, req PostToolUseRequest) (*PostToolUseResponse, error) {
	var out PostToolUseResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/hooks/post-tool-use", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CheckStopGuard checks POST /api/hooks/stop for active swarm leases/accords.
func (c *DaemonClient) CheckStopGuard(ctx context.Context, convID string) (*StopGuardResponse, error) {
	var out StopGuardResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/hooks/stop", map[string]any{
		"conversationId": convID,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// CallMCPTool invokes POST /api/mcp/call.
func (c *DaemonClient) CallMCPTool(ctx context.Context, name string, args map[string]any) (*MCPCallResult, error) {
	var out MCPCallResult
	err := c.doJSON(ctx, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      name,
		"arguments": args,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// GetFederationPeers fetches live Comlink federation peers via POST /api/mcp/call
// (`nex_federation_peers`), matching the dashboard UI wire contract.
func (c *DaemonClient) GetFederationPeers(ctx context.Context, includeOffline bool) (*FederationPeersSnapshot, error) {
	res, err := c.CallMCPTool(ctx, "nex_federation_peers", map[string]any{
		"include_offline": includeOffline,
	})
	if err != nil {
		return nil, err
	}
	if res.IsError {
		msg := "nex_federation_peers failed"
		if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
			msg = strings.TrimSpace(res.Content[0].Text)
		}
		return nil, errors.New(msg)
	}
	var snap FederationPeersSnapshot
	if len(res.StructuredContent) > 0 {
		if err := json.Unmarshal(res.StructuredContent, &snap); err != nil {
			return nil, fmt.Errorf("decode federation peers: %w", err)
		}
	}
	return &snap, nil
}

// AckWake acknowledges a delivered wake via POST /api/sessions/{conv_id}/wakes/{id}/ack.
func (c *DaemonClient) AckWake(ctx context.Context, convID, wakeID string) error {
	if strings.TrimSpace(convID) == "" || strings.TrimSpace(wakeID) == "" {
		return nil
	}
	path := "/api/sessions/" + url.PathEscape(convID) + "/wakes/" + url.PathEscape(wakeID) + "/ack"
	return c.doJSON(ctx, http.MethodPost, path, map[string]any{}, nil)
}

type sseFrame struct {
	Event string
	ID    string
	Data  string
}

func readSSEFrames(ctx context.Context, r io.Reader, onFrame func(sseFrame) (stop bool)) error {
	br := bufio.NewReaderSize(r, 32*1024)
	var (
		eventName string
		eventID   string
		dataLines []string
	)
	flush := func() bool {
		if len(dataLines) == 0 && eventName == "" {
			eventID = ""
			return false
		}
		name := strings.TrimSpace(eventName)
		if name == "" {
			name = "message"
		}
		f := sseFrame{
			Event: name,
			ID:    strings.TrimSpace(eventID),
			Data:  strings.Join(dataLines, "\n"),
		}
		eventName = ""
		eventID = ""
		dataLines = nil
		if f.Data == "" && f.Event == "message" {
			return false
		}
		return onFrame(f)
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line, err := br.ReadString('\n')
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			if len(line) > 0 && flush() {
				return nil
			}
		} else if strings.HasPrefix(trimmed, ":") {
			// SSE heartbeat/comment line; ignore.
		} else if rest, ok := strings.CutPrefix(trimmed, "event:"); ok {
			eventName = strings.TrimSpace(rest)
		} else if rest, ok := strings.CutPrefix(trimmed, "id:"); ok {
			eventID = strings.TrimSpace(rest)
		} else if rest, ok := strings.CutPrefix(trimmed, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(rest))
		}
		if err != nil {
			flush()
			return err
		}
	}
}

func (c *DaemonClient) openSSE(ctx context.Context, path, lastEventID string) (resp *http.Response, baseURL, token string, err error) {
	baseURL, token = c.connectionSnapshot()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		return nil, baseURL, token, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("X-Sidecar-Token", token)
	if strings.TrimSpace(lastEventID) != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err = c.sseClient.Do(req)
	return resp, baseURL, token, err
}

func (c *DaemonClient) sseReconnectDelay(kind string, retryDelay time.Duration) (delay, nextRetry time.Duration) {
	switch kind {
	case "recycle":
		jitter := time.Duration(rand.Int63n(int64(max(c.recycleBackoff, time.Millisecond))))
		return c.recycleBackoff + jitter, c.eventBaseBackoff
	case "evicted":
		jitter := time.Duration(rand.Int63n(int64(max(c.evictedBackoff/3, time.Millisecond))))
		return c.evictedBackoff + jitter, c.eventBaseBackoff
	default:
		next := min(time.Duration(float64(retryDelay)*1.6), c.eventMaxBackoff)
		return retryDelay, next
	}
}

// RunEventStream maintains the SSE subscription to GET /api/events?include_new=1
// until ctx is cancelled, handling recycle/evicted reconnect backoff.
func (c *DaemonClient) RunEventStream(ctx context.Context, onEvent func(SSEEvent), onStatus func(string)) {
	if c == nil {
		return
	}
	retryDelay := c.eventBaseBackoff
	lastID := ""

	for ctx.Err() == nil {
		if onStatus != nil {
			onStatus("connecting")
		}
		resp, baseURL, token, err := c.openSSE(ctx, "/api/events?include_new=1", lastID)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if c.rediscover(ctx, baseURL, token) {
				retryDelay = c.eventBaseBackoff
				continue
			}
			if onStatus != nil {
				onStatus("polling")
			}
			var delay time.Duration
			delay, retryDelay = c.sseReconnectDelay("", retryDelay)
			sleepCtx(ctx, delay)
			continue
		}

		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if resp.StatusCode != http.StatusOK || !strings.Contains(ct, "text/event-stream") {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusUnauthorized && ctx.Err() == nil && c.rediscover(ctx, baseURL, token) {
				retryDelay = c.eventBaseBackoff
				continue
			}
			if onStatus != nil {
				if resp.StatusCode == http.StatusUnauthorized {
					onStatus("unauthorized")
				} else {
					onStatus("polling")
				}
			}
			var delay time.Duration
			delay, retryDelay = c.sseReconnectDelay("", retryDelay)
			sleepCtx(ctx, delay)
			continue
		}

		retryDelay = c.eventBaseBackoff
		if onStatus != nil {
			onStatus("sse")
		}
		reconnectReason := ""
		_ = readSSEFrames(ctx, resp.Body, func(f sseFrame) bool {
			if f.ID != "" {
				lastID = f.ID
			}
			if f.Event == "recycle" || f.Event == "evicted" {
				reconnectReason = f.Event
				return true
			}
			if onEvent != nil && f.Data != "" {
				onEvent(SSEEvent{
					Event: f.Event,
					ID:    f.ID,
					Data:  json.RawMessage(f.Data),
				})
			}
			return false
		})
		_ = resp.Body.Close()
		if ctx.Err() != nil {
			return
		}
		if onStatus != nil {
			onStatus("polling")
		}
		var delay time.Duration
		delay, retryDelay = c.sseReconnectDelay(reconnectReason, retryDelay)
		sleepCtx(ctx, delay)
	}
}

// RunWakeStream maintains the SSE subscription to GET /api/sessions/{conv_id}/wakes,
// delivers wakes to onWake without prematurely acknowledging them (callers invoke
// AckWake once delivery succeeds), and handles recycle/evicted reconnect backoff
// until ctx is cancelled.
func (c *DaemonClient) RunWakeStream(ctx context.Context, convID string, onWake func(WakeEvent), onStatus func(string)) {
	if c == nil || strings.TrimSpace(convID) == "" {
		return
	}
	retryDelay := c.eventBaseBackoff
	lastID := ""
	streamPath := "/api/sessions/" + url.PathEscape(convID) + "/wakes"

	for ctx.Err() == nil {
		if onStatus != nil {
			onStatus("connecting")
		}
		resp, baseURL, token, err := c.openSSE(ctx, streamPath, lastID)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if c.rediscover(ctx, baseURL, token) {
				retryDelay = c.eventBaseBackoff
				continue
			}
			if onStatus != nil {
				onStatus("reconnecting")
			}
			var delay time.Duration
			delay, retryDelay = c.sseReconnectDelay("", retryDelay)
			sleepCtx(ctx, delay)
			continue
		}

		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if resp.StatusCode != http.StatusOK || !strings.Contains(ct, "text/event-stream") {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusUnauthorized && ctx.Err() == nil && c.rediscover(ctx, baseURL, token) {
				retryDelay = c.eventBaseBackoff
				continue
			}
			if onStatus != nil {
				switch resp.StatusCode {
				case http.StatusNotFound:
					onStatus("unsupported")
				case http.StatusUnauthorized:
					onStatus("unauthorized")
				default:
					onStatus("reconnecting")
				}
			}
			var delay time.Duration
			delay, retryDelay = c.sseReconnectDelay("", retryDelay)
			sleepCtx(ctx, delay)
			continue
		}

		retryDelay = c.eventBaseBackoff
		if onStatus != nil {
			onStatus("sse")
		}
		reconnectReason := ""
		_ = readSSEFrames(ctx, resp.Body, func(f sseFrame) bool {
			if f.ID != "" {
				lastID = f.ID
			}
			if f.Event == "recycle" || f.Event == "evicted" {
				reconnectReason = f.Event
				return true
			}
			if f.Data == "" {
				return false
			}
			var wk WakeEvent
			if json.Unmarshal([]byte(f.Data), &wk) != nil {
				return false
			}
			if wk.ID == "" && f.ID != "" {
				wk.ID = f.ID
			}
			if wk.ConversationID == "" {
				wk.ConversationID = convID
			}
			if onWake != nil {
				onWake(wk)
			}
			return false
		})
		_ = resp.Body.Close()
		if ctx.Err() != nil {
			return
		}
		if onStatus != nil {
			onStatus("reconnecting")
		}
		var delay time.Duration
		delay, retryDelay = c.sseReconnectDelay(reconnectReason, retryDelay)
		sleepCtx(ctx, delay)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
