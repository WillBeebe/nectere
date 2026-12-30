package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type tkStubLS struct {
	models    []lsclient.ModelInfo
	modelsErr error
	idle      bool
	seq       atomic.Int64
	getUsage  func(context.Context, string) (*lsclient.TokenUsage, error)
}

func (l *tkStubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	if l.modelsErr != nil {
		return nil, l.modelsErr
	}
	return append([]lsclient.ModelInfo(nil), l.models...), nil
}
func (l *tkStubLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	if enum, label, _, _, ok := swarm.CanonicalModelSpec(q); ok && enum != "" {
		return lsclient.ResolvedModel{Enum: enum, Label: label}, nil
	}
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO_HIGH", Label: q}, nil
}
func (l *tkStubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-tk-" + strconv.FormatInt(l.seq.Add(1), 10), nil
}
func (l *tkStubLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (l *tkStubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return l.idle, nil
}
func (l *tkStubLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (l *tkStubLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{CascadeID: cid}, nil
}
func (l *tkStubLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (l *tkStubLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (l *tkStubLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (l *tkStubLS) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	if l.getUsage != nil {
		return l.getUsage(ctx, cid)
	}
	return &lsclient.TokenUsage{}, nil
}

// Shared LS mocks referenced across package server tests (including perf_bench_test & hooks_ui_test).
type attentionStubLS struct {
	tkStubLS
	seq atomic.Int64
}

func (l *attentionStubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-attn-" + strconv.FormatInt(l.seq.Add(1), 10), nil
}
func (l *attentionStubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}

type convMetaMockLS struct {
	tkStubLS
	mu        sync.Mutex
	getTraj   func(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error)
	getAll    func(ctx context.Context) (map[string]lsclient.TrajectorySummary, error)
	trajCalls int32
	allCalls  int32
}

func (m *convMetaMockLS) GetCascadeTrajectory(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	atomic.AddInt32(&m.trajCalls, 1)
	if m.getTraj != nil {
		return m.getTraj(ctx, cid)
	}
	return &lsclient.TrajectorySnapshot{CascadeID: cid, TrajectoryID: "traj-" + cid, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 3}, nil
}
func (m *convMetaMockLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	atomic.AddInt32(&m.allCalls, 1)
	if m.getAll != nil {
		return m.getAll(ctx)
	}
	return nil, nil
}

type stepCacheMockLS struct {
	tkStubLS
	mu       sync.Mutex
	trajs    map[string]lsclient.TrajectorySummary
	usage    map[string]lsclient.TokenUsage
	rpcCalls map[string]int
	delay    time.Duration
}

func (m *stepCacheMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.trajs))
	for k, v := range m.trajs {
		out[k] = v
	}
	return out, nil
}
func (m *stepCacheMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	d := m.delay
	m.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rpcCalls == nil {
		m.rpcCalls = make(map[string]int)
	}
	m.rpcCalls[cid]++
	u := m.usage[cid]
	return &u, nil
}
func (m *stepCacheMockLS) callsFor(cid string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rpcCalls[cid]
}

type serverTestHarness struct {
	Srv        *Server
	Handler    http.Handler
	Swarms     *swarm.Manager
	DataDir    string
	PluginRoot string
	Token      string
}

func newServerTestHarness(t *testing.T, withSwarms bool, mods ...func(*Config)) *serverTestHarness {
	t.Helper()
	cfg := Config{PluginRoot: t.TempDir(), DataDir: t.TempDir(), Token: "test-tok", LS: &tkStubLS{}}
	for _, m := range mods {
		m(&cfg)
	}
	if withSwarms && cfg.Swarms == nil {
		mgr, err := swarm.NewManager(cfg.LS, cfg.DataDir, cfg.DataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		t.Cleanup(mgr.Close)
		cfg.Swarms = mgr
	}
	if cfg.MCP != nil && cfg.MCP.Swarms == nil {
		cfg.MCP.Swarms = cfg.Swarms
	}
	srv := New(cfg)
	t.Cleanup(srv.Close)
	return &serverTestHarness{
		Srv: srv, Handler: srv.Handler(), Swarms: cfg.Swarms,
		DataDir: cfg.DataDir, PluginRoot: cfg.PluginRoot, Token: cfg.Token,
	}
}

func (h *serverTestHarness) buildReq(method, target string, body any, tok ...string) (*http.Request, error) {
	var rdr io.Reader
	var hasBody bool
	switch v := body.(type) {
	case string:
		if v != "" {
			rdr, hasBody = strings.NewReader(v), true
		}
	case []byte:
		rdr, hasBody = bytes.NewReader(v), true
	case nil:
	default:
		b, _ := json.Marshal(v)
		rdr, hasBody = bytes.NewReader(b), true
	}
	req, err := http.NewRequest(method, target, rdr)
	if err != nil {
		return nil, err
	}
	tkn := h.Token
	if len(tok) > 0 {
		tkn = tok[0]
	}
	if tkn != "" {
		req.Header.Set("X-Sidecar-Token", tkn)
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (h *serverTestHarness) doRec(method, path string, body any, tok ...string) *httptest.ResponseRecorder {
	req, _ := h.buildReq(method, path, body, tok...)
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	return rec
}

func (h *serverTestHarness) doLive(t *testing.T, baseURL, method, path string, body any, tok ...string) (int, http.Header, []byte) {
	t.Helper()
	req, err := h.buildReq(method, baseURL+path, body, tok...)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, raw
}

func (h *serverTestHarness) liveJSON(t *testing.T, baseURL, method, path string, body, dst any, tok ...string) int {
	t.Helper()
	code, _, raw := h.doLive(t, baseURL, method, path, body, tok...)
	if dst != nil && len(bytes.TrimSpace(raw)) > 0 {
		_ = json.Unmarshal(raw, dst)
	}
	return code
}

func (h *serverTestHarness) recJSON(t *testing.T, method, path string, body, dst any, tok ...string) int {
	t.Helper()
	rec := h.doRec(method, path, body, tok...)
	if dst != nil && rec.Body.Len() > 0 {
		_ = json.Unmarshal(rec.Body.Bytes(), dst)
	}
	return rec.Code
}

func mustLiveServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts
}

func postConvMetadata(t *testing.T, handler http.Handler, token, convID string) (int, map[string]any) {
	t.Helper()
	var out map[string]any
	h := &serverTestHarness{Handler: handler, Token: token}
	return h.recJSON(t, http.MethodPost, "/_sidecar/get-conversation-metadata", map[string]string{"conversationId": convID}, &out), out
}

func tryV[T any](v T, err error) func(*testing.T, string) T {
	return func(t *testing.T, op string) T {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		return v
	}
}

func mustOK(t *testing.T, op string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
}

func mustInitSwarm(t *testing.T, mgr *swarm.Manager, req swarm.InitSwarmRequest) *swarm.SwarmSnapshot {
	t.Helper()
	return tryV(mgr.InitSwarm(context.Background(), req))(t, "InitSwarm")
}

func mustSpawnMember(t *testing.T, mgr *swarm.Manager, req swarm.SpawnMemberRequest) *swarm.MemberRecord {
	t.Helper()
	return tryV(mgr.SpawnMember(context.Background(), req))(t, "SpawnMember("+req.Name+")")
}

func fetchLiveText(t *testing.T, baseURL, path string) string {
	t.Helper()
	code, _, b := (&serverTestHarness{}).doLive(t, baseURL, http.MethodGet, path, nil)
	if code != http.StatusOK {
		t.Fatalf("GET %s status=%d, want 200", path, code)
	}
	return string(b)
}

func assertContainsAll(t *testing.T, label, hay string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(hay, w) {
			t.Errorf("%s missing %q", label, w)
		}
	}
}

type sseTestClient struct {
	resp   *http.Response
	br     *bufio.Reader
	cancel context.CancelFunc
}

func (c *sseTestClient) close() {
	if c == nil {
		return
	}
	c.cancel()
	if c.resp != nil && c.resp.Body != nil {
		_ = c.resp.Body.Close()
	}
}

func openSSEStream(t *testing.T, client *http.Client, baseURL, token string, timeout time.Duration) *sseTestClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/events", nil)
	if err != nil {
		cancel()
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-Sidecar-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("GET /api/events: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		t.Fatalf("expected 200 for /api/events, got %d: %s", resp.StatusCode, body)
	}
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected : connected, got %q err=%v", line, err)
	}
	if _, err := br.ReadString('\n'); err != nil {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected blank line after connected, err=%v", err)
	}
	return &sseTestClient{resp: resp, br: br, cancel: cancel}
}

func readSSEEvent(t *testing.T, br *bufio.Reader) (eventName, data string, err error) {
	t.Helper()
	for {
		line, rerr := br.ReadString('\n')
		if rerr != nil {
			return eventName, data, rerr
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			if eventName != "" || data != "" {
				return eventName, data, nil
			}
			continue
		}
		if strings.HasPrefix(trimmed, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
		} else if strings.HasPrefix(trimmed, "data:") {
			data = strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
		}
	}
}

func waitActiveCount(t *testing.T, hub *eventHub, want int, timeout time.Duration) {
	t.Helper()
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); {
		if hub.ActiveCount() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("ActiveCount() = %d, want %d after %v", hub.ActiveCount(), want, timeout)
}

func findJSRuntime() (string, string) {
	for _, name := range []string{"node", "gjs"} {
		if p, err := exec.LookPath(name); err == nil && p != "" {
			return p, name
		}
	}
	return "", ""
}

const jsDOMShim = `
globalThis.setTimeout ??= () => 1; globalThis.clearTimeout ??= () => {};
globalThis.setInterval ??= () => 1; globalThis.clearInterval ??= () => {};
globalThis.requestAnimationFrame ??= (fn) => { fn(); return 1; };
if (typeof globalThis.URLSearchParams !== 'function') {
  globalThis.URLSearchParams = function(raw) {
    this._map = {};
    String(raw || '').replace(/^\?/, '').split('&').filter(Boolean).forEach((kv) => {
      const i = kv.indexOf('='), k = i >= 0 ? kv.slice(0, i) : kv, v = i >= 0 ? kv.slice(i + 1) : '';
      if (k) this._map[decodeURIComponent(k)] = decodeURIComponent(v);
    });
  };
  URLSearchParams.prototype.get = function(k) { return Object.prototype.hasOwnProperty.call(this._map, k) ? this._map[k] : null; };
  URLSearchParams.prototype.set = function(k, v) { this._map[k] = String(v); };
  URLSearchParams.prototype.toString = function() { return Object.keys(this._map).map((k) => encodeURIComponent(k) + '=' + encodeURIComponent(this._map[k])).join('&'); };
}
function makeClassList(initial) {
  const set = new Set(String(initial || '').split(/\s+/).filter(Boolean));
  return {
    add: (...c) => c.forEach((x) => set.add(x)), remove: (...c) => c.forEach((x) => set.delete(x)),
    toggle: (c, f) => {
      if (f === undefined) { if (set.has(c)) { set.delete(c); return false; } set.add(c); return true; }
      if (f) set.add(c); else set.delete(c);
      return Boolean(f);
    },
    contains: (c) => set.has(c), toString: () => Array.from(set).join(' '),
  };
}
function makeEl(id, cls) {
  const listeners = {}, attrs = {};
  const el = {
    id, dataset: {}, style: {}, innerHTML: '', textContent: '', title: '', listeners,
    addEventListener: (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); },
    dispatchClick: () => (listeners.click || []).forEach((fn) => fn({ stopPropagation: () => {}, target: el })),
    setAttribute: (k, v) => { attrs[k] = String(v); }, getAttribute: (k) => attrs[k] || null, removeAttribute: (k) => { delete attrs[k]; },
    getBoundingClientRect: () => ({ left: 10, right: 200, top: 10, bottom: 100 }), closest: () => null, querySelectorAll: () => [],
  };
  el.classList = makeClassList(cls || '');
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  return el;
}
`

// Node has native timers and BroadcastChannels that outlive a test body. Await
// every runPromise body before exiting; GJS still pumps its own main context.
const jsPromiseHarness = `
const __harnessPromises = [];
const __harnessNextTurn = typeof setImmediate === 'function' ? setImmediate : null;
// An unresolved promise must reach the Go timeout, never silently exit success.
if (__harnessNextTurn) setInterval(() => {}, 1000);
function runPromise(p) {
  if (typeof imports === 'undefined') {
    // Node cannot synchronously pump promises. Async test bodies must await
    // each operation and pass their whole promise here so failures reach Go.
    __harnessPromises.push(Promise.resolve(p).catch((e) => { console.error(e); process.exitCode = 1; }));
    return p;
  }
  let done = false, err = null;
  p.then(() => { done = true; }, (e) => { err = e; done = true; });
  if (typeof imports !== 'undefined' && imports.gi && imports.gi.GLib) {
    const ctx = imports.gi.GLib.MainContext.default();
    while (!done) ctx.iteration(true);
  }
  if (err) throw err;
}
`

const jsPromiseHarnessFinish = `
if (__harnessNextTurn) {
  (async () => {
    let completed = 0;
    do {
      const pending = __harnessPromises.slice(completed);
      completed = __harnessPromises.length;
      await Promise.all(pending);
      // Let boot microtasks and unhandled rejections settle before termination.
      await new Promise(__harnessNextTurn);
    } while (completed < __harnessPromises.length);
    process.exit(process.exitCode || 0);
  })().catch((e) => { console.error(e); process.exit(1); });
}
`

func TestJSPromiseHarness_AwaitsChecksAndTerminatesNativeHandles(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not on PATH")
	}
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"success", `runPromise(new Promise((r) => setTimeout(r, 10)).then(() => console.log('check completed')));`, false},
		{"rejection", `runPromise(new Promise((r) => setTimeout(r, 10)).then(() => { throw new Error('check completed'); }));`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "harness.js")
			// Both handles would keep Node alive after the assertions without
			// explicit completion. The delayed assertion must still run first.
			mustWriteTestFile(t, path, []byte(jsPromiseHarness+`setInterval(() => {}, 1000); if (typeof BroadcastChannel === 'function') new BroadcastChannel('harness');`+tc.body+jsPromiseHarnessFinish))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, node, path).CombinedOutput()
			if ctx.Err() != nil || (err != nil) != tc.wantErr || !bytes.Contains(out, []byte("check completed")) {
				t.Fatalf("harness error=%v context=%v output=%s", err, ctx.Err(), out)
			}
		})
	}
}

func mustWriteTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func runJSHarness(t *testing.T, name string, assets []string, checkFullBundle bool, prelude, scriptBody string) {
	t.Helper()
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime (node or gjs) found on PATH")
	}
	tmpDir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var script bytes.Buffer
	script.WriteString(jsPromiseHarness)
	// Pin deterministic desktop-class hardware so Node 22+ runners with <=4 vCPUs do not trip detectHardwareLowPower().
	script.WriteString("globalThis.window = globalThis;\nObject.defineProperty(globalThis, 'navigator', { value: { hardwareConcurrency: 8, deviceMemory: 8 }, configurable: true, writable: true });\nfunction assert(cond, msg) { if (!cond) { throw new Error('ASSERTION FAILED: ' + msg); } }\n" + prelude)
	for _, asset := range assets {
		if strings.HasPrefix(asset, "js:") {
			script.WriteString(strings.TrimPrefix(asset, "js:") + "\n")
			continue
		}
		data, err := fs.ReadFile(embeddedAssets, asset)
		if err != nil {
			t.Fatalf("read embedded %s: %v", asset, err)
		}
		if jsName == "node" {
			p := filepath.Join(tmpDir, filepath.Base(asset))
			mustWriteTestFile(t, p, data)
			if out, err := exec.CommandContext(ctx, jsBin, "--check", p).CombinedOutput(); err != nil {
				t.Fatalf("node --check %s failed: %v\n%s", asset, err, out)
			}
		}
		script.Write(data)
		script.WriteByte('\n')
	}
	if checkFullBundle {
		bundleFile := filepath.Join(tmpDir, "app.js")
		mustWriteTestFile(t, bundleFile, buildAppJSBundle())
		cmd := exec.CommandContext(ctx, jsBin, "--check", bundleFile)
		if jsName != "node" {
			chk := filepath.Join(tmpDir, "check_bundle.js")
			mustWriteTestFile(t, chk, []byte("const [ok, b] = imports.gi.GLib.file_get_contents("+strconv.Quote(bundleFile)+");\nif (!ok) throw new Error('read bundle failed');\nnew Function(new TextDecoder().decode(b));\n"))
			cmd = exec.CommandContext(ctx, jsBin, chk)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s syntax check on /app.js bundle failed: %v\n%s", jsName, err, out)
		}
	}
	script.WriteString(scriptBody)
	script.WriteString(jsPromiseHarnessFinish)
	testPath := filepath.Join(tmpDir, name+".js")
	mustWriteTestFile(t, testPath, script.Bytes())
	if out, err := exec.CommandContext(ctx, jsBin, testPath).CombinedOutput(); err != nil {
		t.Fatalf("%s %s failed: %v\n%s", jsName, name, err, out)
	}
}
