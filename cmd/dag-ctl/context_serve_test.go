package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	swarmmodel "github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestMain(m *testing.M) {
	if os.Getenv("DAG_CTL_CONTEXT_SERVE_TEST_CLI") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func ctxReq(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

type mockContextSidecar struct {
	mu          sync.Mutex
	wantToken   string
	healthDelay time.Duration
	peersDelay  time.Duration
	healthErr   int
	peersErr    int
	pipeErr     int
	allErr      int
	health      map[string]any
	swarms      []map[string]any
	peers       []map[string]any
	pipelines   []map[string]any
	workspaces  []map[string]any
	hits        atomic.Int64
	gotToken    atomic.Value
}

func (m *mockContextSidecar) update(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn()
}

func delayOrErr(w http.ResponseWriter, r *http.Request, delay time.Duration, errCode int, msg string) bool {
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return true
		}
	}
	if errCode != 0 {
		http.Error(w, msg, errCode)
		return true
	}
	return false
}

func (m *mockContextSidecar) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.hits.Add(1)
		m.gotToken.Store(r.Header.Get("X-Sidecar-Token"))
		if m.wantToken != "" && r.Header.Get("X-Sidecar-Token") != m.wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		m.mu.Lock()
		allErr, hErr, pErr, dErr := m.allErr, m.healthErr, m.peersErr, m.pipeErr
		hDelay, pDelay := m.healthDelay, m.peersDelay
		health, swarms, peers, pipes, wss := m.health, m.swarms, m.peers, m.pipelines, m.workspaces
		m.mu.Unlock()

		if allErr != 0 {
			http.Error(w, "sidecar error", allErr)
			return
		}
		switch {
		case r.URL.Path == "/api/health":
			if delayOrErr(w, r, hDelay, hErr, "health err") {
				return
			}
			if health == nil {
				health = map[string]any{"status": "ok", "active_swarms": len(swarms), "active_runs": 1}
			}
			_ = json.NewEncoder(w).Encode(health)
		case r.URL.Path == "/api/swarms":
			_ = json.NewEncoder(w).Encode(map[string]any{"swarms": swarms})
		case strings.HasPrefix(r.URL.Path, "/api/swarms/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/swarms/")
			for _, sw := range swarms {
				if sw["swarm_id"] == id {
					_ = json.NewEncoder(w).Encode(map[string]any{"swarm": sw})
					return
				}
			}
			http.Error(w, "not found", http.StatusNotFound)
		case r.URL.Path == "/api/mcp/call":
			if delayOrErr(w, r, pDelay, pErr, "peers err") {
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"isError": false, "structuredContent": map[string]any{"configured": true, "peers": peers}})
		case r.URL.Path == "/api/pipelines":
			if delayOrErr(w, r, 0, dErr, "pipe err") {
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"pipelines": pipes})
		case r.URL.Path == "/api/workspaces":
			_ = json.NewEncoder(w).Encode(map[string]any{"workspaces": wss})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func rpcFrameLine(id any, method string, params any) string {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	return string(b)
}

func runContextRPCs(t *testing.T, cfg contextProviderConfig, lines ...string) []rpcResponseFrame {
	t.Helper()
	var out bytes.Buffer
	err := serveContextProvider(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out, cfg)
	ctxReq(t, err == nil, "serveContextProvider: %v", err)
	var frames []rpcResponseFrame
	for _, raw := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var f rpcResponseFrame
		ctxReq(t, json.Unmarshal([]byte(raw), &f) == nil, "decode frame %q", raw)
		frames = append(frames, f)
	}
	return frames
}

func framesByID(frames []rpcResponseFrame) map[string]rpcResponseFrame {
	m := make(map[string]rpcResponseFrame, len(frames))
	for _, f := range frames {
		m[strings.TrimSpace(string(f.ID))] = f
	}
	return m
}

func unmarshalResult[T any](t *testing.T, f rpcResponseFrame) T {
	t.Helper()
	ctxReq(t, f.Error == nil, "unexpected rpc error: %+v", f.Error)
	var v T
	ctxReq(t, json.Unmarshal(f.Result, &v) == nil, "unmarshal result %s", string(f.Result))
	return v
}

func TestContextServe_Probe(t *testing.T) {
	sidecar := &mockContextSidecar{wantToken: "sec-tok"}
	srv := sidecar.start(t)
	baseCfg := contextProviderConfig{baseURL: srv.URL, token: "sec-tok", probeTimeout: 150 * time.Millisecond}

	t.Run("healthy", func(t *testing.T) {
		frames := runContextRPCs(t, baseCfg,
			rpcFrameLine(1, contextProviderServicePrefix+"Probe", map[string]any{"minVersion": 1, "maxVersion": 2}),
			rpcFrameLine(2, "Probe", nil),
		)
		ctxReq(t, len(frames) == 2 && sidecar.gotToken.Load() == "sec-tok", "frames=%d tok=%v", len(frames), sidecar.gotToken.Load())
		for _, f := range frames {
			res := unmarshalResult[ProbeResponse](t, f)
			ctxReq(t, res.ContractVersion == 1 && res.Status == probeStatusOK, "probe=%+v", res)
		}
	})

	t.Run("version_mismatch", func(t *testing.T) {
		byID := framesByID(runContextRPCs(t, baseCfg,
			rpcFrameLine(1, "Probe", map[string]any{"min_version": 2, "max_version": 3}),
			rpcFrameLine(2, "Probe", map[string]any{"minVersion": 1, "maxVersion": 0}),
		))
		res := unmarshalResult[ProbeResponse](t, byID["1"])
		ctxReq(t, res.Status == probeStatusPluginVersionTooLow && res.UserHelp != "", "probe=%+v", res)
		unsetMax := unmarshalResult[ProbeResponse](t, byID["2"])
		ctxReq(t, unsetMax.Status == probeStatusOK, "maxVersion=0 probe=%+v", unsetMax)
	})

	t.Run("unhealthy_and_503", func(t *testing.T) {
		sidecar.update(func() { sidecar.health = map[string]any{"status": "degraded"} })
		res1 := unmarshalResult[ProbeResponse](t, runContextRPCs(t, baseCfg, rpcFrameLine(1, "Probe", nil))[0])
		ctxReq(t, res1.Status == probeStatusError && res1.StatusMessage == sidecarNotRunningMsg, "degraded=%+v", res1)

		sidecar.update(func() { sidecar.health, sidecar.healthErr = nil, http.StatusServiceUnavailable })
		res2 := unmarshalResult[ProbeResponse](t, runContextRPCs(t, baseCfg, rpcFrameLine(2, "Probe", nil))[0])
		ctxReq(t, res2.Status == probeStatusError && res2.StatusMessage == sidecarNotRunningMsg, "503=%+v", res2)
		sidecar.update(func() { sidecar.healthErr = 0 })
	})

	t.Run("sidecar_not_running", func(t *testing.T) {
		cfg := contextProviderConfig{discover: func() (*mcp.RuntimeInfo, string, error) { return nil, "", errors.New("no runtime") }}
		res := unmarshalResult[ProbeResponse](t, runContextRPCs(t, cfg, rpcFrameLine(1, "Probe", nil))[0])
		ctxReq(t, res.Status == probeStatusError && res.StatusMessage == sidecarNotRunningMsg && res.UserHelp == sidecarUserHelp, "offline=%+v", res)
	})

	t.Run("timeout_bounded", func(t *testing.T) {
		sidecar.update(func() { sidecar.healthDelay = 600 * time.Millisecond })
		start := time.Now()
		res := unmarshalResult[ProbeResponse](t, runContextRPCs(t, baseCfg, rpcFrameLine(1, "Probe", nil))[0])
		ctxReq(t, res.Status == probeStatusError && time.Since(start) < 450*time.Millisecond, "elapsed=%v res=%+v", time.Since(start), res)
	})
}

func TestContextServe_Search(t *testing.T) {
	uriRE := regexp.MustCompile(`^nectere://(?:swarm|peer|dag|workspace)/[A-Za-z0-9._:/-]+$`)
	sidecar := &mockContextSidecar{
		swarms: []map[string]any{
			{"swarm_id": "swm-active", "title": "Alpha Active", "status": "active", "task_count": 3, "accepted_tasks": 1, "member_count": 2, "open_accords": 1},
			{"swarm_id": "swm-done", "title": "Beta Done", "status": "completed", "task_count": 2, "member_count": 1},
		},
		peers: []map[string]any{
			{"peer_short_id": "p-on", "host_label": "host-on", "online": true, "eligible": true, "score": 100, "free_slots": 2, "max_local_workers": 4, "rtt_ms": 12},
			{"peer_short_id": "p-off", "host_label": "host-off", "online": false, "state": "offline"},
		},
		workspaces: []map[string]any{
			{"ws_key": "/home/user/repo-alpha", "repo_fingerprint": "fp1", "branch": "main", "bus_seq": 5, "swarms": []any{map[string]any{"swarm_id": "swm-active"}}},
		},
		pipelines: []map[string]any{
			{"id": "pipe-alpha", "name": "Alpha DAG", "source": "user"},
			{"id": "pipe-bad", "name": "Broken DAG", "parse_error": "bad yaml"},
		},
	}
	srv := sidecar.start(t)
	cfg := contextProviderConfig{baseURL: srv.URL, searchTimeout: 150 * time.Millisecond}

	t.Run("ranking_uri_format_and_query_filter", func(t *testing.T) {
		byID := framesByID(runContextRPCs(t, cfg,
			rpcFrameLine(1, contextProviderServicePrefix+"Search", map[string]any{"query": ""}),
			rpcFrameLine(2, "Search", map[string]any{"query": "alpha"}),
		))
		all := unmarshalResult[SearchResponse](t, byID["1"])
		ctxReq(t, all.Ok && len(all.Items) == 7 && all.CacheTtlSeconds == defaultContextCacheTTL, "all=%+v", all)
		wantOrder := []string{
			"nectere://swarm/swm-active",
			"nectere://peer/host-on",
			"nectere://workspace/",
			"nectere://dag/",
			"nectere://dag/",
			"nectere://swarm/swm-done",
			"nectere://peer/host-off",
		}
		for i, it := range all.Items {
			ctxReq(t, uriRE.MatchString(it.URI) && strings.HasPrefix(it.URI, wantOrder[i]), "item[%d]=%+v want prefix %s", i, it, wantOrder[i])
		}
		filt := unmarshalResult[SearchResponse](t, byID["2"])
		ctxReq(t, filt.Ok && len(filt.Items) == 3, "filtered=%+v", filt)
	})

	t.Run("empty_items_serialized_as_array", func(t *testing.T) {
		emptySrv := (&mockContextSidecar{}).start(t)
		f := runContextRPCs(t, contextProviderConfig{baseURL: emptySrv.URL}, rpcFrameLine(1, "Search", map[string]any{}))[0]
		ctxReq(t, strings.Contains(string(f.Result), `"items":[]`), "expected empty array, got %s", string(f.Result))
	})

	t.Run("partial_failures_and_all_fail", func(t *testing.T) {
		sidecar.update(func() { sidecar.peersDelay, sidecar.pipeErr = 400*time.Millisecond, http.StatusInternalServerError })
		start := time.Now()
		part := unmarshalResult[SearchResponse](t, runContextRPCs(t, cfg, rpcFrameLine(1, "Search", nil))[0])
		ctxReq(t, part.Ok && len(part.Items) >= 3 && time.Since(start) < 350*time.Millisecond, "partial=%+v elapsed=%v", part, time.Since(start))

		sidecar.update(func() { sidecar.peersDelay, sidecar.pipeErr, sidecar.allErr = 0, 0, http.StatusServiceUnavailable })
		f := runContextRPCs(t, cfg, rpcFrameLine(2, "Search", nil))[0]
		failRes := unmarshalResult[SearchResponse](t, f)
		ctxReq(t, !failRes.Ok && failRes.FailureKind == contextFailureKindUnavailable && !strings.Contains(string(f.Result), `"items"`), "allFail=%s", string(f.Result))
		sidecar.update(func() { sidecar.allErr = 0 })
	})

	t.Run("pagination_25_items", func(t *testing.T) {
		var many []map[string]any
		for i := range 30 {
			many = append(many, map[string]any{"swarm_id": fmt.Sprintf("swm-%02d", i), "title": fmt.Sprintf("S%02d", i), "status": "active"})
		}
		pgSrv := (&mockContextSidecar{swarms: many}).start(t)
		pgCfg := contextProviderConfig{baseURL: pgSrv.URL}
		p1 := unmarshalResult[SearchResponse](t, runContextRPCs(t, pgCfg, rpcFrameLine(1, "Search", nil))[0])
		ctxReq(t, p1.Ok && len(p1.Items) == 25 && p1.NextPageToken != "", "p1 len=%d tok=%q", len(p1.Items), p1.NextPageToken)
		p2 := unmarshalResult[SearchResponse](t, runContextRPCs(t, pgCfg, rpcFrameLine(2, "Search", map[string]any{"page_token": p1.NextPageToken}))[0])
		ctxReq(t, p2.Ok && len(p2.Items) == 5 && p2.NextPageToken == "", "p2 len=%d tok=%q", len(p2.Items), p2.NextPageToken)
	})

	t.Run("sidecar_not_running", func(t *testing.T) {
		offCfg := contextProviderConfig{discover: func() (*mcp.RuntimeInfo, string, error) { return nil, "", errors.New("down") }}
		res := unmarshalResult[SearchResponse](t, runContextRPCs(t, offCfg, rpcFrameLine(1, "Search", nil))[0])
		ctxReq(t, !res.Ok && res.FailureKind == contextFailureKindUnavailable && strings.Contains(res.ErrorMessage, sidecarNotRunningMsg), "off=%+v", res)
	})
}

func TestContextServe_ResolveUri(t *testing.T) {
	srv := (&mockContextSidecar{
		swarms:     []map[string]any{{"swarm_id": "swm-1", "title": "Swarm One", "status": "active"}},
		peers:      []map[string]any{{"peer_short_id": "p-1", "host_label": "worker-1", "online": true}},
		pipelines:  []map[string]any{{"id": "pipe-1", "name": "Pipe One"}},
		workspaces: []map[string]any{{"ws_key": "/tmp/ws-proj", "branch": "main"}},
	}).start(t)
	uris := []string{
		"nectere://swarm/swm-1",
		"nectere://peer/p-1",
		"nectere://dag/pipe-1",
		"nectere://workspace/ws-proj",
		"sidecar://nectere/dag_runner/?view=aux&swarm=swm-1",
	}

	onlineCfg := contextProviderConfig{baseURL: srv.URL}
	offlineCfg := contextProviderConfig{discover: func() (*mcp.RuntimeInfo, string, error) { return nil, "", errors.New("offline") }}
	for _, tc := range []struct {
		name string
		cfg  contextProviderConfig
	}{{"online", onlineCfg}, {"offline_fallback", offlineCfg}} {
		t.Run(tc.name, func(t *testing.T) {
			for i, u := range uris {
				res := unmarshalResult[ResolveUriResponse](t, runContextRPCs(t, tc.cfg, rpcFrameLine(i+1, contextProviderServicePrefix+"ResolveUri", map[string]any{"uri": u}))[0])
				ctxReq(t, res.Ok && res.Item != nil && res.Item.URI == u && res.Item.Label != "", "%s uri=%s res=%+v", tc.name, u, res)
			}
		})
	}

	t.Run("invalid_URIs", func(t *testing.T) {
		for i, bad := range []string{"", "https://example.com", "nectere://unknown/foo", "nectere://swarm/", "nectere://swarm/bad space", "sidecar://other/dag_runner"} {
			res := unmarshalResult[ResolveUriResponse](t, runContextRPCs(t, onlineCfg, rpcFrameLine(i+1, "ResolveUri", map[string]any{"uri": bad}))[0])
			ctxReq(t, !res.Ok && res.ErrorMessage == "not a Nectere URI", "bad=%q res=%+v", bad, res)
		}
	})
}

func TestContextServe_ErrorsAndEdgeFrames(t *testing.T) {
	var discCalls atomic.Int64
	sidecar := &mockContextSidecar{wantToken: "good-tok"}
	srv := sidecar.start(t)
	port := 0
	_, _ = fmt.Sscanf(srv.URL, "http://127.0.0.1:%d", &port)
	cfg := contextProviderConfig{
		discover: func() (*mcp.RuntimeInfo, string, error) {
			if discCalls.Add(1) == 1 {
				return &mcp.RuntimeInfo{Port: port, Token: "stale-tok"}, "", nil
			}
			return &mcp.RuntimeInfo{Port: port, Token: "good-tok"}, "", nil
		},
	}

	frames := runContextRPCs(t, cfg,
		"   ",
		"{not json",
		`{"jsonrpc":"1.0","id":1,"method":"Probe"}`,
		`{"jsonrpc":"2.0","id":2,"method":""}`,
		`{"jsonrpc":"2.0","id":3,"method":"NoSuchMethod"}`,
		`{"jsonrpc":"2.0","id":4,"method":"Probe","params":"not-an-obj"}`,
		rpcFrameLine(5, "Probe", nil),
	)
	byID := framesByID(frames)
	ctxReq(t, len(frames) == 6 && len(byID) == 6, "frames=%d", len(frames))
	for id, code := range map[string]int{
		"null": rpcCodeParseError,
		"1":    rpcCodeInvalidRequest,
		"2":    rpcCodeInvalidRequest,
		"3":    rpcCodeMethodNotFound,
		"4":    rpcCodeInvalidParams,
	} {
		ctxReq(t, byID[id].Error != nil && byID[id].Error.Code == code, "id=%s frame=%+v want code %d", id, byID[id], code)
	}
	probeRes := unmarshalResult[ProbeResponse](t, byID["5"])
	ctxReq(t, probeRes.Status == probeStatusOK && discCalls.Load() == 2, "stale token retry probe=%+v disc=%d", probeRes, discCalls.Load())
}

func TestContextServe_PersistentConcurrencyCancelAndEOFDrain(t *testing.T) {
	t.Setenv(persistentStdioRPCEnvVar, "1")
	slowStarted, slowCancelled := make(chan struct{}), make(chan struct{})
	drainStarted, releaseDrain := make(chan struct{}), make(chan struct{})
	var closeOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/swarms/slow-cancel":
			closeOnce.Do(func() { close(slowStarted) })
			<-r.Context().Done()
			close(slowCancelled)
		case "/api/swarms/drain-me":
			close(drainStarted)
			<-releaseDrain
			_ = json.NewEncoder(w).Encode(map[string]any{"swarm": map[string]any{"swarm_id": "drain-me", "title": "Drained On EOF", "status": "active"}})
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	cfg := defaultContextProviderConfig()
	cfg.baseURL, cfg.resolveTimeout = srv.URL, 2*time.Second
	serveDone := make(chan error, 1)
	go func() { serveDone <- serveContextProvider(context.Background(), inR, outW, cfg); _ = outW.Close() }()

	reader := bufio.NewReader(outR)
	writeLine := func(s string) { _, err := io.WriteString(inW, s+"\n"); ctxReq(t, err == nil, "write %q: %v", s, err) }
	readFrame := func() rpcResponseFrame {
		line, err := reader.ReadBytes('\n')
		ctxReq(t, err == nil, "read frame: %v", err)
		var f rpcResponseFrame
		ctxReq(t, json.Unmarshal(bytes.TrimSpace(line), &f) == nil, "decode %q", string(line))
		return f
	}

	writeLine(rpcFrameLine(1, contextProviderServicePrefix+"ResolveUri", map[string]any{"uri": "nectere://swarm/slow-cancel"}))
	<-slowStarted
	writeLine(rpcFrameLine(2, "Probe", map[string]any{}))
	fast := readFrame()
	ctxReq(t, string(fast.ID) == "2" && fast.Error == nil, "fast Probe=%+v", fast)

	writeLine(`{"id":1,"cancel":true}`)
	select {
	case <-slowCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("cancel frame did not abort HTTP request")
	}

	writeLine(rpcFrameLine(3, "ResolveUri", map[string]any{"uri": "nectere://swarm/drain-me"}))
	<-drainStarted
	ctxReq(t, inW.Close() == nil, "close stdin")
	close(releaseDrain)

	drained := readFrame()
	res := unmarshalResult[ResolveUriResponse](t, drained)
	ctxReq(t, string(drained.ID) == "3" && res.Ok && res.Item != nil && res.Item.Label == "Drained On EOF", "drained=%+v res=%+v", drained, res)
	extra, err := reader.ReadBytes('\n')
	ctxReq(t, err == io.EOF, "expected EOF after drain, got %q err=%v", string(extra), err)
	ctxReq(t, <-serveDone == nil, "serveContextProvider err")
}

func TestContextServe_CLISubprocessRuntimeDiscovery(t *testing.T) {
	srv := (&mockContextSidecar{
		wantToken: "cli-tok",
		swarms:    []map[string]any{{"swarm_id": "swm-cli", "title": "CLI Swarm", "status": "active"}},
	}).start(t)
	port := 0
	_, _ = fmt.Sscanf(srv.URL, "http://127.0.0.1:%d", &port)
	rtFile := filepath.Join(t.TempDir(), "runtime.json")
	rawRT, _ := json.Marshal(mcp.RuntimeInfo{Port: port, Token: "cli-tok", PID: os.Getpid()})
	ctxReq(t, os.WriteFile(rtFile, rawRT, 0o600) == nil, "write runtime.json")

	cmd := exec.Command(os.Args[0], "context-serve")
	cmd.Env = append(os.Environ(), "DAG_CTL_CONTEXT_SERVE_TEST_CLI=1", "NECTERE_RUNTIME_FILE="+rtFile)
	cmd.Stdin = strings.NewReader(strings.Join([]string{
		rpcFrameLine(1, "Probe", nil),
		rpcFrameLine(2, "Search", map[string]any{"query": "cli"}),
		rpcFrameLine(3, "ResolveUri", map[string]any{"uri": "nectere://swarm/swm-cli"}),
	}, "\n") + "\n")
	out, err := cmd.CombinedOutput()
	ctxReq(t, err == nil, "subprocess err=%v out=%s", err, string(out))
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	ctxReq(t, len(lines) == 3, "lines=%d out=%s", len(lines), string(out))
	for i, line := range lines {
		var f rpcResponseFrame
		ctxReq(t, json.Unmarshal([]byte(line), &f) == nil && f.Error == nil, "line[%d]=%q", i, line)
	}
}

func runSingleContextRPC(t *testing.T, cfg contextProviderConfig, id int, method string, params any) rpcResponseFrame {
	t.Helper()
	rawParams, err := json.Marshal(params)
	ctxReq(t, err == nil, "marshal params: %v", err)
	frame, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  json.RawMessage(rawParams),
	})
	ctxReq(t, err == nil, "marshal frame: %v", err)
	var out bytes.Buffer
	err = serveContextProvider(context.Background(), strings.NewReader(string(frame)+"\n"), &out, cfg)
	ctxReq(t, err == nil, "serveContextProvider: %v", err)
	var resp rpcResponseFrame
	ctxReq(t, json.Unmarshal(bytes.TrimSpace(out.Bytes()), &resp) == nil, "unmarshal response %q", out.String())
	ctxReq(t, resp.Error == nil, "unexpected rpc error: %+v", resp.Error)
	return resp
}

func assertValid16x16SVGDataURI(t *testing.T, iconURI string) {
	t.Helper()
	const prefix = "data:image/svg+xml;base64,"
	ctxReq(t, strings.HasPrefix(iconURI, prefix), "iconUri missing svg base64 prefix: %q", iconURI)
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(iconURI, prefix))
	ctxReq(t, err == nil, "decode iconUri base64: %v", err)
	svg := string(raw)
	ctxReq(t, strings.Contains(svg, "<svg") && strings.Contains(svg, `width="16"`) && strings.Contains(svg, `height="16"`), "unexpected SVG: %q", svg)
}

func TestContextServe_OptionB_ModesScopeAndPersistentEnv(t *testing.T) {
	m, err := parseContextMode("")
	ctxReq(t, err == nil && m == contextModeUniversal, "default mode=%q err=%v", m, err)
	m, err = parseContextMode("PLAN")
	ctxReq(t, err == nil && m == contextModePlan, "plan mode=%q err=%v", m, err)
	m, err = parseContextMode("Context")
	ctxReq(t, err == nil && m == contextModeContext, "context mode=%q err=%v", m, err)
	_, err = parseContextMode("bogus")
	ctxReq(t, err != nil, "expected error for invalid mode")

	scope := parseScopeCSV("Swarms, task, accOrds, task, ")
	ctxReq(t, len(scope) == 3 && scope[0] == "swarm" && scope[1] == "task" && scope[2] == "accord", "scope=%v", scope)

	vars := persistentStdioRPCEnvVars()
	wantHostEnv := strings.ToUpper(activeconv.AntigravityHostID) + "_STDIORPC_PERSISTENT"
	ctxReq(t, len(vars) == 2 && vars[0] == wantHostEnv && vars[1] == persistentStdioRPCEnvVar, "vars=%v", vars)

	t.Setenv(wantHostEnv, "")
	t.Setenv(persistentStdioRPCEnvVar, "")
	ctxReq(t, !defaultContextProviderConfig().persistent, "expected persistent=false when env unset")

	t.Setenv(wantHostEnv, "1")
	ctxReq(t, defaultContextProviderConfig().persistent, "expected persistent=true when host env set")
	t.Setenv(wantHostEnv, "")
	t.Setenv(persistentStdioRPCEnvVar, "1")
	ctxReq(t, defaultContextProviderConfig().persistent, "expected persistent=true when legacy env set")
}

func TestContextServe_OptionB_DynamicSidecarAndLocalhostPaste(t *testing.T) {
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":        "ok",
				"active_swarms": 2,
				"active_runs":   1,
			})
		case "/api/swarms/swm-live":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarm_id":   "swm-live",
				"title":      "Auth Audit Swarm",
				"status":     "active",
				"task_count": 3,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	liveURL, _ := url.Parse(ts.URL)
	livePort := liveURL.Port()
	cfg := contextProviderConfig{
		baseURL: ts.URL,
		mode:    contextModeUniversal,
	}

	t.Run("sidecar_dynamic_hosts", func(t *testing.T) {
		t.Setenv(mcp.EnvSidecarHost, "overlay-custom")
		t.Setenv("PLUGIN_ROOT", "/opt/plugins/my-nectere-pack")

		for _, goodURI := range []string{
			"sidecar://nectere/dag_runner/?view=aux",
			"sidecar://overlay-custom/dag_runner?view=aux&token=leakme",
			"sidecar://my-nectere-pack/dag_runner/",
		} {
			frame := runSingleContextRPC(t, cfg, 1, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: goodURI})
			var res ResolveUriResponse
			ctxReq(t, json.Unmarshal(frame.Result, &res) == nil, "unmarshal")
			ctxReq(t, res.Ok && res.Item != nil, "goodURI=%s res=%+v", goodURI, res)
			ctxReq(t, !strings.Contains(res.Item.URI, "leakme"), "auth leaked in URI: %q", res.Item.URI)
			assertValid16x16SVGDataURI(t, res.Item.IconURI)
		}

		frame := runSingleContextRPC(t, cfg, 2, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: "sidecar://other/dag_runner"})
		var res ResolveUriResponse
		ctxReq(t, json.Unmarshal(frame.Result, &res) == nil, "unmarshal")
		ctxReq(t, !res.Ok && res.ErrorMessage == "not a Nectere URI", "expected reject on unknown sidecar host, got %+v", res)
	})

	t.Run("localhost_paste_strips_auth_and_rejects_mismatched_port", func(t *testing.T) {
		pasteURL := fmt.Sprintf("http://127.0.0.1:%s/?swarm=swm-live&token=sec1&ACCESS_TOKEN=sec2&Auth=sec3&view=aux", livePort)
		frame := runSingleContextRPC(t, cfg, 3, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: pasteURL})
		var res ResolveUriResponse
		ctxReq(t, json.Unmarshal(frame.Result, &res) == nil, "unmarshal")
		ctxReq(t, res.Ok && res.Item != nil, "paste res=%+v", res)
		ctxReq(t, res.Item.Label == "Auth Audit Swarm", "label=%q", res.Item.Label)
		ctxReq(t, strings.Contains(res.Item.URI, "swarm=swm-live") && strings.Contains(res.Item.URI, "view=aux"), "URI=%q", res.Item.URI)
		for _, secret := range []string{"sec1", "sec2", "sec3", "token=", "ACCESS_TOKEN=", "Auth="} {
			ctxReq(t, !strings.Contains(res.Item.URI, secret), "URI %q retained %q", res.Item.URI, secret)
		}
		assertValid16x16SVGDataURI(t, res.Item.IconURI)

		localHostPaste := fmt.Sprintf("http://localhost:%s/?token=dropme", livePort)
		frame2 := runSingleContextRPC(t, cfg, 4, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: localHostPaste})
		var res2 ResolveUriResponse
		ctxReq(t, json.Unmarshal(frame2.Result, &res2) == nil, "unmarshal")
		ctxReq(t, res2.Ok && res2.Item != nil && !strings.Contains(res2.Item.URI, "dropme"), "res2=%+v", res2)

		badPortURL := "http://127.0.0.1:1/?swarm=swm-live"
		frame3 := runSingleContextRPC(t, cfg, 5, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: badPortURL})
		var res3 ResolveUriResponse
		ctxReq(t, json.Unmarshal(frame3.Result, &res3) == nil, "unmarshal")
		ctxReq(t, !res3.Ok && res3.ErrorMessage == "not a Nectere URI", "mismatched port got %+v", res3)
	})
}

func TestContextServe_OptionB_UniversalIndexRankingDSLMeshGatingAndSanitization(t *testing.T) {
	now := time.Now().UTC()
	var mcpCalls atomic.Int32
	fedFalse := false

	longTitle := "Investigate\nmultiline\tswarm objective spanning far past eighty rune boundary word limit for clean display truncation check"
	longDesc := strings.Repeat("word ", 40)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/mcp/call":
			mcpCalls.Add(1)
			http.Error(w, "should not be called when federation_configured=false", http.StatusInternalServerError)
		case "/api/context/index":
			_ = json.NewEncoder(w).Encode(contextIndexResponse{
				GeneratedAt:          now.Format(time.RFC3339),
				FederationConfigured: &fedFalse,
				ActiveSwarms:         1,
				ActiveRuns:           1,
				Swarms: []richSwarmAPIItem{
					{
						SwarmID:   "swm-paused",
						Title:     "Paused Migration Swarm",
						Status:    "paused",
						Paused:    true,
						BoardSeq:  12,
						UpdatedAt: now.Add(-time.Minute),
					},
					{
						SwarmID:     "swm-alpha",
						Title:       longTitle,
						GoalPurpose: longDesc,
						Status:      "active",
						OpenAccords: 1,
						BoardSeq:    42,
						UpdatedAt:   now,
						Tasks: map[string]richTaskAPIItem{
							"t_ok": {
								Name:      "t_ok",
								Purpose:   "accepted baseline task exact phrase bug target",
								Status:    "accepted",
								UpdatedAt: now.Add(-2 * time.Minute),
							},
							"t_blocked": {
								Name:      "t_blocked",
								Purpose:   "waiting for database schema migration",
								Status:    "blocked",
								Assignee:  "@w-1",
								UpdatedAt: now,
								Artifacts: map[string]richArtifactAPIItem{
									"output": {Slot: "output", Digest: "sha256:abcdef1234567890", MediaType: "text/markdown"},
								},
							},
						},
						Accords: map[string]richAccordAPIItem{
							"gate-auth": {
								GateID:    "gate-auth",
								Purpose:   "Ratify auth rollout approach",
								Domain:    "auth",
								Phase:     "open",
								UpdatedAt: now,
							},
						},
						Members: map[string]richMemberAPIItem{
							"@w-1": {Name: "@w-1", Role: "worker", State: "working", ModelLabel: "model-alpha"},
						},
						Blackboard: []richBlackboardAPIItem{
							{ID: "bb-1", Seq: 7, Kind: "hazard", Domain: "db", Title: "Migration Hazard", Body: longDesc, Status: "open", Author: "@w-1"},
						},
					},
					{
						SwarmID: "",
						Title:   "drop-empty-uri",
					},
				},
				Worktrees: []worktreeAPIItem{
					{
						SwarmID:    "swm-alpha",
						MemberName: "w-1",
						Dirty:      true,
					},
				},
				Runs: []runSummaryAPIItem{
					{RunID: "run-fail", PipelineName: "nightly-build", Status: "failed", Error: "unit test panic", UpdatedAt: now},
				},
				Agents: []agentAPIItem{
					{Name: "nexum-worker", Style: "subagent", DefaultRole: "worker", Description: "Execution worker"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cfg := contextProviderConfig{
		baseURL: ts.URL,
		mode:    contextModeUniversal,
	}

	// 1. Empty query: attention accords -> blocked tasks -> active swarms, mesh-gated, sanitized labels <=80 & desc <=160, valid SVG icons.
	emptyFrame := runSingleContextRPC(t, cfg, 1, contextProviderServicePrefix+"Search", SearchRequest{Query: ""})
	var emptyRes SearchResponse
	ctxReq(t, json.Unmarshal(emptyFrame.Result, &emptyRes) == nil && emptyRes.Ok, "emptyRes=%s", string(emptyFrame.Result))
	ctxReq(t, mcpCalls.Load() == 0, "expected 0 /api/mcp/call requests when federation_configured=false, got %d", mcpCalls.Load())
	ctxReq(t, len(emptyRes.Items) >= 5, "items=%d", len(emptyRes.Items))
	ctxReq(t, emptyRes.Items[0].URI == "nectere://accord/swm-alpha/gate-auth", "first item should be attention accord, got %s", emptyRes.Items[0].URI)
	ctxReq(t, emptyRes.Items[1].URI == "nectere://task/swm-alpha/t_blocked" || emptyRes.Items[1].URI == "nectere://blackboard/swm-alpha/bb-1", "second item should be blocked/hazard, got %s", emptyRes.Items[1].URI)

	for _, it := range emptyRes.Items {
		ctxReq(t, strings.TrimSpace(it.URI) != "" && strings.TrimSpace(it.Label) != "", "empty fields in %+v", it)
		ctxReq(t, !strings.ContainsAny(it.Label, "\r\n\t") && !strings.ContainsAny(it.Description, "\r\n\t"), "control ws in %+v", it)
		ctxReq(t, utf8.RuneCountInString(it.Label) <= maxCandidateLabelRunes, "label >80 runes: %d %q", utf8.RuneCountInString(it.Label), it.Label)
		ctxReq(t, utf8.RuneCountInString(it.Description) <= maxCandidateDescRunes, "desc >160 runes: %d %q", utf8.RuneCountInString(it.Description), it.Description)
		assertValid16x16SVGDataURI(t, it.IconURI)
	}

	// 2. Structured query DSL checks.
	dslCases := []struct {
		name      string
		query     string
		wantURI   string
		forbidURI string
	}{
		{name: "type_accord", query: "type:accord", wantURI: "nectere://accord/swm-alpha/gate-auth", forbidURI: "nectere://task/swm-alpha/t_blocked"},
		{name: "is_blocked", query: "is:blocked", wantURI: "nectere://task/swm-alpha/t_blocked", forbidURI: "nectere://task/swm-alpha/t_ok"},
		{name: "swarm_and_negation", query: "swarm:swm-alpha -is:accepted -type:member -type:blackboard", wantURI: "nectere://task/swm-alpha/t_blocked", forbidURI: "nectere://swarm/swm-paused"},
		{name: "quoted_phrase_in_extra", query: `"exact phrase bug"`, wantURI: "nectere://task/swm-alpha/t_ok"},
		{name: "resume_shortcut", query: "resume", wantURI: "nectere://swarm/swm-paused", forbidURI: "nectere://agent/nexum-worker"},
		{name: "extra_text_truncated_search", query: "truncation check", wantURI: "nectere://swarm/swm-alpha"},
	}
	for i, tc := range dslCases {
		fr := runSingleContextRPC(t, cfg, 10+i, contextProviderServicePrefix+"Search", SearchRequest{Query: tc.query})
		var res SearchResponse
		ctxReq(t, json.Unmarshal(fr.Result, &res) == nil && res.Ok, "%s: %s", tc.name, string(fr.Result))
		var foundWant, foundForbid bool
		for _, it := range res.Items {
			if it.URI == tc.wantURI {
				foundWant = true
			}
			if tc.forbidURI != "" && it.URI == tc.forbidURI {
				foundForbid = true
			}
		}
		ctxReq(t, foundWant, "%s (%q): missing %s in %+v", tc.name, tc.query, tc.wantURI, res.Items)
		ctxReq(t, !foundForbid, "%s (%q): unexpected %s in %+v", tc.name, tc.query, tc.forbidURI, res.Items)
	}

	// 3. --scope filter restricts returned kinds.
	scopedCfg := cfg
	scopedCfg.scope = []string{"accord"}
	scopedCfg = scopedCfg.withDefaults()
	scFrame := runSingleContextRPC(t, scopedCfg, 99, contextProviderServicePrefix+"Search", SearchRequest{Query: ""})
	var scRes SearchResponse
	ctxReq(t, json.Unmarshal(scFrame.Result, &scRes) == nil && scRes.Ok, "scoped res=%s", string(scFrame.Result))
	ctxReq(t, len(scRes.Items) == 1 && scRes.Items[0].URI == "nectere://accord/swm-alpha/gate-auth", "scoped items=%+v", scRes.Items)
}

func TestContextServe_OptionB_LegacyHydrationTop3AndMeshGate(t *testing.T) {
	now := time.Now().UTC()
	var detailHits sync.Map
	var mcpCalls atomic.Int32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "federation_configured": false})
		case r.URL.Path == "/api/mcp/call":
			mcpCalls.Add(1)
			http.Error(w, "unexpected mcp call", http.StatusInternalServerError)
		case r.URL.Path == "/api/swarms":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarms": []richSwarmAPIItem{
					{SwarmID: "swm-1", Title: "One", Status: "active", UpdatedAt: now},
					{SwarmID: "swm-2", Title: "Two", Status: "active", UpdatedAt: now.Add(-time.Minute)},
					{SwarmID: "swm-3", Title: "Three", Status: "active", UpdatedAt: now.Add(-2 * time.Minute)},
					{SwarmID: "swm-4", Title: "Four", Status: "active", UpdatedAt: now.Add(-3 * time.Minute)},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/api/swarms/") && !strings.HasSuffix(r.URL.Path, "/blackboard"):
			id := strings.TrimPrefix(r.URL.Path, "/api/swarms/")
			detailHits.Store(id, true)
			_ = json.NewEncoder(w).Encode(richSwarmAPIItem{
				SwarmID: id,
				Title:   "Hydrated " + id,
				Status:  "active",
				Tasks: map[string]richTaskAPIItem{
					"t1": {Name: "t1", Purpose: "hydrated work for " + id, Status: "ready"},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/blackboard"):
			_ = json.NewEncoder(w).Encode(map[string]any{"entries": []any{}})
		case r.URL.Path == "/api/pipelines" || r.URL.Path == "/api/workspaces" || r.URL.Path == "/api/runs" || r.URL.Path == "/api/worktrees" || r.URL.Path == "/api/agents":
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			http.NotFound(w, r) // 404 on /api/context/index triggers legacy fallback
		}
	}))
	defer ts.Close()

	cfg := contextProviderConfig{baseURL: ts.URL, mode: contextModeUniversal}
	fr := runSingleContextRPC(t, cfg, 1, contextProviderServicePrefix+"Search", SearchRequest{Query: "type:task"})
	var res SearchResponse
	ctxReq(t, json.Unmarshal(fr.Result, &res) == nil && res.Ok, "res=%s", string(fr.Result))
	ctxReq(t, mcpCalls.Load() == 0, "expected 0 /api/mcp/call when federation_configured=false, got %d", mcpCalls.Load())
	ctxReq(t, len(res.Items) == 3, "expected top-3 active swarm task hydration, got %d: %+v", len(res.Items), res.Items)
	_, hit4 := detailHits.Load("swm-4")
	ctxReq(t, !hit4, "swm-4 should not be hydrated beyond top-3 cap")

	// ResolveUri on peer when federation_configured=false skips /api/mcp/call and returns fallback text.
	peerFr := runSingleContextRPC(t, cfg, 2, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: "nectere://peer/remote-1"})
	var peerRes ResolveUriResponse
	ctxReq(t, json.Unmarshal(peerFr.Result, &peerRes) == nil && peerRes.Ok && peerRes.Item != nil, "peerRes=%+v", peerRes)
	ctxReq(t, mcpCalls.Load() == 0, "expected 0 /api/mcp/call after ResolveUri peer, got %d", mcpCalls.Load())
	ctxReq(t, strings.Contains(peerRes.Item.Description, "federation unconfigured"), "desc=%q", peerRes.Item.Description)
}

func TestContextServe_OptionB_PlanAndContextModes(t *testing.T) {
	t.Run("plan_mode_api_and_cogitamus_fallback_cache", func(t *testing.T) {
		var draftLookupHits atomic.Int32
		apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/context/plan-draft" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"drafts": []contextPlanDraft{
						{
							ID:                "drf-api123456789",
							URI:               "nectere://draft/drf-api123456789",
							Variant:           "balanced",
							Title:             "Server Draft",
							Goal:              r.URL.Query().Get("q"),
							TaskCount:         2,
							ParallelTracks:    1,
							VerificationTasks: 1,
						},
					},
				})
				return
			}
			http.NotFound(w, r)
		}))
		defer apiServer.Close()

		apiCfg := contextProviderConfig{baseURL: apiServer.URL, mode: contextModePlan}
		fr := runSingleContextRPC(t, apiCfg, 1, contextProviderServicePrefix+"Search", SearchRequest{Query: "audit cache invalidation"})
		var apiRes SearchResponse
		ctxReq(t, json.Unmarshal(fr.Result, &apiRes) == nil && apiRes.Ok && len(apiRes.Items) == 1, "apiRes=%+v", apiRes)
		ctxReq(t, apiRes.Items[0].URI == "nectere://draft/drf-api123456789", "uri=%q", apiRes.Items[0].URI)

		// Now test 404 fallback -> direct in-process cogitamus + local cache resolution in one persistent session.
		fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/api/context/plan-draft/") {
				draftLookupHits.Add(1)
			}
			http.NotFound(w, r)
		}))
		defer fallbackSrv.Close()

		fbCfg := contextProviderConfig{baseURL: fallbackSrv.URL, mode: contextModePlan, persistent: true}.withDefaults()
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		srvDone := make(chan error, 1)
		go func() {
			defer outW.Close()
			srvDone <- serveContextProvider(context.Background(), inR, outW, fbCfg)
		}()

		outBr := bufio.NewReader(outR)
		frames := `{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/Search","params":{"query":"diagnose auth failure and verify fix"}}` + "\n"
		_, wErr := io.WriteString(inW, frames)
		ctxReq(t, wErr == nil, "write frame 1: %v", wErr)
		line1, rErr := outBr.ReadBytes('\n')
		ctxReq(t, rErr == nil, "read resp 1: %v", rErr)
		var searchFrame rpcResponseFrame
		ctxReq(t, json.Unmarshal(bytes.TrimSpace(line1), &searchFrame) == nil, "unmarshal searchFrame")
		var fbRes SearchResponse
		ctxReq(t, json.Unmarshal(searchFrame.Result, &fbRes) == nil && fbRes.Ok && len(fbRes.Items) >= 1, "fbRes=%+v", fbRes)
		firstDraftURI := fbRes.Items[0].URI
		ctxReq(t, strings.HasPrefix(firstDraftURI, "nectere://draft/drf-"), "draft URI=%q", firstDraftURI)
		assertValid16x16SVGDataURI(t, fbRes.Items[0].IconURI)

		// Sequential ResolveUri on the same persistent server hits the local draft cache!
		req2, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  contextProviderServicePrefix + "ResolveUri",
			"params":  ResolveUriRequest{URI: firstDraftURI},
		})
		_, wErr = io.WriteString(inW, string(req2)+"\n")
		ctxReq(t, wErr == nil, "write frame 2: %v", wErr)
		line2, rErr := outBr.ReadBytes('\n')
		ctxReq(t, rErr == nil, "read resp 2: %v", rErr)
		_ = inW.Close()
		ctxReq(t, <-srvDone == nil, "serveContextProvider shutdown")

		var rf rpcResponseFrame
		ctxReq(t, json.Unmarshal(bytes.TrimSpace(line2), &rf) == nil, "unmarshal rf")
		var rr ResolveUriResponse
		ctxReq(t, json.Unmarshal(rf.Result, &rr) == nil && rr.Ok && rr.Item != nil, "rr=%+v", rr)
		ctxReq(t, strings.Contains(rr.Item.Description, "tasks"), "expected cached draft details, got %q", rr.Item.Description)
		ctxReq(t, draftLookupHits.Load() >= 1, "expected plan-draft resolve lookup")
	})

	t.Run("context_mode_api_seq_and_swarms_fallback", func(t *testing.T) {
		var sawSeq string
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/context/packages":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"packages": []contextPackageSummary{
						{URI: "nectere://context/swm-1/handoff", SwarmID: "swm-1", SwarmTitle: "Core Upgrade", Tier: "handoff", TokenBudget: 4000, EstimatedTokens: 1250, BoardSeq: 42, Status: "active", HasIssues: true},
					},
				})
			case "/api/context/packages/swm-1/handoff":
				sawSeq = r.URL.Query().Get("seq")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"package": contextPackageDetail{
						contextPackageSummary: contextPackageSummary{
							URI:             "nectere://context/swm-1/handoff",
							SwarmID:         "swm-1",
							SwarmTitle:      "Core Upgrade",
							Tier:            "handoff",
							TokenBudget:     4000,
							EstimatedTokens: 900,
							BoardSeq:        42,
							Status:          "active",
						},
						RequestedSeq:   42,
						SnapshotPinned: true,
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer apiSrv.Close()

		cfg := contextProviderConfig{baseURL: apiSrv.URL, mode: contextModeContext}
		fr := runSingleContextRPC(t, cfg, 1, contextProviderServicePrefix+"Search", SearchRequest{Query: "Core"})
		var res SearchResponse
		ctxReq(t, json.Unmarshal(fr.Result, &res) == nil && res.Ok && len(res.Items) == 1, "res=%+v", res)
		assertValid16x16SVGDataURI(t, res.Items[0].IconURI)

		fr2 := runSingleContextRPC(t, cfg, 2, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: "nectere://context/swm-1/handoff@42"})
		var rres ResolveUriResponse
		ctxReq(t, json.Unmarshal(fr2.Result, &rres) == nil && rres.Ok && rres.Item != nil, "rres=%+v", rres)
		ctxReq(t, sawSeq == "42" && strings.Contains(rres.Item.Description, "@42"), "sawSeq=%q desc=%q", sawSeq, rres.Item.Description)

		// 404 fallback to /api/swarms across 4 tiers.
		fbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/swarms":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"swarms": []richSwarmAPIItem{{SwarmID: "swm-fb", Title: "Fallback Swarm", Status: "active", TaskCount: 2, BoardSeq: 8}},
				})
			case "/api/swarms/swm-fb":
				_ = json.NewEncoder(w).Encode(richSwarmAPIItem{SwarmID: "swm-fb", Title: "Fallback Swarm", Status: "active", TaskCount: 2, BoardSeq: 8})
			default:
				http.NotFound(w, r)
			}
		}))
		defer fbSrv.Close()

		fbCfg := contextProviderConfig{baseURL: fbSrv.URL, mode: contextModeContext}
		fr3 := runSingleContextRPC(t, fbCfg, 3, contextProviderServicePrefix+"Search", SearchRequest{Query: ""})
		var fbRes SearchResponse
		ctxReq(t, json.Unmarshal(fr3.Result, &fbRes) == nil && fbRes.Ok && len(fbRes.Items) == 4, "expected 4 tiers, got %d", len(fbRes.Items))

		fr4 := runSingleContextRPC(t, fbCfg, 4, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: "nectere://context/swm-fb/glance@8"})
		var rres4 ResolveUriResponse
		ctxReq(t, json.Unmarshal(fr4.Result, &rres4) == nil && rres4.Ok && rres4.Item != nil && strings.Contains(rres4.Item.Label, "Fallback Swarm"), "rres4=%+v", rres4)
	})
}

func TestContextServe_OptionB_All14URIKindsAndUnauthenticated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		case "/api/swarms/swm-1":
			_ = json.NewEncoder(w).Encode(richSwarmAPIItem{
				SwarmID: "swm-1",
				Title:   "Swarm One",
				Status:  "active",
				Tasks: map[string]richTaskAPIItem{
					"t1": {Name: "t1", Purpose: "Implement X", Status: "in_progress", Artifacts: map[string]richArtifactAPIItem{"output": {Digest: "sha256:1234567890abcdef"}}},
				},
				Accords: map[string]richAccordAPIItem{
					"g1": {GateID: "g1", Purpose: "Choose X", Phase: "open"},
				},
				Members: map[string]richMemberAPIItem{
					"w-1": {Name: "@w-1", Role: "worker", State: "working"},
				},
			})
		case "/api/swarms/swm-1/blackboard":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []richBlackboardAPIItem{{ID: "bb-1", Seq: 1, Kind: "contract", Title: "Frozen Contract", Body: "Keep API stable", Status: "open"}},
			})
		case "/api/mcp/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"structuredContent": map[string]any{
					"peers": []federationPeerAPI{{PeerShortID: "p1", HostLabel: "peer-one", State: "online", Online: true}},
				},
			})
		case "/api/pipelines":
			_ = json.NewEncoder(w).Encode(map[string]any{"pipelines": []pipelineAPIItem{{ID: "dag-1", Name: "Build DAG", Source: "user"}}})
		case "/api/runs/run-1":
			_ = json.NewEncoder(w).Encode(runSummaryAPIItem{RunID: "run-1", PipelineName: "Build DAG", Status: "running"})
		case "/api/workspaces":
			_ = json.NewEncoder(w).Encode(map[string]any{"workspaces": []workspaceAPIItem{{WSKey: "/tmp/repo-main", Branch: "main"}}})
		case "/api/worktrees":
			_ = json.NewEncoder(w).Encode(map[string]any{"worktrees": []worktreeAPIItem{{SwarmID: "swm-1", MemberName: "w-1", Dirty: true}}})
		case "/api/agents":
			_ = json.NewEncoder(w).Encode(map[string]any{"agents": []agentAPIItem{{Name: "nexum-verifier", Style: "subagent", DefaultRole: "verifier"}}})
		case "/api/context/plan-draft/drf-111122223333":
			_ = json.NewEncoder(w).Encode(map[string]any{"draft": contextPlanDraft{ID: "drf-111122223333", Variant: "balanced", Title: "Test Plan", TaskCount: 2}})
		case "/api/context/packages/swm-1/brief":
			_ = json.NewEncoder(w).Encode(map[string]any{"package": contextPackageDetail{contextPackageSummary: contextPackageSummary{SwarmID: "swm-1", SwarmTitle: "Swarm One", Tier: "brief", TokenBudget: 1000, EstimatedTokens: 320}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := contextProviderConfig{baseURL: srv.URL, mode: contextModeUniversal}
	all14 := []string{
		"nectere://swarm/swm-1",
		"nectere://task/swm-1/t1",
		"nectere://accord/swm-1/g1",
		"nectere://member/swm-1/w-1",
		"nectere://blackboard/swm-1/bb-1",
		"nectere://artifact/swm-1/t1/output",
		"nectere://peer/peer-one",
		"nectere://dag/dag-1",
		"nectere://run/run-1",
		"nectere://workspace/repo-main",
		"nectere://worktree/swm-1/w-1",
		"nectere://agent/nexum-verifier",
		"nectere://draft/drf-111122223333",
		"nectere://context/swm-1/brief",
	}
	for i, uri := range all14 {
		fr := runSingleContextRPC(t, cfg, 1+i, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: uri})
		var res ResolveUriResponse
		ctxReq(t, json.Unmarshal(fr.Result, &res) == nil && res.Ok && res.Item != nil, "uri=%s res=%+v", uri, res)
		ctxReq(t, res.Item.URI == uri && res.Item.Label != "", "uri=%s item=%+v", uri, res.Item)
		assertValid16x16SVGDataURI(t, res.Item.IconURI)
	}

	for i, badURI := range []string{
		"nectere://task/missing-task-segment",
		"nectere://context/swm-1/invalid-tier",
		"nectere://unknown-kind/abc",
	} {
		fr := runSingleContextRPC(t, cfg, 50+i, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: badURI})
		var res ResolveUriResponse
		ctxReq(t, json.Unmarshal(fr.Result, &res) == nil && !res.Ok, "expected reject for %s, got %+v", badURI, res)
	}

	// 401/403 maps cleanly to CONTEXT_FAILURE_KIND_UNAUTHENTICATED.
	unauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorized token", http.StatusUnauthorized)
	}))
	defer unauthSrv.Close()
	unauthCfg := contextProviderConfig{baseURL: unauthSrv.URL, mode: contextModeUniversal}
	uFr := runSingleContextRPC(t, unauthCfg, 100, contextProviderServicePrefix+"Search", SearchRequest{Query: ""})
	var uRes SearchResponse
	ctxReq(t, json.Unmarshal(uFr.Result, &uRes) == nil, "unmarshal uRes")
	ctxReq(t, !uRes.Ok && uRes.FailureKind == contextFailureKindUnauthenticated, "expected UNAUTHENTICATED, got %+v", uRes)

	uResolveFr := runSingleContextRPC(t, unauthCfg, 101, contextProviderServicePrefix+"ResolveUri", ResolveUriRequest{URI: "nectere://swarm/swm-1"})
	var uResolveRes ResolveUriResponse
	ctxReq(t, json.Unmarshal(uResolveFr.Result, &uResolveRes) == nil, "unmarshal uResolveRes")
	ctxReq(t, !uResolveRes.Ok && uResolveRes.FailureKind == contextFailureKindUnauthenticated, "expected resolve UNAUTHENTICATED, got %+v", uResolveRes)
}

func BenchmarkContextServe(b *testing.B) {
	now := time.Now().UTC()
	var swarms []richSwarmAPIItem
	for i := 0; i < 20; i++ {
		swarms = append(swarms, richSwarmAPIItem{
			SwarmID:   fmt.Sprintf("swm-%02d", i),
			Title:     fmt.Sprintf("Swarm %02d Auth & Cache Hardening", i),
			Status:    "active",
			UpdatedAt: now.Add(-time.Duration(i) * time.Minute),
			Tasks: map[string]richTaskAPIItem{
				"t1": {Name: "t1", Purpose: "Implement feature", Status: "blocked"},
				"t2": {Name: "t2", Purpose: "Add tests", Status: "in_progress"},
			},
			Accords: map[string]richAccordAPIItem{
				"g1": {GateID: "g1", Purpose: "Approve interface", Phase: "open"},
			},
		})
	}
	payload, _ := json.Marshal(contextIndexResponse{
		GeneratedAt: now.Format(time.RFC3339),
		Swarms:      swarms,
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/context/index" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(payload)
			return
		}
		if r.URL.Path == "/api/mcp/call" {
			_ = json.NewEncoder(w).Encode(map[string]any{"structuredContent": map[string]any{"peers": []any{}}})
			return
		}
		http.NotFound(w, r)
	}))
	defer ts.Close()

	b.Run("UniversalIndexSearch", func(b *testing.B) {
		b.ReportAllocs()
		srv := &contextProviderServer{
			cfg:       contextProviderConfig{baseURL: ts.URL, mode: contextModeUniversal}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		for b.Loop() {
			res := srv.handleSearch(context.Background(), SearchRequest{Query: "type:task is:blocked"})
			if !res.Ok || len(res.Items) == 0 {
				b.Fatalf("unexpected search result: %+v", res)
			}
		}
	})

	b.Run("DSLFilterScore", func(b *testing.B) {
		b.ReportAllocs()
		srv := &contextProviderServer{
			cfg:       contextProviderConfig{mode: contextModeUniversal}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		cands := make([]rankedCandidate, 0, 120)
		for _, sw := range swarms {
			cands = append(cands, sw.toSwarmCandidate())
			cands = append(cands, extractSwarmSubCandidates(sw)...)
		}
		b.ResetTimer()
		for b.Loop() {
			res := srv.filterSortPaginateCandidates(SearchRequest{Query: `swarm:swm-05 -is:accepted "Approve interface"`}, cands)
			if !res.Ok {
				b.Fatalf("unexpected filter error: %+v", res)
			}
		}
	})

	b.Run("PlanCogitamusDraft", func(b *testing.B) {
		b.ReportAllocs()
		srv := &contextProviderServer{
			cfg:       contextProviderConfig{mode: contextModePlan}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		for b.Loop() {
			res := srv.handlePlanSearch(context.Background(), SearchRequest{Query: "diagnose auth refresh race and add regression tests"})
			if !res.Ok || len(res.Items) == 0 {
				b.Fatalf("unexpected plan result: %+v", res)
			}
		}
	})
}

func TestContextServe_OptionB_StaleEndpointAndTokenRotation(t *testing.T) {
	t.Run("rotated_token_search_plan_context_and_resolve", func(t *testing.T) {
		var mu sync.RWMutex
		activeTok := "tok-old"
		getTok := func() string {
			mu.RLock()
			defer mu.RUnlock()
			return activeTok
		}
		setTok := func(tok string) {
			mu.Lock()
			activeTok = tok
			mu.Unlock()
		}

		fedFalse := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Sidecar-Token") != getTok() {
				http.Error(w, "stale token", http.StatusUnauthorized)
				return
			}
			switch r.URL.Path {
			case "/api/health":
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "federation_configured": false})
			case "/api/context/index":
				_ = json.NewEncoder(w).Encode(contextIndexResponse{
					FederationConfigured: &fedFalse,
					Swarms:               []richSwarmAPIItem{{SwarmID: "swm-rot", Title: "Rotated Token Swarm", Status: "active"}},
				})
			case "/api/swarms/swm-rot":
				_ = json.NewEncoder(w).Encode(richSwarmAPIItem{SwarmID: "swm-rot", Title: "Rotated Token Swarm", Status: "active"})
			case "/api/context/plan-draft":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"drafts": []contextPlanDraft{{ID: "drf-rot123456789", URI: "nectere://draft/drf-rot123456789", Variant: "balanced", Title: "Rotated Draft", TaskCount: 2}},
				})
			case "/api/context/plan-draft/drf-rot123456789":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"draft": contextPlanDraft{ID: "drf-rot123456789", URI: "nectere://draft/drf-rot123456789", Variant: "balanced", Title: "Rotated Draft", TaskCount: 2},
				})
			case "/api/context/packages":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"packages": []contextPackageSummary{{URI: "nectere://context/swm-rot/brief", SwarmID: "swm-rot", SwarmTitle: "Rotated Token Swarm", Tier: "brief", TokenBudget: 1000, EstimatedTokens: 200, Status: "active"}},
				})
			case "/api/context/packages/swm-rot/brief":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"package": contextPackageDetail{contextPackageSummary: contextPackageSummary{URI: "nectere://context/swm-rot/brief", SwarmID: "swm-rot", SwarmTitle: "Rotated Token Swarm", Tier: "brief", TokenBudget: 1000, EstimatedTokens: 200, Status: "active"}},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		u, _ := url.Parse(srv.URL)
		port, _ := strconv.Atoi(u.Port())

		makeServer := func(mode contextProviderMode) *contextProviderServer {
			return &contextProviderServer{
				cfg: contextProviderConfig{
					mode:       mode,
					persistent: true,
					discover: func() (*mcp.RuntimeInfo, string, error) {
						return &mcp.RuntimeInfo{Port: port, Token: getTok()}, "", nil
					},
				}.withDefaults(),
				planCache: newLocalPlanDraftCache(),
			}
		}

		// Cache old token via Probe on universal, plan, and context servers.
		uSrv := makeServer(contextModeUniversal)
		pSrv := makeServer(contextModePlan)
		cSrv := makeServer(contextModeContext)
		ctxReq(t, uSrv.handleProbe(context.Background(), ProbeRequest{}).Status == probeStatusOK, "probe uSrv")
		ctxReq(t, pSrv.handleProbe(context.Background(), ProbeRequest{}).Status == probeStatusOK, "probe pSrv")
		ctxReq(t, cSrv.handleProbe(context.Background(), ProbeRequest{}).Status == probeStatusOK, "probe cSrv")

		// Rotate sidecar token; persistent servers still hold stale tok-old in cachedEP.
		setTok("tok-new")

		uRes := uSrv.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, uRes.Ok && len(uRes.Items) == 1 && uRes.Items[0].URI == "nectere://swarm/swm-rot", "universal rotated search=%+v", uRes)

		pRes := pSrv.handleSearch(context.Background(), SearchRequest{Query: "plan goal"})
		ctxReq(t, pRes.Ok && len(pRes.Items) == 1 && pRes.Items[0].URI == "nectere://draft/drf-rot123456789", "plan rotated search=%+v", pRes)

		cRes := cSrv.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, cRes.Ok && len(cRes.Items) == 1 && cRes.Items[0].URI == "nectere://context/swm-rot/brief", "context rotated search=%+v", cRes)

		// Rotate token AGAIN and verify ResolveUri paths (swarm, draft, context) recover via re-discovery!
		setTok("tok-new-2")
		swRes := uSrv.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://swarm/swm-rot"})
		ctxReq(t, swRes.Ok && swRes.Item != nil && swRes.Item.Label == "Rotated Token Swarm", "resolve swarm rotated=%+v", swRes)

		drRes := pSrv.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://draft/drf-rot123456789"})
		ctxReq(t, drRes.Ok && drRes.Item != nil && strings.Contains(drRes.Item.Label, "Rotated Draft"), "resolve draft rotated=%+v", drRes)

		pkRes := cSrv.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://context/swm-rot/brief"})
		ctxReq(t, pkRes.Ok && pkRes.Item != nil && strings.Contains(pkRes.Item.Label, "Rotated Token Swarm"), "resolve context rotated=%+v", pkRes)
	})

	t.Run("restarted_port_legacy_fallback_localhost_paste_and_malformed_query", func(t *testing.T) {
		// Server A starts on port A, gets cached via Probe, then shuts down (ECONNREFUSED).
		srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/health" {
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
				return
			}
			http.NotFound(w, r)
		}))
		uA, _ := url.Parse(srvA.URL)
		portA, _ := strconv.Atoi(uA.Port())

		// Server B is a legacy server (404 on /api/context/index) on port B with a new token.
		srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Sidecar-Token") != "tok-b" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			switch r.URL.Path {
			case "/api/health":
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "federation_configured": false})
			case "/api/swarms":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"swarms": []richSwarmAPIItem{{SwarmID: "swm-b", Title: "Restarted Port B Swarm", Status: "active"}},
				})
			case "/api/swarms/swm-b":
				_ = json.NewEncoder(w).Encode(richSwarmAPIItem{SwarmID: "swm-b", Title: "Restarted Port B Swarm", Status: "active"})
			case "/api/pipelines", "/api/workspaces", "/api/runs", "/api/worktrees", "/api/agents", "/api/swarms/swm-b/blackboard":
				_ = json.NewEncoder(w).Encode(map[string]any{})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srvB.Close()
		uB, _ := url.Parse(srvB.URL)
		portB, _ := strconv.Atoi(uB.Port())

		var currentPort atomic.Int32
		var currentTok atomic.Value
		currentPort.Store(int32(portA))
		currentTok.Store("tok-a")

		makePersistent := func() *contextProviderServer {
			return &contextProviderServer{
				cfg: contextProviderConfig{
					mode:       contextModeUniversal,
					persistent: true,
					discover: func() (*mcp.RuntimeInfo, string, error) {
						return &mcp.RuntimeInfo{Port: int(currentPort.Load()), Token: currentTok.Load().(string)}, "", nil
					},
				}.withDefaults(),
				planCache: newLocalPlanDraftCache(),
			}
		}

		// 1. Legacy fallback recovery after ECONNREFUSED on dead port A.
		s1 := makePersistent()
		ctxReq(t, s1.handleProbe(context.Background(), ProbeRequest{}).Status == probeStatusOK, "probe A")
		// 2. Separate server specifically testing localhost paste rediscovery on port mismatch without prior HTTP failure.
		s2 := makePersistent()
		ctxReq(t, s2.handleProbe(context.Background(), ProbeRequest{}).Status == probeStatusOK, "probe A for paste")

		srvA.Close()
		currentPort.Store(int32(portB))
		currentTok.Store("tok-b")

		searchRes := s1.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, searchRes.Ok && len(searchRes.Items) == 1 && searchRes.Items[0].URI == "nectere://swarm/swm-b", "search after restart=%+v", searchRes)

		// Localhost paste on s2 (still holding cached portA!) must rediscover portB and resolve cleanly.
		pasteB := fmt.Sprintf("http://127.0.0.1:%d/?swarm=swm-b&token=dropme", portB)
		pasteRes := s2.handleResolveURI(context.Background(), ResolveUriRequest{URI: pasteB})
		ctxReq(t, pasteRes.Ok && pasteRes.Item != nil && pasteRes.Item.Label == "Restarted Port B Swarm", "paste after restart=%+v", pasteRes)
		ctxReq(t, !strings.Contains(pasteRes.Item.URI, "dropme"), "URI retained token: %q", pasteRes.Item.URI)

		// Unrelated port must still be rejected.
		badPortRes := s2.handleResolveURI(context.Background(), ResolveUriRequest{URI: "http://127.0.0.1:1/?swarm=swm-b"})
		ctxReq(t, !badPortRes.Ok && badPortRes.ErrorMessage == "not a Nectere URI", "badPortRes=%+v", badPortRes)

		// Malformed query with semicolon separator must fail closed and strip SECRET.
		malformed := fmt.Sprintf("http://127.0.0.1:%d/?swarm=swm-b&x=1;token=SECRET", portB)
		malRes := s2.handleResolveURI(context.Background(), ResolveUriRequest{URI: malformed})
		ctxReq(t, malRes.Ok && malRes.Item != nil, "malRes=%+v", malRes)
		ctxReq(t, !strings.Contains(malRes.Item.URI, "SECRET") && !strings.Contains(malRes.Item.URI, "token="), "malformed URI leaked secret: %q", malRes.Item.URI)
		ctxReq(t, strings.Contains(malRes.Item.URI, "swarm=swm-b"), "malformed URI lost valid param: %q", malRes.Item.URI)
	})
}

func TestContextServe_OptionB_ArtifactMultiSlotDeterministic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/swarms/swm-1" {
			_ = json.NewEncoder(w).Encode(richSwarmAPIItem{
				SwarmID: "swm-1",
				Title:   "Multi-Slot Swarm",
				Status:  "active",
				Tasks: map[string]richTaskAPIItem{
					"t1": {
						Name:   "t1",
						Status: swarmmodel.TaskStatusAccepted,
						Artifacts: map[string]richArtifactAPIItem{
							"output":         {Slot: "output", Digest: "sha256:aaaa111122223333", MediaType: "text/markdown"},
							"verify_receipt": {Slot: "verify_receipt", Digest: "sha256:bbbb444455556666", MediaType: "application/json"},
							"bench_csv":      {Slot: "bench_csv", Digest: "sha256:cccc777788889999", MediaType: "text/csv"},
						},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	ps := &contextProviderServer{
		cfg:       contextProviderConfig{baseURL: srv.URL, mode: contextModeUniversal}.withDefaults(),
		planCache: newLocalPlanDraftCache(),
	}

	for iter := 0; iter < 30; iter++ {
		rOut := ps.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://artifact/swm-1/t1/output"})
		ctxReq(t, rOut.Ok && rOut.Item != nil, "iter=%d rOut=%+v", iter, rOut)
		ctxReq(t, rOut.Item.Label == "t1 (output)" && strings.Contains(rOut.Item.Description, "sha256:aaaa1"), "iter=%d rOut=%+v", iter, rOut.Item)

		rImplicit := ps.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://artifact/swm-1/t1"})
		ctxReq(t, rImplicit.Ok && rImplicit.Item != nil && rImplicit.Item.Label == "t1 (output)" && strings.Contains(rImplicit.Item.Description, "sha256:aaaa1"), "iter=%d rImplicit=%+v", iter, rImplicit.Item)

		rRec := ps.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://artifact/swm-1/t1/verify_receipt"})
		ctxReq(t, rRec.Ok && rRec.Item != nil && rRec.Item.Label == "t1 (verify_receipt)" && strings.Contains(rRec.Item.Description, "sha256:bbbb4"), "iter=%d rRec=%+v", iter, rRec.Item)

		rMissing := ps.handleResolveURI(context.Background(), ResolveUriRequest{URI: "nectere://artifact/swm-1/t1/nonexistent"})
		ctxReq(t, rMissing.Ok && rMissing.Item != nil, "iter=%d rMissing=%+v", iter, rMissing)
		ctxReq(t, rMissing.Item.Label == "t1 (nonexistent)" && rMissing.Item.Description == "Task artifact in swm-1", "iter=%d missing slot leaked unrelated slot: %+v", iter, rMissing.Item)
	}
}

func TestContextServe_OptionB_PlanDraftCacheConcurrencyAndTTL(t *testing.T) {
	c := newLocalPlanDraftCache()
	c.maxSize = 4
	c.ttl = 50 * time.Millisecond

	// Put expired entry, get() removes it from BOTH byID and order; re-putting leaves zero duplicates.
	c.put(contextPlanDraft{ID: "drf-1", Title: "old", CreatedAt: time.Now().UTC().Add(-time.Second)})
	_, ok := c.get("drf-1")
	ctxReq(t, !ok, "expected expired entry miss")
	ctxReq(t, len(c.order) == 0 && len(c.byID) == 0, "order=%v byID=%d", c.order, len(c.byID))

	// Re-putting same ID updates without duplicating in order or prematurely evicting live entries.
	for i := 0; i < 6; i++ {
		c.put(contextPlanDraft{ID: "drf-dup", Title: fmt.Sprintf("v%d", i)})
	}
	c.put(contextPlanDraft{ID: "drf-a", Title: "a"})
	c.put(contextPlanDraft{ID: "drf-b", Title: "b"})
	c.put(contextPlanDraft{ID: "drf-c", Title: "c"})
	fresh := c.listFresh()
	ctxReq(t, len(fresh) == 4 && len(c.order) == 4 && len(c.byID) == 4, "fresh=%d order=%v byID=%d", len(fresh), c.order, len(c.byID))
	seen := make(map[string]bool)
	for _, d := range fresh {
		ctxReq(t, !seen[d.ID], "duplicate ID in listFresh: %s", d.ID)
		seen[d.ID] = true
	}

	// Concurrent stress under -race: no TOCTOU deletion of fresh puts or order/byID divergence.
	c2 := newLocalPlanDraftCache()
	c2.ttl = 2 * time.Millisecond
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				id := fmt.Sprintf("drf-%d", i%10)
				c2.put(contextPlanDraft{ID: id, Title: fmt.Sprintf("g%d-%d", gid, i)})
				_, _ = c2.get(id)
				_ = c2.listFresh()
			}
		}(g)
	}
	wg.Wait()
	c2.mu.Lock()
	ctxReq(t, len(c2.order) == len(c2.byID), "order/byID invariant violated: order=%d byID=%d", len(c2.order), len(c2.byID))
	c2.mu.Unlock()
}

func TestContextServe_OptionB_All16TaskStatusesAndStructuredIsFilter(t *testing.T) {
	const (
		colorError     = "#ef4444"
		colorAttention = "#f59e0b"
		colorActive    = "#22c55e"
		colorCompleted = "#60a5fa"
		colorIdle      = "#94a3b8"
	)

	table := []struct {
		name      string
		task      richTaskAPIItem
		wantTier  int
		wantTags  []string
		forbidTag string
		wantColor string
	}{
		{name: "waiting_deps", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusWaitingDeps}, wantTier: tierActiveSubItem, wantTags: []string{"waiting_deps", "active", "resume"}, wantColor: colorActive},
		{name: "waiting_gate", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusWaitingGate}, wantTier: tierAttentionTask, wantTags: []string{"waiting_gate", "attention", "blocked", "resume"}, wantColor: colorAttention},
		{name: "waiting_paths", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusWaitingPaths}, wantTier: tierActiveSubItem, wantTags: []string{"waiting_paths", "active", "resume"}, wantColor: colorActive},
		{name: "waiting_hold", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusWaitingHold}, wantTier: tierAttentionTask, wantTags: []string{"waiting_hold", "attention", "blocked", "resume"}, wantColor: colorAttention},
		{name: "blocked", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusBlocked}, wantTier: tierAttentionTask, wantTags: []string{"blocked", "attention", "resume"}, wantColor: colorAttention},
		{name: "unclaimed", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusUnclaimed}, wantTier: tierActiveSubItem, wantTags: []string{"unclaimed", "active", "resume"}, wantColor: colorActive},
		{name: "active", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusActive}, wantTier: tierActiveSubItem, wantTags: []string{"active", "resume"}, wantColor: colorActive},
		{name: "reported", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusReported}, wantTier: tierActiveSubItem, wantTags: []string{"reported", "active", "resume"}, forbidTag: "failed", wantColor: colorActive},
		{name: "reviewed", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusReviewed}, wantTier: tierActiveSubItem, wantTags: []string{"reviewed", "active", "resume"}, forbidTag: "failed", wantColor: colorActive},
		{name: "accepted", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusAccepted}, wantTier: tierInactiveSubItem, wantTags: []string{"accepted", "completed"}, forbidTag: "failed", wantColor: colorCompleted},
		{name: "rejected", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusRejected}, wantTier: tierAttentionTask, wantTags: []string{"rejected", "attention", "failed", "resume"}, wantColor: colorError},
		{name: "incomplete", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusIncomplete}, wantTier: tierAttentionTask, wantTags: []string{"incomplete", "attention", "blocked", "resume"}, forbidTag: "failed", wantColor: colorAttention},
		{name: "skipped", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusSkipped}, wantTier: tierInactiveSubItem, wantTags: []string{"skipped"}, forbidTag: "active", wantColor: colorIdle},
		{name: "cancelled", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusCancelled}, wantTier: tierInactiveSubItem, wantTags: []string{"cancelled"}, forbidTag: "failed", wantColor: colorIdle},
		{name: "superseded", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusSuperseded}, wantTier: tierInactiveSubItem, wantTags: []string{"superseded"}, forbidTag: "active", wantColor: colorIdle},
		{name: "bypassed", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusBypassed}, wantTier: tierInactiveSubItem, wantTags: []string{"bypassed"}, forbidTag: "active", wantColor: colorIdle},
		{name: "literal_failed", task: richTaskAPIItem{Name: "t", Status: "failed"}, wantTier: tierAttentionTask, wantTags: []string{"failed", "attention", "resume"}, wantColor: colorError},
		{name: "reported_blocking_dissent", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusReported, Reviews: []richTaskReviewAPIItem{{Dissent: true}}}, wantTier: tierAttentionTask, wantTags: []string{"reported", "attention", "failed", "resume"}, wantColor: colorError},
		{name: "reviewed_blocking_dissent", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusReviewed, Reviews: []richTaskReviewAPIItem{{Dissent: true}}}, wantTier: tierAttentionTask, wantTags: []string{"reviewed", "attention", "failed", "resume"}, wantColor: colorError},
		{name: "reported_record_only_dissent", task: richTaskAPIItem{Name: "t", Status: swarmmodel.TaskStatusReported, DissentPolicy: "record", Reviews: []richTaskReviewAPIItem{{Dissent: true}}}, wantTier: tierActiveSubItem, wantTags: []string{"reported", "active", "resume"}, forbidTag: "failed", wantColor: colorActive},
	}

	for _, tc := range table {
		t.Run(tc.name, func(t *testing.T) {
			cand, ok := taskToCandidate("swm-1", "Test Swarm", "t", tc.task, true)
			ctxReq(t, ok, "taskToCandidate returned false")
			ctxReq(t, cand.tier == tc.wantTier, "tier=%d want=%d", cand.tier, tc.wantTier)
			for _, want := range tc.wantTags {
				ctxReq(t, cand.hasStatusOrTag(want), "missing tag %q on %+v", want, cand.tags)
			}
			if tc.forbidTag != "" {
				ctxReq(t, !cand.hasStatusOrTag(tc.forbidTag), "unexpected tag %q on %+v", tc.forbidTag, cand.tags)
			}
			assertValid16x16SVGDataURI(t, cand.item.IconURI)
			rawSVG, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(cand.item.IconURI, "data:image/svg+xml;base64,"))
			ctxReq(t, strings.Contains(string(rawSVG), tc.wantColor), "svg missing color %s: %s", tc.wantColor, string(rawSVG))
		})
	}

	// Structured is: / -is: must NEVER match free text in Description (purpose / swarm title).
	srv := &contextProviderServer{
		cfg:       contextProviderConfig{mode: contextModeUniversal}.withDefaults(),
		planCache: newLocalPlanDraftCache(),
	}
	sw := richSwarmAPIItem{
		SwarmID: "swm-iso",
		Title:   "Active Swarm",
		Status:  "active",
		Tasks: map[string]richTaskAPIItem{
			"t_accepted": {Name: "t_accepted", Purpose: "Unblock the failed migration; already ready", Status: swarmmodel.TaskStatusAccepted},
			"t_rejected": {Name: "t_rejected", Purpose: "Gen 1 rejected by witness", Status: swarmmodel.TaskStatusRejected},
		},
	}
	cands := append([]rankedCandidate{sw.toSwarmCandidate()}, extractSwarmSubCandidates(sw)...)

	// Empty query puts rejected task BEFORE active swarm.
	empty := srv.filterSortPaginateCandidates(SearchRequest{Query: ""}, cands)
	ctxReq(t, empty.Ok && len(empty.Items) == 3 && empty.Items[0].URI == "nectere://task/swm-iso/t_rejected", "rejected must sort first: %+v", empty.Items)

	// is:failed matches t_rejected ONLY, never t_accepted whose purpose says "failed".
	onlyFailed := srv.filterSortPaginateCandidates(SearchRequest{Query: "is:failed"}, cands)
	ctxReq(t, onlyFailed.Ok && len(onlyFailed.Items) == 1 && onlyFailed.Items[0].URI == "nectere://task/swm-iso/t_rejected", "is:failed=%+v", onlyFailed.Items)

	// is:ready must not match "already" in description.
	onlyReady := srv.filterSortPaginateCandidates(SearchRequest{Query: "is:ready"}, cands)
	ctxReq(t, onlyReady.Ok && len(onlyReady.Items) == 0, "is:ready matched description text: %+v", onlyReady.Items)

	// -is:failed must preserve t_accepted and exclude t_rejected.
	notFailed := srv.filterSortPaginateCandidates(SearchRequest{Query: "-is:failed"}, cands)
	var sawAccepted, sawRejected bool
	for _, it := range notFailed.Items {
		if it.URI == "nectere://task/swm-iso/t_accepted" {
			sawAccepted = true
		}
		if it.URI == "nectere://task/swm-iso/t_rejected" {
			sawRejected = true
		}
	}
	ctxReq(t, sawAccepted && !sawRejected, "-is:failed items=%+v", notFailed.Items)
}

func TestContextServe_OptionB_ContextTierOrder(t *testing.T) {
	now := time.Now().UTC()
	fbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/swarms" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarms": []richSwarmAPIItem{{SwarmID: "swm-ord", Title: "Ordered Swarm", Status: "active", TaskCount: 3, UpdatedAt: now}},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer fbSrv.Close()

	ps := &contextProviderServer{
		cfg:       contextProviderConfig{baseURL: fbSrv.URL, mode: contextModeContext}.withDefaults(),
		planCache: newLocalPlanDraftCache(),
	}
	res := ps.handleSearch(context.Background(), SearchRequest{Query: ""})
	ctxReq(t, res.Ok && len(res.Items) == 4, "res=%+v", res)
	want := []string{
		"nectere://context/swm-ord/brief",
		"nectere://context/swm-ord/glance",
		"nectere://context/swm-ord/handoff",
		"nectere://context/swm-ord/deep",
	}
	for i, wURI := range want {
		ctxReq(t, res.Items[i].URI == wURI, "idx=%d got=%s want=%s", i, res.Items[i].URI, wURI)
	}
}

func TestContextServe_OptionB_All4AccordPhases(t *testing.T) {
	const (
		colorError     = "#ef4444"
		colorAttention = "#f59e0b"
		colorCompleted = "#60a5fa"
	)

	table := []struct {
		phase      nex.AccordPhase
		wantTier   int
		wantTags   []string
		forbidTags []string
		wantColor  string
	}{
		{
			phase:      nex.AccordPhaseOpen,
			wantTier:   tierAttentionAccord,
			wantTags:   []string{"open", "accord", "attention", "active", "resume"},
			forbidTags: []string{"failed", "completed"},
			wantColor:  colorAttention,
		},
		{
			phase:      nex.AccordPhaseDeadlocked,
			wantTier:   tierAttentionAccord,
			wantTags:   []string{"deadlocked", "accord", "attention", "failed", "resume"},
			forbidTags: []string{"open", "completed"},
			wantColor:  colorError,
		},
		{
			phase:      nex.AccordPhaseExpired,
			wantTier:   tierAttentionAccord,
			wantTags:   []string{"expired", "accord", "attention", "failed", "resume"},
			forbidTags: []string{"open", "completed"},
			wantColor:  colorError,
		},
		{
			phase:      nex.AccordPhaseDecided,
			wantTier:   tierInactiveSubItem,
			wantTags:   []string{"decided", "accord", "completed"},
			forbidTags: []string{"open", "attention", "failed", "resume"},
			wantColor:  colorCompleted,
		},
	}

	for _, tc := range table {
		t.Run(string(tc.phase), func(t *testing.T) {
			ac := richAccordAPIItem{
				GateID:  "gate-" + string(tc.phase),
				Purpose: "Decide " + string(tc.phase),
				Phase:   string(tc.phase),
			}
			cand, ok := accordToCandidate("swm-acc", "Accord Swarm", ac.GateID, ac, true)
			ctxReq(t, ok, "accordToCandidate returned false")
			ctxReq(t, cand.tier == tc.wantTier, "tier=%d want=%d", cand.tier, tc.wantTier)
			for _, want := range tc.wantTags {
				ctxReq(t, cand.hasStatusOrTag(want), "missing tag %q on %+v", want, cand.tags)
			}
			for _, forbid := range tc.forbidTags {
				ctxReq(t, !cand.hasStatusOrTag(forbid), "unexpected tag %q on %+v", forbid, cand.tags)
			}
			assertValid16x16SVGDataURI(t, cand.item.IconURI)
			rawSVG, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(cand.item.IconURI, "data:image/svg+xml;base64,"))
			ctxReq(t, strings.Contains(string(rawSVG), tc.wantColor), "svg missing color %s: %s", tc.wantColor, string(rawSVG))
		})
	}

	// Verify ranking & DSL filters across all four Accord phases together with an active swarm.
	srv := &contextProviderServer{
		cfg:       contextProviderConfig{mode: contextModeUniversal}.withDefaults(),
		planCache: newLocalPlanDraftCache(),
	}
	sw := richSwarmAPIItem{
		SwarmID: "swm-acc",
		Title:   "Accord Swarm",
		Status:  "active",
		Accords: map[string]richAccordAPIItem{
			"g-open":    {GateID: "g-open", Purpose: "Open Vote", Phase: string(nex.AccordPhaseOpen)},
			"g-dead":    {GateID: "g-dead", Purpose: "Deadlocked Vote", Phase: string(nex.AccordPhaseDeadlocked)},
			"g-expired": {GateID: "g-expired", Purpose: "Expired Vote", Phase: string(nex.AccordPhaseExpired)},
			"g-decided": {GateID: "g-decided", Purpose: "Decided Vote", Phase: string(nex.AccordPhaseDecided)},
		},
	}
	cands := append([]rankedCandidate{sw.toSwarmCandidate()}, extractSwarmSubCandidates(sw)...)

	empty := srv.filterSortPaginateCandidates(SearchRequest{Query: ""}, cands)
	ctxReq(t, empty.Ok && len(empty.Items) == 5, "empty=%+v", empty.Items)
	// First 3 items are the 3 attention accords (open, deadlocked, expired), 4th is active swarm, 5th is decided accord.
	ctxReq(t, empty.Items[3].URI == "nectere://swarm/swm-acc", "active swarm should follow attention accords: %+v", empty.Items)
	ctxReq(t, empty.Items[4].URI == "nectere://accord/swm-acc/g-decided", "decided accord should sort last: %+v", empty.Items)

	isOpen := srv.filterSortPaginateCandidates(SearchRequest{Query: "is:open"}, cands)
	ctxReq(t, len(isOpen.Items) == 1 && isOpen.Items[0].URI == "nectere://accord/swm-acc/g-open", "is:open=%+v", isOpen.Items)

	isFailed := srv.filterSortPaginateCandidates(SearchRequest{Query: "is:failed"}, cands)
	ctxReq(t, len(isFailed.Items) == 2, "is:failed=%+v", isFailed.Items)

	isDone := srv.filterSortPaginateCandidates(SearchRequest{Query: "is:completed"}, cands)
	ctxReq(t, len(isDone.Items) == 1 && isDone.Items[0].URI == "nectere://accord/swm-acc/g-decided", "is:completed=%+v", isDone.Items)
}

func TestContextServe_OptionB_PlanEmptyQuery200NoPhantomDrafts(t *testing.T) {
	t.Run("server_200_empty_returns_empty_list", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/context/plan-draft" {
				_ = json.NewEncoder(w).Encode(map[string]any{"drafts": []any{}})
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		ps := &contextProviderServer{
			cfg:       contextProviderConfig{baseURL: srv.URL, mode: contextModePlan}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		// Seed a local-only draft that the server has never seen; 200 empty must NOT offer it.
		ps.planCache.put(contextPlanDraft{ID: "drf-localonly01", URI: "nectere://draft/drf-localonly01", Variant: "balanced", Title: "Local Only"})

		res := ps.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, res.Ok && len(res.Items) == 0, "expected 0 items on 200 empty drafts, got %+v", res)
	})

	t.Run("server_200_populated_all_uris_resolvable_on_server", func(t *testing.T) {
		serverDraft := contextPlanDraft{
			ID:                "drf-srv000111222",
			URI:               "nectere://draft/drf-srv000111222",
			Variant:           "balanced",
			Title:             "Cached Server Plan",
			Goal:              "Verify cached plan",
			TaskCount:         3,
			ParallelTracks:    2,
			VerificationTasks: 1,
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/context/plan-draft":
				_ = json.NewEncoder(w).Encode(map[string]any{"drafts": []contextPlanDraft{serverDraft}})
			case "/api/context/plan-draft/" + serverDraft.ID:
				_ = json.NewEncoder(w).Encode(map[string]any{"draft": serverDraft})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		ps := &contextProviderServer{
			cfg:       contextProviderConfig{baseURL: srv.URL, mode: contextModePlan}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		res := ps.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, res.Ok && len(res.Items) == 1 && res.Items[0].URI == serverDraft.URI, "res=%+v", res)

		// Verify every offered URI actually resolves 200 directly against the server (not local cache).
		for _, it := range res.Items {
			id := strings.TrimPrefix(it.URI, "nectere://draft/")
			resp, err := http.Get(srv.URL + "/api/context/plan-draft/" + id)
			ctxReq(t, err == nil && resp.StatusCode == http.StatusOK, "URI %s did not resolve on server: err=%v status=%v", it.URI, err, resp)
			if resp != nil {
				_ = resp.Body.Close()
			}
		}
	})

	t.Run("server_404_empty_falls_back_local", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		}))
		defer srv.Close()

		ps := &contextProviderServer{
			cfg:       contextProviderConfig{baseURL: srv.URL, mode: contextModePlan}.withDefaults(),
			planCache: newLocalPlanDraftCache(),
		}
		res := ps.handleSearch(context.Background(), SearchRequest{Query: ""})
		ctxReq(t, res.Ok && len(res.Items) >= 1 && strings.HasPrefix(res.Items[0].URI, "nectere://draft/drf-"), "404 fallback res=%+v", res)
	})
}



