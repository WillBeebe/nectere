package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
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
