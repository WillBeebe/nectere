package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestShouldAutoStartDaemonEnv(t *testing.T) {
	cases := []struct {
		name       string
		autoDaemon string
		host       string
		want       bool
	}{
		{"unset_both", "", "", false},
		{"explicit_auto_daemon_1", "1", "", true},
		{"explicit_auto_daemon_true", "true", "antigravity", true},
		{"host_codex", "", "codex", true},
		{"host_openai_codex", "", "openai-codex", true},
		{"explicit_disable_overrides_codex", "0", "codex", false},
		{"host_antigravity", "", "antigravity", false},
		{"host_agy", "", "agy", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envMCPAutoDaemon, tc.autoDaemon)
			t.Setenv(envNectereHost, tc.host)
			if got := shouldAutoStartDaemon(); got != tc.want {
				t.Fatalf("shouldAutoStartDaemon() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestGetRuntime_AutoStartsDaemonOnDiscoveryMiss(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mcpReq(t, r.URL.Path == "/api/mcp/call" && r.Header.Get("X-Sidecar-Token") == "tok-auto", "bad req %s token=%q", r.URL.Path, r.Header.Get("X-Sidecar-Token"))
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "auto-started-ok"}},
		})
	}))
	defer srv.Close()

	t.Setenv(envMCPAutoDaemon, "1")
	t.Setenv(envNectereHost, "codex")
	t.Setenv("NECTERE_DATA_DIR", t.TempDir())

	var ensureCalls atomic.Int32
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return nil, "", errors.New("runtime.json not found")
	}, nil)
	b.autoDaemonFn = shouldAutoStartDaemon
	b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		ensureCalls.Add(1)
		mcpReq(t, opts.Host == "codex", "opts.Host=%q want codex", opts.Host)
		return &mcp.RuntimeInfo{Port: serverPort(t, srv), Token: "tok-auto", Host: "codex"}, true, nil
	}

	resps, count := serveStdioRequests(t, b, mcpToolCall(1, "nex_swarm_status", map[string]any{}))
	mcpReq(t, count == 1, "count=%d want 1", count)
	mcpReq(t, ensureCalls.Load() == 1, "ensureCalls=%d want 1", ensureCalls.Load())
	rm := rpcResultMap(t, resps["1"])
	blocks, _ := rm["content"].([]any)
	mcpReq(t, len(blocks) == 1 && blocks[0].(map[string]any)["text"] == "auto-started-ok", "unexpected response: %+v", rm)
}

func TestGetRuntime_AutoStartsDaemonWhenHostCodexAndStaleRuntime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mcpReq(t, r.Header.Get("X-Sidecar-Token") == "tok-fresh", "bad token %q", r.Header.Get("X-Sidecar-Token"))
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "recovered-ok"}},
		})
	}))
	defer srv.Close()

	// Create and immediately close a listener so discover() points to a dead port.
	deadSrv := httptest.NewServer(http.NewServeMux())
	deadPort := serverPort(t, deadSrv)
	deadSrv.Close()

	t.Setenv(envMCPAutoDaemon, "")
	t.Setenv(envNectereHost, "codex")

	var ensureCalls atomic.Int32
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: deadPort, Token: "tok-dead", Host: "codex"}, "", nil
	}, nil)
	b.autoDaemonFn = shouldAutoStartDaemon
	b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		ensureCalls.Add(1)
		return &mcp.RuntimeInfo{Port: serverPort(t, srv), Token: "tok-fresh", Host: "codex"}, true, nil
	}

	resps, count := serveStdioRequests(t, b, mcpToolCall(7, "nex_swarm_status", map[string]any{}))
	mcpReq(t, count == 1, "count=%d want 1", count)
	mcpReq(t, ensureCalls.Load() >= 1, "expected ensureDaemon recovery call")
	rm := rpcResultMap(t, resps["7"])
	blocks, _ := rm["content"].([]any)
	mcpReq(t, len(blocks) == 1 && blocks[0].(map[string]any)["text"] == "recovered-ok", "unexpected response: %+v", rm)
}

func TestGetRuntime_DoesNotAutoStartWhenDisabled(t *testing.T) {
	t.Setenv(envMCPAutoDaemon, "0")
	t.Setenv(envNectereHost, "codex")

	var ensureCalls atomic.Int32
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return nil, "", errors.New("runtime.json not found")
	}, nil)
	b.autoDaemonFn = shouldAutoStartDaemon
	b.ensureDaemon = func(_ context.Context, _ daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		ensureCalls.Add(1)
		return nil, false, errors.New("should not be called")
	}

	resps, count := serveStdioRequests(t, b, mcpToolCall(3, "nex_swarm_status", map[string]any{}))
	mcpReq(t, count == 1, "count=%d want 1", count)
	mcpReq(t, ensureCalls.Load() == 0, "ensureDaemon should not be called when disabled")
	rm := rpcResultMap(t, resps["3"])
	mcpReq(t, rm["isError"] == true, "expected error tool result when daemon unavailable: %+v", rm)
}

func TestRealDaemonEnsureRunningWiring(t *testing.T) {
	// Verify default bridge wiring invokes real daemon.EnsureRunning end-to-end
	// with a lightweight fake runner script writing runtime.json + serving /api/health.
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	runner := filepath.Join(tmp, "fake-dag-runner")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "host": "codex"})
		case "/api/mcp/call":
			_ = json.NewEncoder(w).Encode(mcp.CallResult{
				Content: []mcp.ContentBlock{{Type: "text", Text: "real-daemon-wired"}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	port := serverPort(t, srv)

	script := fmt.Sprintf(`#!/usr/bin/env python3
import json, os, signal, sys, time
rt_path = os.path.join(os.environ["NECTERE_DATA_DIR"], "runtime.json")
with open(rt_path, "w") as f:
    json.dump({"port": %d, "token": "tok-real-e2e", "host": "codex", "pid": os.getpid(), "started_at": "2026-12-12T00:00:00Z"}, f)
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
time.sleep(30)
`, port)
	mcpReq(t, os.WriteFile(runner, []byte(script), 0o755) == nil, "write fake runner")

	t.Setenv(envMCPAutoDaemon, "1")
	t.Setenv(envNectereHost, "codex")
	t.Setenv("NECTERE_DATA_DIR", dataDir)
	t.Setenv("NECTERE_DAG_RUNNER", runner)
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")

	b := newMCPBridge()
	b.discover = func() (*mcp.RuntimeInfo, string, error) {
		return nil, "", errors.New("missing before auto-start")
	}
	b.retryBase = 5 * time.Millisecond

	resps, count := serveStdioRequests(t, b, mcpToolCall(9, "nex_swarm_status", map[string]any{}))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = daemon.Stop(ctx, daemon.Options{Host: "codex", DataDir: dataDir})
	})

	mcpReq(t, count == 1, "count=%d want 1", count)
	rm := rpcResultMap(t, resps["9"])
	blocks, _ := rm["content"].([]any)
	mcpReq(t, len(blocks) == 1 && strings.Contains(blocks[0].(map[string]any)["text"].(string), "real-daemon-wired"), "unexpected response: %+v", rm)
}
