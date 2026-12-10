package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/WillBeebe/nectere/internal/mcp"
)

const testCLIHelperEnv = "DAG_CTL_CONTEXT_SERVE_TEST_CLI"

func TestMain(m *testing.M) {
	if os.Getenv(testCLIHelperEnv) == "1" {
		os.Args = []string{"dag-ctl", "context-serve"}
		main()
		return
	}
	os.Exit(m.Run())
}

func runServeLines(t *testing.T, cfg contextProviderConfig, input string) []rpcResponseFrame {
	t.Helper()
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := serveContextProvider(ctx, strings.NewReader(input), &out, cfg); err != nil {
		t.Fatalf("serveContextProvider error: %v", err)
	}
	var frames []rpcResponseFrame
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var f rpcResponseFrame
		if err := json.Unmarshal([]byte(line), &f); err != nil {
			t.Fatalf("invalid JSON-RPC stdout line %q: %v", line, err)
		}
		frames = append(frames, f)
	}
	return frames
}

func indexResponsesByID(t *testing.T, frames []rpcResponseFrame) map[string]rpcResponseFrame {
	t.Helper()
	m := make(map[string]rpcResponseFrame, len(frames))
	for _, f := range frames {
		id := string(bytes.TrimSpace(f.ID))
		if _, dup := m[id]; dup {
			t.Fatalf("duplicate response ID %s", id)
		}
		m[id] = f
	}
	return m
}

func TestContextServe_Probe(t *testing.T) {
	const wantToken = "probe-secret-token"
	var sawToken atomic.Bool
	healthy := atomic.Bool{}
	healthy.Store(true)
	slowMode := atomic.Bool{}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/health" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-Sidecar-Token") == wantToken {
			sawToken.Store(true)
		}
		if slowMode.Load() {
			time.Sleep(600 * time.Millisecond)
		}
		if !healthy.Load() {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","active_swarms":2,"active_runs":1}`))
	}))
	defer ts.Close()

	cfg := contextProviderConfig{
		baseURL: ts.URL,
		token:   wantToken,
	}

	t.Run("healthy_prefixed_and_bare", func(t *testing.T) {
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/Probe","params":{"minVersion":1,"maxVersion":1}}`,
			`{"jsonrpc":"2.0","id":2,"method":"Probe","params":{}}`,
		}, "\n") + "\n"
		frames := runServeLines(t, cfg, input)
		if len(frames) != 2 {
			t.Fatalf("got %d frames, want 2", len(frames))
		}
		if !sawToken.Load() {
			t.Fatal("expected X-Sidecar-Token header on /api/health")
		}
		byID := indexResponsesByID(t, frames)
		for _, id := range []string{"1", "2"} {
			f := byID[id]
			if f.Error != nil {
				t.Fatalf("id %s unexpected RPC error: %+v", id, f.Error)
			}
			var got ProbeResponse
			if err := json.Unmarshal(f.Result, &got); err != nil {
				t.Fatalf("id %s unmarshal ProbeResponse: %v", id, err)
			}
			if got.ContractVersion != 1 || got.Status != probeStatusOK || got.UserHelp != "" {
				t.Fatalf("id %s ProbeResponse = %+v, want ContractVersion=1 Status=PROBE_STATUS_OK", id, got)
			}
		}
	})

	t.Run("version_handshake", func(t *testing.T) {
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":10,"method":"Probe","params":{"minVersion":2,"maxVersion":3}}`,
			`{"jsonrpc":"2.0","id":11,"method":"Probe","params":{"minVersion":1,"maxVersion":0}}`,
		}, "\n")
		frames := runServeLines(t, cfg, input)
		byID := indexResponsesByID(t, frames)

		var tooLow ProbeResponse
		if err := json.Unmarshal(byID["10"].Result, &tooLow); err != nil {
			t.Fatal(err)
		}
		if tooLow.Status != probeStatusPluginVersionTooLow || tooLow.ContractVersion != 1 {
			t.Fatalf("got %+v, want PROBE_STATUS_PLUGIN_VERSION_TOO_LOW", tooLow)
		}

		var unsetMax ProbeResponse
		if err := json.Unmarshal(byID["11"].Result, &unsetMax); err != nil {
			t.Fatal(err)
		}
		if unsetMax.Status != probeStatusOK {
			t.Fatalf("got %+v, want PROBE_STATUS_OK when maxVersion=0", unsetMax)
		}
	})

	t.Run("unreachable_discover_error", func(t *testing.T) {
		downCfg := contextProviderConfig{
			discover: func() (*mcp.RuntimeInfo, string, error) {
				return nil, "", fmt.Errorf("no runtime.json")
			},
		}
		frames := runServeLines(t, downCfg, `{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/Probe","params":{}}`+"\n")
		if len(frames) != 1 || frames[0].Error != nil {
			t.Fatalf("unexpected frames: %+v", frames)
		}
		var got ProbeResponse
		if err := json.Unmarshal(frames[0].Result, &got); err != nil {
			t.Fatal(err)
		}
		if got.ContractVersion != 1 || got.Status != probeStatusError {
			t.Fatalf("got %+v, want PROBE_STATUS_ERROR", got)
		}
		if got.StatusMessage != sidecarNotRunningMsg || !strings.Contains(got.UserHelp, "Customizations -> Plugins") {
			t.Fatalf("unexpected probe error copy: %+v", got)
		}
	})

	t.Run("timeout_within_500ms", func(t *testing.T) {
		slowMode.Store(true)
		defer slowMode.Store(false)
		start := time.Now()
		frames := runServeLines(t, cfg, `{"jsonrpc":"2.0","id":1,"method":"Probe"}`+"\n")
		elapsed := time.Since(start)
		if elapsed > 550*time.Millisecond {
			t.Fatalf("Probe timeout took %v, expected <= 500ms bound", elapsed)
		}
		var got ProbeResponse
		if err := json.Unmarshal(frames[0].Result, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status != probeStatusError {
			t.Fatalf("got %+v, want PROBE_STATUS_ERROR on timeout", got)
		}
	})

	t.Run("http_503_unhealthy", func(t *testing.T) {
		healthy.Store(false)
		defer healthy.Store(true)
		frames := runServeLines(t, cfg, `{"jsonrpc":"2.0","id":1,"method":"Probe"}`+"\n")
		var got ProbeResponse
		if err := json.Unmarshal(frames[0].Result, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status != probeStatusError || got.UserHelp == "" {
			t.Fatalf("got %+v, want PROBE_STATUS_ERROR with userHelp", got)
		}
	})
}

func TestContextServe_Search(t *testing.T) {
	uriPattern := regexp.MustCompile(`^nectere://(?:swarm|peer|dag|workspace)/[A-Za-z0-9._:/-]+$`)
	now := time.Now().UTC()

	var failPeers atomic.Bool
	var hangWorkspaces atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/swarms":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarms": []map[string]any{
					{
						"swarm_id":       "swm-old-done",
						"title":          "Completed Audit",
						"status":         "completed",
						"task_count":     4,
						"accepted_tasks": 4,
						"member_count":   3,
						"active_members": 0,
						"updated_at":     now.Add(-2 * time.Hour),
					},
					{
						"swarm_id":       "swm-active-1",
						"title":          "Native Antigravity Integration",
						"status":         "active",
						"task_count":     7,
						"accepted_tasks": 2,
						"member_count":   6,
						"active_members": 6,
						"open_accords":   1,
						"updated_at":     now.Add(-5 * time.Minute),
					},
					{
						"swarm_id":       "swm-active-2",
						"title":          "Hotfix Runner",
						"status":         "active",
						"task_count":     2,
						"accepted_tasks": 1,
						"member_count":   2,
						"active_members": 2,
						"updated_at":     now.Add(-1 * time.Minute),
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/mcp/call":
			if failPeers.Load() {
				http.Error(w, "bridge down", http.StatusInternalServerError)
				return
			}
			var body struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Name != "nex_federation_peers" {
				http.Error(w, "unexpected tool "+body.Name, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"isError": false,
				"structuredContent": map[string]any{
					"configured": true,
					"peers": []map[string]any{
						{
							"peer_short_id":           "ctop-offline",
							"state":                   "offline",
							"online":                  false,
							"eligible":                false,
							"score":                   10,
							"free_slots":              0,
							"max_local_workers":       4,
							"role_hint":               "worker",
							"profile_name":            "Peer Offline",
							"supports_git_ref_remote": false,
						},
						{
							"peer_short_id":           "ctop-west",
							"state":                   "online",
							"online":                  true,
							"eligible":                true,
							"score":                   95,
							"free_slots":              4,
							"max_local_workers":       6,
							"role_hint":               "worker",
							"rtt_ms":                  12,
							"profile_name":            "Peer West",
							"supports_git_ref_remote": true,
						},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/pipelines":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pipelines": []map[string]any{
					{
						"id":          "nexum_swarm_sealed_accord",
						"name":        "Nexum Swarm Sealed Accord",
						"description": "Swarm with Paillier sealed accord consensus",
						"source":      "builtin",
					},
					{
						"id":          "research_audit_synthesize",
						"name":        "Research Audit Synthesize",
						"description": "Three-stage read-only research and synthesis",
						"source":      "user",
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/workspaces":
			if hangWorkspaces.Load() {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(2 * time.Second):
					return
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workspaces": []map[string]any{
					{
						"ws_key":           "/home/user/repos/nectere",
						"repo_fingerprint": "fp-nectere-01",
						"branch":           "main",
						"bus_seq":          50,
						"swarms":           []map[string]any{{"swarm_id": "swm-active-1", "leases": []any{1, 2}}},
						"solos":            []map[string]any{{"session_id": "solo-1", "soft_claims": map[string]any{"README.md": true}}},
						"remotes":          []map[string]any{{"full_session_id": "peer:ctop-west:s1", "write_paths": []string{"go.mod"}}},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cfg := contextProviderConfig{
		baseURL: ts.URL,
		token:   "tok",
	}

	t.Run("empty_query_ranking_and_uri_patterns", func(t *testing.T) {
		frames := runServeLines(t, cfg, `{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/Search","params":{"query":""}}`+"\n")
		if len(frames) != 1 || frames[0].Error != nil {
			t.Fatalf("unexpected frames: %+v", frames)
		}
		var resp SearchResponse
		if err := json.Unmarshal(frames[0].Result, &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.Ok || resp.CacheTtlSeconds != 10 {
			t.Fatalf("SearchResponse = %+v, want Ok=true CacheTtlSeconds=10", resp)
		}
		// Expected rank order:
		// 0: active swarms (swm-active-2 newest, then swm-active-1)
		// 1: online peer (ctop-west)
		// 2: workspace (nectere)
		// 3: pipelines (user research_audit_synthesize, builtin nexum_swarm_sealed_accord)
		// 4: recent swarm (swm-old-done)
		// 5: offline peer (ctop-offline)
		wantOrder := []string{
			"nectere://swarm/swm-active-2",
			"nectere://swarm/swm-active-1",
			"nectere://peer/ctop-west",
			"nectere://workspace/nectere",
			"nectere://dag/research_audit_synthesize",
			"nectere://dag/nexum_swarm_sealed_accord",
			"nectere://swarm/swm-old-done",
			"nectere://peer/ctop-offline",
		}
		if len(resp.Items) != len(wantOrder) {
			t.Fatalf("got %d items, want %d: %+v", len(resp.Items), len(wantOrder), resp.Items)
		}
		for i, wantURI := range wantOrder {
			if resp.Items[i].URI != wantURI {
				t.Errorf("item[%d].URI = %q, want %q", i, resp.Items[i].URI, wantURI)
			}
			if !uriPattern.MatchString(resp.Items[i].URI) {
				t.Errorf("item[%d].URI %q does not match plugin.json uriPatterns", i, resp.Items[i].URI)
			}
			if resp.Items[i].Label == "" || resp.Items[i].Description == "" {
				t.Errorf("item[%d] missing label or description: %+v", i, resp.Items[i])
			}
		}
	})

	t.Run("multi_token_case_insensitive_filter_and_empty_items_json", func(t *testing.T) {
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"Search","params":{"query":"WEST git_ref"}}`,
			`{"jsonrpc":"2.0","id":2,"method":"Search","params":{"query":"PAILLIER accord"}}`,
			`{"jsonrpc":"2.0","id":3,"method":"Search","params":{"query":"nonexistent-xyz-token"}}`,
		}, "\n")
		frames := runServeLines(t, cfg, input)
		byID := indexResponsesByID(t, frames)

		var r1 SearchResponse
		_ = json.Unmarshal(byID["1"].Result, &r1)
		if !r1.Ok || len(r1.Items) != 1 || r1.Items[0].URI != "nectere://peer/ctop-west" {
			t.Fatalf("r1 = %+v, want only ctop-west", r1)
		}

		var r2 SearchResponse
		_ = json.Unmarshal(byID["2"].Result, &r2)
		if !r2.Ok || len(r2.Items) != 1 || r2.Items[0].URI != "nectere://dag/nexum_swarm_sealed_accord" {
			t.Fatalf("r2 = %+v, want only nexum_swarm_sealed_accord", r2)
		}

		// Verify raw JSON for empty match has "items":[] (never null or missing) and "ok":true.
		var rawMap map[string]any
		if err := json.Unmarshal(byID["3"].Result, &rawMap); err != nil {
			t.Fatal(err)
		}
		itemsVal, exists := rawMap["items"]
		if !exists {
			t.Fatalf("expected items key in %s", string(byID["3"].Result))
		}
		sliceVal, ok := itemsVal.([]any)
		if !ok || len(sliceVal) != 0 {
			t.Fatalf("expected empty array for items, got %T %v", itemsVal, itemsVal)
		}
	})

	t.Run("partial_failures_tolerated_within_budget", func(t *testing.T) {
		failPeers.Store(true)
		hangWorkspaces.Store(true)
		defer func() {
			failPeers.Store(false)
			hangWorkspaces.Store(false)
		}()

		partialCfg := cfg
		partialCfg.searchTimeout = 350 * time.Millisecond

		start := time.Now()
		frames := runServeLines(t, partialCfg, `{"jsonrpc":"2.0","id":1,"method":"Search","params":{"query":""}}`+"\n")
		if elapsed := time.Since(start); elapsed > 600*time.Millisecond {
			t.Fatalf("partial search took %v, exceeded budget", elapsed)
		}
		var resp SearchResponse
		if err := json.Unmarshal(frames[0].Result, &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.Ok || len(resp.Items) != 5 { // 3 swarms + 2 pipelines
			t.Fatalf("partial SearchResponse = %+v, want Ok=true with 5 items", resp)
		}
	})

	t.Run("sidecar_unavailable", func(t *testing.T) {
		downCfg := contextProviderConfig{
			discover: func() (*mcp.RuntimeInfo, string, error) {
				return nil, "", fmt.Errorf("sidecar down")
			},
		}
		frames := runServeLines(t, downCfg, `{"jsonrpc":"2.0","id":1,"method":"Search","params":{"query":""}}`+"\n")
		var resp SearchResponse
		if err := json.Unmarshal(frames[0].Result, &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Ok || resp.FailureKind != contextFailureKindUnavailable || resp.UserHelp == "" {
			t.Fatalf("unavailable SearchResponse = %+v", resp)
		}
	})

	t.Run("cap_to_25_and_pagination", func(t *testing.T) {
		manyTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/api/swarms" {
				swarms := make([]map[string]any, 0, 32)
				for i := range 32 {
					swarms = append(swarms, map[string]any{
						"swarm_id":   fmt.Sprintf("swm-%02d", i),
						"title":      fmt.Sprintf("Swarm %02d", i),
						"status":     "active",
						"task_count": 1,
						"updated_at": now.Add(time.Duration(-i) * time.Minute),
					})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"swarms": swarms})
				return
			}
			http.NotFound(w, r)
		}))
		defer manyTS.Close()

		manyCfg := contextProviderConfig{baseURL: manyTS.URL}
		frames := runServeLines(t, manyCfg, strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"Search","params":{"query":""}}`,
			`{"jsonrpc":"2.0","id":2,"method":"Search","params":{"query":"","pageToken":"25"}}`,
		}, "\n"))
		byID := indexResponsesByID(t, frames)

		var p1, p2 SearchResponse
		_ = json.Unmarshal(byID["1"].Result, &p1)
		_ = json.Unmarshal(byID["2"].Result, &p2)
		if !p1.Ok || len(p1.Items) != 25 || p1.NextPageToken != "25" {
			t.Fatalf("page1 len=%d next=%q, want len=25 next=25", len(p1.Items), p1.NextPageToken)
		}
		if !p2.Ok || len(p2.Items) != 7 || p2.NextPageToken != "" {
			t.Fatalf("page2 len=%d next=%q, want len=7 next=\"\"", len(p2.Items), p2.NextPageToken)
		}
	})
}

func TestContextServe_ResolveUri(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok","active_swarms":3,"active_runs":2}`))
		case "/api/swarms/swm-xyz":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarm": map[string]any{
					"swarm_id": "swm-xyz",
					"title":    "Tier 3 Integration",
					"status":   "active",
					"tasks": map[string]any{
						"t1": map[string]any{"status": "accepted"},
						"t2": map[string]any{"status": "claimed"},
					},
					"members": map[string]any{
						"coord": map[string]any{"state": "active"},
						"w1":    map[string]any{"state": "active"},
					},
					"accords": map[string]any{
						"g1": map[string]any{"phase": "open"},
					},
				},
			})
		case "/api/mcp/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"isError": false,
				"structuredContent": map[string]any{
					"configured": true,
					"peers": []map[string]any{{
						"peer_short_id":           "ctop-east",
						"state":                   "online",
						"online":                  true,
						"free_slots":              3,
						"max_local_workers":       4,
						"role_hint":               "verifier",
						"rtt_ms":                  18,
						"profile_name":            "East Peer",
						"supports_git_ref_remote": true,
					}},
				},
			})
		case "/api/pipelines":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pipelines": []map[string]any{{
					"id":          "voice_and_ux",
					"name":        "Voice & UX Eval",
					"description": "Multimodal UX evaluation DAG",
					"source":      "builtin",
				}},
			})
		case "/api/workspaces":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workspaces": []map[string]any{{
					"ws_key":  "/home/user/repos/nectere",
					"branch":  "feat/native",
					"bus_seq": 14,
					"swarms":  []map[string]any{{"swarm_id": "swm-xyz"}},
					"leases":  []any{"cmd/dag-ctl/context_serve.go"},
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cfg := contextProviderConfig{baseURL: ts.URL}

	validURIs := []struct {
		uri         string
		wantLabel   string
		wantDescSub string
	}{
		{"nectere://swarm/swm-xyz", "Tier 3 Integration", "1/2 tasks · 2 members · 1 open accord"},
		{"nectere://peer/ctop-east", "East Peer (ctop-east)", "online · verifier · 3/4 slots · 18ms · git_ref"},
		{"nectere://dag/voice_and_ux", "Voice & UX Eval", "Multimodal UX evaluation DAG"},
		{"nectere://workspace/nectere", "nectere", "branch feat/native · 1 swarm · 1 lease"},
		{"sidecar://nectere/dag_runner/?view=aux", "Nectere Sidecar (aux)", "3 active swarms · 2 active runs"},
		{"sidecar://nectere/dag_runner", "Nectere Sidecar UI", "3 active swarms · 2 active runs"},
	}

	for i, tc := range validURIs {
		reqFrame := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"exa.plugin_context_pb.ContextProviderService/ResolveUri","params":{"uri":%q}}`, i+1, tc.uri)
		frames := runServeLines(t, cfg, reqFrame+"\n")
		if len(frames) != 1 || frames[0].Error != nil {
			t.Fatalf("uri %s unexpected frame error: %+v", tc.uri, frames)
		}
		var resp ResolveUriResponse
		if err := json.Unmarshal(frames[0].Result, &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.Ok || resp.Item == nil {
			t.Fatalf("uri %s ResolveUriResponse = %+v, want Ok=true", tc.uri, resp)
		}
		if resp.Item.URI != tc.uri {
			t.Errorf("uri %s item.URI = %q", tc.uri, resp.Item.URI)
		}
		if resp.Item.Label != tc.wantLabel {
			t.Errorf("uri %s item.Label = %q, want %q", tc.uri, resp.Item.Label, tc.wantLabel)
		}
		if !strings.Contains(resp.Item.Description, tc.wantDescSub) {
			t.Errorf("uri %s item.Description = %q, want substring %q", tc.uri, resp.Item.Description, tc.wantDescSub)
		}
	}

	t.Run("graceful_fallback_when_sidecar_offline", func(t *testing.T) {
		downCfg := contextProviderConfig{
			discover: func() (*mcp.RuntimeInfo, string, error) {
				return nil, "", fmt.Errorf("offline")
			},
		}
		for _, uri := range []string{
			"nectere://swarm/swm-offline",
			"nectere://peer/ctop-offline",
			"nectere://dag/custom_dag",
			"nectere://workspace/my-repo",
			"sidecar://nectere/dag_runner/?view=aux",
		} {
			frames := runServeLines(t, downCfg, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"ResolveUri","params":{"uri":%q}}`+"\n", uri))
			var resp ResolveUriResponse
			_ = json.Unmarshal(frames[0].Result, &resp)
			if !resp.Ok || resp.Item == nil || resp.Item.URI != uri || resp.Item.Label == "" {
				t.Fatalf("offline fallback for %s failed: %+v", uri, resp)
			}
		}
	})

	t.Run("invalid_uris", func(t *testing.T) {
		for _, bad := range []string{
			"",
			"https://example.com/foo",
			"nectere://unknown/123",
			"nectere://swarm/",
			"sidecar://other-plugin/dag_runner",
			"not a uri",
		} {
			frames := runServeLines(t, cfg, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"ResolveUri","params":{"uri":%q}}`+"\n", bad))
			var resp ResolveUriResponse
			_ = json.Unmarshal(frames[0].Result, &resp)
			if resp.Ok || resp.ErrorMessage != "not a Nectere URI" {
				t.Fatalf("bad uri %q got %+v, want Ok=false ErrorMessage=\"not a Nectere URI\"", bad, resp)
			}
		}
	})
}

func TestContextServe_ErrorsAndEdgeFrames(t *testing.T) {
	cfg := contextProviderConfig{
		discover: func() (*mcp.RuntimeInfo, string, error) {
			return nil, "", fmt.Errorf("unused")
		},
	}
	input := strings.Join([]string{
		``,
		`not valid json`,
		`{"jsonrpc":"2.0","id":"m1","method":"exa.plugin_context_pb.ContextProviderService/Unknown"}`,
		`{"jsonrpc":"2.0","id":2,"method":"Search","params":{"query":123}}`,
		`{"jsonrpc":"2.0","id":3,"method":""}`,
		// Last frame intentionally has no trailing newline before EOF.
		`{"jsonrpc":"2.0","id":4,"method":"Probe"}`,
	}, "\n")

	frames := runServeLines(t, cfg, input)
	if len(frames) != 5 {
		t.Fatalf("got %d frames, want 5", len(frames))
	}
	byID := indexResponsesByID(t, frames)

	if f := byID["null"]; f.Error == nil || f.Error.Code != rpcCodeParseError {
		t.Fatalf("parse error frame = %+v, want -32700", f)
	}
	if f := byID[`"m1"`]; f.Error == nil || f.Error.Code != rpcCodeMethodNotFound {
		t.Fatalf("method not found frame = %+v, want -32601", f)
	}
	if f := byID["2"]; f.Error == nil || f.Error.Code != rpcCodeInvalidParams {
		t.Fatalf("invalid params frame = %+v, want -32602", f)
	}
	if f := byID["3"]; f.Error == nil || f.Error.Code != rpcCodeInvalidRequest {
		t.Fatalf("invalid request frame = %+v, want -32600", f)
	}
	if f := byID["4"]; f.Error != nil {
		t.Fatalf("probe without trailing newline frame = %+v", f)
	}
}

func TestContextServe_PersistentConcurrencyCancelAndEOFDrain(t *testing.T) {
	t.Setenv(persistentStdioRPCEnvVar, "1")

	slowStarted := make(chan struct{})
	slowCtxCancelled := make(chan struct{})
	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	var closeOnce sync.Once

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/swarms/slow-cancel":
			closeOnce.Do(func() { close(slowStarted) })
			<-r.Context().Done()
			close(slowCtxCancelled)
			return
		case "/api/swarms/drain-me":
			close(drainStarted)
			<-releaseDrain
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"swarm": map[string]any{
					"swarm_id": "drain-me",
					"title":    "Drained On EOF",
					"status":   "active",
				},
			})
			return
		case "/api/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	cfg := defaultContextProviderConfig()
	cfg.baseURL = ts.URL
	cfg.resolveTimeout = 2 * time.Second

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveContextProvider(context.Background(), inR, outW, cfg)
		_ = outW.Close()
	}()

	reader := bufio.NewReader(outR)
	writeFrame := func(line string) {
		t.Helper()
		if _, err := io.WriteString(inW, line+"\n"); err != nil {
			t.Fatalf("write stdin %q: %v", line, err)
		}
	}
	readFrame := func() rpcResponseFrame {
		t.Helper()
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read stdout frame: %v", err)
		}
		var f rpcResponseFrame
		if err := json.Unmarshal(bytes.TrimSpace(line), &f); err != nil {
			t.Fatalf("unmarshal stdout frame %q: %v", string(line), err)
		}
		return f
	}

	// 1. Start slow request id=1 (blocks in ResolveUri).
	writeFrame(`{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/ResolveUri","params":{"uri":"nectere://swarm/slow-cancel"}}`)
	<-slowStarted

	// 2. Send fast Probe id=2 concurrently; must answer BEFORE id=1 is cancelled.
	writeFrame(`{"jsonrpc":"2.0","id":2,"method":"Probe","params":{}}`)
	fastResp := readFrame()
	if string(fastResp.ID) != "2" || fastResp.Error != nil {
		t.Fatalf("fast Probe frame = %+v, want ID=2", fastResp)
	}

	// 3. Cancel id=1; handler context must abort and NO response frame may be emitted for id=1.
	writeFrame(`{"id":1,"cancel":true}`)
	select {
	case <-slowCtxCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cancel frame to abort HTTP request")
	}

	// 4. Send id=3 that blocks until after stdin closes (EOF drain check).
	writeFrame(`{"jsonrpc":"2.0","id":3,"method":"ResolveUri","params":{"uri":"nectere://swarm/drain-me"}}`)
	<-drainStarted
	if err := inW.Close(); err != nil {
		t.Fatal(err)
	}

	// Allow id=3 to finish after stdin EOF.
	close(releaseDrain)

	drainedResp := readFrame()
	if string(drainedResp.ID) != "3" || drainedResp.Error != nil {
		t.Fatalf("drained frame = %+v, want ID=3", drainedResp)
	}
	var resolved ResolveUriResponse
	if err := json.Unmarshal(drainedResp.Result, &resolved); err != nil {
		t.Fatal(err)
	}
	if !resolved.Ok || resolved.Item == nil || resolved.Item.Label != "Drained On EOF" {
		t.Fatalf("unexpected drained ResolveUriResponse: %+v", resolved)
	}

	// EOF on stdout confirms id=1 produced NO suppressed response frame.
	if extra, err := reader.ReadBytes('\n'); err != io.EOF {
		t.Fatalf("expected EOF on stdout after drain, got line=%q err=%v", string(extra), err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("serveContextProvider returned unexpected error: %v", err)
	}
}

func TestContextServe_CLISubprocessRuntimeDiscovery(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "cli-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/swarms":
			_, _ = w.Write([]byte(`{"swarms":[{"swarm_id":"swm-cli","title":"CLI Swarm","status":"active","task_count":1,"member_count":2}]}`))
		case "/api/mcp/call":
			_, _ = w.Write([]byte(`{"isError":false,"structuredContent":{"configured":false,"peers":[]}}`))
		case "/api/pipelines":
			_, _ = w.Write([]byte(`{"pipelines":[]}`))
		case "/api/workspaces":
			_, _ = w.Write([]byte(`{"workspaces":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}

	rtPath := filepath.Join(t.TempDir(), "runtime.json")
	rtJSON := fmt.Sprintf(`{"port":%d,"token":"cli-tok","pid":%d}`, port, os.Getpid())
	if err := os.WriteFile(rtPath, []byte(rtJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(),
		testCLIHelperEnv+"=1",
		persistentStdioRPCEnvVar+"=1",
		"NECTERE_RUNTIME_FILE="+rtPath,
	)
	cmd.Stdin = strings.NewReader(strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"exa.plugin_context_pb.ContextProviderService/Probe","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"exa.plugin_context_pb.ContextProviderService/Search","params":{"query":"cli"}}`,
	}, "\n") + "\n")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		t.Fatalf("subprocess failed: %v (stderr=%q)", err, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr on clean run: %q", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d stdout lines (%q), want 2", len(lines), stdout.String())
	}
	var frames []rpcResponseFrame
	for _, l := range lines {
		var f rpcResponseFrame
		if err := json.Unmarshal([]byte(l), &f); err != nil {
			t.Fatalf("non-JSON line on stdout %q: %v", l, err)
		}
		frames = append(frames, f)
	}
	byID := indexResponsesByID(t, frames)
	var probe ProbeResponse
	_ = json.Unmarshal(byID["1"].Result, &probe)
	if probe.Status != probeStatusOK {
		t.Fatalf("subprocess Probe = %+v, want PROBE_STATUS_OK", probe)
	}
	var search SearchResponse
	_ = json.Unmarshal(byID["2"].Result, &search)
	if !search.Ok || len(search.Items) != 1 || search.Items[0].URI != "nectere://swarm/swm-cli" {
		t.Fatalf("subprocess Search = %+v, want swm-cli", search)
	}
}
