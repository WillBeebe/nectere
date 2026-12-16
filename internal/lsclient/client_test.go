package lsclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

var (
	_ API                       = (*Client)(nil)
	_ TokenUsageProvider        = (*Client)(nil)
	_ SessionStateProvider      = (*Client)(nil)
	_ FreshTrajectoriesProvider = (*Client)(nil)
	_ ModelsCacheInvalidator    = (*Client)(nil)
	_ RateLimitHookSetter       = (*Client)(nil)
)

func TestClient_DynamicModelResolutionAndAliasHints(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-codeium-csrf-token") != "test-csrf" {
			http.Error(w, "missing csrf", http.StatusUnauthorized)
			return
		}
		if strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"defaultOverrideModelConfig": map[string]any{
					"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH"},
				},
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Pro Max", "modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO_MAX"}},
					{"label": "Gemini Pro", "modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO"}},
					{"label": "Gemini Flash", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH"}},
					{"label": "Claude Opus (High)", "disabled": true, "modelOrAlias": map[string]any{"model": "MODEL_TEST_OPUS_HIGH"}},
					{"label": "Claude Sonnet (High)", "modelOrAlias": map[string]any{"model": "MODEL_TEST_SONNET_HIGH"}},
					{"label": "Gemini Flash Lite (High)", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_LITE"}},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cl := New(srv.URL, "test-csrf")
	ctx := context.Background()

	// Empty query returns empty result without error.
	if empty, err := cl.ResolveModel(ctx, "   "); err != nil || empty != (ResolvedModel{}) {
		t.Fatalf("empty ResolveModel got %+v err=%v", empty, err)
	}

	// Exact enum and exact label resolution.
	if res, err := cl.ResolveModel(ctx, "MODEL_TEST_FLASH"); err != nil || res.Enum != "MODEL_TEST_FLASH" || res.Label != "Gemini Flash" || res.Warning != "" {
		t.Fatalf("exact enum resolution got %+v err=%v", res, err)
	}
	if res, err := cl.ResolveModel(ctx, "Gemini Flash"); err != nil || res.Enum != "MODEL_TEST_FLASH" || res.Warning != "" {
		t.Fatalf("exact label resolution got %+v err=%v", res, err)
	}

	// Public alias exact matches (including flash-next -> Gemini Flash and pro-next -> Gemini Pro Max per public_default.json).
	for _, tc := range []struct {
		query string
		enum  string
		label string
	}{
		{"pro-max", "MODEL_TEST_PRO_MAX", "Gemini Pro Max"},
		{"gemini-pro-max", "MODEL_TEST_PRO_MAX", "Gemini Pro Max"},
		{"pro-next", "MODEL_TEST_PRO_MAX", "Gemini Pro Max"},
		{"gemini-pro-next", "MODEL_TEST_PRO_MAX", "Gemini Pro Max"},
		{"pro", "MODEL_TEST_PRO", "Gemini Pro"},
		{"gemini-pro", "MODEL_TEST_PRO", "Gemini Pro"},
		{"pro-high", "MODEL_TEST_PRO", "Gemini Pro"},
		{"flash", "MODEL_TEST_FLASH", "Gemini Flash"},
		{"flash-next", "MODEL_TEST_FLASH", "Gemini Flash"},
		{"gemini-flash-next", "MODEL_TEST_FLASH", "Gemini Flash"},
		{"sonnet-high", "MODEL_TEST_SONNET_HIGH", "Claude Sonnet (High)"},
		{"claude-sonnet-high", "MODEL_TEST_SONNET_HIGH", "Claude Sonnet (High)"},
	} {
		res, err := cl.ResolveModel(ctx, tc.query)
		if err != nil || res.Enum != tc.enum || res.Label != tc.label || res.Warning != "" {
			t.Fatalf("ResolveModel(%q) got %+v err=%v, want enum=%s label=%q", tc.query, res, err, tc.enum, tc.label)
		}
	}

	// Public alias normalized token match (flash-lite / lite -> Gemini Flash Lite (High)).
	for _, alias := range []string{"flash-lite", "lite"} {
		res, err := cl.ResolveModel(ctx, alias)
		if err != nil || res.Enum != "MODEL_TEST_FLASH_LITE" || res.Label != "Gemini Flash Lite (High)" || res.Warning != "" {
			t.Fatalf("ResolveModel(%q) token alias match got %+v err=%v", alias, res, err)
		}
	}

	// Disabled warnings on exact enum, exact label, and alias exact match.
	for _, query := range []string{"MODEL_TEST_OPUS_HIGH", "Claude Opus (High)", "opus-high"} {
		res, err := cl.ResolveModel(ctx, query)
		if err != nil || res.Enum != "MODEL_TEST_OPUS_HIGH" || !strings.Contains(res.Warning, "disabled") {
			t.Fatalf("ResolveModel(%q) disabled warning mismatch: got %+v err=%v", query, res, err)
		}
	}

	// Missing alias must return actionable error (never fabricate an enum or confuse tiers).
	for _, missing := range []string{"opus-low", "sonnet-low", "sonnet-max"} {
		if res, err := cl.ResolveModel(ctx, missing); err == nil || !strings.Contains(err.Error(), "Antigravity") {
			t.Fatalf("expected Antigravity catalog error for missing alias %q, got res=%+v err=%v", missing, res, err)
		}
	}

	// Unknown non-alias must return error referencing Antigravity.
	if res, err := cl.ResolveModel(ctx, "unknown-model-xyz"); err == nil || !strings.Contains(err.Error(), "Antigravity") {
		t.Fatalf("expected Antigravity catalog error for unknown query, got res=%+v err=%v", res, err)
	}

	// Fuzzy token matching on enabled entries (and skipping disabled entries).
	for _, tc := range []struct {
		query string
		enum  string
	}{
		{"pro max", "MODEL_TEST_PRO_MAX"},
		{"gem flash", "MODEL_TEST_FLASH"},
		{"sonnet high", "MODEL_TEST_SONNET_HIGH"},
	} {
		res, err := cl.ResolveModel(ctx, tc.query)
		if err != nil || res.Enum != tc.enum {
			t.Fatalf("fuzzy ResolveModel(%q) got %+v err=%v, want %s", tc.query, res, err, tc.enum)
		}
	}
	if res, err := cl.ResolveModel(ctx, "opus high"); err == nil {
		t.Fatalf("expected fuzzy match to skip disabled Opus entry, got %+v", res)
	}

	// Explicit MODEL_* passthrough when online but absent from dropdown catalog attaches warning.
	pass, err := cl.ResolveModel(ctx, "MODEL_TEST_UNLISTED_99")
	if err != nil || pass.Enum != "MODEL_TEST_UNLISTED_99" || pass.Label != "MODEL_TEST_UNLISTED_99" || pass.Warning == "" {
		t.Fatalf("expected MODEL_* passthrough with warning, got %+v err=%v", pass, err)
	}

	// AliasHints are deterministically sorted and accurately mapped by display label.
	models, err := cl.GetModels(ctx)
	if err != nil || len(models) != 6 {
		t.Fatalf("GetModels got len=%d err=%v", len(models), err)
	}
	wantHints := map[string][]string{
		"MODEL_TEST_PRO_MAX":     {"gemini-pro-max", "gemini-pro-next", "pro-max", "pro-next"},
		"MODEL_TEST_PRO":         {"gemini-pro", "gemini-pro-high", "pro", "pro-high"},
		"MODEL_TEST_FLASH":       {"flash", "flash-next", "gemini-flash", "gemini-flash-next"},
		"MODEL_TEST_OPUS_HIGH":   {"claude-opus-high", "opus-high"},
		"MODEL_TEST_SONNET_HIGH": {"claude-sonnet", "claude-sonnet-high", "sonnet", "sonnet-high"},
		"MODEL_TEST_FLASH_LITE":  {"flash-lite", "gemini-flash-lite", "lite"},
	}
	for _, m := range models {
		if !slices.IsSorted(m.AliasHints) {
			t.Fatalf("AliasHints not sorted for %s: %v", m.ModelEnum, m.AliasHints)
		}
		want := wantHints[m.ModelEnum]
		if !slices.Equal(m.AliasHints, want) {
			t.Fatalf("AliasHints for %s (%s) = %v, want %v", m.ModelEnum, m.Label, m.AliasHints, want)
		}
		if m.ModelEnum == "MODEL_TEST_FLASH" && !m.IsDefault {
			t.Fatalf("expected MODEL_TEST_FLASH to be default")
		}
	}
}

func TestClient_ResolveModelOfflineBehavior(t *testing.T) {
	offline := New("http://127.0.0.1:1", "test-csrf")
	offline.retryDelays = []time.Duration{time.Millisecond}
	ctx := context.Background()

	// Offline MODEL_* passthrough succeeds without fabricating catalog data.
	pass, err := offline.ResolveModel(ctx, "MODEL_TEST_OFFLINE_PASSTHROUGH")
	if err != nil || pass.Enum != "MODEL_TEST_OFFLINE_PASSTHROUGH" || pass.Label != "MODEL_TEST_OFFLINE_PASSTHROUGH" || pass.Warning != "" {
		t.Fatalf("offline MODEL_* passthrough got %+v err=%v", pass, err)
	}

	// Offline aliases and labels return an actionable error referencing Antigravity.
	for _, q := range []string{"pro", "pro-max", "flash-lite", "lite", "Gemini Flash"} {
		res, err := offline.ResolveModel(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "Antigravity") {
			t.Fatalf("expected actionable Antigravity error offline for %q, got res=%+v err=%v", q, res, err)
		}
	}
}

func TestClient_StartSendSwarmInteractAndExtract(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var lastSend map[string]any
	var lastInteract map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		calls = append(calls, r.URL.Path)
		switch {
		case strings.HasSuffix(r.URL.Path, "StartCascade"):
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"cascadeId": "conv-123"})
			return
		case strings.HasSuffix(r.URL.Path, "UpdateConversation"):
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{})
			return
		case strings.HasSuffix(r.URL.Path, "GetSlashCommands"):
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commands": []map[string]any{
					{"name": "swarm", "modelFacingText": "/swarm manual", "type": "SLASH_COMMAND_TYPE_SKILL"},
				},
			})
			return
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			lastSend = body
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{})
			return
		case strings.HasSuffix(r.URL.Path, "HandleCascadeUserInteraction"):
			lastInteract = body
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{})
			return
		case strings.HasSuffix(r.URL.Path, "WaitForConversationFullyIdle"):
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"timedOut": false})
			return
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectory"):
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":        "CASCADE_RUN_STATUS_IDLE",
				"numTotalSteps": 3,
				"trajectory": map[string]any{
					"trajectoryId": "traj-abc",
					"steps": []map[string]any{
						{"type": "CORTEX_STEP_TYPE_USER_INPUT"},
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "plannerResponse": map[string]any{"response": "intermediate"}},
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "plannerResponse": map[string]any{"modifiedResponse": "final verified brief"}},
					},
				},
			})
			return
		}
		mu.Unlock()
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf-xyz")
	ctx := context.Background()

	cid, err := cl.StartCascade(ctx, StartCascadeParams{
		AgentName:      "swarm-researcher",
		RequestedModel: "MODEL_TEST_PRO_MAX",
		Tags:           []string{"nectere"},
		Title:          "[Nectere] Test",
	})
	if err != nil || cid != "conv-123" {
		t.Fatalf("StartCascade got %q err=%v", cid, err)
	}
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: cid,
		Prompt:    "Investigate cloud AI trends",
		PlanModel: "MODEL_TEST_PRO_MAX",
		Swarm:     true,
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage failed: %v", err)
	}
	items, _ := lastSend["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("expected SlashCommandScopeItem + text item for swarm=true, got %#v", lastSend["items"])
	}
	if err := cl.HandlePermission(ctx, cid, "traj-abc", 2, true, "PERMISSION_SCOPE_CONVERSATION", ""); err != nil {
		t.Fatalf("HandlePermission failed: %v", err)
	}
	inter, _ := lastInteract["interaction"].(map[string]any)
	if inter["trajectoryId"] != "traj-abc" {
		t.Fatalf("unexpected interaction payload: %#v", lastInteract)
	}
	timedOut, err := cl.WaitForConversationFullyIdle(ctx, cid, true)
	if err != nil || timedOut {
		t.Fatalf("WaitForConversationFullyIdle got timedOut=%v err=%v", timedOut, err)
	}
	snap, err := cl.GetCascadeTrajectory(ctx, cid)
	if err != nil || snap.LastReply != "final verified brief" || snap.StepCount != 3 {
		t.Fatalf("unexpected snapshot: %+v err=%v", snap, err)
	}
}

func TestClient_GetCascadeTokenUsagePaginated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "GetCascadeTrajectoryGeneratorMetadata") {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		offset := int(body["generator_metadata_offset"].(float64))
		switch offset {
		case 0:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"generatorMetadata": []map[string]any{
					{"chatModel": map[string]any{"usage": map[string]any{
						"inputTokens": "10000", "cacheReadTokens": "7500", "outputTokens": "800", "thinkingOutputTokens": "300",
					}}},
					{"chatModel": map[string]any{}}, // no usage entry should not count as call
				},
			})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"generatorMetadata": []map[string]any{
					{"chatModel": map[string]any{"usage": map[string]any{
						"input_tokens": 5000, "cache_read_tokens": 4000, "cache_write_tokens": 500, "output_tokens": 450,
					}}},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"generatorMetadata": []any{}})
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	u, err := cl.GetCascadeTokenUsage(context.Background(), "conv-1")
	if err != nil {
		t.Fatalf("GetCascadeTokenUsage failed: %v", err)
	}
	if u.InputTokens != 15000 || u.CacheReadTokens != 11500 || u.CacheWriteTokens != 500 || u.OutputTokens != 1250 || u.ThinkingTokens != 300 || u.ModelCalls != 2 {
		t.Fatalf("unexpected token usage: %+v", u)
	}
}

func TestClient_SharedTrajectoriesCacheSingleflightAndTransport(t *testing.T) {
	var hits atomic.Int32
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "GetAllCascadeTrajectories") {
			http.NotFound(w, r)
			return
		}
		n := hits.Add(1)
		if n == 1 {
			<-gate
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"trajectorySummaries": map[string]any{
				"conv-1": map[string]any{
					"trajectoryId": "traj-1",
					"status":       "CASCADE_RUN_STATUS_IDLE",
					"stepCount":    7,
				},
			},
		})
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	tr, ok := cl.httpClient.Transport.(*http.Transport)
	if !ok || tr.MaxIdleConnsPerHost != 256 || tr.MaxIdleConns != 512 {
		t.Fatalf("expected custom pooled transport (512/256), got %+v", cl.httpClient.Transport)
	}

	// 8 concurrent callers should collapse into 1 RPC via singleflight.
	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := cl.GetAllCascadeTrajectories(context.Background())
			if err != nil {
				errs <- err
				return
			}
			if m["conv-1"].StepCount != 7 {
				errs <- context.DeadlineExceeded
			}
			// Mutate returned map to ensure cloning prevents races.
			m["mutated"] = TrajectorySummary{CascadeID: "mutated"}
		}()
	}
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent GetAllCascadeTrajectories error: %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("expected 1 singleflight RPC hit, got %d", got)
	}

	// Subsequent call within 400ms TTL should still hit cache.
	if _, err := cl.GetAllCascadeTrajectories(context.Background()); err != nil {
		t.Fatalf("cached GetAllCascadeTrajectories error: %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("expected cache hit within TTL, got %d RPCs", got)
	}

	// After cache invalidation (or TTL expiry), next call hits server again.
	cl.InvalidateTrajectoriesCache()
	if _, err := cl.GetAllCascadeTrajectories(context.Background()); err != nil {
		t.Fatalf("post-invalidate GetAllCascadeTrajectories error: %v", err)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected 2 RPC hits after invalidation, got %d", got)
	}
}

func TestClient_SingleflightModelsAndSlashCommand(t *testing.T) {
	var modelHits, slashHits atomic.Int32
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData"):
			modelHits.Add(1)
			<-gate
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Pro", "modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO"}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "GetSlashCommands"):
			slashHits.Add(1)
			<-gate
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commands": []map[string]any{
					{"name": "swarm", "modelFacingText": "/swarm"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := cl.GetModels(context.Background()); err != nil {
				t.Errorf("GetModels: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := cl.GetSlashCommand(context.Background(), "c1", "swarm"); err != nil {
				t.Errorf("GetSlashCommand: %v", err)
			}
		}()
	}
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()

	if modelHits.Load() != 1 || slashHits.Load() != 1 {
		t.Fatalf("expected singleflight 1/1 hits, got models=%d slash=%d", modelHits.Load(), slashHits.Load())
	}
}

func TestClient_AsyncTitleAndBoundedReadRetries(t *testing.T) {
	var trajAttempts atomic.Int32
	titleDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "StartCascade"):
			_ = json.NewEncoder(w).Encode(map[string]any{"cascadeId": "conv-async"})
		case strings.HasSuffix(r.URL.Path, "UpdateConversation"):
			// Slow title update must NOT block StartCascade return.
			time.Sleep(120 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(map[string]any{})
			close(titleDone)
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectory"):
			if trajAttempts.Add(1) <= 2 {
				http.Error(w, "transient overload", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":        "CASCADE_RUN_STATUS_IDLE",
				"numTotalSteps": 1,
				"trajectory": map[string]any{
					"trajectoryId": "t1",
					"steps": []map[string]any{
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "plannerResponse": map[string]any{"response": "ok after retry"}},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	cl.retryDelays = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}

	start := time.Now()
	cid, err := cl.StartCascade(context.Background(), StartCascadeParams{Title: "Async Title"})
	elapsed := time.Since(start)
	if err != nil || cid != "conv-async" {
		t.Fatalf("StartCascade failed: cid=%q err=%v", cid, err)
	}
	if elapsed >= 100*time.Millisecond {
		t.Fatalf("expected StartCascade to return before slow async title update (120ms), took %v", elapsed)
	}
	select {
	case <-titleDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected async UpdateConversation to complete in background")
	}

	snap, err := cl.GetCascadeTrajectory(context.Background(), cid)
	if err != nil || snap.LastReply != "ok after retry" || trajAttempts.Load() != 3 {
		t.Fatalf("expected 3 attempts (2 retries) succeeding, got snap=%+v attempts=%d err=%v", snap, trajAttempts.Load(), err)
	}
}

func TestClient_ResolveModelMatchesLiveLabelAcrossCatalogEnums(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{
						"label":        "Gemini Pro",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_TIER_PRO"},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	res, err := cl.ResolveModel(context.Background(), "pro")
	if err != nil {
		t.Fatalf("ResolveModel(pro) failed: %v", err)
	}
	if res.Enum != "MODEL_TEST_TIER_PRO" || res.Label != "Gemini Pro" {
		t.Fatalf("expected live catalog enum MODEL_TEST_TIER_PRO, got %+v", res)
	}
}

func TestClient_ResolveModelNextAliasLiveCatalogFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Flash Next", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_NEXT"}},
					{"label": "Gemini Pro Next", "modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO_NEXT"}},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	for _, tc := range []struct {
		query string
		enum  string
		label string
	}{
		{"flash-next", "MODEL_TEST_FLASH_NEXT", "Gemini Flash Next"},
		{"gemini-flash-next", "MODEL_TEST_FLASH_NEXT", "Gemini Flash Next"},
		{"pro-next", "MODEL_TEST_PRO_NEXT", "Gemini Pro Next"},
		{"gemini-pro-next", "MODEL_TEST_PRO_NEXT", "Gemini Pro Next"},
	} {
		res, err := cl.ResolveModel(context.Background(), tc.query)
		if err != nil || res.Enum != tc.enum || res.Label != tc.label {
			t.Fatalf("ResolveModel(%q) = %+v err=%v, want enum=%s label=%q", tc.query, res, err, tc.enum, tc.label)
		}
	}
}

func TestPatchTrajectoryByStepIndex(t *testing.T) {
	var allHits atomic.Int32
	freshGate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetAllCascadeTrajectories"):
			hit := allHits.Add(1)
			if hit == 2 {
				<-freshGate
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"trajectorySummaries": map[string]any{
					"conv-a": map[string]any{
						"trajectoryId": "traj-a",
						"status":       "CASCADE_RUN_STATUS_IDLE",
						"stepCount":    10,
						"waitingSteps": []map[string]any{
							{
								"stepIndex": 3,
								"step": map[string]any{
									"type": "CORTEX_STEP_TYPE_USER_INPUT",
									"requestedInteraction": map[string]any{
										"askQuestion": map[string]any{
											"questions": []map[string]any{{"question": "Q1?"}},
										},
									},
								},
							},
							{
								"stepIndex": 7,
								"step": map[string]any{
									"type": "CORTEX_STEP_TYPE_RUN_COMMAND",
									"requestedInteraction": map[string]any{
										"permission": map[string]any{"allow": false},
									},
								},
							},
						},
					},
					"conv-b": map[string]any{
						"trajectoryId": "traj-b",
						"status":       "CASCADE_RUN_STATUS_IDLE",
						"stepCount":    4,
						"waitingSteps": []map[string]any{
							{
								"stepIndex": 2,
								"step": map[string]any{
									"type": "CORTEX_STEP_TYPE_RUN_COMMAND",
									"requestedInteraction": map[string]any{
										"permission": map[string]any{"allow": false},
									},
								},
							},
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "HandleCascadeUserInteraction"):
			_ = json.NewEncoder(w).Encode(map[string]any{})
		case strings.HasSuffix(r.URL.Path, "CancelCascadeInvocation"):
			_ = json.NewEncoder(w).Encode(map[string]any{})
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	ctx := context.Background()

	m0, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("initial GetAllCascadeTrajectories: %v", err)
	}
	if len(m0["conv-a"].WaitingSteps) != 2 || len(m0["conv-b"].WaitingSteps) != 1 {
		t.Fatalf("unexpected initial waiting steps: %+v", m0)
	}

	// 1. HandleAskQuestion removes ONLY stepIndex=3 on conv-a, preserving stepIndex=7 and conv-b.
	if err := cl.HandleAskQuestion(ctx, "conv-a", "traj-a", 3, []AskQuestionEntry{{Question: "Q1?", WriteInResponse: "ok"}}); err != nil {
		t.Fatalf("HandleAskQuestion: %v", err)
	}
	m1, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("cached GetAllCascadeTrajectories after ask: %v", err)
	}
	if allHits.Load() != 1 {
		t.Fatalf("expected patched cache hit without extra RPC, got %d hits", allHits.Load())
	}
	if len(m1["conv-a"].WaitingSteps) != 1 || m1["conv-a"].WaitingSteps[0].StepIndex != 7 {
		t.Fatalf("expected only stepIndex 7 remaining on conv-a, got %+v", m1["conv-a"].WaitingSteps)
	}
	if len(m1["conv-b"].WaitingSteps) != 1 {
		t.Fatalf("expected sibling conv-b preserved, got %+v", m1["conv-b"])
	}

	// 2. HandlePermission removes ONLY stepIndex=7 on conv-a.
	if err := cl.HandlePermission(ctx, "conv-a", "traj-a", 7, true, "", ""); err != nil {
		t.Fatalf("HandlePermission: %v", err)
	}
	m2, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("cached GetAllCascadeTrajectories after permission: %v", err)
	}
	if len(m2["conv-a"].WaitingSteps) != 0 || allHits.Load() != 1 {
		t.Fatalf("expected conv-a waiting steps cleared via cache patch without RPC, got %+v hits=%d", m2["conv-a"], allHits.Load())
	}

	// 3. CancelCascadeInvocation clears WaitingSteps, sets NotFullyIdle=true & Killed=true WITHOUT evicting conv-b.
	if err := cl.CancelCascadeInvocation(ctx, "conv-b", true); err != nil {
		t.Fatalf("CancelCascadeInvocation: %v", err)
	}
	m3, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("cached GetAllCascadeTrajectories after cancel: %v", err)
	}
	if allHits.Load() != 1 {
		t.Fatalf("expected no cache eviction on CancelCascadeInvocation, got %d hits", allHits.Load())
	}
	cb, exists := m3["conv-b"]
	if !exists || len(cb.WaitingSteps) != 0 || !cb.NotFullyIdle || !cb.Killed {
		t.Fatalf("expected conv-b patched in place (NotFullyIdle=true, Killed=true, WaitingSteps empty), got exists=%v %+v", exists, cb)
	}

	// 4. SendUserCascadeMessage patches cached Status = CASCADE_RUN_STATUS_RUNNING.
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "conv-b", Prompt: "go"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	m4, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("cached GetAllCascadeTrajectories after send: %v", err)
	}
	if m4["conv-b"].Status != "CASCADE_RUN_STATUS_RUNNING" || allHits.Load() != 1 {
		t.Fatalf("expected conv-b status RUNNING in cache without RPC, got %+v hits=%d", m4["conv-b"], allHits.Load())
	}

	// 5. GetAllCascadeTrajectoriesFresh bypasses TTL and coalesces concurrent fresh callers.
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := cl.GetAllCascadeTrajectoriesFresh(ctx); err != nil {
				t.Errorf("GetAllCascadeTrajectoriesFresh: %v", err)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(freshGate)
	wg.Wait()
	if allHits.Load() != 2 {
		t.Fatalf("expected 5 concurrent Fresh calls to coalesce into 1 fresh RPC (total 2), got %d", allHits.Load())
	}

	// 6. Adaptive TTL scaling and NECTERE_MAX_LOCAL_ACTIVE transport scaling.
	if got := adaptiveTrajTTL(0); got != 400*time.Millisecond {
		t.Fatalf("expected 400ms at 0 convs, got %v", got)
	}
	if got := adaptiveTrajTTL(40); got != 400*time.Millisecond {
		t.Fatalf("expected 400ms at 40 convs, got %v", got)
	}
	if got := adaptiveTrajTTL(95); got != 950*time.Millisecond {
		t.Fatalf("expected 950ms at 95 convs, got %v", got)
	}
	if got := adaptiveTrajTTL(150); got != 1500*time.Millisecond {
		t.Fatalf("expected 1500ms at 150 convs, got %v", got)
	}
	if got := adaptiveTrajTTL(500); got != 1500*time.Millisecond {
		t.Fatalf("expected 1500ms at 500 convs, got %v", got)
	}

	t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "200")
	scaledCl := New(srv.URL, "csrf")
	tr, _ := scaledCl.httpClient.Transport.(*http.Transport)
	if tr.MaxIdleConnsPerHost != 400 || tr.MaxIdleConns != 800 {
		t.Fatalf("expected scaled transport (800/400) for NECTERE_MAX_LOCAL_ACTIVE=200, got %d/%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
}

func TestWrite429RetryAndClientMessageID(t *testing.T) {
	var startMode atomic.Int32 // 0 = 429 twice then ok; 1 = 503
	var startHits atomic.Int32
	var sendMode atomic.Int32 // 0 = 503 twice then ok; 1 = 429 twice then ok
	var sendHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "StartCascade"):
			n := startHits.Add(1)
			if startMode.Load() == 0 {
				if n <= 2 {
					w.Header().Set("Retry-After", "0.01")
					http.Error(w, "rate limited", http.StatusTooManyRequests)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"cascadeId": "conv-retried"})
				return
			}
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			n := sendHits.Add(1)
			if sendMode.Load() == 0 {
				if n <= 2 {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
			} else {
				if n <= 2 {
					w.Header().Set("Retry-After", "0.01")
					http.Error(w, "rate limited", http.StatusTooManyRequests)
					return
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{})
		case strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{
						"label":        "Model Known Zero",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_Q1"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.0, "resetTime": "2026-12-07T06:00:00Z"},
					},
					{
						"label":        "Model Omitted Quota",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_Q2"},
					},
					{
						"label":        "Model Partial Quota",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_Q3"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.42},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	cl.writeRetryDelays = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}
	ctx := context.Background()

	// 1. StartCascade retries strictly on 429 (2 retries -> succeeds on 3rd attempt).
	cid, err := cl.StartCascade(ctx, StartCascadeParams{RequestedModel: "MODEL_TEST_Q1"})
	if err != nil || cid != "conv-retried" || startHits.Load() != 3 {
		t.Fatalf("expected StartCascade 429 retry to succeed on 3rd attempt, got cid=%q hits=%d err=%v", cid, startHits.Load(), err)
	}

	// 2. StartCascade must NOT retry on 503.
	startMode.Store(1)
	startHits.Store(0)
	if _, err := cl.StartCascade(ctx, StartCascadeParams{RequestedModel: "MODEL_TEST_Q1"}); err == nil || startHits.Load() != 1 {
		t.Fatalf("expected StartCascade NOT to retry on 503 (hits=1), got hits=%d err=%v", startHits.Load(), err)
	}

	// 3. SendUserCascadeMessage WITHOUT ClientMessageID must NOT retry on 503 or 429.
	sendMode.Store(0)
	sendHits.Store(0)
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "c1", Prompt: "hi"}); err == nil || sendHits.Load() != 1 {
		t.Fatalf("expected SendUserCascadeMessage without ClientMessageID not to retry on 503, got hits=%d err=%v", sendHits.Load(), err)
	}
	sendMode.Store(1)
	sendHits.Store(0)
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "c1", Prompt: "hi"}); err == nil || sendHits.Load() != 1 {
		t.Fatalf("expected SendUserCascadeMessage without ClientMessageID not to retry on 429, got hits=%d err=%v", sendHits.Load(), err)
	}

	// 4. SendUserCascadeMessage WITH ClientMessageID retries on both 503 and 429.
	sendMode.Store(0)
	sendHits.Store(0)
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "c1", Prompt: "hi", ClientMessageID: "msg-1"}); err != nil || sendHits.Load() != 3 {
		t.Fatalf("expected SendUserCascadeMessage with ClientMessageID to retry 503 and succeed, got hits=%d err=%v", sendHits.Load(), err)
	}
	sendMode.Store(1)
	sendHits.Store(0)
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "c1", Prompt: "hi", ClientMessageID: "msg-2"}); err != nil || sendHits.Load() != 3 {
		t.Fatalf("expected SendUserCascadeMessage with ClientMessageID to retry 429 and succeed, got hits=%d err=%v", sendHits.Load(), err)
	}

	// 5. Retry-After parsing and clamping <= 10s.
	if got := parseRetryAfter("60"); got != 10*time.Second {
		t.Fatalf("expected Retry-After 60 clamped to 10s, got %v", got)
	}
	if got := parseRetryAfter("2"); got != 2*time.Second {
		t.Fatalf("expected Retry-After 2 parsed as 2s, got %v", got)
	}
	if got := parseRetryAfter("-5"); got != 0 {
		t.Fatalf("expected negative Retry-After parsed as 0, got %v", got)
	}
	if got := parseRetryAfter("1e20"); got != 10*time.Second {
		t.Fatalf("expected huge Retry-After clamped to 10s without overflow, got %v", got)
	}
	if got := parseRetryAfter("NaN"); got != 0 {
		t.Fatalf("expected NaN Retry-After parsed as 0, got %v", got)
	}
	if got := parseRetryAfter("+Inf"); got != 0 {
		t.Fatalf("expected +Inf Retry-After parsed as 0, got %v", got)
	}

	// 6. QuotaKnown decoding: explicit 0.0 => QuotaKnown=true, QuotaPct=0; omitted => QuotaKnown=false.
	models, err := cl.GetModels(ctx)
	if err != nil || len(models) != 3 {
		t.Fatalf("GetModels failed: %+v err=%v", models, err)
	}
	if !models[0].QuotaKnown || models[0].QuotaPct != 0 || models[0].ResetTime == "" {
		t.Fatalf("expected QuotaKnown=true QuotaPct=0 for explicit 0.0, got %+v", models[0])
	}
	if models[1].QuotaKnown || models[1].QuotaPct != 0 {
		t.Fatalf("expected QuotaKnown=false for omitted quotaInfo, got %+v", models[1])
	}
	if !models[2].QuotaKnown || models[2].QuotaPct != 42 {
		t.Fatalf("expected QuotaKnown=true QuotaPct=42, got %+v", models[2])
	}
}

func TestPatchTrajectoryConcurrentWithSingleflightFetch(t *testing.T) {
	var inFlightGate atomic.Pointer[chan struct{}]
	var gateEntered atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetAllCascadeTrajectories"):
			if g := inFlightGate.Load(); g != nil {
				gateEntered.Add(1)
				<-*g
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"trajectorySummaries": map[string]any{
					"conv-1": map[string]any{
						"trajectoryId": "traj-1",
						"status":       "CASCADE_RUN_STATUS_IDLE",
						"stepCount":    5,
						"waitingSteps": []map[string]any{
							{"stepIndex": 1, "step": map[string]any{"type": "CORTEX_STEP_TYPE_RUN_COMMAND"}},
							{"stepIndex": 2, "step": map[string]any{"type": "CORTEX_STEP_TYPE_RUN_COMMAND"}},
						},
					},
					"conv-2": map[string]any{
						"trajectoryId": "traj-2",
						"status":       "CASCADE_RUN_STATUS_IDLE",
						"stepCount":    3,
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"),
			strings.HasSuffix(r.URL.Path, "HandleCascadeUserInteraction"),
			strings.HasSuffix(r.URL.Path, "CancelCascadeInvocation"):
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	cl.trajTTL = time.Millisecond
	ctx := context.Background()

	// 1. Stress concurrent singleflight reads (cached + fresh) against copy-on-write patches under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				var err error
				if (id+j)%2 == 0 {
					_, err = cl.GetAllCascadeTrajectories(ctx)
				} else {
					_, err = cl.GetAllCascadeTrajectoriesFresh(ctx)
				}
				if err != nil {
					t.Errorf("fetch error: %v", err)
					return
				}
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				var err error
				switch (id + j) % 4 {
				case 0:
					err = cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "conv-1", Prompt: "go"})
				case 1:
					err = cl.HandleAskQuestion(ctx, "conv-1", "traj-1", 1, nil)
				case 2:
					err = cl.HandlePermission(ctx, "conv-1", "traj-1", 2, true, "", "")
				case 3:
					err = cl.CancelCascadeInvocation(ctx, "conv-2", true)
				}
				if err != nil {
					t.Errorf("patch RPC error: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	// 2. A stale in-flight fresh fetch started before SendUserCascadeMessage must not overwrite the RUNNING patch.
	cl.trajMu.Lock()
	cl.trajTTL = 400 * time.Millisecond
	cl.trajMu.Unlock()
	if _, err := cl.GetAllCascadeTrajectoriesFresh(ctx); err != nil {
		t.Fatalf("seed fetch: %v", err)
	}
	ch := make(chan struct{})
	inFlightGate.Store(&ch)
	done := make(chan error, 1)
	go func() {
		_, err := cl.GetAllCascadeTrajectoriesFresh(ctx)
		done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for gateEntered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if gateEntered.Load() == 0 {
		t.Fatalf("timed out waiting for in-flight fetch to reach server")
	}
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "conv-2", Prompt: "wake"}); err != nil {
		t.Fatalf("mid-flight SendUserCascadeMessage: %v", err)
	}
	inFlightGate.Store(nil)
	close(ch)
	if err := <-done; err != nil {
		t.Fatalf("in-flight fetch failed: %v", err)
	}
	snap, err := cl.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("cached read after mid-flight patch: %v", err)
	}
	if snap["conv-2"].Status != "CASCADE_RUN_STATUS_RUNNING" {
		t.Fatalf("expected stale in-flight fetch not to overwrite RUNNING patch, got %+v", snap["conv-2"])
	}
}

func TestClient_QuotaKnownDecoding(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{
						"label":        "Model A (Nonzero)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_LITE"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.85, "resetTime": "2026-12-07T08:00:00Z"},
					},
					{
						"label":        "Model B (Explicit Zero)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.0, "resetTime": "2026-12-07T09:00:00Z"},
					},
					{
						"label":        "Model C (QuotaInfo Omitted)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO_MAX"},
					},
					{
						"label":        "Model D (Proto3 Omitted Zero With ResetTime)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH"},
						"quotaInfo":    map[string]any{"resetTime": "2026-12-07T10:00:00Z"},
					},
					{
						"label":        "Model E (Empty QuotaInfo)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_EMPTY"},
						"quotaInfo":    map[string]any{},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cl := New(srv.URL, "test-csrf")
	ctx := context.Background()

	models, err := cl.GetModels(ctx)
	if err != nil || len(models) != 5 {
		t.Fatalf("GetModels got len=%d err=%v", len(models), err)
	}
	if !models[0].QuotaKnown || models[0].QuotaPct != 85 || models[0].ResetTime != "2026-12-07T08:00:00Z" {
		t.Fatalf("Model A nonzero mismatch: %+v", models[0])
	}
	if !models[1].QuotaKnown || models[1].QuotaPct != 0 || models[1].ResetTime != "2026-12-07T09:00:00Z" {
		t.Fatalf("Model B explicit 0.0 mismatch: %+v", models[1])
	}
	if models[2].QuotaKnown || models[2].QuotaPct != 0 || models[2].ResetTime != "" {
		t.Fatalf("Model C omitted quotaInfo mismatch: %+v", models[2])
	}
	if !models[3].QuotaKnown || models[3].QuotaPct != 0 || models[3].ResetTime != "2026-12-07T10:00:00Z" {
		t.Fatalf("Model D proto3-omitted 0.0 with resetTime mismatch: %+v", models[3])
	}
	if models[4].QuotaKnown || models[4].QuotaPct != 0 || models[4].ResetTime != "" {
		t.Fatalf("Model E empty quotaInfo mismatch: %+v", models[4])
	}
}

func TestClient_IsRateLimitErrAnd429HookInvalidatesModelsCache(t *testing.T) {
	if IsRateLimitErr(nil) {
		t.Fatalf("expected IsRateLimitErr(nil) == false")
	}
	if IsRateLimitErr(errors.New("plain err")) {
		t.Fatalf("expected IsRateLimitErr(plain) == false")
	}
	if IsRateLimitErr(&rpcStatusError{path: "/x", status: http.StatusServiceUnavailable}) {
		t.Fatalf("expected IsRateLimitErr(503) == false")
	}
	err429 := &rpcStatusError{path: "/x", status: http.StatusTooManyRequests, body: "rate limited"}
	if !IsRateLimitErr(err429) {
		t.Fatalf("expected IsRateLimitErr(429) == true")
	}
	if !IsRateLimitErr(fmt.Errorf("wrapped: %w", err429)) {
		t.Fatalf("expected IsRateLimitErr(wrapped 429) == true")
	}

	var modelHits atomic.Int32
	var startHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData"):
			modelHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Flash", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH"}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "StartCascade"):
			if startHits.Add(1) == 1 {
				http.Error(w, "too many requests", http.StatusTooManyRequests)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"cascadeId": "c-ok"})
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			http.Error(w, "too many requests", http.StatusTooManyRequests)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	cl.writeRetryDelays = []time.Duration{time.Millisecond}
	ctx := context.Background()

	// Seed models cache.
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("initial GetModels: %v", err)
	}
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("cached GetModels: %v", err)
	}
	if modelHits.Load() != 1 {
		t.Fatalf("expected 1 GetModels RPC hit while cached, got %d", modelHits.Load())
	}

	// Direct InvalidateModelsCache forces a fresh RPC.
	cl.InvalidateModelsCache()
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("post-invalidate GetModels: %v", err)
	}
	if modelHits.Load() != 2 {
		t.Fatalf("expected 2 GetModels RPC hits after InvalidateModelsCache, got %d", modelHits.Load())
	}

	// Register hook that itself calls Client methods to verify c.mu is not held during callback.
	var hookMu sync.Mutex
	var hookEvents []string
	cl.SetOnRateLimit(func(path string, status int) {
		cl.InvalidateModelsCache()
		hookMu.Lock()
		hookEvents = append(hookEvents, fmt.Sprintf("%s:%d", path, status))
		hookMu.Unlock()
	})

	cid, err := cl.StartCascade(ctx, StartCascadeParams{RequestedModel: "MODEL_TEST_FLASH"})
	if err != nil || cid != "c-ok" {
		t.Fatalf("StartCascade after single 429 failed: cid=%q err=%v", cid, err)
	}
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("GetModels after 429 invalidation: %v", err)
	}
	if modelHits.Load() != 3 {
		t.Fatalf("expected models cache invalidated by 429 (hits=3), got %d", modelHits.Load())
	}

	// SendUserCascadeMessage without ClientMessageID does not retry, yet still fires hook & invalidates cache on 429.
	if err := cl.SendUserCascadeMessage(ctx, SendMessageParams{CascadeID: "c-ok", Prompt: "hi"}); !IsRateLimitErr(err) {
		t.Fatalf("expected 429 err from SendUserCascadeMessage, got %v", err)
	}
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("GetModels after SendUserCascadeMessage 429: %v", err)
	}
	if modelHits.Load() != 4 {
		t.Fatalf("expected models cache invalidated after SendUserCascadeMessage 429 (hits=4), got %d", modelHits.Load())
	}

	hookMu.Lock()
	defer hookMu.Unlock()
	if len(hookEvents) != 2 {
		t.Fatalf("expected 2 rate limit hook events, got %v", hookEvents)
	}
	if !strings.HasSuffix(hookEvents[0], "StartCascade:429") || !strings.HasSuffix(hookEvents[1], "SendUserCascadeMessage:429") {
		t.Fatalf("unexpected rate limit hook events: %v", hookEvents)
	}
}

func TestClient_ModelInfoAdditiveJSONTags(t *testing.T) {
	bare := ModelInfo{Label: "Bare", ModelEnum: "MODEL_TEST_BARE"}
	b1, err := json.Marshal(bare)
	if err != nil {
		t.Fatalf("marshal bare: %v", err)
	}
	s1 := string(b1)
	for _, omitted := range []string{"bucket_id", "quota_unit", "quota_window", "quota_capacity", "quota_group_desc"} {
		if strings.Contains(s1, omitted) {
			t.Fatalf("expected %q omitted when empty/zero, got %s", omitted, s1)
		}
	}

	full := ModelInfo{
		Label:          "Full",
		ModelEnum:      "MODEL_TEST_FULL",
		BucketID:       "bucket-pro-wtu",
		QuotaUnit:      "WTU",
		QuotaWindow:    "20h",
		QuotaCapacity:  50000000,
		QuotaGroupDesc: "Models within this group: Gemini Pro Max",
	}
	b2, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("marshal full: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(b2, &decoded); err != nil {
		t.Fatalf("unmarshal full: %v", err)
	}
	if decoded["bucket_id"] != "bucket-pro-wtu" ||
		decoded["quota_unit"] != "WTU" ||
		decoded["quota_window"] != "20h" ||
		decoded["quota_capacity"] != float64(50000000) ||
		decoded["quota_group_desc"] != "Models within this group: Gemini Pro Max" {
		t.Fatalf("unexpected JSON tags/values: %#v", decoded)
	}
}

func TestClient_GetModelsBucketEnrichment(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					// 1. Joined via GetAvailableModels exact enum (beyondModelInfo.quotaBucketName), even at 100%
					{
						"label":        "Gemini Pro",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_PRO"},
						"quotaInfo":    map[string]any{"remainingFraction": 1.0, "resetTime": "2026-12-08T01:00:00Z"},
					},
					// 2. Joined via RetrieveUserQuotaSummary (reset_ts +-1s, frac +-1e-4) < 1.0 (exhausted 0.0)
					{
						"label":        "Claude Opus (High)",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_OPUS_HIGH"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.0, "resetTime": "2026-12-07T16:55:00Z"},
					},
					// 3. Joined via group.description exact case-insensitive label match at 100% (1 bucketId in group)
					{
						"label":        "Gemini Flash Lite",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_LITE"},
						"quotaInfo":    map[string]any{"remainingFraction": 1.0, "resetTime": "2026-12-08T02:24:00Z"},
					},
					// 4. Untouched 100% sharing resetTime with Flash Lite, NOT in GetAvailableModels or group.description -> MUST NOT false-join!
					{
						"label":        "Gemini Flash",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_UNJOINED"},
						"quotaInfo":    map[string]any{"remainingFraction": 1.0, "resetTime": "2026-12-08T02:24:00Z"},
					},
					// 5. Ambiguous (two distinct buckets share reset_ts & remainingFraction < 1.0), no label match -> MUST NOT false-join!
					{
						"label":        "Ambiguous Model",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_AMBIGUOUS"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.50, "resetTime": "2026-12-07T20:00:00Z"},
					},
					// 6. Joined via GetAvailableModels modelOrAlias.model + quotaBucketName (and multi-bucket group)
					{
						"label":        "Gemini Flash Next",
						"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_NEXT"},
						"quotaInfo":    map[string]any{"remainingFraction": 0.463, "resetTime": "2026-12-07T12:25:00Z"},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "RetrieveUserQuotaSummary"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"groups": []map[string]any{
					{
						"displayName": "Gemini Pro Models",
						"description": "Models within this group: Gemini Pro Max.",
						"buckets": []map[string]any{
							{
								"bucketId":          "bucket-pro-wtu",
								"remainingFraction": 1.0,
								"resetTime":         "2026-12-08T01:00:00Z",
								"window":            "20h",
								"capacity":          50000000,
							},
						},
					},
					{
						"displayName": "Third-Party Models",
						"description": "Token weighted 3P bucket.",
						"buckets": []map[string]any{
							{
								"bucketId":          "bucket-third-party-wtu",
								"remainingFraction": 0.00005,                  // within 1e-4 of 0.0
								"resetTime":         "2026-12-07T16:55:00.8Z", // within 1s
								"window":            "20h",
								"quotaCapacity":     "100000000",
							},
						},
					},
					{
						"displayName": "Gemini Flash Group",
						"description": "Models within this group: gemini flash lite, Gemini Pro (High).",
						"buckets": []map[string]any{
							{
								"bucketId":          "bucket-flash",
								"remainingFraction": 1.0,
								"resetTime":         "2026-12-08T02:24:00Z",
								"window":            "20h",
								"totalAmount":       20000,
							},
						},
					},
					{
						"displayName": "Shared Ambiguous A & B",
						"description": "Multi-bucket group should not label-match.",
						"buckets": []map[string]any{
							{
								"bucketId":          "ambig-a",
								"remainingFraction": 0.50,
								"resetTime":         "2026-12-07T20:00:00Z",
								"window":            "20h",
							},
							{
								"bucketId":          "ambig-b",
								"remainingFraction": 0.50,
								"resetTime":         "2026-12-07T20:00:00Z",
								"window":            "5h",
							},
						},
					},
					{
						"displayName": "Nil Fraction Bucket",
						"description": "Bucket with omitted remainingFraction.",
						"buckets": []map[string]any{
							{
								"bucketId":  "nil-frac-bucket",
								"resetTime": "2026-12-07T18:00:00Z",
								"window":    "20h",
							},
						},
					},
					{
						"displayName": "Gemini Flash Next Group",
						"description": "Flash Next group.",
						"buckets": []map[string]any{
							{
								"bucketId":          "bucket-flash-next",
								"remainingFraction": 0.463,
								"resetTime":         "2026-12-07T12:25:00Z",
								"window":            "20h",
							},
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "GetAvailableModels"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": map[string]any{
					"pro": map[string]any{
						"modelOrAlias":    map[string]any{"model": "MODEL_TEST_PRO"},
						"beyondModelInfo": map[string]any{"quotaBucketName": "bucket-pro-wtu"},
					},
					"flash-next": map[string]any{
						"modelOrAlias":    map[string]any{"model": "MODEL_TEST_FLASH_NEXT"},
						"quotaBucketName": "bucket-flash-next",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	models, err := cl.GetModels(context.Background())
	if err != nil || len(models) != 6 {
		t.Fatalf("GetModels failed: len=%d err=%v", len(models), err)
	}

	// 1. MODEL_TEST_PRO via GetAvailableModels beyondModelInfo.quotaBucketName
	if models[0].BucketID != "bucket-pro-wtu" || models[0].QuotaUnit != "WTU" || models[0].QuotaWindow != "20h" || models[0].QuotaCapacity != 50000000 {
		t.Fatalf("MODEL_TEST_PRO enrichment mismatch: %+v", models[0])
	}
	// 2. MODEL_TEST_OPUS_HIGH via RetrieveUserQuotaSummary (reset_ts +-1s, remainingFraction +-1e-4 at 0.0)
	if models[1].BucketID != "bucket-third-party-wtu" || models[1].QuotaUnit != "WTU" || models[1].QuotaWindow != "20h" || models[1].QuotaCapacity != 100000000 || models[1].QuotaGroupDesc != "Token weighted 3P bucket." {
		t.Fatalf("MODEL_TEST_OPUS_HIGH enrichment mismatch: %+v", models[1])
	}
	// 3. MODEL_TEST_FLASH_LITE via case-insensitive exact label in group.description at 100%
	if models[2].BucketID != "bucket-flash" || models[2].QuotaUnit != "calls" || models[2].QuotaWindow != "20h" || models[2].QuotaCapacity != 20000 {
		t.Fatalf("MODEL_TEST_FLASH_LITE enrichment mismatch: %+v", models[2])
	}
	// 4. MODEL_TEST_FLASH_UNJOINED ("Gemini Flash") MUST NOT false-join onto "gemini flash lite" or untouched 100% bucket
	if models[3].BucketID != "" || models[3].QuotaUnit != "" {
		t.Fatalf("expected MODEL_TEST_FLASH_UNJOINED untouched 100%% not to false-join, got %+v", models[3])
	}
	// 5. MODEL_TEST_AMBIGUOUS ambiguous reset+frac MUST NOT false-join
	if models[4].BucketID != "" || models[4].QuotaUnit != "" {
		t.Fatalf("expected MODEL_TEST_AMBIGUOUS ambiguous match not to false-join, got %+v", models[4])
	}
	// 6. MODEL_TEST_FLASH_NEXT via GetAvailableModels modelOrAlias.model + quotaBucketName
	if models[5].BucketID != "bucket-flash-next" || models[5].QuotaUnit != "calls" || models[5].QuotaWindow != "20h" {
		t.Fatalf("MODEL_TEST_FLASH_NEXT enrichment mismatch: %+v", models[5])
	}
}

func TestClient_GetModelsEnrichmentFailOpenAndNegativeCache(t *testing.T) {
	var summaryMode atomic.Int32 // 0 = 501, 1 = 500, 2 = hang
	var availMode atomic.Int32   // 0 = 404, 1 = slice ok
	var summaryHits atomic.Int32
	var availHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeModelConfigData"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Flash", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH"}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "RetrieveUserQuotaSummary"):
			summaryHits.Add(1)
			switch summaryMode.Load() {
			case 0:
				http.Error(w, "not implemented", http.StatusNotImplemented)
			case 1:
				http.Error(w, "transient internal error", http.StatusInternalServerError)
			case 2:
				time.Sleep(150 * time.Millisecond)
				_ = json.NewEncoder(w).Encode(map[string]any{"groups": []any{}})
			}
		case strings.HasSuffix(r.URL.Path, "GetAvailableModels"):
			availHits.Add(1)
			if availMode.Load() == 0 {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{
					{
						"modelOrAlias":    map[string]any{"model": "MODEL_TEST_FLASH"},
						"beyondModelInfo": map[string]any{"quotaBucketName": "bucket-flash"},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl := New(srv.URL, "csrf")
	cl.enrichmentTimeout = 40 * time.Millisecond
	ctx := context.Background()

	// 1. 501 + 404 fail open cleanly and populate 10m negative cache per endpoint.
	models, err := cl.GetModels(ctx)
	if err != nil || len(models) != 1 || models[0].BucketID != "" {
		t.Fatalf("expected fail-open GetModels on 501/404, got %+v err=%v", models, err)
	}
	if summaryHits.Load() != 1 || availHits.Load() != 1 {
		t.Fatalf("expected 1 hit each without retries on enrichment, got summary=%d avail=%d", summaryHits.Load(), availHits.Load())
	}

	// Second call after cache invalidation must skip both negatively cached endpoints.
	cl.InvalidateModelsCache()
	if _, err := cl.GetModels(ctx); err != nil {
		t.Fatalf("second GetModels: %v", err)
	}
	if summaryHits.Load() != 1 || availHits.Load() != 1 {
		t.Fatalf("expected 10m negative cache to prevent re-querying 501/404, got summary=%d avail=%d", summaryHits.Load(), availHits.Load())
	}

	// 2. Clear negative cache and test transient 500 (NOT negatively cached) + slice GetAvailableModels.
	cl.mu.Lock()
	cl.negCache = make(map[string]time.Time)
	cl.mu.Unlock()
	summaryMode.Store(1)
	availMode.Store(1)
	cl.InvalidateModelsCache()
	models, err = cl.GetModels(ctx)
	if err != nil || len(models) != 1 || models[0].BucketID != "bucket-flash" || models[0].QuotaUnit != "calls" {
		t.Fatalf("expected slice GetAvailableModels to enrich despite 500 on summary, got %+v err=%v", models, err)
	}
	if summaryHits.Load() != 2 {
		t.Fatalf("expected summary hit=2, got %d", summaryHits.Load())
	}

	// 500 was NOT negatively cached, so next invalidation retries summary (which now times out at 40ms fail-open).
	summaryMode.Store(2)
	cl.InvalidateModelsCache()
	start := time.Now()
	models, err = cl.GetModels(ctx)
	elapsed := time.Since(start)
	if err != nil || len(models) != 1 || models[0].BucketID != "bucket-flash" {
		t.Fatalf("expected fail-open on slow summary timeout, got %+v err=%v", models, err)
	}
	if summaryHits.Load() != 3 {
		t.Fatalf("expected 500 not to be negatively cached (summaryHits=3), got %d", summaryHits.Load())
	}
	if elapsed >= 140*time.Millisecond {
		t.Fatalf("expected derived enrichment timeout (~40ms) to bound slow enrichment, took %v", elapsed)
	}
}

func newMockLS(t *testing.T, handlers map[string]http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for method, fn := range handlers {
			if strings.HasSuffix(r.URL.Path, method) {
				fn(w, r)
				return
			}
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func rpcJSON(v any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeRPCJSON(w, v)
	}
}

func writeRPCJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func decodeRPCBody(r *http.Request) map[string]any {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	return body
}

func reqOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func reqTrue(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func TestClient_SessionStructLayoutsPtrData(t *testing.T) {
	var typeContainsPtr func(reflect.Type) bool
	typeContainsPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Ptr, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.String, reflect.Func, reflect.Interface, reflect.Chan:
			return true
		case reflect.Array:
			return rt.Len() > 0 && typeContainsPtr(rt.Elem())
		case reflect.Struct:
			for i := 0; i < rt.NumField(); i++ {
				if typeContainsPtr(rt.Field(i).Type) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	assertScalarsLast := func(name string, v any) {
		t.Helper()
		rt := reflect.TypeOf(v)
		sawScalar := false
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if !typeContainsPtr(f.Type) {
				sawScalar = true
			} else if sawScalar {
				t.Fatalf("%s has pointer-containing field %s (%s) after pure-scalar field (size=%d)", name, f.Name, f.Type, unsafe.Sizeof(v))
			}
		}
	}
	assertScalarsLast("SessionStepSummary", SessionStepSummary{})
	assertScalarsLast("SessionState", SessionState{})

	f, ok := reflect.TypeOf(SessionState{}).FieldByName("ActivePlannerResponse")
	reqTrue(t, ok && f.Type.Kind() == reflect.Bool && !typeContainsPtr(f.Type), "SessionState.ActivePlannerResponse must be a scalar bool, got ok=%v field=%+v", ok, f)
	reqTrue(t, f.Tag.Get("json") == "active_planner_response,omitempty", "unexpected json tag on ActivePlannerResponse: %q", f.Tag.Get("json"))
}

func TestClient_GetCascadeSessionStateClassificationAndUsage(t *testing.T) {
	longReply := "Verified final summary: " + strings.Repeat("x", 260)
	steps := []map[string]any{
		{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
		{"type": "CORTEX_STEP_TYPE_ERROR_MESSAGE", "status": "CORTEX_STEP_STATUS_ERROR", "errorMessage": map[string]any{"error": map[string]any{"userErrorMessage": "old stale error"}}},
		{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_DONE", "viewFile": map[string]any{"absolutePath": "/repo/a.go"}},
		{"type": "CORTEX_STEP_TYPE_GREP_SEARCH", "status": "CORTEX_STEP_STATUS_DONE", "grepSearch": map[string]any{"query": "SessionState"}},
		{"type": "CORTEX_STEP_TYPE_LIST_DIR", "status": "CORTEX_STEP_STATUS_DONE", "listDir": map[string]any{"directoryPath": "/repo"}},
		{"type": "CORTEX_STEP_TYPE_COMMAND_STATUS", "status": "CORTEX_STEP_STATUS_DONE", "commandStatus": map[string]any{"commandId": "cmd-1"}},
		{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_DONE", "writeToFile": map[string]any{"targetFile": "/repo/new.go"}},
		{"type": "CORTEX_STEP_TYPE_REPLACE_FILE_CONTENT", "status": "CORTEX_STEP_STATUS_DONE", "replaceFileContent": map[string]any{"targetFile": "/repo/a.go"}},
		{"type": "CORTEX_STEP_TYPE_RUN_COMMAND", "status": "CORTEX_STEP_STATUS_ERROR", "runCommand": map[string]any{"commandLine": "go test ./...", "stderr": "compile failed"}},
		{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_DONE", "mcpTool": map[string]any{"serverName": "mcp-nectere", "toolName": "call_mcp_tool", "argumentsJson": `{"ToolName":"nex_blackboard_put","Arguments":{"kind":"contract","domain":"taper"}}`}},
		{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_WAITING", "mcpTool": map[string]any{"serverName": "mcp-nectere", "toolName": "nex_work_report"}},
		{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "draft", "modifiedResponse": longReply}},
	}
	srv := newMockLS(t, map[string]http.HandlerFunc{
		"GetCascadeTrajectory": rpcJSON(map[string]any{
			"status":        "CASCADE_RUN_STATUS_IDLE",
			"numTotalSteps": len(steps),
			"trajectory":    map[string]any{"trajectoryId": "traj-ss-1", "steps": steps},
		}),
		"GetCascadeTrajectoryGeneratorMetadata": func(w http.ResponseWriter, r *http.Request) {
			switch int(decodeRPCBody(r)["generator_metadata_offset"].(float64)) {
			case 0:
				writeRPCJSON(w, map[string]any{"generatorMetadata": []map[string]any{
					{"chatModel": map[string]any{"usage": map[string]any{"inputTokens": "1000", "cacheReadTokens": "600", "outputTokens": "200", "thinkingOutputTokens": "50"}}},
				}})
			default:
				writeRPCJSON(w, map[string]any{"generatorMetadata": []map[string]any{}})
			}
		},
	})

	st, err := New(srv.URL, "csrf").GetCascadeSessionState(context.Background(), "conv-ss-1")
	reqOK(t, err)
	reqTrue(t, st.CascadeID == "conv-ss-1" && st.TrajectoryID == "traj-ss-1" && st.Status == "CASCADE_RUN_STATUS_IDLE", "header mismatch: %+v", st)
	reqTrue(t, st.StepCount == 12 && st.UserTurns == 1 && st.PlannerResponses == 1, "turns/steps mismatch: %+v", st)
	reqTrue(t, st.ReadSteps == 4 && st.EditSteps == 2 && st.CommandSteps == 1 && st.MCPSteps == 2, "tool step counts mismatch: %+v", st)
	reqTrue(t, st.ErrorSteps == 2 && st.RecentErrors == 1 && st.LastError == "compile failed", "error counts mismatch: %+v", st)
	reqTrue(t, st.WaitingStepCount == 1 && !st.ActiveMutatingTool && !st.ActivePlannerResponse && st.ReportingWork && st.ContractToolCalled, "flags mismatch: %+v", st)
	reqTrue(t, len(st.LastReplyExcerpt) <= maxSessionReplyExcerpt && strings.HasPrefix(st.LastReplyExcerpt, "Verified final summary: ") && strings.HasSuffix(st.LastReplyExcerpt, "..."), "LastReplyExcerpt mismatch: %q", st.LastReplyExcerpt)
	reqTrue(t, len(st.RecentSteps) == maxSessionRecentSteps && st.RecentSteps[0].StepIndex == 4 && st.RecentSteps[len(st.RecentSteps)-1].StepIndex == 11, "RecentSteps tail mismatch: %+v", st.RecentSteps)
	reqTrue(t, st.RecentSteps[5].ToolName == "nex_blackboard_put" && st.RecentSteps[5].Mutating && st.RecentSteps[6].ToolName == "nex_work_report", "MCP step extraction mismatch: %+v", st.RecentSteps)
	reqTrue(t, st.Usage != nil && st.Usage.ModelCalls == 1 && st.Usage.InputTokens == 1000 && st.Usage.OutputTokens == 200 && st.Usage.ThinkingTokens == 50 && st.Usage.CacheReadTokens == 600, "Usage mismatch: %+v", st.Usage)
}

func TestClient_GetCascadeSessionStateActiveMutatingToolAndProseSafety(t *testing.T) {
	cases := []struct {
		name               string
		steps              []map[string]any
		wantActiveMutating bool
		wantReporting      bool
		wantContract       bool
		wantWaiting        int
	}{
		{
			name: "edit_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING", "writeToFile": map[string]any{"targetFile": "a.go"}},
			},
			wantActiveMutating: true,
		},
		{
			name: "edit_pending",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MULTI_REPLACE_FILE_CONTENT", "status": "CORTEX_STEP_STATUS_PENDING"},
			},
			wantActiveMutating: true,
		},
		{
			name: "command_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_RUN_COMMAND", "status": "CORTEX_STEP_STATUS_RUNNING", "runCommand": map[string]any{"commandLine": "go test ./..."}},
			},
			wantActiveMutating: true,
		},
		{
			name: "mcp_reporting_work_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "nex_work_report"}},
			},
			wantActiveMutating: true,
			wantReporting:      true,
		},
		{
			name: "mcp_contract_put_pending",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_PENDING", "mcpTool": map[string]any{"toolName": "mcp-nectere/nex_blackboard_put"}},
			},
			wantActiveMutating: true,
			wantContract:       true,
		},
		{
			name: "mcp_workspace_claim_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "nex_workspace", "argumentsJson": `{"action":"claim"}`}},
			},
			wantActiveMutating: true,
		},
		{
			name: "mcp_workspace_status_running_readonly",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "nex_workspace", "argumentsJson": `{"action":"status"}`}},
			},
			wantActiveMutating: false,
		},
		{
			name: "mcp_readonly_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "nex_swarm_status"}},
			},
			wantActiveMutating: false,
		},
		{
			name: "mcp_readonly_get_output_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "get_output"}},
			},
			wantActiveMutating: false,
		},
		{
			name: "read_step_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
			},
			wantActiveMutating: false,
		},
		{
			name: "waiting_command_not_active_mutating",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_RUN_COMMAND", "status": "CORTEX_STEP_STATUS_WAITING"},
			},
			wantActiveMutating: false,
			wantWaiting:        1,
		},
		{
			name: "stale_running_edit_superseded_by_done_planner",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "I will call nex_work_report and nex_blackboard_put soon."}},
			},
			wantActiveMutating: false,
			wantReporting:      false,
			wantContract:       false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockLS(t, map[string]http.HandlerFunc{
				"GetCascadeTrajectory": rpcJSON(map[string]any{
					"status":        "CASCADE_RUN_STATUS_RUNNING",
					"numTotalSteps": len(tc.steps),
					"trajectory":    map[string]any{"trajectoryId": "traj-case", "steps": tc.steps},
				}),
				"GetCascadeTrajectoryGeneratorMetadata": rpcJSON(map[string]any{"generatorMetadata": []any{}}),
			})
			st, err := New(srv.URL, "csrf").GetCascadeSessionState(context.Background(), "conv-case")
			reqOK(t, err)
			reqTrue(t, st.ActiveMutatingTool == tc.wantActiveMutating && st.ReportingWork == tc.wantReporting && st.ContractToolCalled == tc.wantContract && st.WaitingStepCount == tc.wantWaiting,
				"got active=%v reporting=%v contract=%v waiting=%d; want active=%v reporting=%v contract=%v waiting=%d",
				st.ActiveMutatingTool, st.ReportingWork, st.ContractToolCalled, st.WaitingStepCount,
				tc.wantActiveMutating, tc.wantReporting, tc.wantContract, tc.wantWaiting)
		})
	}
}

func TestClient_GetCascadeSessionStateErrorsAndUsageFailOpen(t *testing.T) {
	srv := newMockLS(t, map[string]http.HandlerFunc{
		"GetCascadeTrajectory": rpcJSON(map[string]any{
			"status":        "CASCADE_RUN_STATUS_IDLE",
			"numTotalSteps": 1,
			"trajectory": map[string]any{
				"trajectoryId": "traj-failopen",
				"steps": []map[string]any{
					{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "ok without usage"}},
				},
			},
		}),
		// Intentionally omit GetCascadeTrajectoryGeneratorMetadata (404) to verify fail-open usage.
	})
	cl := New(srv.URL, "csrf")
	st, err := cl.GetCascadeSessionState(context.Background(), "conv-ok")
	reqTrue(t, err == nil && st.LastReplyExcerpt == "ok without usage" && st.Usage == nil, "fail-open mismatch: %+v err=%v", st, err)

	_, err = cl.GetCascadeSessionState(context.Background(), "  ")
	reqTrue(t, err != nil, "expected error for empty cascadeID")
	_, err = (*Client)(nil).GetCascadeSessionState(context.Background(), "conv-ok")
	reqTrue(t, err != nil, "expected error for nil Client")

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = cl.GetCascadeSessionState(cctx, "conv-ok")
	reqTrue(t, errors.Is(err, context.Canceled), "expected context.Canceled, got %v", err)

	errSrv := newMockLS(t, map[string]http.HandlerFunc{
		"GetCascadeTrajectory": func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "not found", http.StatusNotFound)
		},
	})
	_, err = New(errSrv.URL, "csrf").GetCascadeSessionState(context.Background(), "conv-missing")
	reqTrue(t, err != nil, "expected error when GetCascadeTrajectory fails")
}
