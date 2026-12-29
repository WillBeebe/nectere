package server

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestPrefs_EndpointsAuthValidationAndPersistence(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "prefs-secret-token"; c.LS = nil })
	ts := mustLiveServer(t, h.Handler)

	for _, tc := range []struct {
		method string
		body   any
	}{
		{http.MethodGet, nil},
		{http.MethodPost, `{"model_icon_pack":"physics"}`},
	} {
		if code, _, _ := h.doLive(t, ts.URL, tc.method, "/api/prefs", tc.body, ""); code != http.StatusUnauthorized {
			t.Fatalf("unauth %s /api/prefs status = %d, want 401", tc.method, code)
		}
	}

	var got mcp.UIPrefs
	code, hdr, raw := h.doLive(t, ts.URL, http.MethodGet, "/api/prefs", nil)
	if code != http.StatusOK || hdr.Get("Cache-Control") != "no-store" || hdr.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("GET /api/prefs status=%d hdr=%+v body=%s", code, hdr, raw)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/prefs", nil, &got); code != http.StatusOK || got.ModelIconPack != mcp.DefaultModelIconPack || got.GraphStatePools != mcp.DefaultGraphStatePools || got.PlasmaBrightness != mcp.DefaultPlasmaBrightness {
		t.Fatalf("default GET /api/prefs = %+v (code=%d)", got, code)
	}

	for _, bad := range []string{`{"model_icon_pack":"retro-bogus"}`, `{"plasma_brightness":10}`, `{"plasma_brightness":250}`, `{bad-json`} {
		if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", bad); code != http.StatusBadRequest {
			t.Fatalf("POST %s got %d (%s), want 400", bad, code, body)
		}
	}
	prefsFile := filepath.Join(h.DataDir, "ui_prefs.json")
	if _, err := os.Stat(prefsFile); !os.IsNotExist(err) {
		t.Fatalf("ui_prefs.json should not exist after rejected POST, stat err=%v", err)
	}

	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"model_icon_pack":"physics","plasma_brightness":160}`, &got); code != http.StatusOK || got.ModelIconPack != mcp.ModelIconPackPhysics || got.PlasmaBrightness != 160 {
		t.Fatalf("POST physics+brightness failed: status=%d got=%+v", code, got)
	}
	if info, err := os.Stat(prefsFile); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("ui_prefs.json stat err=%v mode=%v, want 0600", err, info)
	}

	srv2 := New(Config{DataDir: h.DataDir, Token: h.Token})
	defer srv2.Close()
	req2 := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
	req2.Header.Set("Authorization", "Bearer "+h.Token)
	rec2 := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rec2, req2)
	var got2 mcp.UIPrefs
	if rec2.Code != http.StatusOK || json.Unmarshal(rec2.Body.Bytes(), &got2) != nil || got2.ModelIconPack != mcp.ModelIconPackPhysics || got2.PlasmaBrightness != 160 {
		t.Fatalf("fresh server GET /api/prefs status=%d got=%+v body=%s", rec2.Code, got2, rec2.Body.String())
	}

	for _, tc := range []struct{ body, want string }{
		{`{}`, mcp.ModelIconPackPhysics},
		{`{"model_icon_pack":" TEXT "}`, mcp.ModelIconPackText},
	} {
		if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", tc.body, &got); code != http.StatusOK || got.ModelIconPack != tc.want {
			t.Fatalf("POST %s: code=%d got=%+v want=%q", tc.body, code, got, tc.want)
		}
	}
}

func TestPrefs_InMemoryAndEnvFallbackWhenDataDirEmpty(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "physics")
	h := newServerTestHarness(t, false, func(c *Config) { c.DataDir = ""; c.Token = "mem-tok"; c.LS = nil })

	var got mcp.UIPrefs
	if code := h.recJSON(t, http.MethodGet, "/api/prefs", nil, &got); code != http.StatusOK || got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("initial GET /api/prefs status=%d got=%+v", code, got)
	}
	if rec := h.doRec(http.MethodPost, "/api/prefs", `{"model_icon_pack":"text"}`); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/prefs status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := h.doRec(http.MethodPost, "/api/prefs", `{"model_icon_pack":"invalid"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid POST status=%d, want 400", rec.Code)
	}
	if h.recJSON(t, http.MethodGet, "/api/prefs", nil, &got); got.ModelIconPack != mcp.ModelIconPackText {
		t.Fatalf("GET /api/prefs after invalid POST = %+v, want text", got)
	}
}

func TestPrefs_ServerNewWiresMCPDataDir(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	exec := &mcp.Executor{LS: &tkStubLS{}}
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "wire-tok"; c.MCP = exec })
	exec.Token = h.Token

	if exec.DataDir != h.DataDir {
		t.Fatalf("server.New did not copy DataDir onto MCP executor: got %q, want %q", exec.DataDir, h.DataDir)
	}
	customDir := filepath.Join(t.TempDir(), "custom-mcp")
	execExplicit := &mcp.Executor{DataDir: customDir}
	srvExplicit := New(Config{DataDir: h.DataDir, Token: h.Token, MCP: execExplicit})
	defer srvExplicit.Close()
	if execExplicit.DataDir != customDir {
		t.Fatalf("server.New overwrote explicit MCP.DataDir: got %q, want %q", execExplicit.DataDir, customDir)
	}

	if rec := h.doRec(http.MethodPost, "/api/prefs", `{"model_icon_pack":"physics"}`); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/prefs status=%d body=%s", rec.Code, rec.Body.String())
	}
	execSigned := func(step int, tool string, args map[string]any) mcp.CallResult {
		args[mcp.CallerConvField], args[mcp.CallerStepField] = "conv-wire-coord", step
		args[mcp.CallerSigField] = mcp.SignCaller(h.Token, "conv-wire-coord", step, tool)
		res := exec.Execute(t.Context(), tool, args)
		if res.IsError {
			t.Fatalf("%s failed: %+v", tool, res)
		}
		return res
	}
	execSigned(1, "nex_swarm_init", map[string]any{"title": "Wired Prefs", "goal_purpose": "Verify MCP DataDir wiring"})
	stRes := execSigned(2, "nex_swarm_status", map[string]any{})
	stMap, ok := stRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("StructuredContent type = %T, want map[string]any", stRes.StructuredContent)
	}
	if prefs, ok := stMap["ui_prefs"].(mcp.UIPrefs); !ok || prefs.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("wired nex_swarm_status ui_prefs = %#v, want physics", stMap["ui_prefs"])
	}
}

func openSSEStreamQuery(t *testing.T, client *http.Client, baseURL, token, rawQuery string, timeout time.Duration) *sseTestClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/events"+rawQuery, nil)
	if err != nil {
		cancel()
		t.Fatalf("new sse request %s: %v", rawQuery, err)
	}
	req.Header.Set("X-Sidecar-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("GET /api/events%s: %v", rawQuery, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		t.Fatalf("GET /api/events%s status=%d", rawQuery, resp.StatusCode)
	}
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected : connected on %s, got %q err=%v", rawQuery, line, err)
	}
	if _, err := br.ReadString('\n'); err != nil {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected blank line after connected on %s, err=%v", rawQuery, err)
	}
	return &sseTestClient{resp: resp, br: br, cancel: cancel}
}

func readSSEEventWithin(t *testing.T, sub *sseTestClient, label string, timeout time.Duration) (string, string) {
	t.Helper()
	type sseRes struct {
		ev, data string
		err      error
	}
	ch := make(chan sseRes, 1)
	go func() {
		ev, data, err := readSSEEvent(t, sub.br)
		ch <- sseRes{ev: ev, data: data, err: err}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("%s readSSEEvent failed: %v", label, res.err)
		}
		return res.ev, res.data
	case <-time.After(timeout):
		sub.close()
		t.Fatalf("%s timed out after %v waiting for SSE event", label, timeout)
		return "", ""
	}
}

func callSignedMCPHTTP(t *testing.T, h *serverTestHarness, baseURL, convID string, step int, tool string, args map[string]any) mcp.CallResult {
	t.Helper()
	cp := make(map[string]any, len(args)+3)
	for k, v := range args {
		cp[k] = v
	}
	cp[mcp.CallerConvField] = convID
	cp[mcp.CallerStepField] = step
	cp[mcp.CallerSigField] = mcp.SignCaller(h.Token, convID, step, tool)
	var res mcp.CallResult
	code := h.liveJSON(t, baseURL, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      tool,
		"arguments": cp,
	}, &res)
	if code != http.StatusOK {
		t.Fatalf("POST /api/mcp/call (%s) status=%d", tool, code)
	}
	return res
}

func TestPrefs_LiveSSEBroadcastAndMCPSetUIPrefs(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	t.Setenv(mcp.EnvGraphOrientation, "")
	t.Setenv(mcp.EnvProgressStyle, "")
	t.Setenv(mcp.EnvMeshPlacementPolicy, "")
	t.Setenv(mcp.EnvGraphBgTexture, "")
	t.Setenv(mcp.EnvUIScale, "")

	const tok = "prefs-sse-tok"
	exec := &mcp.Executor{LS: &tkStubLS{}}
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = tok; c.MCP = exec })
	h.Srv.events.mu.Lock()
	h.Srv.events.coalesce = 2 * time.Second
	h.Srv.events.ping = 30 * time.Second
	h.Srv.events.mu.Unlock()
	ts := mustLiveServer(t, h.Handler)

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Prefs SSE Swarm",
		GoalPurpose:       "Verify global prefs SSE broadcast",
		CoordinatorConvID: "conv-prefs-coord",
	})

	subAll := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "", 5*time.Second)
	defer subAll.close()
	subFiltered := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id=sw-unrelated&ws=/tmp/other&include_new=1", 5*time.Second)
	defer subFiltered.close()

	// 1. POST /api/prefs broadcasts event="prefs" globally (bypassing swarm_id/ws filters) and immediately.
	if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", map[string]any{
		"model_icon_pack":       "physics",
		"graph_orientation":     "LR",
		"progress_style":        "studio",
		"mesh_placement_policy": "prefer_mesh",
		"graph_bg_texture":      "circuit",
		"plasma_brightness":     145,
		"ui_scale":              "125%",
	}); code != http.StatusOK {
		t.Fatalf("POST /api/prefs status=%d body=%s", code, body)
	}
	for label, sub := range map[string]*sseTestClient{"subAll": subAll, "subFiltered": subFiltered} {
		ev, data := readSSEEventWithin(t, sub, label+"/save", 500*time.Millisecond)
		if ev != "prefs" {
			t.Fatalf("%s event=%q, want prefs (data=%s)", label, ev, data)
		}
		var got mcp.UIPrefs
		if err := json.Unmarshal([]byte(data), &got); err != nil {
			t.Fatalf("%s unmarshal prefs: %v (data=%s)", label, err, data)
		}
		if got.ModelIconPack != mcp.ModelIconPackPhysics || got.GraphOrientation != mcp.GraphOrientationLR ||
			got.ProgressStyle != mcp.ProgressStyleStudio || got.MeshPlacementPolicy != mcp.MeshPlacementPreferMesh ||
			got.GraphBgTexture != mcp.GraphBgTextureCircuit || got.PlasmaBrightness != 145 || got.UIScale != mcp.UIScale125 {
			t.Fatalf("%s unexpected prefs payload: %+v", label, got)
		}
	}

	// 2. Rejected POST /api/prefs and failed set_ui_prefs must NOT publish SSE prefs events.
	for _, bad := range []string{`{"model_icon_pack":"bogus"}`, `{"graph_bg_texture":"bogus"}`, `{"ui_scale":"200"}`} {
		if code, _, _ := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", bad); code != http.StatusBadRequest {
			t.Fatalf("invalid POST /api/prefs %s status=%d, want 400", bad, code)
		}
	}
	errMCP := callSignedMCPHTTP(t, h, ts.URL, "conv-prefs-coord", 1, "nex_swarm_status", map[string]any{
		"swarm_id":     snap.SwarmID,
		"set_ui_prefs": map[string]any{"model_icon_pack": "invalid_pack"},
	})
	if !errMCP.IsError {
		t.Fatalf("expected invalid set_ui_prefs MCP call to fail, got %+v", errMCP)
	}
	errScaleMCP := callSignedMCPHTTP(t, h, ts.URL, "conv-prefs-coord", 2, "nex_swarm_status", map[string]any{
		"swarm_id":     snap.SwarmID,
		"set_ui_prefs": map[string]any{"ui_scale": "invalid-scale"},
	})
	if !errScaleMCP.IsError {
		t.Fatalf("expected invalid set_ui_prefs.ui_scale MCP call to fail, got %+v", errScaleMCP)
	}
	errTexMCP := callSignedMCPHTTP(t, h, ts.URL, "conv-prefs-coord", 3, "nex_swarm_status", map[string]any{
		"swarm_id":     snap.SwarmID,
		"set_ui_prefs": map[string]any{"graph_bg_texture": "invalid_texture"},
	})
	if !errTexMCP.IsError {
		t.Fatalf("expected invalid set_ui_prefs.graph_bg_texture MCP call to fail, got %+v", errTexMCP)
	}

	// 3. Successful MCP call with set_ui_prefs publishes updated event="prefs" globally (no skipped failure event).
	okMCP := callSignedMCPHTTP(t, h, ts.URL, "conv-prefs-coord", 4, "nex_swarm_status", map[string]any{
		"swarm_id":     snap.SwarmID,
		"set_ui_prefs": map[string]any{"model_icon_pack": "text", "progress_style": "equalizer", "graph_bg_texture": "matrix", "ui_scale": "150%"},
	})
	if okMCP.IsError {
		t.Fatalf("valid set_ui_prefs MCP call failed: %+v", okMCP)
	}
	for label, sub := range map[string]*sseTestClient{"subAll": subAll, "subFiltered": subFiltered} {
		ev, data := readSSEEventWithin(t, sub, label+"/mcp", 500*time.Millisecond)
		if ev != "prefs" {
			t.Fatalf("%s event=%q, want prefs (data=%s)", label, ev, data)
		}
		var got mcp.UIPrefs
		if err := json.Unmarshal([]byte(data), &got); err != nil {
			t.Fatalf("%s unmarshal mcp prefs: %v", label, err)
		}
		if got.ModelIconPack != mcp.ModelIconPackText || got.ProgressStyle != mcp.ProgressStyleEqualizer || got.GraphBgTexture != mcp.GraphBgTextureKatakana || got.UIScale != mcp.UIScale150 {
			t.Fatalf("%s unexpected mcp prefs payload: %+v", label, got)
		}
	}

	// 4. In-memory POST /api/prefs (DataDir="") also broadcasts event="prefs" with normalized ui_scale and graph_bg_texture.
	hMem := newServerTestHarness(t, false, func(c *Config) { c.DataDir = ""; c.Token = "mem-sse-tok"; c.LS = nil })
	hMem.Srv.events.mu.Lock()
	hMem.Srv.events.coalesce = 2 * time.Second
	hMem.Srv.events.ping = 30 * time.Second
	hMem.Srv.events.mu.Unlock()
	tsMem := mustLiveServer(t, hMem.Handler)
	subMem := openSSEStreamQuery(t, tsMem.Client(), tsMem.URL, "mem-sse-tok", "?swarm_id=sw-only", 5*time.Second)
	defer subMem.close()
	if code, _, body := hMem.doLive(t, tsMem.URL, http.MethodPost, "/api/prefs", `{"model_icon_pack":"physics","graph_bg_texture":"dots","ui_scale":"125%"}`); code != http.StatusOK {
		t.Fatalf("in-memory POST /api/prefs status=%d body=%s", code, body)
	}
	ev, data := readSSEEventWithin(t, subMem, "subMem", 500*time.Millisecond)
	var memGot mcp.UIPrefs
	if ev != "prefs" || json.Unmarshal([]byte(data), &memGot) != nil || memGot.ModelIconPack != mcp.ModelIconPackPhysics || memGot.GraphBgTexture != mcp.GraphBgTextureHalftone || memGot.UIScale != mcp.UIScale125 {
		t.Fatalf("in-memory prefs SSE mismatch: ev=%q data=%s", ev, data)
	}
}

func TestSSE_PublishBlackboardImmediateAndFiltered(t *testing.T) {
	const tok = "bb-sse-tok"
	exec := &mcp.Executor{LS: &tkStubLS{}}
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = tok; c.MCP = exec })
	// Keep coalesce large to prove PublishBlackboard bypasses coalescing and delivers immediately.
	h.Srv.events.mu.Lock()
	h.Srv.events.coalesce = 2 * time.Second
	h.Srv.events.ping = 30 * time.Second
	h.Srv.events.mu.Unlock()
	ts := mustLiveServer(t, h.Handler)

	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "BB SSE One",
		GoalPurpose:       "Verify blackboard SSE",
		CoordinatorConvID: "conv-bb-1",
	})
	s2 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "BB SSE Two",
		GoalPurpose:       "Verify blackboard SSE isolation",
		CoordinatorConvID: "conv-bb-2",
	})

	subAll := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "", 5*time.Second)
	defer subAll.close()
	subS1 := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id="+s1.SwarmID+"&ws=/tmp/ws-alpha&include_new=1", 5*time.Second)
	defer subS1.close()
	subS2 := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id="+s2.SwarmID, 5*time.Second)
	defer subS2.close()

	type bbEventPayload struct {
		SwarmID         string                `json:"swarm_id"`
		BlackboardCount int                   `json:"blackboard_count"`
		Entry           swarm.BlackboardEntry `json:"entry"`
	}

	// 1. Successful nex_blackboard_put on s1 delivers immediate blackboard event to subAll and subS1.
	put1 := callSignedMCPHTTP(t, h, ts.URL, "conv-bb-1", 1, "nex_blackboard_put", map[string]any{
		"swarm_id": s1.SwarmID,
		"kind":     "contract",
		"domain":   "sse",
		"title":    "Typed SSE contract",
		"body":     "Exact payload schema",
	})
	if put1.IsError {
		t.Fatalf("nex_blackboard_put #1 failed: %+v", put1)
	}
	for label, sub := range map[string]*sseTestClient{"subAll": subAll, "subS1": subS1} {
		ev, data := readSSEEventWithin(t, sub, label+"/bb1", 500*time.Millisecond)
		var got bbEventPayload
		if ev != "blackboard" || json.Unmarshal([]byte(data), &got) != nil {
			t.Fatalf("%s bb1 decode failed: ev=%q data=%s", label, ev, data)
		}
		if got.SwarmID != s1.SwarmID || got.BlackboardCount != 1 || got.Entry.Title != "Typed SSE contract" || got.Entry.Kind != "contract" {
			t.Fatalf("%s bb1 payload mismatch: %+v", label, got)
		}
	}

	// 2. Failed nex_blackboard_put (empty title) must NOT emit any event.
	badPut := callSignedMCPHTTP(t, h, ts.URL, "conv-bb-1", 2, "nex_blackboard_put", map[string]any{
		"swarm_id": s1.SwarmID,
		"kind":     "contract",
		"domain":   "sse",
		"title":    "",
		"body":     "missing title",
	})
	if !badPut.IsError {
		t.Fatalf("expected invalid nex_blackboard_put to fail, got %+v", badPut)
	}

	// 3. Rapid consecutive PublishBlackboard calls on same swarm must both arrive in order without clobbering.
	h.Srv.events.PublishBlackboard(s1.SwarmID, 2, map[string]any{"id": "rapid-1", "title": "First"})
	h.Srv.events.PublishBlackboard(s1.SwarmID, 3, map[string]any{"id": "rapid-2", "title": "Second"})
	for _, want := range []struct {
		count int
		id    string
	}{
		{2, "rapid-1"},
		{3, "rapid-2"},
	} {
		for label, sub := range map[string]*sseTestClient{"subAll": subAll, "subS1": subS1} {
			ev, data := readSSEEventWithin(t, sub, label+"/"+want.id, 500*time.Millisecond)
			var got bbEventPayload
			if ev != "blackboard" || json.Unmarshal([]byte(data), &got) != nil {
				t.Fatalf("%s %s decode failed: ev=%q data=%s", label, want.id, ev, data)
			}
			if got.SwarmID != s1.SwarmID || got.BlackboardCount != want.count || got.Entry.ID != want.id {
				t.Fatalf("%s %s mismatch: %+v", label, want.id, got)
			}
		}
	}

	// 4. Put on s2: subS2's VERY FIRST event must be s2's entry (proving s1 events never leaked to subS2).
	put2 := callSignedMCPHTTP(t, h, ts.URL, "conv-bb-2", 1, "nex_blackboard_put", map[string]any{
		"swarm_id": s2.SwarmID,
		"kind":     "finding",
		"domain":   "sse",
		"title":    "Swarm 2 finding",
		"body":     "Isolated to s2",
	})
	if put2.IsError {
		t.Fatalf("nex_blackboard_put s2 failed: %+v", put2)
	}
	ev2, data2 := readSSEEventWithin(t, subS2, "subS2", 500*time.Millisecond)
	var got2 bbEventPayload
	if ev2 != "blackboard" || json.Unmarshal([]byte(data2), &got2) != nil {
		t.Fatalf("subS2 decode failed: ev=%q data=%s", ev2, data2)
	}
	if got2.SwarmID != s2.SwarmID || got2.BlackboardCount != 1 || got2.Entry.Title != "Swarm 2 finding" {
		t.Fatalf("subS2 mismatch: %+v", got2)
	}
}

func TestBlackboardCount_ListDetailAndConversationEndpoints(t *testing.T) {
	ctx := context.Background()
	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = &stubLS{}, "bb-cnt-tok" })
	ts := mustLiveServer(t, h.Handler)

	// Active root swarm with 2 blackboard entries.
	sActive := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Active Root", GoalPurpose: "Count test", CoordinatorConvID: "conv-cnt-root",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: sActive.SwarmID, CallerConvID: "conv-cnt-root", Name: "w1", Role: swarm.RoleWorker, Brief: "Child coord",
	})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sActive.SwarmID, CallerConvID: "conv-cnt-root", Name: "t_sub", Purpose: "Child work",
	})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sActive.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_sub",
	})
	srvMust(t, err)
	for i, title := range []string{"Root contract", "Root hazard"} {
		_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
			SwarmID: sActive.SwarmID, CallerConvID: "conv-cnt-root",
			Kind: swarm.BlackboardKindContract, Domain: "api", Title: title, Body: "body " + string(rune('a'+i)),
		})
		srvMust(t, err)
	}

	// Active child swarm with 1 own entry -> QueryBlackboard includes 2 inherited ancestor entries = 3.
	sChild := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Active Child", GoalPurpose: "Child count test", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: sActive.SwarmID, ParentTaskName: "t_sub",
	})
	_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: sChild.SwarmID, CallerConvID: w1.ConversationID,
		Kind: swarm.BlackboardKindFinding, Domain: "sub", Title: "Child finding", Body: "child body",
	})
	srvMust(t, err)

	// Active empty swarm with 0 entries.
	sEmpty := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Active Empty", GoalPurpose: "Zero count test", CoordinatorConvID: "conv-cnt-empty",
	})

	// Archived swarm with 1 entry.
	sArchived := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Archived Swarm", GoalPurpose: "Archived count test", CoordinatorConvID: "conv-cnt-arch",
	})
	_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: sArchived.SwarmID, CallerConvID: "conv-cnt-arch",
		Kind: swarm.BlackboardKindFinding, Domain: "hist", Title: "Archived finding", Body: "arch body",
	})
	srvMust(t, err)
	_, err = h.Swarms.SetSwarmArchived(sArchived.SwarmID, true)
	srvMust(t, err)

	// Completed swarm with 1 entry.
	sDone := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Completed Swarm", GoalPurpose: "Completed count test", CoordinatorConvID: "conv-cnt-done",
	})
	_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: sDone.SwarmID, CallerConvID: "conv-cnt-done",
		Kind: swarm.BlackboardKindFinding, Domain: "hist", Title: "Completed finding", Body: "done body",
	})
	srvMust(t, err)
	_, err = h.Swarms.FinishSwarm(sDone.SwarmID, "conv-cnt-done", swarm.SwarmStatusCompleted)
	srvMust(t, err)

	// 1. GET /api/swarms: active non-archived swarms populate blackboard_count via QueryBlackboard;
	// archived/terminal swarms skip QueryBlackboard (0) while keeping explicit JSON key.
	var listResp struct {
		Swarms []map[string]any `json:"swarms"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms", nil, &listResp)
	wantListCounts := map[string]int{
		sActive.SwarmID:   2,
		sChild.SwarmID:    3,
		sEmpty.SwarmID:    0,
		sArchived.SwarmID: 0,
		sDone.SwarmID:     0,
	}
	seenList := make(map[string]int, len(listResp.Swarms))
	for _, rawItem := range listResp.Swarms {
		id, _ := rawItem["swarm_id"].(string)
		val, hasKey := rawItem["blackboard_count"]
		if !hasKey {
			t.Fatalf("GET /api/swarms summary for %s missing blackboard_count key: %+v", id, rawItem)
		}
		cntFloat, ok := val.(float64)
		if !ok {
			t.Fatalf("GET /api/swarms summary %s blackboard_count type=%T, want JSON number", id, val)
		}
		seenList[id] = int(cntFloat)
	}
	for id, want := range wantListCounts {
		if got, ok := seenList[id]; !ok || got != want {
			t.Fatalf("GET /api/swarms[%s] blackboard_count = %d (present=%v), want %d", id, got, ok, want)
		}
	}

	// 2. GET /api/swarms/{id} and GET /api/conversations/{convId}/swarm compute blackboard_count for ALL swarms.
	cases := []struct {
		id, convID string
		wantCount  int
	}{
		{sActive.SwarmID, "conv-cnt-root", 2},
		{sChild.SwarmID, w1.ConversationID, 3},
		{sEmpty.SwarmID, "conv-cnt-empty", 0},
		{sArchived.SwarmID, "conv-cnt-arch", 1},
		{sDone.SwarmID, "conv-cnt-done", 1},
	}
	for _, tc := range cases {
		var detail map[string]any
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+tc.id, nil, &detail)
		val, hasKey := detail["blackboard_count"]
		if !hasKey {
			t.Fatalf("GET /api/swarms/%s missing blackboard_count", tc.id)
		}
		if cnt, ok := val.(float64); !ok || int(cnt) != tc.wantCount {
			t.Fatalf("GET /api/swarms/%s blackboard_count = %#v, want %d", tc.id, val, tc.wantCount)
		}

		var byConv map[string]any
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/conversations/"+tc.convID+"/swarm", nil, &byConv)
		cVal, cHasKey := byConv["blackboard_count"]
		if !cHasKey {
			t.Fatalf("GET /api/conversations/%s/swarm missing blackboard_count", tc.convID)
		}
		if cnt, ok := cVal.(float64); !ok || int(cnt) != tc.wantCount {
			t.Fatalf("GET /api/conversations/%s/swarm blackboard_count = %#v, want %d", tc.convID, cVal, tc.wantCount)
		}
	}
}

func TestPrefs_GraphBgThemeEndpointPersistenceAndValidation(t *testing.T) {
	t.Setenv(mcp.EnvGraphBgTheme, "")
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "bg-prefs-tok"; c.LS = nil })
	ts := mustLiveServer(t, h.Handler)

	var got mcp.UIPrefs
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/prefs", nil, &got); code != http.StatusOK || got.GraphBgTheme != mcp.DefaultGraphBgTheme {
		t.Fatalf("default GET /api/prefs = %+v (code=%d), want %s", got, code, mcp.DefaultGraphBgTheme)
	}
	if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_bg_theme":"plutonium"}`); code != http.StatusBadRequest {
		t.Fatalf("invalid graph_bg_theme POST status=%d (%s), want 400", code, body)
	}
	bgCases := []struct{ in, want string }{
		{"hydrogen", mcp.GraphBgThemeHydrogen},
		{"NE", mcp.GraphBgThemeNeon},
		{"titanium", mcp.GraphBgThemeTitanium},
		{"ar", mcp.GraphBgThemeArgon},
		{"off", mcp.GraphBgThemeOff},
		{"kr", mcp.GraphBgThemeKrypton},
	}
	if mcp.IsValidGraphBgTheme("helium") {
		bgCases = append(bgCases,
			struct{ in, want string }{"He", "helium"},
			struct{ in, want string }{"helium", "helium"},
		)
	}
	for _, tc := range bgCases {
		if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_bg_theme":"`+tc.in+`"}`, &got); code != http.StatusOK || got.GraphBgTheme != tc.want {
			t.Fatalf("POST graph_bg_theme=%q status=%d got=%+v want=%q", tc.in, code, got, tc.want)
		}
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_bg_theme":"hydrogen"}`, &got); code != http.StatusOK {
		t.Fatalf("POST hydrogen failed: %d", code)
	}
	// Verify disk persistence across a fresh Server instance (Antigravity/AGY ui_prefs.json)
	srv2 := New(Config{DataDir: h.DataDir, Token: h.Token})
	defer srv2.Close()
	req := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
	req.Header.Set("Authorization", "Bearer "+h.Token)
	rec := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rec, req)
	var got2 mcp.UIPrefs
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &got2) != nil || got2.GraphBgTheme != mcp.GraphBgThemeHydrogen {
		t.Fatalf("reloaded GET /api/prefs status=%d got=%+v body=%s", rec.Code, got2, rec.Body.String())
	}
}

func TestPrefs_UIScaleEndpointPersistencePartialAndValidation(t *testing.T) {
	t.Setenv(mcp.EnvUIScale, "")
	t.Setenv(mcp.EnvModelIcons, "")
	t.Setenv(mcp.EnvGraphOrientation, "")
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "uiscale-prefs-tok"; c.LS = nil })
	ts := mustLiveServer(t, h.Handler)

	// Default ui_scale is "auto".
	var got mcp.UIPrefs
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/prefs", nil, &got); code != http.StatusOK || got.UIScale != mcp.UIScaleAuto {
		t.Fatalf("default GET /api/prefs = %+v (code=%d), want ui_scale=auto", got, code)
	}

	// Invalid non-empty ui_scale returns HTTP 400 without creating ui_prefs.json.
	for _, bad := range []string{`{"ui_scale":"bogus"}`, `{"ui_scale":"200"}`, `{"ui_scale":"75%"}`, `{"ui_scale":"auto%"}`} {
		if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", bad); code != http.StatusBadRequest {
			t.Fatalf("POST %s status=%d (%s), want 400", bad, code, body)
		}
	}
	if _, err := os.Stat(filepath.Join(h.DataDir, "ui_prefs.json")); !os.IsNotExist(err) {
		t.Fatalf("ui_prefs.json should not exist after rejected ui_scale POST, stat err=%v", err)
	}

	// All valid ui_scale values normalize cleanly.
	for _, tc := range []struct{ in, want string }{
		{"100", mcp.UIScale100},
		{"125", mcp.UIScale125},
		{"150", mcp.UIScale150},
		{"auto", mcp.UIScaleAuto},
		{"125%", mcp.UIScale125},
		{" 150% ", mcp.UIScale150},
		{"AUTO", mcp.UIScaleAuto},
	} {
		if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"ui_scale":"`+tc.in+`"}`, &got); code != http.StatusOK || got.UIScale != tc.want {
			t.Fatalf("POST ui_scale=%q status=%d got=%+v want=%q", tc.in, code, got, tc.want)
		}
	}

	// Partial updates preserve ui_scale and sibling fields across disk reload.
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"model_icon_pack":"physics","graph_orientation":"LR","ui_scale":"125%"}`, &got); code != http.StatusOK {
		t.Fatalf("POST combined prefs status=%d", code)
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"progress_style":"studio"}`, &got); code != http.StatusOK {
		t.Fatalf("POST partial sibling update status=%d", code)
	}
	if got.UIScale != mcp.UIScale125 || got.ModelIconPack != mcp.ModelIconPackPhysics || got.GraphOrientation != mcp.GraphOrientationLR || got.ProgressStyle != mcp.ProgressStyleStudio {
		t.Fatalf("partial sibling update did not preserve ui_scale/fields: %+v", got)
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"ui_scale":"   "}`, &got); code != http.StatusOK || got.UIScale != mcp.UIScale125 {
		t.Fatalf("empty ui_scale should preserve 125, status=%d got=%+v", code, got)
	}

	srv2 := New(Config{DataDir: h.DataDir, Token: h.Token})
	defer srv2.Close()
	req := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
	req.Header.Set("Authorization", "Bearer "+h.Token)
	rec := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rec, req)
	var got2 mcp.UIPrefs
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &got2) != nil ||
		got2.UIScale != mcp.UIScale125 || got2.ModelIconPack != mcp.ModelIconPackPhysics ||
		got2.GraphOrientation != mcp.GraphOrientationLR || got2.ProgressStyle != mcp.ProgressStyleStudio {
		t.Fatalf("reloaded GET /api/prefs status=%d got=%+v body=%s", rec.Code, got2, rec.Body.String())
	}

	// In-memory fallback (DataDir == "") supports ui_scale validation, normalization, and partial preservation.
	hMem := newServerTestHarness(t, false, func(c *Config) { c.DataDir = ""; c.Token = "mem-uiscale-tok"; c.LS = nil })
	var memGot mcp.UIPrefs
	if code := hMem.recJSON(t, http.MethodGet, "/api/prefs", nil, &memGot); code != http.StatusOK || memGot.UIScale != mcp.UIScaleAuto {
		t.Fatalf("in-memory default GET /api/prefs status=%d got=%+v", code, memGot)
	}
	if recPost := hMem.doRec(http.MethodPost, "/api/prefs", `{"ui_scale":"150%"}`); recPost.Code != http.StatusOK {
		t.Fatalf("in-memory POST ui_scale=150%% status=%d body=%s", recPost.Code, recPost.Body.String())
	}
	if recBad := hMem.doRec(http.MethodPost, "/api/prefs", `{"ui_scale":"999"}`); recBad.Code != http.StatusBadRequest {
		t.Fatalf("in-memory invalid ui_scale status=%d, want 400", recBad.Code)
	}
	if recSibling := hMem.doRec(http.MethodPost, "/api/prefs", `{"model_icon_pack":"text"}`); recSibling.Code != http.StatusOK {
		t.Fatalf("in-memory partial update status=%d body=%s", recSibling.Code, recSibling.Body.String())
	}
	if code := hMem.recJSON(t, http.MethodGet, "/api/prefs", nil, &memGot); code != http.StatusOK || memGot.UIScale != mcp.UIScale150 || memGot.ModelIconPack != mcp.ModelIconPackText {
		t.Fatalf("in-memory GET /api/prefs after partial update = %+v (code=%d)", memGot, code)
	}
}

// TestPrefs_UIScaleHTTPAndSSEPersistWithoutSnapBack is the #508 regression. The
// board saves a display scale with POST /api/prefs {"ui_scale": ...} and then
// reconciles its picker against both the echoed response and the global SSE
// event="prefs" broadcast. While the handler dropped ui_scale, both carried the
// previous scale and snapped the picker straight back.
func TestPrefs_UIScaleHTTPAndSSEPersistWithoutSnapBack(t *testing.T) {
	t.Setenv(mcp.EnvUIScale, "")
	t.Setenv(mcp.EnvProgressStyle, "")

	for _, mode := range []struct {
		name     string
		inMemory bool
	}{
		{"disk", false},
		{"in_memory", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tok := "uiscale-sse-tok-" + mode.name
			h := newServerTestHarness(t, false, func(c *Config) {
				c.Token = tok
				c.LS = nil
				if mode.inMemory {
					c.DataDir = ""
				}
			})
			// A large coalesce window proves prefs events are delivered immediately.
			h.Srv.events.mu.Lock()
			h.Srv.events.coalesce = 2 * time.Second
			h.Srv.events.ping = 30 * time.Second
			h.Srv.events.mu.Unlock()
			ts := mustLiveServer(t, h.Handler)
			// A swarm-scoped subscriber must still receive the global prefs broadcast.
			sub := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id=sw-unrelated", 15*time.Second)
			defer sub.close()

			getScale := func(label string) string {
				t.Helper()
				var cur mcp.UIPrefs
				if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/prefs", nil, &cur); code != http.StatusOK {
					t.Fatalf("%s: GET /api/prefs status=%d", label, code)
				}
				return cur.UIScale
			}
			nextPrefsEvent := func(label string) mcp.UIPrefs {
				t.Helper()
				ev, data := readSSEEventWithin(t, sub, label, 2*time.Second)
				var pushed mcp.UIPrefs
				if ev != "prefs" {
					t.Fatalf("%s: SSE event=%q, want prefs (data=%s)", label, ev, data)
				}
				if err := json.Unmarshal([]byte(data), &pushed); err != nil {
					t.Fatalf("%s: unmarshal SSE prefs: %v (data=%s)", label, err, data)
				}
				return pushed
			}

			if got := getScale("default"); got != mcp.UIScaleAuto {
				t.Fatalf("default ui_scale = %q, want %q", got, mcp.UIScaleAuto)
			}

			// Leading with 150 moves off the "auto" default, so every preset
			// (including the later return to "auto") is a real, observable change.
			for i, want := range []string{mcp.UIScale150, mcp.UIScale100, mcp.UIScale125, mcp.UIScaleAuto, mcp.UIScale150} {
				label := "step " + string(rune('1'+i)) + " ui_scale=" + want
				var echoed mcp.UIPrefs
				if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", map[string]any{"ui_scale": want}, &echoed); code != http.StatusOK {
					t.Fatalf("%s: POST /api/prefs status=%d", label, code)
				}
				if echoed.UIScale != want {
					t.Fatalf("%s: POST response echoed ui_scale=%q (snap-back), want %q", label, echoed.UIScale, want)
				}
				if pushed := nextPrefsEvent(label); pushed.UIScale != want {
					t.Fatalf("%s: SSE prefs broadcast carried ui_scale=%q (snap-back), want %q", label, pushed.UIScale, want)
				}
				if got := getScale(label); got != want {
					t.Fatalf("%s: GET /api/prefs ui_scale=%q, want %q", label, got, want)
				}
				if !mode.inMemory {
					if disk := mcp.LoadUIPrefs(h.DataDir); disk.UIScale != want {
						t.Fatalf("%s: ui_prefs.json ui_scale=%q, want %q", label, disk.UIScale, want)
					}
				}
			}

			// Invalid values return 400 and leave the saved scale untouched.
			for _, bad := range []string{"bogus", "200", "75%", "auto%", "1.25", "-100", "125px"} {
				code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", map[string]any{"ui_scale": bad})
				if code != http.StatusBadRequest {
					t.Fatalf("POST ui_scale=%q status=%d (%s), want 400", bad, code, body)
				}
				if !strings.Contains(string(body), "invalid ui_scale") {
					t.Fatalf("POST ui_scale=%q error body=%s, want invalid ui_scale message", bad, body)
				}
				if got := getScale("after invalid " + bad); got != mcp.UIScale150 {
					t.Fatalf("rejected ui_scale=%q changed saved scale to %q, want %q", bad, got, mcp.UIScale150)
				}
			}

			// A sibling-only update keeps the saved scale. Its event must be the next
			// one on the stream, which proves the rejected POSTs published nothing.
			var echoed mcp.UIPrefs
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"progress_style":"studio"}`, &echoed); code != http.StatusOK ||
				echoed.UIScale != mcp.UIScale150 || echoed.ProgressStyle != mcp.ProgressStyleStudio {
				t.Fatalf("sibling-only POST status=%d got=%+v, want ui_scale=150 progress_style=studio", code, echoed)
			}
			if pushed := nextPrefsEvent("sibling-only update"); pushed.UIScale != mcp.UIScale150 || pushed.ProgressStyle != mcp.ProgressStyleStudio {
				t.Fatalf("sibling-only SSE prefs = %+v, want ui_scale=150 progress_style=studio", pushed)
			}

			if mode.inMemory {
				return
			}
			// The saved scale survives a restart on the same data dir.
			srv2 := New(Config{DataDir: h.DataDir, Token: h.Token})
			defer srv2.Close()
			req := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
			req.Header.Set("Authorization", "Bearer "+h.Token)
			rec := httptest.NewRecorder()
			srv2.Handler().ServeHTTP(rec, req)
			var reloaded mcp.UIPrefs
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &reloaded) != nil || reloaded.UIScale != mcp.UIScale150 {
				t.Fatalf("reloaded GET /api/prefs status=%d got=%+v body=%s", rec.Code, reloaded, rec.Body.String())
			}
		})
	}
}

func TestPrefs_GraphBgTextureEndpointPersistenceAndValidation(t *testing.T) {
	t.Setenv(mcp.EnvGraphBgTexture, "")
	t.Setenv(mcp.EnvProgressStyle, "")

	for _, mode := range []struct {
		name     string
		inMemory bool
	}{
		{"disk", false},
		{"in_memory", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tok := "bg-texture-tok-" + mode.name
			h := newServerTestHarness(t, false, func(c *Config) {
				c.Token = tok
				c.LS = nil
				if mode.inMemory {
					c.DataDir = ""
				}
			})
			h.Srv.events.mu.Lock()
			h.Srv.events.coalesce = 2 * time.Second
			h.Srv.events.ping = 30 * time.Second
			h.Srv.events.mu.Unlock()
			ts := mustLiveServer(t, h.Handler)
			sub := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id=sw-unrelated", 15*time.Second)
			defer sub.close()

			getTexture := func(label string) string {
				t.Helper()
				var cur mcp.UIPrefs
				if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/prefs", nil, &cur); code != http.StatusOK {
					t.Fatalf("%s: GET /api/prefs status=%d", label, code)
				}
				return cur.GraphBgTexture
			}
			nextPrefsEvent := func(label string) mcp.UIPrefs {
				t.Helper()
				ev, data := readSSEEventWithin(t, sub, label, 2*time.Second)
				var pushed mcp.UIPrefs
				if ev != "prefs" {
					t.Fatalf("%s: SSE event=%q, want prefs (data=%s)", label, ev, data)
				}
				if err := json.Unmarshal([]byte(data), &pushed); err != nil {
					t.Fatalf("%s: unmarshal SSE prefs: %v (data=%s)", label, err, data)
				}
				return pushed
			}

			// Env fallback works when no prefs are persisted yet.
			t.Setenv(mcp.EnvGraphBgTexture, "runes")
			if got := getTexture("env fallback"); got != mcp.GraphBgTextureRunes {
				t.Fatalf("env fallback graph_bg_texture = %q, want %q", got, mcp.GraphBgTextureRunes)
			}
			t.Setenv(mcp.EnvGraphBgTexture, "")
			if got := getTexture("default"); got != mcp.DefaultGraphBgTexture {
				t.Fatalf("default graph_bg_texture = %q, want %q", got, mcp.DefaultGraphBgTexture)
			}

			// Invalid non-empty values return HTTP 400 and never persist or broadcast SSE.
			for _, bad := range []string{"bogus", "sparkle", "krypton", "plasma"} {
				code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", map[string]any{"graph_bg_texture": bad})
				if code != http.StatusBadRequest {
					t.Fatalf("POST graph_bg_texture=%q status=%d (%s), want 400", bad, code, body)
				}
				if !strings.Contains(string(body), "invalid graph_bg_texture") {
					t.Fatalf("POST graph_bg_texture=%q error body=%s, want invalid graph_bg_texture", bad, body)
				}
			}
			if !mode.inMemory {
				if _, err := os.Stat(filepath.Join(h.DataDir, "ui_prefs.json")); !os.IsNotExist(err) {
					t.Fatalf("ui_prefs.json should not exist after rejected POST, stat err=%v", err)
				}
			}

			// All 10 canonical textures and 7 aliases normalize, persist, and broadcast via SSE.
			cases := []struct{ in, want string }{
				{"strokes", mcp.GraphBgTextureStrokes},
				{"ascii", mcp.GraphBgTextureASCII},
				{"braille", mcp.GraphBgTextureBraille},
				{"hex", mcp.GraphBgTextureHex},
				{"katakana", mcp.GraphBgTextureKatakana},
				{"circuit", mcp.GraphBgTextureCircuit},
				{"halftone", mcp.GraphBgTextureHalftone},
				{"blocks", mcp.GraphBgTextureBlocks},
				{"runes", mcp.GraphBgTextureRunes},
				{"topo", mcp.GraphBgTextureTopo},
				{"default", mcp.GraphBgTextureStrokes},
				{"flow", mcp.GraphBgTextureStrokes},
				{" DOTS ", mcp.GraphBgTextureHalftone},
				{"contour", mcp.GraphBgTextureTopo},
				{"Contours", mcp.GraphBgTextureTopo},
				{"Matrix", mcp.GraphBgTextureKatakana},
				{"binary", mcp.GraphBgTextureHex},
				{" ASCII ", mcp.GraphBgTextureASCII},
			}
			for _, tc := range cases {
				var echoed mcp.UIPrefs
				if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", map[string]any{"graph_bg_texture": tc.in}, &echoed); code != http.StatusOK {
					t.Fatalf("POST graph_bg_texture=%q status=%d", tc.in, code)
				}
				if echoed.GraphBgTexture != tc.want {
					t.Fatalf("POST graph_bg_texture=%q echoed %q, want %q", tc.in, echoed.GraphBgTexture, tc.want)
				}
				if pushed := nextPrefsEvent("texture=" + tc.in); pushed.GraphBgTexture != tc.want {
					t.Fatalf("POST graph_bg_texture=%q SSE pushed %q, want %q", tc.in, pushed.GraphBgTexture, tc.want)
				}
				if got := getTexture("after " + tc.in); got != tc.want {
					t.Fatalf("GET graph_bg_texture after %q = %q, want %q", tc.in, got, tc.want)
				}
				if !mode.inMemory {
					if disk := mcp.LoadUIPrefs(h.DataDir); disk.GraphBgTexture != tc.want {
						t.Fatalf("disk graph_bg_texture after %q = %q, want %q", tc.in, disk.GraphBgTexture, tc.want)
					}
				}
			}

			// Whitespace graph_bg_texture and sibling-only updates preserve current texture ("ascii").
			var echoed mcp.UIPrefs
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_bg_texture":"   "}`, &echoed); code != http.StatusOK || echoed.GraphBgTexture != mcp.GraphBgTextureASCII {
				t.Fatalf("whitespace graph_bg_texture POST status=%d got=%+v, want ascii", code, echoed)
			}
			if pushed := nextPrefsEvent("whitespace texture"); pushed.GraphBgTexture != mcp.GraphBgTextureASCII {
				t.Fatalf("whitespace texture SSE = %+v, want ascii", pushed)
			}
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"progress_style":"studio"}`, &echoed); code != http.StatusOK ||
				echoed.GraphBgTexture != mcp.GraphBgTextureASCII || echoed.ProgressStyle != mcp.ProgressStyleStudio {
				t.Fatalf("sibling-only POST status=%d got=%+v, want ascii + studio", code, echoed)
			}
			if pushed := nextPrefsEvent("sibling-only update"); pushed.GraphBgTexture != mcp.GraphBgTextureASCII || pushed.ProgressStyle != mcp.ProgressStyleStudio {
				t.Fatalf("sibling-only SSE = %+v, want ascii + studio", pushed)
			}

			if mode.inMemory {
				return
			}
			// Survives fresh Server restart.
			srv2 := New(Config{DataDir: h.DataDir, Token: h.Token})
			defer srv2.Close()
			req := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
			req.Header.Set("Authorization", "Bearer "+h.Token)
			rec := httptest.NewRecorder()
			srv2.Handler().ServeHTTP(rec, req)
			var reloaded mcp.UIPrefs
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &reloaded) != nil ||
				reloaded.GraphBgTexture != mcp.GraphBgTextureASCII || reloaded.ProgressStyle != mcp.ProgressStyleStudio {
				t.Fatalf("reloaded GET /api/prefs status=%d got=%+v body=%s", rec.Code, reloaded, rec.Body.String())
			}
		})
	}
}

func TestPrefs_Stage8StatePoolsAndLegacyDefaults(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	t.Setenv(mcp.EnvGraphBgTheme, "")
	t.Setenv(mcp.EnvGraphBgTexture, "")
	t.Setenv(mcp.EnvGraphStatePools, "")

	for _, mode := range []struct {
		name     string
		inMemory bool
	}{
		{"disk", false},
		{"in_memory", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tok := "pools-tok-" + mode.name
			h := newServerTestHarness(t, false, func(c *Config) {
				c.Token = tok
				c.LS = nil
				if mode.inMemory {
					c.DataDir = ""
				}
			})
			h.Srv.events.mu.Lock()
			h.Srv.events.coalesce = 2 * time.Second
			h.Srv.events.ping = 30 * time.Second
			h.Srv.events.mu.Unlock()
			ts := mustLiveServer(t, h.Handler)
			sub := openSSEStreamQuery(t, ts.Client(), ts.URL, tok, "?swarm_id=sw-pools", 10*time.Second)
			defer sub.close()

			var def mcp.UIPrefs
			if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/prefs", nil, &def); code != http.StatusOK ||
				def.ModelIconPack != mcp.ModelIconPackPhysics || def.GraphBgTheme != mcp.GraphBgThemeTitanium ||
				def.GraphBgTexture != mcp.GraphBgTextureASCII || !def.GraphStatePools {
				t.Fatalf("fresh GET /api/prefs code=%d got=%+v", code, def)
			}

			// Invalid non-boolean rejected with 400.
			if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_state_pools":"yes"}`); code != http.StatusBadRequest {
				t.Fatalf("invalid graph_state_pools POST status=%d body=%s, want 400", code, body)
			}

			// Persist explicit false and verify SSE broadcast + JSON field.
			var echoed mcp.UIPrefs
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_state_pools":false,"model_icon_pack":"elements","graph_bg_theme":"krypton","graph_bg_texture":"strokes"}`, &echoed); code != http.StatusOK || echoed.GraphStatePools {
				t.Fatalf("POST graph_state_pools=false code=%d got=%+v", code, echoed)
			}
			ev, data := readSSEEventWithin(t, sub, "pools=false", 2*time.Second)
			var pushed mcp.UIPrefs
			if ev != "prefs" || !strings.Contains(data, `"graph_state_pools":false`) || json.Unmarshal([]byte(data), &pushed) != nil || pushed.GraphStatePools {
				t.Fatalf("SSE pools=false mismatch: ev=%q data=%s", ev, data)
			}

			// Partial sibling update preserves explicit false and old saved defaults.
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"progress_style":"studio"}`, &echoed); code != http.StatusOK ||
				echoed.GraphStatePools || echoed.ModelIconPack != mcp.ModelIconPackElements ||
				echoed.GraphBgTheme != mcp.GraphBgThemeKrypton || echoed.GraphBgTexture != mcp.GraphBgTextureStrokes {
				t.Fatalf("partial POST clobbered saved values: code=%d got=%+v", code, echoed)
			}
			ev2, data2 := readSSEEventWithin(t, sub, "sibling", 2*time.Second)
			if ev2 != "prefs" || json.Unmarshal([]byte(data2), &pushed) != nil || pushed.GraphStatePools {
				t.Fatalf("SSE sibling mismatch: ev=%q data=%s", ev2, data2)
			}

			if !mode.inMemory {
				srv2 := New(Config{DataDir: h.DataDir, Token: tok})
				defer srv2.Close()
				req := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
				req.Header.Set("Authorization", "Bearer "+tok)
				rec := httptest.NewRecorder()
				srv2.Handler().ServeHTTP(rec, req)
				var reloaded mcp.UIPrefs
				if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &reloaded) != nil ||
					reloaded.GraphStatePools || reloaded.ModelIconPack != mcp.ModelIconPackElements {
					t.Fatalf("reloaded GET /api/prefs code=%d got=%+v body=%s", rec.Code, reloaded, rec.Body.String())
				}
			}

			// Toggle back to true.
			if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"graph_state_pools":true}`, &echoed); code != http.StatusOK || !echoed.GraphStatePools {
				t.Fatalf("POST graph_state_pools=true code=%d got=%+v", code, echoed)
			}
			ev3, data3 := readSSEEventWithin(t, sub, "pools=true", 2*time.Second)
			if ev3 != "prefs" || json.Unmarshal([]byte(data3), &pushed) != nil || !pushed.GraphStatePools {
				t.Fatalf("SSE pools=true mismatch: ev=%q data=%s", ev3, data3)
			}
		})
	}
}

func TestPrefs_Stage8UIStoreAndCheckboxSync(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.window = globalThis;
const ls = new Map();
globalThis.localStorage = {
  getItem: (k) => (ls.has(k) ? ls.get(k) : null),
  setItem: (k, v) => ls.set(k, String(v)),
  removeItem: (k) => ls.delete(k),
};
const listeners = new Map();
const checkbox = {
  id: 'pref-graph-state-pools', tagName: 'INPUT', type: 'checkbox', checked: false, dataset: {},
  style: {}, classList: { toggle() {}, add() {}, remove() {}, contains: () => false },
  setAttribute() {}, getAttribute: () => null,
  addEventListener(ev, fn) { if (!listeners.has(ev)) listeners.set(ev, []); listeners.get(ev).push(fn); },
};
const surface = { id: 'sw-ov-graph-view', attrs: {}, setAttribute(k, v) { this.attrs[k] = String(v); }, getAttribute(k) { return this.attrs[k] || null; } };
globalThis.document = {
  hidden: false,
  documentElement: { style: { setProperty() {}, removeProperty() {} }, setAttribute() {}, removeAttribute() {}, getAttribute: () => null },
  getElementById: (id) => (id === checkbox.id ? checkbox : id === surface.id ? surface : null),
  querySelector: () => null,
  querySelectorAll: (sel) => (sel === '[data-pref-graph-state-pools]' ? [checkbox] : []),
  addEventListener: () => {},
  removeEventListener: () => {},
};
`
	body := `
const N = window.__nectere;
const saved = [];
let gridPools = [];
N.api = { getPrefs: () => Promise.resolve(null), savePrefs: (p) => { saved.push(p); return Promise.resolve(p); } };
N.livingGrid = { getStatePools: () => true, setStatePools: (v, opts) => { gridPools.push({ v, opts }); return v; }, getTexture: () => 'ascii', setTexture: () => {} };

const p0 = N.store.getState().prefs;
assert(p0.modelIconPack === 'physics', 'fresh store modelIconPack=physics, got ' + p0.modelIconPack);
assert(p0.graphBgTheme === 'titanium', 'fresh store graphBgTheme=titanium, got ' + p0.graphBgTheme);
assert(p0.graphBgTexture === 'ascii', 'fresh store graphBgTexture=ascii, got ' + p0.graphBgTexture);
assert(p0.graphStatePools === true, 'fresh store graphStatePools=true');
assert(surface.attrs['data-living-texture'] === 'ascii', 'fresh first paint sets data-living-texture=ascii');

N.ui.bindPrefsControls();
assert(checkbox.checked === true, 'fresh checkbox checked=true');

// Toggle off via checkbox change event.
checkbox.checked = false;
for (const fn of (listeners.get('change') || [])) fn({ target: checkbox, stopPropagation() {} });
assert(N.store.getState().prefs.graphStatePools === false, 'store updated to false');
assert(ls.get('nectere.graphStatePools') === 'false', 'localStorage saved false');
assert(saved.length === 1 && saved[0].graph_state_pools === false, 'savePrefs called with graph_state_pools=false');
assert(gridPools.length >= 1 && gridPools[gridPools.length - 1].v === false, 'livingGrid notified false');

// Re-creating a store with saved legacy prefs preserves old values and explicit false.
ls.set('nectere.modelIconPack', 'elements');
ls.set('nectere.graphBgTheme', 'krypton');
ls.set('nectere.graphBgTexture', 'strokes');
ls.set('nectere.graphStatePools', 'false');
const s2 = N.createStore();
const p2 = s2.getState().prefs;
assert(p2.modelIconPack === 'elements' && p2.graphBgTheme === 'krypton' && p2.graphBgTexture === 'strokes' && p2.graphStatePools === false,
  'saved localStorage prefs preserved: ' + JSON.stringify(p2));

// SSE update back to true updates checkbox & localStorage.
N.store.dispatch(N.actions.prefsSseEvent({ graph_state_pools: true }));
assert(N.store.getState().prefs.graphStatePools === true && checkbox.checked === true && ls.get('nectere.graphStatePools') === 'true',
  'SSE graph_state_pools=true synced checkbox and localStorage');
`
	runJSHarness(t, "stage8_ui_store_checkbox_sync", appJSFamilyModules("store", "format", "ui"), false, prelude, body)
}
