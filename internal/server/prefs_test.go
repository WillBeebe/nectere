package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/mcp"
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
	if code := h.recJSON(t, http.MethodGet, "/api/prefs", nil, &got); code != http.StatusOK || got.ModelIconPack != mcp.ModelIconPackElements {
		t.Fatalf("default GET /api/prefs = %+v (code=%d)", got, code)
	}

	for _, bad := range []string{`{"model_icon_pack":"retro-bogus"}`, `{bad-json`} {
		if code, _, body := h.doLive(t, ts.URL, http.MethodPost, "/api/prefs", bad); code != http.StatusBadRequest {
			t.Fatalf("POST %s got %d (%s), want 400", bad, code, body)
		}
	}
	prefsFile := filepath.Join(h.DataDir, "ui_prefs.json")
	if _, err := os.Stat(prefsFile); !os.IsNotExist(err) {
		t.Fatalf("ui_prefs.json should not exist after rejected POST, stat err=%v", err)
	}

	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/prefs", `{"model_icon_pack":"physics"}`, &got); code != http.StatusOK || got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("POST physics failed: status=%d got=%+v", code, got)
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
	if rec2.Code != http.StatusOK || json.Unmarshal(rec2.Body.Bytes(), &got2) != nil || got2.ModelIconPack != mcp.ModelIconPackPhysics {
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
