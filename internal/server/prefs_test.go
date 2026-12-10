package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestPrefs_EndpointsAuthValidationAndPersistence(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	dataDir := t.TempDir()
	token := "prefs-secret-token"
	srv := New(Config{
		DataDir: dataDir,
		Token:   token,
	})
	defer srv.Close()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Both GET and POST /api/prefs enforce auth (401 without token).
	resp, err := http.Get(ts.URL + "/api/prefs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth GET /api/prefs status = %d, want 401", resp.StatusCode)
	}

	resp, err = http.Post(ts.URL+"/api/prefs", "application/json", strings.NewReader(`{"model_icon_pack":"physics"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth POST /api/prefs status = %d, want 401", resp.StatusCode)
	}

	doAuthed := func(method, body string) (int, http.Header, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+"/api/prefs", rdr)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Sidecar-Token", token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		return res.StatusCode, res.Header, raw
	}

	// 2. Default GET returns "elements".
	code, hdr, raw := doAuthed(http.MethodGet, "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/prefs status = %d body=%s", code, raw)
	}
	if hdr.Get("Cache-Control") != "no-store" || hdr.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected headers: %+v", hdr)
	}
	var got mcp.UIPrefs
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal GET /api/prefs: %v body=%s", err, raw)
	}
	if got.ModelIconPack != mcp.ModelIconPackElements {
		t.Fatalf("default GET /api/prefs = %q, want elements", got.ModelIconPack)
	}

	// 3. Invalid non-empty model_icon_pack and malformed JSON are rejected with 400.
	code, _, raw = doAuthed(http.MethodPost, `{"model_icon_pack":"retro-bogus"}`)
	if code != http.StatusBadRequest {
		t.Fatalf("invalid POST /api/prefs status = %d body=%s, want 400", code, raw)
	}
	code, _, raw = doAuthed(http.MethodPost, `{bad-json`)
	if code != http.StatusBadRequest {
		t.Fatalf("malformed POST /api/prefs status = %d body=%s, want 400", code, raw)
	}
	prefsFile := filepath.Join(dataDir, "ui_prefs.json")
	if _, err := os.Stat(prefsFile); !os.IsNotExist(err) {
		t.Fatalf("ui_prefs.json should not exist after rejected POST, stat err=%v", err)
	}

	// 4. Valid POST persists atomically (0600) to ui_prefs.json.
	code, _, raw = doAuthed(http.MethodPost, `{"model_icon_pack":"physics"}`)
	if code != http.StatusOK {
		t.Fatalf("POST /api/prefs physics status = %d body=%s", code, raw)
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("POST /api/prefs response = %q, want physics", got.ModelIconPack)
	}
	info, err := os.Stat(prefsFile)
	if err != nil {
		t.Fatalf("Stat(%s): %v", prefsFile, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("ui_prefs.json mode = %04o, want 0600", info.Mode().Perm())
	}

	// 5. Subsequent GET reads persisted value (even from a fresh Server on same DataDir).
	srv2 := New(Config{DataDir: dataDir, Token: token})
	defer srv2.Close()
	req2 := httptest.NewRequest(http.MethodGet, "/api/prefs", nil)
	req2.Header.Set("Authorization", "Bearer "+token)
	rec2 := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("fresh server GET /api/prefs status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("fresh server GET /api/prefs = %q, want physics", got.ModelIconPack)
	}

	// 6. Empty model_icon_pack POST does not 400 and preserves current valid value.
	code, _, raw = doAuthed(http.MethodPost, `{}`)
	if code != http.StatusOK {
		t.Fatalf("empty POST /api/prefs status = %d body=%s", code, raw)
	}
	if err := json.Unmarshal(raw, &got); err != nil || got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("empty POST /api/prefs = %+v err=%v, want physics", got, err)
	}

	// 7. Update to "text" persists cleanly.
	code, _, raw = doAuthed(http.MethodPost, `{"model_icon_pack":" TEXT "}`)
	if code != http.StatusOK {
		t.Fatalf("POST /api/prefs text status = %d body=%s", code, raw)
	}
	if err := json.Unmarshal(raw, &got); err != nil || got.ModelIconPack != mcp.ModelIconPackText {
		t.Fatalf("POST /api/prefs text = %+v err=%v, want text", got, err)
	}
}

func TestPrefs_InMemoryAndEnvFallbackWhenDataDirEmpty(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "physics")
	srv := New(Config{
		DataDir: "",
		Token:   "mem-tok",
	})
	defer srv.Close()

	doReq := func(method, body string) *httptest.ResponseRecorder {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = bytes.NewBufferString(body)
		}
		req := httptest.NewRequest(method, "/api/prefs", rdr)
		req.Header.Set("X-Sidecar-Token", "mem-tok")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Initial GET picks up NECTERE_MODEL_ICONS env fallback.
	rec := doReq(http.MethodGet, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/prefs status=%d body=%s", rec.Code, rec.Body.String())
	}
	var got mcp.UIPrefs
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("initial GET /api/prefs = %+v err=%v, want physics", got, err)
	}

	// Valid POST updates in-memory state when DataDir == "".
	rec = doReq(http.MethodPost, `{"model_icon_pack":"text"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/prefs status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doReq(http.MethodGet, "")
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ModelIconPack != mcp.ModelIconPackText {
		t.Fatalf("GET /api/prefs after in-memory POST = %+v err=%v, want text", got, err)
	}

	// Invalid POST fails with 400 and preserves in-memory value.
	rec = doReq(http.MethodPost, `{"model_icon_pack":"invalid"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid POST status=%d, want 400", rec.Code)
	}
	rec = doReq(http.MethodGet, "")
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ModelIconPack != mcp.ModelIconPackText {
		t.Fatalf("GET /api/prefs after invalid POST = %+v err=%v, want text", got, err)
	}
}

func TestPrefs_ServerNewWiresMCPDataDir(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	tok := "wire-tok"
	exec := &mcp.Executor{
		Swarms: swarmMgr,
		LS:     stubLS{},
		Token:  tok,
	}
	srv := New(Config{
		DataDir: dataDir,
		Token:   tok,
		Swarms:  swarmMgr,
		MCP:     exec,
	})
	defer srv.Close()

	if exec.DataDir != dataDir {
		t.Fatalf("server.New did not copy DataDir onto MCP executor: got %q, want %q", exec.DataDir, dataDir)
	}

	// Explicit MCP.DataDir is preserved when already non-empty.
	customDir := filepath.Join(t.TempDir(), "custom-mcp")
	execExplicit := &mcp.Executor{DataDir: customDir}
	srvExplicit := New(Config{
		DataDir: dataDir,
		Token:   tok,
		MCP:     execExplicit,
	})
	defer srvExplicit.Close()
	if execExplicit.DataDir != customDir {
		t.Fatalf("server.New overwrote explicit MCP.DataDir: got %q, want %q", execExplicit.DataDir, customDir)
	}

	// Updating /api/prefs updates what nex_swarm_status returns on the wired Executor.
	req := httptest.NewRequest(http.MethodPost, "/api/prefs", strings.NewReader(`{"model_icon_pack":"physics"}`))
	req.Header.Set("X-Sidecar-Token", tok)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/prefs status=%d body=%s", rec.Code, rec.Body.String())
	}

	sigInit := mcp.SignCaller(tok, "conv-wire-coord", 1, "nex_swarm_init")
	initRes := exec.Execute(req.Context(), "nex_swarm_init", map[string]any{
		"title":           "Wired Prefs",
		"goal_purpose":    "Verify MCP DataDir wiring",
		mcp.CallerConvField: "conv-wire-coord",
		mcp.CallerStepField: 1,
		mcp.CallerSigField:  sigInit,
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	stRes := exec.Execute(req.Context(), "nex_swarm_status", map[string]any{
		mcp.CallerConvField: "conv-wire-coord",
		mcp.CallerStepField: 2,
		mcp.CallerSigField:  mcp.SignCaller(tok, "conv-wire-coord", 2, "nex_swarm_status"),
	})
	if stRes.IsError {
		t.Fatalf("nex_swarm_status failed: %+v", stRes)
	}
	stMap, ok := stRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("StructuredContent type = %T, want map[string]any", stRes.StructuredContent)
	}
	prefs, ok := stMap["ui_prefs"].(mcp.UIPrefs)
	if !ok || prefs.ModelIconPack != mcp.ModelIconPackPhysics {
		t.Fatalf("wired nex_swarm_status ui_prefs = %#v, want physics", stMap["ui_prefs"])
	}
}
