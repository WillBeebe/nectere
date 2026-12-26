package exthelper_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/sdk/exthelper"
)

func TestHTTPClient_LoopbackMCPAndTokenRotation(t *testing.T) {
	// Ensure HTTP_PROXY does not hijack loopback sidecar requests.
	t.Setenv("HTTP_PROXY", "http://192.0.2.1:3128")
	t.Setenv("HTTPS_PROXY", "http://192.0.2.1:3128")

	var mu sync.Mutex
	activeToken := "tok-gen-1"
	var seenTokens, seenTools []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		expected := activeToken
		mu.Unlock()

		hdrTok := r.Header.Get(exthelper.HeaderExecToken)
		authHdr := r.Header.Get("Authorization")
		if hdrTok != expected || authHdr != "Bearer "+expected {
			http.Error(w, "unauthorized token", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/mcp/call" {
			var req struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			argTok, ok := exthelper.ExtractAndStripExecToken(req.Arguments)
			if !ok || argTok != expected {
				http.Error(w, "missing or mismatched caller exec token", http.StatusForbidden)
				return
			}
			mu.Lock()
			seenTokens = append(seenTokens, hdrTok)
			seenTools = append(seenTools, req.Name)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
				Content: []exthelper.MCPContentBlock{{Type: "text", Text: "ok:" + req.Name}},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	env := exthelper.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  "tok-gen-1",
		SwarmID:    "swm-http-1",
		MemberName: "gate-witness",
		Role:       "verifier",
		PublicID:   "pub-gw-1",
	}
	cli, err := exthelper.NewHTTPClient(env)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	origArgs := map[string]any{"task_name": "t1"}
	res, err := cli.CallMCP(t.Context(), "mcp_nectere_nex_witness_review", origArgs)
	if err != nil || res.FirstText() != "ok:nex_witness_review" {
		t.Fatalf("CallMCP(tok-gen-1) got (%+v, %v)", res, err)
	}
	if _, mutated := origArgs[exthelper.CallerExecTokenField]; mutated {
		t.Fatal("CallMCP mutated caller args map")
	}

	// Rotate on host; old token must fail with HTTP 401.
	mu.Lock()
	activeToken = "tok-gen-2"
	mu.Unlock()
	if _, err := cli.CallMCP(t.Context(), "nex_witness_review", origArgs); err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("expected HTTP 401 for stale token, got %v", err)
	}

	// Blank and control-char token updates must be ignored.
	cli.UpdateToken("   ")
	cli.UpdateToken("bad\r\nheader")
	if _, err := cli.CallMCP(t.Context(), "nex_witness_review", origArgs); err == nil {
		t.Fatal("invalid UpdateToken unexpectedly succeeded")
	}

	// Valid rotation restores access.
	cli.UpdateToken("tok-gen-2")
	res, err = cli.CallMCP(t.Context(), "nectere_nex_witness_review", origArgs)
	if err != nil || res.FirstText() != "ok:nex_witness_review" {
		t.Fatalf("CallMCP(tok-gen-2) got (%+v, %v)", res, err)
	}

	// Concurrent UpdateToken + CallMCP under -race.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli.UpdateToken("tok-gen-2")
			_, _ = cli.CallMCP(t.Context(), "nex_witness_review", origArgs)
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(seenTokens[:2], []string{"tok-gen-1", "tok-gen-2"}) {
		t.Fatalf("unexpected seen tokens: %v", seenTokens)
	}
	if !slices.Equal(seenTools[:2], []string{"nex_witness_review", "nex_witness_review"}) {
		t.Fatalf("unexpected normalized tool names: %v", seenTools)
	}
}

func TestHTTPClient_GetPostMCPErrorAndValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/swarms/s1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"active"}`))
		case "/api/empty":
			w.WriteHeader(http.StatusOK)
		case "/api/mcp/call":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
				Content: []exthelper.MCPContentBlock{{Type: "text", Text: "denied by host policy"}},
				IsError: true,
			})
		case "/api/fail":
			http.Error(w, strings.Repeat("E", 400), http.StatusInternalServerError)
		case "/api/redirect-leak":
			http.Redirect(w, r, "https://evil.example.com/steal", http.StatusTemporaryRedirect)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := exthelper.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  "tok-1",
		SwarmID:    "s1",
		MemberName: "m1",
		Role:       "verifier",
		PublicID:   "p1",
	}
	cli, err := exthelper.NewHTTPClient(env)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	var status struct {
		Status string `json:"status"`
	}
	// Missing leading slash is normalized.
	if err := cli.GetJSON(t.Context(), "api/swarms/s1", &status); err != nil || status.Status != "active" {
		t.Fatalf("GetJSON got (%+v, %v)", status, err)
	}
	// Empty 200 body decodes cleanly.
	if err := cli.GetJSON(t.Context(), "/api/empty", &status); err != nil {
		t.Fatalf("GetJSON empty body: %v", err)
	}
	// Nil out discards response cleanly.
	if err := cli.PostJSON(t.Context(), "/api/empty", map[string]any{"k": "v"}, nil); err != nil {
		t.Fatalf("PostJSON nil out: %v", err)
	}
	// MCP tool error returns both result and error.
	res, err := cli.CallMCP(t.Context(), "nex_witness_review", nil)
	if err == nil || res == nil || !res.IsError || !strings.Contains(err.Error(), "denied by host policy") {
		t.Fatalf("expected MCP error result, got (%+v, %v)", res, err)
	}
	// Empty tool name rejected before network call.
	if _, err := cli.CallMCP(t.Context(), "   ", nil); err == nil {
		t.Fatal("expected error for blank tool name")
	}
	// Control char in path rejected.
	if err := cli.GetJSON(t.Context(), "/api/swarms/\r\n", &status); err == nil {
		t.Fatal("expected control-char path rejection")
	}
	// HTTP 500 body is bounded/truncated.
	err = cli.GetJSON(t.Context(), "/api/fail", &status)
	if err == nil || !strings.Contains(err.Error(), "HTTP 500") || !strings.HasSuffix(err.Error(), "...") {
		t.Fatalf("expected truncated HTTP 500 error, got %v", err)
	}
	// Redirects are never followed.
	err = cli.PostJSON(t.Context(), "/api/redirect-leak", map[string]any{"secret": "x"}, nil)
	if err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("expected HTTP 307 redirect rejection, got %v", err)
	}
	// Non-loopback URL rejected at construction.
	badEnv := env
	badEnv.SidecarURL = "https://remote.example.com"
	if _, err := exthelper.NewHTTPClient(badEnv); !errors.Is(err, exthelper.ErrInvalidExecAuthEnvelope) {
		t.Fatalf("expected ErrInvalidExecAuthEnvelope for remote URL, got %v", err)
	}
	// Nil receiver fails closed.
	var nilCli *exthelper.HTTPClient
	if err := nilCli.GetJSON(t.Context(), "/api/empty", nil); err == nil {
		t.Fatal("expected nil HTTPClient error")
	}
}

func TestHTTPClient_OversizeResponseAndCancellation(t *testing.T) {
	const capBytes = 16 << 20
	blockCh := make(chan struct{})
	t.Cleanup(func() { close(blockCh) })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/oversize-json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"blob":"`))
			chunk := []byte(strings.Repeat("a", 64<<10))
			for written := 0; written <= capBytes; written += len(chunk) {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
			_, _ = w.Write([]byte(`"}`))
		case "/api/oversize-trailing":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
			chunk := []byte(strings.Repeat(" ", 64<<10))
			for written := 0; written <= capBytes; written += len(chunk) {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
		case "/api/slow":
			select {
			case <-blockCh:
			case <-r.Context().Done():
			}
		}
	}))
	defer srv.Close()

	cli, err := exthelper.NewHTTPClient(exthelper.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  "tok-1",
		SwarmID:    "s1",
		MemberName: "m1",
		Role:       "verifier",
		PublicID:   "p1",
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	var out map[string]any
	if err := cli.GetJSON(t.Context(), "/api/oversize-json", &out); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected oversize JSON rejection, got %v", err)
	}
	if err := cli.GetJSON(t.Context(), "/api/oversize-trailing", &out); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected oversize trailing-bytes rejection, got %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err = cli.GetJSON(ctx, "/api/slow", &out)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}
}
