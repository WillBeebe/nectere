package vertexmaas_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	_ "github.com/WillBeebe/nectere/v2/internal/harness/codex"
	"github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	_ "modernc.org/sqlite"
)

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_CODEX_API_VERTEX_HELPER") == "1" {
		runHelperCodexAPIModeProcess()
		return
	}
	if os.Getenv("GO_WANT_FAKE_GCLOUD_HELPER") == "1" {
		runHelperFakeGCloud()
		return
	}
	os.Exit(m.Run())
}

func runHelperFakeGCloud() {
	for _, secretKey := range []string{
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_LS_ADDRESS",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	} {
		if os.Getenv(secretKey) != "" {
			fmt.Fprintf(os.Stderr, "leaked secret env %s into gcloud subprocess\n", secretKey)
			os.Exit(2)
		}
	}
	args := strings.Join(os.Args[1:], " ")
	switch args {
	case "auth application-default print-access-token":
		if os.Getenv("FAKE_GCLOUD_FAIL_ADC") == "1" {
			fmt.Fprintln(os.Stderr, "ADC not configured")
			os.Exit(1)
		}
		fmt.Println(firstTestEnv("FAKE_GCLOUD_TOKEN", "fake-gcloud-adc-token"))
	case "auth print-access-token":
		fmt.Println(firstTestEnv("FAKE_GCLOUD_USER_TOKEN", "fake-gcloud-user-token"))
	case "config get-value project":
		fmt.Println(firstTestEnv("FAKE_GCLOUD_PROJECT", "fake-gcloud-proj"))
	default:
		fmt.Fprintf(os.Stderr, "unexpected gcloud args: %s\n", args)
		os.Exit(3)
	}
}

func runHelperCodexAPIModeProcess() {
	for _, secretKey := range []string{
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_LS_ADDRESS",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	} {
		if os.Getenv(secretKey) != "" {
			fmt.Fprintf(os.Stderr, "leaked secret env %s into codex subprocess\n", secretKey)
			os.Exit(2)
		}
	}

	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("OPENAI_BASE_URL")), "/")
	apiKey := strings.TrimSpace(os.Getenv("OPENAI_API_KEY"))
	zdrEnv := strings.TrimSpace(os.Getenv("NECTERE_OPENAI_ZDR_ATTESTED"))
	if baseURL == "" || apiKey == "" {
		fmt.Fprintf(os.Stderr, "missing OPENAI_BASE_URL (%q) or OPENAI_API_KEY\n", baseURL)
		os.Exit(3)
	}

	threads := make(map[string]string)
	var nextSeq atomic.Int64
	r := bufio.NewReader(os.Stdin)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	for {
		line, err := r.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var req struct {
				JSONRPC string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Method  string          `json:"method"`
				Params  map[string]any  `json:"params"`
			}
			if json.Unmarshal(trimmed, &req) == nil && len(req.ID) > 0 {
				switch req.Method {
				case "initialize":
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{"userAgent": "codex-apimode-helper/1.0"},
					})
				case "model/list":
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"data": []map[string]any{
								{"model": "openai/gpt-oss-120b-maas", "displayName": "GPT-OSS 120B MaaS", "isDefault": true},
								{"model": "gpt-6.3-astra", "displayName": "GPT-6.3 Astra", "supportedReasoningEfforts": []string{"high", "xhigh"}},
							},
						},
					})
				case "thread/start":
					tid := fmt.Sprintf("codex-thr-%d", nextSeq.Add(1))
					if m, _ := req.Params["model"].(string); strings.TrimSpace(m) != "" {
						threads[tid] = strings.TrimSpace(m)
					} else {
						threads[tid] = "openai/gpt-oss-120b-maas"
					}
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"thread": map[string]any{"id": tid},
						},
					})
				case "turn/start":
					tid, _ := req.Params["threadId"].(string)
					model, _ := req.Params["model"].(string)
					if strings.TrimSpace(model) == "" {
						model = threads[tid]
					}
					var prompt string
					if inp, ok := req.Params["input"].([]any); ok && len(inp) > 0 {
						if first, ok := inp[0].(map[string]any); ok {
							prompt, _ = first["text"].(string)
						}
					}
					turnID := fmt.Sprintf("turn-%d", nextSeq.Add(1))

					if err := vertexmaas.ValidateZDRPolicy(vertexmaas.ZDRPolicy{
						Model:             model,
						OpenAIZDRAttested: zdrEnv == "1",
						LookupEnv: func(k string) (string, bool) {
							if k == vertexmaas.EnvOpenAIZDRAttested {
								return zdrEnv, zdrEnv != ""
							}
							return "", false
						},
					}); err != nil {
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error":   map[string]any{"code": -32001, "message": err.Error()},
						})
						continue
					}

					payload, _ := json.Marshal(map[string]any{
						"model": model,
						"messages": []map[string]any{
							{"role": "user", "content": prompt},
						},
					})
					httpClient := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 10 * time.Second}
					httpReq, _ := http.NewRequest(http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(payload))
					httpReq.Header.Set("Authorization", "Bearer "+apiKey)
					httpReq.Header.Set("Content-Type", "application/json")
					if mcpURL := strings.TrimSpace(os.Getenv("NECTERE_MCP_URL")); mcpURL != "" {
						httpReq.Header.Set("X-Codex-Saw-MCP-URL", mcpURL)
					}
					httpResp, hErr := httpClient.Do(httpReq)
					if hErr != nil {
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error":   map[string]any{"code": -32002, "message": hErr.Error()},
						})
						continue
					}
					rawResp, _ := io.ReadAll(httpResp.Body)
					_ = httpResp.Body.Close()
					if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error":   map[string]any{"code": -32003, "message": fmt.Sprintf("HTTP %d: %s", httpResp.StatusCode, string(rawResp))},
						})
						continue
					}
					var parsed struct {
						Choices []struct {
							Message struct {
								Content string `json:"content"`
							} `json:"message"`
						} `json:"choices"`
						Usage struct {
							PromptTokens     int64 `json:"prompt_tokens"`
							CompletionTokens int64 `json:"completion_tokens"`
						} `json:"usage"`
					}
					_ = json.Unmarshal(rawResp, &parsed)
					reply := ""
					if len(parsed.Choices) > 0 {
						reply = parsed.Choices[0].Message.Content
					}

					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{"turn": map[string]any{"id": turnID}},
					})
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "item/completed",
						"params": map[string]any{
							"threadId": tid,
							"item": map[string]any{
								"id":   "msg-" + turnID,
								"type": "agentMessage",
								"role": "assistant",
								"text": reply,
							},
						},
					})
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "thread/tokenUsage/updated",
						"params": map[string]any{
							"threadId": tid,
							"turnId":   turnID,
							"tokenUsage": map[string]any{
								"last": map[string]any{
									"inputTokens":  parsed.Usage.PromptTokens,
									"outputTokens": parsed.Usage.CompletionTokens,
								},
							},
						},
					})
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "turn/completed",
						"params": map[string]any{
							"threadId": tid,
							"turn":     map[string]any{"id": turnID, "status": "completed"},
						},
					})
				default:
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{},
					})
				}
			}
		}
		if err != nil {
			os.Exit(0)
		}
	}
}

func firstTestEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func writeAuthorizedUserADC(t *testing.T, tokenURI, quotaProj string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "adc_authorized_user.json")
	payload, err := json.Marshal(map[string]any{
		"type":             "authorized_user",
		"client_id":        "test-client-id.apps.googleusercontent.com",
		"client_secret":    "test-client-secret",
		"refresh_token":    "1//test-refresh-token",
		"token_uri":        tokenURI,
		"quota_project_id": quotaProj,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func writeServiceAccountADC(t *testing.T, tokenURI, projectID string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	p := filepath.Join(t.TempDir(), "adc_service_account.json")
	payload, err := json.Marshal(map[string]any{
		"type":           "service_account",
		"project_id":     projectID,
		"private_key_id": "test-key-id-1",
		"private_key":    string(pemBytes),
		"client_email":   "nectere-itest@test-proj.iam.gserviceaccount.com",
		"token_uri":      tokenURI,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestHost_VertexMaaS_RegistrationAndOfflineSafety(t *testing.T) {
	if harness.HostVertexMaaS != "vertex-maas" {
		t.Fatalf("HostVertexMaaS = %q, want %q", harness.HostVertexMaaS, "vertex-maas")
	}
	if !slices.Contains(harness.Registered(), harness.HostVertexMaaS) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), harness.HostVertexMaaS)
	}
	for _, alias := range []string{"vertex-maas", "VertexMaaS", "vertex_maas", "vertex-ai-maas"} {
		if got := harness.NormalizeHost(alias); got != harness.HostVertexMaaS {
			t.Fatalf("NormalizeHost(%q) = %q, want %q", alias, got, harness.HostVertexMaaS)
		}
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic rebinding HostVertexMaaS")
			}
		}()
		harness.RegisterAlias(harness.HostVertexMaaS, harness.HostCodex)
	}()

	// Every interactive host has precedence over endpoint-only discovery.
	// Keep the test independent of the editor or CLI running go test.
	for _, key := range []string{
		harness.EnvHost, "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
		"CODEX_THREAD_ID", "CODEX_SANDBOX", "CODEX_APP_SERVER_URL", "CODEX_CI", "CODEX_MANAGED_BY_NPM", "CODEX_HOME",
		"CURSOR_AGENT", "CURSOR_CLI", "CURSOR_TRACE_ID", "CURSOR_CONFIG_DIR", "CURSOR_INVOKED_AS", "CURSOR_API_KEY", "TERM_PROGRAM",
		"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CONFIG_DIR", "CLAUDE_PLUGIN_ROOT", "CLAUDE_PLUGIN_DATA", "CLAUDE_CODE_SESSION_ID",
		"OPENCODE", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CLIENT", "OPENCODE_SERVER_URL", "OPENCODE_BIN_PATH",
	} {
		t.Setenv(key, "")
	}
	t.Setenv(vertexmaas.EnvVertexMaaSEndpoint, "https://aiplatform.googleapis.com/v1beta1/projects/p/locations/global/endpoints/openapi")
	if got := harness.ResolveHost(""); got != harness.HostVertexMaaS {
		t.Fatalf("ResolveHost with %s = %q, want %q", vertexmaas.EnvVertexMaaSEndpoint, got, harness.HostVertexMaaS)
	}

	ctx := context.Background()
	for name, d := range map[string]*vertexmaas.Driver{
		"nil_driver": nil,
		"nil_token":  vertexmaas.New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			meta := d.DriverMeta()
			if meta.Name != harness.HostVertexMaaS || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if meta.Capabilities.SupportsAuxPane || meta.Capabilities.SupportsProactiveQuota ||
				!meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork ||
				!meta.Capabilities.SupportsTranscriptRead || !meta.Capabilities.CrossFamilyNative ||
				meta.Capabilities.ModelProfile != harness.HostVertexMaaS {
				t.Fatalf("unexpected Vertex MaaS capabilities: %+v", meta.Capabilities)
			}
			if cnt, conn := d.CachedModelStatus(); cnt != 0 || conn {
				t.Fatalf("CachedModelStatus = (%d, %v), want (0, false)", cnt, conn)
			}
			d.InvalidateModelsCache()
			d.SetOnRateLimit(func(string, int) {})

			if _, err := d.GetModels(ctx); !errors.Is(err, vertexmaas.ErrOffline) || !errors.Is(err, harness.ErrOffline) {
				t.Fatalf("GetModels err = %v, want ErrOffline", err)
			}
			if _, err := d.ResolveModel(ctx, "xai/grok-4"); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("ResolveModel err = %v, want ErrOffline", err)
			}
			if _, err := d.StartCascade(ctx, lsclient.StartCascadeParams{}); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("StartCascade err = %v, want ErrOffline", err)
			}
			if err := d.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "s1", Prompt: "hi"}); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("SendUserCascadeMessage err = %v, want ErrOffline", err)
			}
			if _, err := d.WaitForConversationFullyIdle(ctx, "s1", true); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("WaitForConversationFullyIdle err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectories(ctx); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectories err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectoriesFresh(ctx); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectoriesFresh err = %v, want ErrOffline", err)
			}
			if _, err := d.GetCascadeTrajectory(ctx, "s1"); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("GetCascadeTrajectory err = %v, want ErrOffline", err)
			}
			if _, err := d.GetCascadeTokenUsage(ctx, "s1"); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("GetCascadeTokenUsage err = %v, want ErrOffline", err)
			}
			if err := d.HandleAskQuestion(ctx, "s1", "", 1, nil); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("HandleAskQuestion err = %v, want ErrOffline", err)
			}
			if err := d.HandlePermission(ctx, "s1", "", 1, true, "", ""); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("HandlePermission err = %v, want ErrOffline", err)
			}
			if err := d.CancelCascadeInvocation(ctx, "s1", false); !errors.Is(err, vertexmaas.ErrOffline) {
				t.Fatalf("CancelCascadeInvocation err = %v, want ErrOffline", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close() err = %v", err)
			}
		})
	}

	// Verify 401 token refresh retry + 429 rate limit hook + ForkFromID + Transcript path guard.
	var tokenSeq atomic.Int32
	var chatAttempts atomic.Int32
	vertexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := chatAttempts.Add(1)
		auth := r.Header.Get("Authorization")
		if n == 1 && auth == "Bearer tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"stale token"}`)
			return
		}
		if n == 2 && auth != "Bearer tok-2" {
			t.Errorf("expected refreshed token Bearer tok-2, got %q", auth)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req struct {
			Model    string           `json:"model"`
			Messages []map[string]any `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if len(req.Messages) >= 3 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"c-fork","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"forked reply"}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`)
			return
		}
		if req.Model == "xai/grok-3-fast" {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"rate limited"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c-1","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok-after-refresh"}}],"usage":{"prompt_tokens":20,"completion_tokens":8}}`)
	}))
	defer vertexSrv.Close()

	var currentTok atomic.Value
	currentTok.Store("tok-1")
	ts := &refreshTestTokenSource{
		fetch: func() string {
			n := tokenSeq.Add(1)
			if n > 1 {
				currentTok.Store(fmt.Sprintf("tok-%d", n))
			}
			return currentTok.Load().(string)
		},
	}
	drv := vertexmaas.New(ts, vertexmaas.WithEndpoint(vertexSrv.URL+"/v1"))
	defer func() { _ = drv.Close() }()

	var rateLimitHits atomic.Int32
	drv.SetOnRateLimit(func(path string, status int) {
		if path == "chat/completions" && status == http.StatusTooManyRequests {
			rateLimitHits.Add(1)
		}
	})

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "xai/grok-4", Title: "Refresh Test"})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "hello"}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle err = %v", err)
	}
	snap, err := drv.GetCascadeTrajectory(ctx, cid)
	if err != nil || snap.LastReply != "ok-after-refresh" {
		t.Fatalf("snap = %+v err=%v", snap, err)
	}

	// Fork carries parent message history cleanly.
	forkID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{ForkFromID: cid})
	if err != nil {
		t.Fatalf("StartCascade(fork) err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: forkID, Prompt: "follow up"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(fork) err = %v", err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, forkID, true)
	forkSnap, err := drv.GetCascadeTrajectory(ctx, forkID)
	if err != nil || forkSnap.LastReply != "forked reply" {
		t.Fatalf("forkSnap = %+v err=%v", forkSnap, err)
	}

	// Rate limit callback fires on HTTP 429.
	rlCID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "xai/grok-3-fast"})
	if err != nil {
		t.Fatal(err)
	}
	_ = drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: rlCID, Prompt: "rl"})
	_, _ = drv.WaitForConversationFullyIdle(ctx, rlCID, false)
	if rateLimitHits.Load() != 1 {
		t.Fatalf("rateLimitHits = %d, want 1", rateLimitHits.Load())
	}

	for _, bad := range []string{"", ".", "..", "../etc", "a/b"} {
		if _, err := drv.GetTranscript(ctx, bad); err == nil {
			t.Fatalf("expected GetTranscript(%q) error", bad)
		}
	}
}

type refreshTestTokenSource struct {
	mu    sync.Mutex
	tok   string
	fetch func() string
}

func (r *refreshTestTokenSource) Token(_ context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tok == "" {
		r.tok = r.fetch()
	}
	return r.tok, nil
}

func (r *refreshTestTokenSource) Invalidate() {
	r.mu.Lock()
	r.tok = ""
	r.mu.Unlock()
}

func TestZDR_VertexMaaS_ServiceAccountJWTAndGCloudFallback(t *testing.T) {
	ctx := context.Background()

	// 1. Service account RSA-256 JWT assertion exchange -> OAuth token -> Vertex endpoint construction.
	var sawAssertion atomic.Bool
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if r.Form.Get("grant_type") == "urn:ietf:params:oauth:grant-type:jwt-bearer" &&
			strings.Count(r.Form.Get("assertion"), ".") == 2 {
			sawAssertion.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"sa-jwt-access-token","expires_in":3600}`)
	}))
	defer oauthSrv.Close()

	saADC := writeServiceAccountADC(t, oauthSrv.URL+"/token", "sa-proj-123")
	drvSA, err := harness.Open(ctx, harness.Config{
		Host: harness.HostVertexMaaS,
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": saADC,
			vertexmaas.EnvVertexMaaSLocation: "us-central1",
		},
		Options: map[string]any{
			"disable_default_adc": true,
		},
	})
	if err != nil {
		t.Fatalf("Open(service_account ADC) err = %v", err)
	}
	defer func() { _ = drvSA.Close() }()
	metaSA := drvSA.DriverMeta()
	wantEP := "https://us-central1-aiplatform.googleapis.com/v1beta1/projects/sa-proj-123/locations/us-central1/endpoints/openapi"
	if !sawAssertion.Load() || !metaSA.Connected || metaSA.Endpoint != wantEP {
		t.Fatalf("service_account open mismatch: sawAssertion=%v meta=%+v wantEP=%q", sawAssertion.Load(), metaSA, wantEP)
	}

	// 2. Broken explicit GOOGLE_APPLICATION_CREDENTIALS fails closed (does not fall through to gcloud).
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := harness.Open(ctx, harness.Config{
		Host:     harness.HostVertexMaaS,
		Endpoint: "https://aiplatform.googleapis.com/v1beta1/projects/p/locations/global/endpoints/openapi",
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": filepath.Join(t.TempDir(), "does-not-exist.json"),
			"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
		},
		Options: map[string]any{
			"gcloud_bin": exe,
		},
	}); !errors.Is(err, vertexmaas.ErrAuthUnavailable) {
		t.Fatalf("broken explicit ADC err = %v, want ErrAuthUnavailable", err)
	}

	// 3. Fallback from failed `gcloud auth application-default` to `gcloud auth print-access-token`.
	tok, err := vertexmaas.ResolveGCPAccessToken(ctx, harness.Config{
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": "",
			"CLOUDSDK_CONFIG":                t.TempDir(),
			"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
			"FAKE_GCLOUD_FAIL_ADC":           "1",
			"FAKE_GCLOUD_USER_TOKEN":         "user-gcloud-tok-99",
		},
		Options: map[string]any{
			"gcloud_bin":          exe,
			"disable_default_adc": true,
		},
	})
	if err != nil || tok != "user-gcloud-tok-99" {
		t.Fatalf("ResolveGCPAccessToken(gcloud user fallback) = (%q, %v), want (\"user-gcloud-tok-99\", nil)", tok, err)
	}
}

func TestITest_Offline_Grok_CrossFamilySwarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Mock GCP OAuth2 token server + authorized_user ADC credentials.
	var oauthHits atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != "1//test-refresh-token" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		oauthHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"gcp-adc-tok-grok-1","expires_in":3600}`)
	}))
	t.Cleanup(oauthSrv.Close)
	adcPath := writeAuthorizedUserADC(t, oauthSrv.URL+"/token", "vertex-grok-proj")

	// 2. Mock OpenAI-compatible Vertex MaaS server driving /mcp execauth tool calls.
	type recordedCall struct {
		model   string
		auth    string
		project string
		tools   []string
	}
	var (
		vertexMu    sync.Mutex
		vertexCalls []recordedCall
	)
	vertexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Role       string `json:"role"`
				Name       string `json:"name"`
				ToolCallID string `json:"tool_call_id"`
				Content    any    `json:"content"`
			} `json:"messages"`
			Tools []struct {
				Type     string `json:"type"`
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var toolNames []string
		for _, tl := range req.Tools {
			toolNames = append(toolNames, tl.Function.Name)
		}
		vertexMu.Lock()
		vertexCalls = append(vertexCalls, recordedCall{
			model:   req.Model,
			auth:    r.Header.Get("Authorization"),
			project: r.Header.Get("X-Goog-User-Project"),
			tools:   toolNames,
		})
		vertexMu.Unlock()

		if r.Header.Get("Authorization") != "Bearer gcp-adc-tok-grok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"bad gcp bearer token"}`)
			return
		}

		toolMsgs := 0
		lastToolOut := ""
		for _, msg := range req.Messages {
			if msg.Role == "tool" {
				toolMsgs++
				lastToolOut, _ = msg.Content.(string)
			}
		}

		w.Header().Set("Content-Type", "application/json")
		switch req.Model {
		case "xai/grok-4":
			if toolMsgs == 0 {
				argsJSON, _ := json.Marshal(map[string]any{
					"task_name": "t_grok_impl",
					"content":   "Implemented Grok ZDR worker module cleanly.",
					"summary":   "Grok worker deliverable",
					"outcome":   "completed",
				})
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":    "chatcmpl-grok-1",
					"model": req.Model,
					"choices": []map[string]any{{
						"index":         0,
						"finish_reason": "tool_calls",
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []map[string]any{{
								"id":   "call-grok-report",
								"type": "function",
								"function": map[string]any{
									"name":      "nex_work_report",
									"arguments": string(argsJSON),
								},
							}},
						},
					}},
					"usage": map[string]any{"prompt_tokens": 140, "completion_tokens": 35},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":    "chatcmpl-grok-2",
				"model": req.Model,
				"choices": []map[string]any{{
					"index":         0,
					"finish_reason": "stop",
					"message": map[string]any{
						"role":    "assistant",
						"content": "Grok worker reported t_grok_impl via /mcp: " + lastToolOut,
					},
				}},
				"usage": map[string]any{"prompt_tokens": 180, "completion_tokens": 25},
			})

		case "google/gemini-2.5-pro":
			switch toolMsgs {
			case 0:
				argsJSON, _ := json.Marshal(map[string]any{"task_name": "t_grok_impl"})
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":    "chatcmpl-goog-1",
					"model": req.Model,
					"choices": []map[string]any{{
						"index":         0,
						"finish_reason": "tool_calls",
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []map[string]any{{
								"id":   "call-goog-read",
								"type": "function",
								"function": map[string]any{
									"name":      "nex_artifact_read",
									"arguments": string(argsJSON),
								},
							}},
						},
					}},
					"usage": map[string]any{"prompt_tokens": 150, "completion_tokens": 20},
				})
			case 1:
				if !strings.Contains(lastToolOut, "Implemented Grok ZDR worker module cleanly.") {
					t.Errorf("expected artifact content in verifier tool output, got %q", lastToolOut)
				}
				argsJSON, _ := json.Marshal(map[string]any{
					"task_name":  "t_grok_impl",
					"dissent":    false,
					"assessment": "Independently verified Grok deliverable via Google Gemini cross-family witness.",
				})
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":    "chatcmpl-goog-2",
					"model": req.Model,
					"choices": []map[string]any{{
						"index":         0,
						"finish_reason": "tool_calls",
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []map[string]any{{
								"id":   "call-goog-review",
								"type": "function",
								"function": map[string]any{
									"name":      "nex_witness_review",
									"arguments": string(argsJSON),
								},
							}},
						},
					}},
					"usage": map[string]any{"prompt_tokens": 220, "completion_tokens": 30},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":    "chatcmpl-goog-3",
					"model": req.Model,
					"choices": []map[string]any{{
						"index":         0,
						"finish_reason": "stop",
						"message": map[string]any{
							"role":    "assistant",
							"content": "Cross-family Gemini witness accepted t_grok_impl.",
						},
					}},
					"usage": map[string]any{"prompt_tokens": 240, "completion_tokens": 18},
				})
			}

		case "google/gemini-2.5-flash":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":    "chatcmpl-sod-standby",
				"model": req.Model,
				"choices": []map[string]any{{
					"index":         0,
					"finish_reason": "stop",
					"message": map[string]any{
						"role":    "assistant",
						"content": "Standing by without reviewing t_sod_check.",
					},
				}},
				"usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 6},
			})

		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `{"error":"unexpected model %q"}`, req.Model)
		}
	}))
	t.Cleanup(vertexSrv.Close)

	// 3. Wire live Swarm Manager + execauth.Issuer + Server (/mcp).
	dir := t.TempDir()
	hmacKey := "vertexmaas-itest-hmac-key-32-bytes!!"
	tok := "vertexmaas-itest-sidecar-token-32b!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	baseSidecarURL := "http://" + ln.Addr().String()
	mcpURL := baseSidecarURL + "/mcp"

	var mgrRef atomic.Pointer[swarm.Manager]
	execTokenResolver := func(convID string) string {
		m := mgrRef.Load()
		if m == nil || convID == "" {
			return ""
		}
		for _, sum := range m.ListSwarmSummaries() {
			snap, ok := m.GetSwarm(sum.SwarmID)
			if !ok || snap == nil {
				continue
			}
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == convID {
					rawTok, _, mintErr := iss.Mint(execauth.MintRequest{
						SwarmID:        snap.SwarmID,
						MemberName:     mem.Name,
						Role:           mem.Role,
						PublicID:       mem.PublicID,
						ConversationID: convID,
					})
					if mintErr == nil {
						return rawTok
					}
				}
			}
		}
		return ""
	}

	drvRaw, err := harness.Open(ctx, harness.Config{
		Host:              harness.HostVertexMaaS,
		Endpoint:          vertexSrv.URL + "/v1",
		MCPURL:            mcpURL,
		ExecTokenResolver: execTokenResolver,
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": adcPath,
			vertexmaas.EnvOpenAIZDRAttested:  "", // Must work without OpenAI ZDR attestation!
		},
		Options: map[string]any{
			"disable_default_adc": true,
		},
	})
	if err != nil {
		t.Fatalf("harness.Open(vertex-maas) err = %v", err)
	}
	drv := drvRaw.(*vertexmaas.Driver)

	mgr, err := swarm.NewManager(drv, dir, dir, nil)
	if err != nil {
		_ = drv.Close()
		t.Fatalf("swarm.NewManager err = %v", err)
	}
	mgr.SetExecAuthIssuer(iss)
	if err := mgr.SetSidecarURL(baseSidecarURL); err != nil {
		t.Fatal(err)
	}
	mgrRef.Store(mgr)

	mcpExec := &mcp.Executor{
		Swarms:   mgr,
		LS:       drv,
		DataDir:  dir,
		Token:    tok,
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}
	srv := server.New(server.Config{
		DataDir: dir,
		Token:   tok,
		HMACKey: hmacKey,
		LS:      drv,
		Swarms:  mgr,
		MCP:     mcpExec,
	})
	httpSrv := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	t.Cleanup(func() {
		_ = httpSrv.Close()
		srv.Close()
		mgr.Close()
		_ = drv.Close()
	})

	// 4. Create swarm, task, Google verifier, and xAI/Grok worker; verify cross-family pairing + MCP execauth settlement.
	coordConv := "conv-coord-grok-crossfamily"
	snapInit, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID:      coordConv,
		Title:                  "Vertex MaaS Grok Cross-Family Swarm",
		GoalPurpose:            "Prove xai/grok-4 worker + google/gemini-2.5-pro verifier settle over /mcp execauth",
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    1,
		AutoSettle:             true,
	})
	if err != nil {
		t.Fatalf("InitSwarm err = %v", err)
	}
	sid := snapInit.SwarmID

	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		Name:               "t_grok_impl",
		Purpose:            "Implement feature using xai/grok-4",
		AcceptanceCriteria: "WorkReport + cross-family Google Gemini witness approval",
	}); err != nil {
		t.Fatalf("CreateTask err = %v", err)
	}

	vGoog, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "v_goog",
		Role:             swarm.RoleVerifier,
		Model:            "google/gemini-2.5-pro",
		ExplicitModelPin: true,
		StartParked:      true,
		Brief:            "Verify Grok deliverables independently",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v_goog) err = %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "w1",
		Role:             swarm.RoleWorker,
		Model:            "xai/grok-4",
		ExplicitModelPin: true,
		TaskName:         "t_grok_impl",
		WitnessStrategy:  "cross_family",
		WitnessCount:     1,
		Brief:            "Implement and report t_grok_impl",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1) err = %v", err)
	}

	if w1.ModelFamily != "xai" {
		t.Fatalf("w1.ModelFamily = %q, want xai", w1.ModelFamily)
	}
	if vGoog.ModelFamily != "google" {
		t.Fatalf("vGoog.ModelFamily = %q, want google", vGoog.ModelFamily)
	}
	if swarm.CrossFamilyPair("xai") != "google" || !swarm.AreCrossFamily(w1.ModelEnum, vGoog.ModelEnum) {
		t.Fatalf("expected xai/grok-4 and google/gemini-2.5-pro to pair cross-family")
	}

	waitUntil(t, 12*time.Second, "task t_grok_impl settled as accepted", func() bool {
		cur, ok := mgr.GetSwarm(sid)
		if !ok || cur == nil {
			return false
		}
		tr := cur.Tasks["t_grok_impl"]
		return tr != nil && tr.Status == swarm.TaskStatusAccepted
	})

	finalSnap, _ := mgr.GetSwarm(sid)
	tr := finalSnap.Tasks["t_grok_impl"]
	if !slices.Contains(tr.RequiredWitnesses, "v_goog") {
		t.Fatalf("RequiredWitnesses = %v, want v_goog", tr.RequiredWitnesses)
	}
	if len(tr.Reviews) != 1 || tr.Reviews[0].Witness != "v_goog" || tr.Reviews[0].Dissent {
		t.Fatalf("unexpected Reviews: %+v", tr.Reviews)
	}
	if vr, err := mgr.VerifySwarmProofs(sid, false); err != nil || !vr.AllVerified {
		t.Fatalf("VerifySwarmProofs failed: err=%v report=%+v", err, vr)
	}

	// Verify fail-closed execauth separation while a task is in reported state:
	// worker cannot self-review and verifier cannot submit a work report.
	if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "v_sod",
		Role:             swarm.RoleVerifier,
		Model:            "google/gemini-2.5-flash",
		ExplicitModelPin: true,
		StartParked:      true,
		Brief:            "Hold reported task for SoD enforcement check",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_sod_check",
		Purpose:      "Verify role/SoD enforcement on /mcp execauth",
		Witnesses:    []string{"v_sod"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_sod_check",
		Assignee:     "w1",
		SuppressWake: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_sod_check",
		Content:      "draft work",
		Summary:      "draft",
	}); err != nil {
		t.Fatal(err)
	}

	w1Tok := execTokenResolver(w1.ConversationID)
	vTok := execTokenResolver(vGoog.ConversationID)
	if w1Tok == "" || vTok == "" {
		t.Fatal("missing execauth tokens for w1 or v_goog")
	}
	callMCP := func(execTok, tool string, args map[string]any) string {
		t.Helper()
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      99,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      tool,
				"arguments": args,
			},
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, mcpURL, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+execTok)
		req.Header.Set("X-Nectere-Exec-Token", execTok)
		resp, err := (&http.Client{Transport: &http.Transport{Proxy: nil}}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return string(raw)
	}
	if out := callMCP(w1Tok, "nex_witness_review", map[string]any{
		"task_name":  "t_sod_check",
		"dissent":    false,
		"assessment": "forged self review",
	}); !strings.Contains(out, `"isError":true`) {
		t.Fatalf("expected worker self-review over /mcp execauth to be rejected, got: %s", out)
	}
	if out := callMCP(vTok, "nex_work_report", map[string]any{
		"task_name": "t_sod_check",
		"content":   "verifier forging work report",
		"summary":   "forged",
	}); !strings.Contains(out, `"isError":true`) {
		t.Fatalf("expected verifier work_report over /mcp execauth to be rejected, got: %s", out)
	}

	// Verify transcripts, usage, ADC OAuth exchange, and OpenAI tool list forwarding.
	if oauthHits.Load() < 1 {
		t.Fatalf("expected >=1 GCP ADC OAuth token exchange, got %d", oauthHits.Load())
	}
	vertexMu.Lock()
	callsCopy := slices.Clone(vertexCalls)
	vertexMu.Unlock()
	if len(callsCopy) < 4 {
		t.Fatalf("expected >=4 Vertex MaaS chat completion calls across worker+verifier tool loops, got %d", len(callsCopy))
	}
	for _, c := range callsCopy {
		if c.project != "vertex-grok-proj" {
			t.Fatalf("expected X-Goog-User-Project=vertex-grok-proj, got %q", c.project)
		}
		if !slices.Contains(c.tools, "nex_work_report") || !slices.Contains(c.tools, "nex_witness_review") {
			t.Fatalf("expected MCP tools forwarded to Vertex MaaS, got %v", c.tools)
		}
	}

	w1Transcript, err := drv.GetTranscript(ctx, w1.ConversationID)
	if err != nil {
		t.Fatalf("GetTranscript(w1) err = %v", err)
	}
	if !slices.ContainsFunc(w1Transcript.Items, func(it harness.TranscriptItem) bool {
		return it.Kind == "tool_call" && it.ToolName == "nex_work_report"
	}) {
		t.Fatalf("w1 transcript missing nex_work_report tool call: %+v", w1Transcript.Items)
	}

	w1Usage, err := drv.GetCascadeTokenUsage(ctx, w1.ConversationID)
	if err != nil || w1Usage.ModelCalls < 2 || w1Usage.InputTokens == 0 || w1Usage.OutputTokens == 0 {
		t.Fatalf("unexpected w1 usage: %+v err=%v", w1Usage, err)
	}
	vUsage, err := drv.GetCascadeTokenUsage(ctx, vGoog.ConversationID)
	if err != nil || vUsage.ModelCalls < 3 || vUsage.InputTokens == 0 || vUsage.OutputTokens == 0 {
		t.Fatalf("unexpected v_goog usage: %+v err=%v", vUsage, err)
	}
}

func TestITest_Offline_GPT6_ZDRFailClosedAndAllow(t *testing.T) {
	ctx := context.Background()

	var vertexHits atomic.Int32
	vertexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vertexHits.Add(1)
		if r.Header.Get("Authorization") != "Bearer fake-gcloud-gpt6-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
			return
		}
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-zdr",
			"model": req.Model,
			"choices": []map[string]any{{
				"index":         0,
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": "completed on " + req.Model,
				},
			}},
			"usage": map[string]any{"prompt_tokens": 50, "completion_tokens": 12},
		})
	}))
	defer vertexSrv.Close()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Fail-closed without NECTERE_OPENAI_ZDR_ATTESTED=1 (including non-"1" values like "false", "true", "0").
	for _, rawVal := range []string{"", "0", "false", "true"} {
		drvRaw, err := harness.Open(ctx, harness.Config{
			Host:     harness.HostVertexMaaS,
			Endpoint: vertexSrv.URL + "/v1",
			ExtraEnv: map[string]string{
				"GOOGLE_APPLICATION_CREDENTIALS": "",
				"CLOUDSDK_CONFIG":                t.TempDir(),
				"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
				"FAKE_GCLOUD_TOKEN":              "fake-gcloud-gpt6-token",
				vertexmaas.EnvOpenAIZDRAttested:  rawVal,
			},
			Options: map[string]any{
				"gcloud_bin":          exe,
				"disable_default_adc": true,
			},
		})
		if err != nil {
			t.Fatalf("Open(zdr=%q) err = %v", rawVal, err)
		}

		// Catalog marks gpt-6.* and gpt-5* Disabled while grok and gpt-oss remain enabled.
		models, err := drvRaw.GetModels(ctx)
		if err != nil {
			t.Fatalf("GetModels(zdr=%q) err = %v", rawVal, err)
		}
		for _, m := range models {
			if strings.Contains(m.ModelEnum, "gpt-6") || strings.Contains(m.ModelEnum, "gpt-5") {
				if !m.Disabled {
					t.Fatalf("expected %q to be Disabled=true when %s=%q", m.ModelEnum, vertexmaas.EnvOpenAIZDRAttested, rawVal)
				}
			}
			if m.ModelEnum == "xai/grok-4" || m.ModelEnum == "openai/gpt-oss-120b-maas" {
				if m.Disabled {
					t.Fatalf("expected ZDR-safe model %q enabled when %s=%q", m.ModelEnum, vertexmaas.EnvOpenAIZDRAttested, rawVal)
				}
			}
		}

		// auto:critical never selects unattested gpt-6.*/gpt-5*.
		crit, err := drvRaw.ResolveModel(ctx, "auto:critical")
		if err != nil || strings.Contains(crit.Enum, "gpt-6") || strings.Contains(crit.Enum, "gpt-5") {
			t.Fatalf("ResolveModel(auto:critical) with zdr=%q = (%+v, %v)", rawVal, crit, err)
		}

		for _, blocked := range []string{
			"gpt-6.3-astra",
			"gpt-6.2-sol",
			"openai/gpt-6.3-astra-xhigh",
			"gpt-5.4",
			"gpt-5.3-codex",
			"gpt-5",
			"gpt-6-oss",
			"gpt-5-oss",
			"xai/gpt-6.3-astra",
		} {
			if _, err := drvRaw.ResolveModel(ctx, blocked); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
				t.Fatalf("ResolveModel(%q) with zdr=%q = %v, want ErrZDRPolicyDenied", blocked, rawVal, err)
			}
			if _, err := drvRaw.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: blocked}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
				t.Fatalf("StartCascade(%q) with zdr=%q = %v, want ErrZDRPolicyDenied", blocked, rawVal, err)
			}
			if err := drvRaw.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "s-pre", PlanModel: blocked, Prompt: "hi"}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
				t.Fatalf("SendUserCascadeMessage(%q) with zdr=%q = %v, want ErrZDRPolicyDenied", blocked, rawVal, err)
			}
		}
		_ = drvRaw.Close()
	}

	// Zero HTTP calls may reach the remote Vertex endpoint for ZDR-blocked requests.
	if vertexHits.Load() != 0 {
		t.Fatalf("expected 0 Vertex HTTP hits for ZDR-blocked models, got %d", vertexHits.Load())
	}

	// 2. ZDR-compliant models (xai/grok-4 and openai/gpt-oss-120b-maas) execute without attestation.
	drvUnattested, err := harness.Open(ctx, harness.Config{
		Host:     harness.HostVertexMaaS,
		Endpoint: vertexSrv.URL + "/v1",
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": "",
			"CLOUDSDK_CONFIG":                t.TempDir(),
			"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
			"FAKE_GCLOUD_TOKEN":              "fake-gcloud-gpt6-token",
			vertexmaas.EnvOpenAIZDRAttested:  "",
		},
		Options: map[string]any{
			"gcloud_bin":          exe,
			"disable_default_adc": true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, allowed := range []string{"xai/grok-4", "openai/gpt-oss-120b-maas", "gpt-oss-20b"} {
		cid, err := drvUnattested.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: allowed})
		if err != nil {
			t.Fatalf("StartCascade(%q) err = %v", allowed, err)
		}
		if err := drvUnattested.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "ping"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(%q) err = %v", allowed, err)
		}
		_, _ = drvUnattested.WaitForConversationFullyIdle(ctx, cid, true)
		snap, err := drvUnattested.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.LastReply != "completed on "+allowed {
			t.Fatalf("snap(%q) = %+v err=%v", allowed, snap, err)
		}
	}
	_ = drvUnattested.Close()

	// 3. Attested (NECTERE_OPENAI_ZDR_ATTESTED=1) allows gpt-6.* and gpt-5*, while still rejecting spoofed vendor prefixes.
	t.Setenv(vertexmaas.EnvOpenAIZDRAttested, "1")
	drvAttested, err := harness.Open(ctx, harness.Config{
		Host:     harness.HostVertexMaaS,
		Endpoint: vertexSrv.URL + "/v1",
		ExtraEnv: map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": "",
			"CLOUDSDK_CONFIG":                t.TempDir(),
			"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
			"FAKE_GCLOUD_TOKEN":              "fake-gcloud-gpt6-token",
		},
		Options: map[string]any{
			"gcloud_bin":          exe,
			"disable_default_adc": true,
		},
	})
	if err != nil {
		t.Fatalf("Open(attested) err = %v", err)
	}
	defer func() { _ = drvAttested.Close() }()

	for _, model := range []string{"gpt-6.3-astra", "openai/gpt-6.2-sol", "gpt-5.4"} {
		res, err := drvAttested.ResolveModel(ctx, model)
		if err != nil || res.Enum == "" {
			t.Fatalf("ResolveModel(%q) attested = (%+v, %v)", model, res, err)
		}
		cid, err := drvAttested.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: model})
		if err != nil {
			t.Fatalf("StartCascade(%q) attested err = %v", model, err)
		}
		if err := drvAttested.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "hello gpt6"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(%q) attested err = %v", model, err)
		}
		_, _ = drvAttested.WaitForConversationFullyIdle(ctx, cid, true)
		snap, err := drvAttested.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.LastReply != "completed on "+model {
			t.Fatalf("snap(%q) attested = %+v err=%v", model, snap, err)
		}
	}

	if err := vertexmaas.ValidateZDRPolicy(vertexmaas.ZDRPolicy{
		Model:             "",
		OpenAIZDRAttested: true,
	}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
		t.Fatalf("expected ValidateZDRPolicy(\"\") fail closed even when attested, got %v", err)
	}
	for _, spoofed := range []string{"xai/gpt-6.3-astra", "anthropic/gpt-oss-120b", "openai/grok-4", "unknown/bad-model"} {
		if _, err := drvAttested.ResolveModel(ctx, spoofed); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
			t.Fatalf("ResolveModel(%q) even when attested = %v, want ErrZDRPolicyDenied", spoofed, err)
		}
	}

	// 4. Explicit config opt-outs must override ambient NECTERE_OPENAI_ZDR_ATTESTED=1 fail-closed.
	optOutCases := []struct {
		name     string
		extraEnv map[string]string
		options  map[string]any
	}{
		{
			name:    "option_bool_false",
			options: map[string]any{"openai_zdr_attested": false},
		},
		{
			name:    "option_string_zero",
			options: map[string]any{"openai_zdr_attested": "0"},
		},
		{
			name:    "option_string_empty",
			options: map[string]any{"openai_zdr_attested": ""},
		},
		{
			name:    "option_env_upper_false",
			options: map[string]any{"NECTERE_OPENAI_ZDR_ATTESTED": false},
		},
		{
			name:    "option_env_lower_zero",
			options: map[string]any{"nectere_openai_zdr_attested": "0"},
		},
		{
			name:    "option_mixed_case_false",
			options: map[string]any{"OpenAI_ZDR_Attested": false},
		},
		{
			name:    "option_invalid_type",
			options: map[string]any{"openai_zdr_attested": 1},
		},
		{
			name:    "option_conflicting_keys_fail_closed",
			options: map[string]any{"openai_zdr_attested": true, "NECTERE_OPENAI_ZDR_ATTESTED": false},
		},
		{
			name:     "extra_env_lowercase_zero",
			extraEnv: map[string]string{"nectere_openai_zdr_attested": "0"},
		},
		{
			name:     "extra_env_padded_zero",
			extraEnv: map[string]string{" NECTERE_OPENAI_ZDR_ATTESTED ": "0"},
		},
		{
			name: "extra_env_conflicting_case_variants_fail_closed",
			extraEnv: map[string]string{
				"nectere_openai_zdr_attested": "0",
				"Nectere_OpenAI_ZDR_Attested": "1",
			},
		},
	}
	hitsBeforeOptOut := vertexHits.Load()
	for _, tc := range optOutCases {
		t.Run("opt_out_"+tc.name, func(t *testing.T) {
			extraEnv := map[string]string{
				"GOOGLE_APPLICATION_CREDENTIALS": "",
				"CLOUDSDK_CONFIG":                t.TempDir(),
				"GO_WANT_FAKE_GCLOUD_HELPER":     "1",
				"FAKE_GCLOUD_TOKEN":              "fake-gcloud-gpt6-token",
			}
			for k, v := range tc.extraEnv {
				extraEnv[k] = v
			}
			opts := map[string]any{
				"gcloud_bin":          exe,
				"disable_default_adc": true,
			}
			for k, v := range tc.options {
				opts[k] = v
			}
			cfg := harness.Config{
				Host:     harness.HostVertexMaaS,
				Endpoint: vertexSrv.URL + "/v1",
				ExtraEnv: extraEnv,
				Options:  opts,
			}
			if vertexmaas.IsConfigZDRAttested(cfg) {
				t.Fatalf("IsConfigZDRAttested = true, want false for %s", tc.name)
			}
			for _, blocked := range []string{"openai/gpt-6.3-astra", "gpt-6.3-astra", "openai/gpt-5.4"} {
				if err := vertexmaas.ValidateModelForConfig(blocked, cfg); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
					t.Fatalf("ValidateModelForConfig(%q) = %v, want ErrZDRPolicyDenied", blocked, err)
				}
			}

			defaultModelOpts := map[string]any{"default_model": "openai/gpt-6.3-astra"}
			for k, v := range opts {
				defaultModelOpts[k] = v
			}
			if _, err := harness.Open(ctx, harness.Config{
				Host:     harness.HostVertexMaaS,
				Endpoint: vertexSrv.URL + "/v1",
				ExtraEnv: extraEnv,
				Options:  defaultModelOpts,
			}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
				t.Fatalf("Open(default_model=openai/gpt-6.3-astra) = %v, want ErrZDRPolicyDenied", err)
			}

			drvOptOut, err := harness.Open(ctx, cfg)
			if err != nil {
				t.Fatalf("Open(opt-out %s) err = %v", tc.name, err)
			}
			defer func() { _ = drvOptOut.Close() }()

			models, err := drvOptOut.GetModels(ctx)
			if err != nil {
				t.Fatalf("GetModels err = %v", err)
			}
			for _, m := range models {
				if (strings.Contains(m.ModelEnum, "gpt-6") || strings.Contains(m.ModelEnum, "gpt-5")) && !m.Disabled {
					t.Fatalf("expected %q Disabled=true under opt-out %s", m.ModelEnum, tc.name)
				}
			}
			crit, err := drvOptOut.ResolveModel(ctx, "auto:critical")
			if err != nil || strings.Contains(crit.Enum, "gpt-6") || strings.Contains(crit.Enum, "gpt-5") {
				t.Fatalf("ResolveModel(auto:critical) = (%+v, %v)", crit, err)
			}
			for _, blocked := range []string{"openai/gpt-6.3-astra", "gpt-6.2-sol", "openai/gpt-5.4"} {
				if _, err := drvOptOut.ResolveModel(ctx, blocked); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
					t.Fatalf("ResolveModel(%q) = %v, want ErrZDRPolicyDenied", blocked, err)
				}
				if _, err := drvOptOut.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: blocked}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
					t.Fatalf("StartCascade(%q) = %v, want ErrZDRPolicyDenied", blocked, err)
				}
				if err := drvOptOut.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "s-optout", PlanModel: blocked, Prompt: "hi"}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
					t.Fatalf("SendUserCascadeMessage(%q) = %v, want ErrZDRPolicyDenied", blocked, err)
				}
			}
		})
	}
	if vertexHits.Load() != hitsBeforeOptOut {
		t.Fatalf("expected 0 Vertex HTTP hits during ZDR opt-out checks, got %d", vertexHits.Load()-hitsBeforeOptOut)
	}

	// 5. Explicit config attestation works when ambient env is unset, while ExtraEnv still beats Options.
	t.Run("explicit_opt_in_and_precedence_without_ambient", func(t *testing.T) {
		t.Setenv(vertexmaas.EnvOpenAIZDRAttested, "")
		optInCfg := harness.Config{Options: map[string]any{"openai_zdr_attested": true}}
		if err := vertexmaas.ValidateModelForConfig("openai/gpt-6.3-astra", optInCfg); err != nil {
			t.Fatalf("ValidateModelForConfig(option true) err = %v", err)
		}
		lowerInCfg := harness.Config{ExtraEnv: map[string]string{"nectere_openai_zdr_attested": "1"}}
		if err := vertexmaas.ValidateModelForConfig("openai/gpt-6.3-astra", lowerInCfg); err != nil {
			t.Fatalf("ValidateModelForConfig(lowercase env 1) err = %v", err)
		}
		envBeatsOptCfg := harness.Config{
			ExtraEnv: map[string]string{"nectere_openai_zdr_attested": "0"},
			Options:  map[string]any{"openai_zdr_attested": true},
		}
		if err := vertexmaas.ValidateModelForConfig("openai/gpt-6.3-astra", envBeatsOptCfg); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
			t.Fatalf("ValidateModelForConfig(extraEnv 0 beats option true) = %v, want ErrZDRPolicyDenied", err)
		}
	})
}

func TestITest_Offline_CodexAPIMode_MockVertex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Mock GCP OAuth2 server + ADC file to mint GCP access token passed as OPENAI_API_KEY.
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"gcp-codex-apimode-token","expires_in":3600}`)
	}))
	defer oauthSrv.Close()
	adcPath := writeAuthorizedUserADC(t, oauthSrv.URL+"/token", "codex-vertex-proj")

	gcpToken, err := vertexmaas.ResolveGCPAccessToken(ctx, harness.Config{
		ExtraEnv: map[string]string{"GOOGLE_APPLICATION_CREDENTIALS": adcPath},
		Options:  map[string]any{"disable_default_adc": true},
	})
	if err != nil || gcpToken != "gcp-codex-apimode-token" {
		t.Fatalf("ResolveGCPAccessToken = (%q, %v)", gcpToken, err)
	}

	// 2. Mock OpenAI-compatible Vertex MaaS server.
	type apiReqRecord struct {
		auth   string
		mcpHdr string
		model  string
		prompt string
	}
	var (
		mu   sync.Mutex
		reqs []apiReqRecord
	)
	vertexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var body struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var prompt string
		if len(body.Messages) > 0 {
			prompt = body.Messages[len(body.Messages)-1].Content
		}
		mu.Lock()
		reqs = append(reqs, apiReqRecord{
			auth:   r.Header.Get("Authorization"),
			mcpHdr: r.Header.Get("X-Codex-Saw-MCP-URL"),
			model:  body.Model,
			prompt: prompt,
		})
		mu.Unlock()

		if r.Header.Get("Authorization") != "Bearer gcp-codex-apimode-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-codex-vmaas",
			"model": body.Model,
			"choices": []map[string]any{{
				"index":         0,
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": "codex-apimode-ok:" + body.Model,
				},
			}},
			"usage": map[string]any{"prompt_tokens": 90, "completion_tokens": 22},
		})
	}))
	defer vertexSrv.Close()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// Set ambient Antigravity host secrets to verify Codex subprocess sanitization strips them.
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "strip-csrf-secret")
	t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "strip-ui-secret")
	t.Setenv("NECTERE_RUNTIME_FILE", "/tmp/strip-runtime.json")

	// Subtest A: ZDR unattested -> gpt-oss-120b-maas succeeds against mock Vertex MaaS, while gpt-6.3-astra fails closed.
	t.Run("unattested_allows_gpt_oss_blocks_gpt6", func(t *testing.T) {
		drv, err := harness.Open(ctx, harness.Config{
			Host:     harness.HostCodex,
			CodexBin: exe,
			MCPURL:   "http://127.0.0.1:45555/mcp",
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_API_VERTEX_HELPER": "1",
				"OPENAI_BASE_URL":                 vertexSrv.URL + "/v1",
				"OPENAI_API_KEY":                  gcpToken,
				vertexmaas.EnvOpenAIZDRAttested:   "0",
			},
		})
		if err != nil {
			t.Fatalf("Open(HostCodex) err = %v", err)
		}
		defer func() { _ = drv.Close() }()

		ossCID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "openai/gpt-oss-120b-maas"})
		if err != nil {
			t.Fatalf("StartCascade(gpt-oss) err = %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: ossCID, Prompt: "verify gpt-oss over codex api mode"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(gpt-oss) err = %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, ossCID, true); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(gpt-oss) err = %v", err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, ossCID)
		if err != nil || snap.LastReply != "codex-apimode-ok:openai/gpt-oss-120b-maas" {
			t.Fatalf("unexpected gpt-oss snap: %+v err=%v", snap, err)
		}

		gpt6CID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "gpt-6.3-astra"})
		if err != nil {
			t.Fatalf("StartCascade(gpt-6.3-astra) err = %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: gpt6CID, Prompt: "should fail ZDR"}); err == nil || !strings.Contains(err.Error(), "zdr") {
			t.Fatalf("expected fail-closed ZDR error for unattested gpt-6.3-astra, got %v", err)
		}
	})

	// Subtest B: Attested via Options["openai_zdr_attested"]=true -> gpt-6.3-astra reaches mock Vertex MaaS.
	t.Run("attested_via_options_allows_gpt6", func(t *testing.T) {
		drv, err := harness.Open(ctx, harness.Config{
			Host:     harness.HostCodex,
			CodexBin: exe,
			MCPURL:   "http://127.0.0.1:45556/mcp",
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_API_VERTEX_HELPER": "1",
				"OPENAI_BASE_URL":                 vertexSrv.URL + "/v1",
				"OPENAI_API_KEY":                  gcpToken,
			},
			Options: map[string]any{
				"openai_zdr_attested": true,
			},
		})
		if err != nil {
			t.Fatalf("Open(HostCodex attested) err = %v", err)
		}
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "gpt-6.3-astra"})
		if err != nil {
			t.Fatalf("StartCascade(gpt-6.3-astra) err = %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "run attested gpt-6.3-astra"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(gpt-6.3-astra) err = %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err != nil {
			t.Fatalf("WaitForConversationFullyIdle err = %v", err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.LastReply != "codex-apimode-ok:gpt-6.3-astra" {
			t.Fatalf("unexpected attested gpt-6 snap: %+v err=%v", snap, err)
		}
	})

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("expected exactly 2 Vertex MaaS requests (unattested gpt-6.3-astra blocked locally), got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].model != "openai/gpt-oss-120b-maas" || reqs[0].mcpHdr != "http://127.0.0.1:45555/mcp" {
		t.Fatalf("unexpected first Codex API-mode request: %+v", reqs[0])
	}
	if reqs[1].model != "gpt-6.3-astra" || reqs[1].mcpHdr != "http://127.0.0.1:45556/mcp" {
		t.Fatalf("unexpected second Codex API-mode request: %+v", reqs[1])
	}
}
