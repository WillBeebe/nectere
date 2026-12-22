package vertexmaas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type capturedLLMRequest struct {
	Raw     []byte
	Decoded chatCompletionReq
}

type mcpToolSpec struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	InputSchema map[string]any `json:"inputSchema"`
}

type toolCallHandler func(name string, args map[string]any) (text string, isErr bool)
type llmScriptHandler func(callIdx int, req chatCompletionReq) (status int, resp chatCompletionResp)

type mockVertexMCPHarness struct {
	server *httptest.Server

	mu         sync.Mutex
	llmReqs    []capturedLLMRequest
	mcpCalls   []string
	llmScript  llmScriptHandler
	toolScript toolCallHandler
	tools      []mcpToolSpec
}

func newMockVertexMCPHarness(t *testing.T, tools []mcpToolSpec, llm llmScriptHandler, toolFn toolCallHandler) *mockVertexMCPHarness {
	t.Helper()
	h := &mockVertexMCPHarness{
		tools:      tools,
		llmScript:  llm,
		toolScript: toolFn,
	}
	if len(h.tools) == 0 {
		h.tools = []mcpToolSpec{
			{Name: "run_build", Description: "Build workspace target", InputSchema: map[string]any{"type": "object"}},
			{Name: "run_tests", Description: "Run package tests", InputSchema: map[string]any{"type": "object"}},
			{Name: "read_file", Description: "Read workspace file", InputSchema: map[string]any{"type": "object"}},
			{Name: "unknown_tool", Description: "Auxiliary tool", InputSchema: map[string]any{"type": "object"}},
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", h.handleMCP)
	mux.HandleFunc("/", h.handleLLM)
	h.server = httptest.NewServer(mux)
	t.Cleanup(h.server.Close)
	return h
}

func (h *mockVertexMCPHarness) newDriver(t *testing.T, hCfg harness.Config, ceCfg ContextElasticConfig, extraOpts ...Option) *Driver {
	t.Helper()
	if hCfg.MCPURL == "" {
		hCfg.MCPURL = h.server.URL + "/mcp"
	}
	if hCfg.Options == nil {
		hCfg.Options = make(map[string]any)
	}
	hCfg.Options["skip_auth_probe"] = true
	opts := []Option{
		WithConfig(hCfg),
		WithEndpoint(h.server.URL + "/v1beta1/projects/p/locations/global/endpoints/openapi"),
		WithHTTPClient(h.server.Client()),
		WithMCPHTTPClient(h.server.Client()),
		WithContextElasticConfig(ceCfg),
	}
	opts = append(opts, extraOpts...)
	d := New(TokenFunc(func(context.Context) (string, error) { return "test-token", nil }), opts...)
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func (h *mockVertexMCPHarness) handleLLM(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var decoded chatCompletionReq
	if err := json.Unmarshal(body, &decoded); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	callIdx := len(h.llmReqs)
	h.llmReqs = append(h.llmReqs, capturedLLMRequest{
		Raw:     bytes.Clone(body),
		Decoded: decoded,
	})
	script := h.llmScript
	h.mu.Unlock()

	status, resp := script(callIdx, decoded)
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	if status != http.StatusOK {
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":"transient failure"}}`, status)
		return
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (h *mockVertexMCPHarness) handleMCP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var rpc struct {
		JSONRPC string         `json:"jsonrpc"`
		ID      any            `json:"id"`
		Method  string         `json:"method"`
		Params  map[string]any `json:"params"`
	}
	if err := json.Unmarshal(body, &rpc); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(mcpSessionHeader, "mcp-sess-test")
	switch rpc.Method {
	case "initialize":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result": map[string]any{
				"protocolVersion": mcpProtocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "mock-mcp", "version": "1.0.0"},
			},
		})
	case "notifications/initialized":
		w.WriteHeader(http.StatusAccepted)
	case "tools/list":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result":  map[string]any{"tools": h.tools},
		})
	case "tools/call":
		name, _ := rpc.Params["name"].(string)
		args, _ := rpc.Params["arguments"].(map[string]any)
		h.mu.Lock()
		h.mcpCalls = append(h.mcpCalls, name)
		fn := h.toolScript
		h.mu.Unlock()
		out, isErr := "", false
		if fn != nil {
			out, isErr = fn(name, args)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": out}},
				"isError": isErr,
			},
		})
	default:
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"error":   map[string]any{"code": -32601, "message": "method not found"},
		})
	}
}

func (h *mockVertexMCPHarness) requests() []capturedLLMRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]capturedLLMRequest, len(h.llmReqs))
	copy(out, h.llmReqs)
	return out
}

func makeToolCall(id, name, args string) chatToolCall {
	var tc chatToolCall
	tc.ID = id
	tc.Type = "function"
	tc.Function.Name = name
	tc.Function.Arguments = args
	return tc
}

func assistantToolResp(promptTok, compTok, cachedTok int64, tcs ...chatToolCall) chatCompletionResp {
	var resp chatCompletionResp
	resp.Choices = append(resp.Choices, struct {
		Index        int         `json:"index"`
		FinishReason string      `json:"finish_reason"`
		Message      chatMessage `json:"message"`
	}{
		Index: 0,
		Message: chatMessage{
			Role:      "assistant",
			ToolCalls: tcs,
		},
	})
	if promptTok > 0 || compTok > 0 || cachedTok > 0 {
		resp.Usage = &struct {
			PromptTokens        int64 `json:"prompt_tokens"`
			CompletionTokens    int64 `json:"completion_tokens"`
			PromptTokensDetails *struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
			CompletionTokensDetails *struct {
				ReasoningTokens int64 `json:"reasoning_tokens"`
			} `json:"completion_tokens_details"`
		}{
			PromptTokens:     promptTok,
			CompletionTokens: compTok,
		}
		if cachedTok > 0 {
			resp.Usage.PromptTokensDetails = &struct {
				CachedTokens int64 `json:"cached_tokens"`
			}{CachedTokens: cachedTok}
		}
	}
	return resp
}

func assistantTextResp(content string, promptTok, compTok int64) chatCompletionResp {
	var resp chatCompletionResp
	resp.Choices = append(resp.Choices, struct {
		Index        int         `json:"index"`
		FinishReason string      `json:"finish_reason"`
		Message      chatMessage `json:"message"`
	}{
		Index: 0,
		Message: chatMessage{
			Role:    "assistant",
			Content: content,
		},
	})
	if promptTok > 0 || compTok > 0 {
		resp.Usage = &struct {
			PromptTokens        int64 `json:"prompt_tokens"`
			CompletionTokens    int64 `json:"completion_tokens"`
			PromptTokensDetails *struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
			CompletionTokensDetails *struct {
				ReasoningTokens int64 `json:"reasoning_tokens"`
			} `json:"completion_tokens_details"`
		}{
			PromptTokens:     promptTok,
			CompletionTokens: compTok,
		}
	}
	return resp
}

func runTurnAndWait(t *testing.T, d *Driver, convID, prompt string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: convID,
		Prompt:    prompt,
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(%s): %v", convID, err)
	}
	if _, err := d.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(%s): %v", convID, err)
	}
}

func largeBuildOutput(label string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "compiling %s/pkg/alpha\n", label)
	fmt.Fprintf(&b, "compiling %s/pkg/beta\n", label)
	for i := 0; i < 24; i++ {
		fmt.Fprintf(&b, "building step %02d: package %s/sub_%02d/worker ok [cached=false, elapsed=12ms]\n", i, label, i)
	}
	fmt.Fprintf(&b, "build succeeded for //%s/cmd/worker\n", label)
	return b.String()
}

func largeFailedTestOutput() string {
	var b strings.Builder
	for i := 0; i < 18; i++ {
		fmt.Fprintf(&b, "=== RUN   TestPassingUnit_%02d\n--- PASS: TestPassingUnit_%02d (0.00s)\n", i, i)
	}
	b.WriteString("=== RUN   TestWorkerInvariant\n    worker_test.go:42: expected rev 2, got 1\n--- FAIL: TestWorkerInvariant (0.01s)\n")
	b.WriteString("=== RUN   TestRestoreBoundary\n    restore_test.go:88: expected ZDR denial, got nil\n--- FAIL: TestRestoreBoundary (0.02s)\n")
	for i := 18; i < 26; i++ {
		fmt.Fprintf(&b, "=== RUN   TestPassingUnit_%02d\n--- PASS: TestPassingUnit_%02d (0.00s)\n", i, i)
	}
	b.WriteString("FAIL\tgithub.com/example/worker\t0.14s\n")
	return b.String()
}

func threeRoundConversationScript(buildOut, testOut, readOut string) (llmScriptHandler, toolCallHandler) {
	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		switch callIdx {
		case 0:
			return http.StatusOK, assistantToolResp(40, 10, 16, makeToolCall("call-build-1", "run_build", `{"target":"//pkg/worker"}`))
		case 1:
			return http.StatusOK, assistantToolResp(280, 12, 0, makeToolCall("call-test-1", "run_tests", `{"target":"./pkg/worker"}`))
		case 2:
			return http.StatusOK, assistantToolResp(520, 12, 0, makeToolCall("call-read-1", "read_file", `{"path":"repo/pkg/worker.go"}`))
		case 3:
			return http.StatusOK, assistantToolResp(640, 12, 0, makeToolCall("call-read-2", "read_file", `{"path":"repo/pkg/worker.go"}`))
		default:
			return http.StatusOK, assistantTextResp("done inspecting build and tests", 700, 15)
		}
	}
	toolFn := func(name string, args map[string]any) (string, bool) {
		switch name {
		case "run_build":
			return buildOut, false
		case "run_tests":
			return testOut, true
		case "read_file":
			return readOut, false
		default:
			return "ok", false
		}
	}
	return llm, toolFn
}

func TestContextElastic_OffModeByteIdenticalOutboundHTTP(t *testing.T) {
	buildOut := largeBuildOutput("vmaas")
	testOut := largeFailedTestOutput()
	readOut := strings.Repeat("package worker\nfunc KeepAlive() bool { return true }\n", 12)

	// Invalid mode fails closed in Open().
	_, err := Open(context.Background(), harness.Config{
		Options: map[string]any{
			"context_elastic_mode": "not_a_mode",
			"skip_auth_probe":      true,
			"endpoint":             "http://127.0.0.1:1",
		},
	})
	if err == nil {
		t.Fatal("Open() with invalid context_elastic_mode must fail closed")
	}

	runConv := func(mode contextelastic.Mode, useOptionMode bool) [][]byte {
		llm, toolFn := threeRoundConversationScript(buildOut, testOut, readOut)
		mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
		hCfg := harness.Config{}
		ceCfg := ContextElasticConfig{}
		if useOptionMode {
			hCfg.Options = map[string]any{"context_elastic_mode": string(mode)}
		} else {
			ceCfg.Mode = mode
		}
		d := mh.newDriver(t, hCfg, ceCfg)
		cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		runTurnAndWait(t, d, cid, "check build and tests")
		runTurnAndWait(t, d, cid, "confirm final answer")

		reqs := mh.requests()
		raw := make([][]byte, len(reqs))
		for i, r := range reqs {
			raw[i] = r.Raw
		}
		return raw
	}

	baseReqs := runConv("", false)
	explicitOffReqs := runConv(contextelastic.ModeOff, false)
	optOffReqs := runConv(contextelastic.ModeOff, true)

	if len(baseReqs) != 6 {
		t.Fatalf("expected 6 outbound LLM calls across two turns, got %d", len(baseReqs))
	}
	for i := range baseReqs {
		if !bytes.Equal(baseReqs[i], explicitOffReqs[i]) {
			t.Fatalf("request %d mismatch between default and explicit ModeOff:\nbase=%s\noff =%s", i, baseReqs[i], explicitOffReqs[i])
		}
		if !bytes.Equal(baseReqs[i], optOffReqs[i]) {
			t.Fatalf("request %d mismatch between default and config option ModeOff:\nbase=%s\nopt =%s", i, baseReqs[i], optOffReqs[i])
		}
	}
}

func TestContextElastic_DefaultModeOffSentinelIsProductionRef(t *testing.T) {
	resolved, err := resolveContextElasticConfig(ContextElasticConfig{}, harness.Config{})
	if err != nil {
		t.Fatalf("resolveContextElasticConfig zero-value: %v", err)
	}
	if resolved.Mode != contextelastic.ModeOff {
		t.Fatalf("resolved.Mode = %q, want %q", resolved.Mode, contextelastic.ModeOff)
	}
	if resolved.Arm != contextelastic.ArmProductionRef {
		t.Fatalf("resolved.Arm = %q, want %q", resolved.Arm, contextelastic.ArmProductionRef)
	}

	d := New(TokenFunc(func(context.Context) (string, error) { return "test-token", nil }))
	t.Cleanup(func() { _ = d.Close() })
	cfg := d.contextElasticConfig()
	if cfg.Mode != contextelastic.ModeOff || cfg.Arm != contextelastic.ArmProductionRef {
		t.Fatalf("driver default config = (mode=%q, arm=%q), want (off, production_ref)", cfg.Mode, cfg.Arm)
	}
}

func TestContextElastic_ShadowModeByteIdenticalWithPreviewDeltas(t *testing.T) {
	buildOut := largeBuildOutput("shadow")
	testOut := largeFailedTestOutput()
	readOut := strings.Repeat("package worker\nconst rev = 1\n", 14)

	runBase := func() [][]byte {
		llm, toolFn := threeRoundConversationScript(buildOut, testOut, readOut)
		mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
		d := mh.newDriver(t, harness.Config{
			ExtraEnv: map[string]string{"NECTERE_OPENAI_ZDR_ATTESTED": "0"},
		}, ContextElasticConfig{})
		cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		runTurnAndWait(t, d, cid, "check shadow parity")
		reqs := mh.requests()
		out := make([][]byte, len(reqs))
		for i, r := range reqs {
			out[i] = r.Raw
		}
		return out
	}

	baseReqs := runBase()

	llm, toolFn := threeRoundConversationScript(buildOut, testOut, readOut)
	mhShadow := newMockVertexMCPHarness(t, nil, llm, toolFn)
	dShadow := mhShadow.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode:                 contextelastic.ModeShadow,
		ElasticTargetTokens:  60,
		KeepRecentExplicit:   true,
		KeepRecentToolGroups: 1,
	})
	cid, err := dShadow.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
	if err != nil {
		t.Fatal(err)
	}
	runTurnAndWait(t, dShadow, cid, "check shadow parity")

	shadowReqs := mhShadow.requests()
	if len(shadowReqs) != len(baseReqs) {
		t.Fatalf("shadow request count = %d, want %d", len(shadowReqs), len(baseReqs))
	}
	for i := range baseReqs {
		if !bytes.Equal(baseReqs[i], shadowReqs[i].Raw) {
			t.Fatalf("shadow request %d altered outbound HTTP bytes:\nbase  =%s\nshadow=%s", i, baseReqs[i], shadowReqs[i].Raw)
		}
	}

	snap, err := dShadow.ContextElasticInspect(cid)
	if err != nil {
		t.Fatalf("ContextElasticInspect: %v", err)
	}
	if len(snap.RoundProjections) != len(baseReqs) {
		t.Fatalf("expected %d round projections, got %d", len(baseReqs), len(snap.RoundProjections))
	}
	sawDelta, sawAdmit, sawDemote := false, false, false
	for _, rp := range snap.RoundProjections {
		if !rp.ShadowOnly {
			t.Fatalf("expected ShadowOnly=true on round %+v", rp.Key)
		}
		if rp.Mutated {
			t.Fatalf("shadow round projection must not mark Mutated=true: %+v", rp.Key)
		}
		if rp.PreviewDeltaBytes > 0 && rp.PreviewDeltaTokens > 0 {
			sawDelta = true
		}
		if len(rp.AdmittedBlocks) > 0 {
			sawAdmit = true
		}
		if len(rp.DemotedGroupIDs) > 0 {
			sawDemote = true
		}
	}
	if !sawDelta || !sawAdmit || !sawDemote {
		t.Fatalf("expected shadow previews with positive byte/token delta, admissions, and demotions; got delta=%v admit=%v demote=%v (%+v)",
			sawDelta, sawAdmit, sawDemote, snap.RoundProjections)
	}
	if len(snap.NormalizedUsages) != len(baseReqs) {
		t.Fatalf("expected %d normalized usages, got %d", len(baseReqs), len(snap.NormalizedUsages))
	}
	for _, rcpt := range snap.Receipts {
		if rcpt.State != contextelastic.EffectUnchanged {
			t.Fatalf("shadow receipt must stay EffectUnchanged, got %s", rcpt.State)
		}
	}

	// Canonical transcript retains untouched raw outputs.
	tr, err := dShadow.GetTranscript(context.Background(), cid)
	if err != nil {
		t.Fatal(err)
	}
	foundRawBuild := false
	for _, it := range tr.Items {
		if it.Kind == "tool_call" && it.ToolName == "run_build" && it.Text == buildOut {
			foundRawBuild = true
		}
	}
	if !foundRawBuild {
		t.Fatal("canonical Transcript must preserve untouched raw build tool output")
	}
}

func TestContextElastic_AdmissionHookWithScopeHandlePreservesCanonical(t *testing.T) {
	buildOut := largeBuildOutput("admit")
	testOut := largeFailedTestOutput()
	readOut := strings.Repeat("package worker\nfunc Validate() error { return nil }\n", 14)

	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		switch callIdx {
		case 0:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-b1", "run_build", `{"target":"//pkg/a"}`))
		case 1:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-b-exact", "run_build", `{"target":"//pkg/exact","exact_content":true}`))
		case 2:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-t1", "run_tests", `{"target":"./pkg/a"}`))
		case 3:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-r1", "read_file", `{"path":"repo/pkg/a.go"}`))
		case 4:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-r2", "read_file", `{"path":"repo/pkg/a.go"}`))
		default:
			return http.StatusOK, assistantTextResp("admission verified", 0, 0)
		}
	}
	toolFn := func(name string, args map[string]any) (string, bool) {
		switch name {
		case "run_build":
			return buildOut, false
		case "run_tests":
			return testOut, true
		case "read_file":
			return readOut, false
		default:
			return "plain", false
		}
	}

	mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
	d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode: contextelastic.ModeExperiment,
		Toggles: contextelastic.FeatureToggles{
			Admission: true,
		},
	})
	cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
	if err != nil {
		t.Fatal(err)
	}
	runTurnAndWait(t, d, cid, "verify typed admission")

	reqs := mh.requests()
	if len(reqs) < 6 {
		t.Fatalf("expected >= 6 rounds, got %d", len(reqs))
	}
	finalReq := reqs[len(reqs)-1].Decoded

	findToolMsg := func(callID string) string {
		for _, m := range finalReq.Messages {
			if m.Role == "tool" && m.ToolCallID == callID {
				return extractMessageText(m.Content)
			}
		}
		return ""
	}

	hasRetrievalFooter := func(s string) bool {
		return strings.Contains(s, "retrieval:") && strings.Contains(s, "restore_ref") && strings.Contains(s, "handle=")
	}

	buildOutbound := findToolMsg("call-b1")
	if len(buildOutbound) >= len(buildOut) || !hasRetrievalFooter(buildOutbound) || !strings.Contains(buildOutbound, "scope=") {
		t.Fatalf("build_success tool output not shortened with ScopeHandle:\ngot=%q\norigLen=%d", buildOutbound, len(buildOut))
	}
	if gotExact := findToolMsg("call-b-exact"); gotExact != buildOut {
		t.Fatalf("exact_content build output must pass through unchanged, got len=%d want=%d", len(gotExact), len(buildOut))
	}
	testOutbound := findToolMsg("call-t1")
	if len(testOutbound) >= len(testOut) || !strings.Contains(testOutbound, "TestWorkerInvariant") || !strings.Contains(testOutbound, "TestRestoreBoundary") || !hasRetrievalFooter(testOutbound) {
		t.Fatalf("failed_test output must shorten while keeping all failure details + ScopeHandle:\ngot=%q", testOutbound)
	}
	if gotR1 := findToolMsg("call-r1"); gotR1 != readOut {
		t.Fatalf("first read_file must remain unshortened, got len=%d want=%d", len(gotR1), len(readOut))
	}
	if gotR2 := findToolMsg("call-r2"); len(gotR2) >= len(readOut) || !hasRetrievalFooter(gotR2) {
		t.Fatalf("second unchanged read_file must be shortened with ScopeHandle:\ngot=%q", gotR2)
	}

	// Canonical st.messages and Transcript MUST stay 100% untouched.
	d.mu.Lock()
	canonicalMsgs := cloneChatMessages(d.sessions[cid].messages)
	d.mu.Unlock()
	expectedByCall := map[string]string{
		"call-b1":      buildOut,
		"call-b-exact": buildOut,
		"call-t1":      testOut,
		"call-r1":      readOut,
		"call-r2":      readOut,
	}
	for callID, wantText := range expectedByCall {
		found := false
		for _, cm := range canonicalMsgs {
			if cm.ToolCallID == callID {
				found = true
				if got := extractMessageText(cm.Content); got != wantText {
					t.Fatalf("canonical st.messages[%s] mutated!", callID)
				}
			}
		}
		if !found {
			t.Fatalf("missing %s in canonical st.messages", callID)
		}
	}

	snap, err := d.ContextElasticInspect(cid)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.ActiveHandleIDs) < 3 {
		t.Fatalf("expected active handles stored for admitted/observed outputs, got %v", snap.ActiveHandleIDs)
	}
	tr, err := d.GetTranscript(context.Background(), cid)
	if err != nil {
		t.Fatal(err)
	}
	trByID := make(map[string]string, len(tr.Items))
	for _, it := range tr.Items {
		trByID[it.ID] = it.Text
	}
	for callID, wantText := range expectedByCall {
		if trByID[callID] != wantText {
			t.Fatalf("canonical GetTranscript[%s] mutated or missing: gotLen=%d wantLen=%d", callID, len(trByID[callID]), len(wantText))
		}
	}
}

func TestContextElastic_AtomicToolGroupProjectionAndPins(t *testing.T) {
	largeToolPayload := strings.Repeat("payload line for context group projection\n", 18)

	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		switch callIdx {
		case 0:
			// Parallel tool calls forming group grp_1_0 (asst + 2 tools).
			return http.StatusOK, assistantToolResp(0, 0, 0,
				makeToolCall("call-p1", "unknown_tool", `{"n":1}`),
				makeToolCall("call-p2", "unknown_tool", `{"n":2}`),
			)
		case 1:
			// Round 1 consumes grp_1_0 and opens grp_1_1 (unconsumed).
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-p3", "unknown_tool", `{"n":3}`))
		default:
			return http.StatusOK, assistantTextResp("projection ok", 0, 0)
		}
	}
	toolFn := func(name string, args map[string]any) (string, bool) {
		return fmt.Sprintf("tool=%v %s", args["n"], largeToolPayload), false
	}

	mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
	d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode: contextelastic.ModeExperiment,
		Toggles: contextelastic.FeatureToggles{
			Projection: true,
		},
		ElasticTargetTokens:  40,
		KeepRecentToolGroups: 0,
		KeepRecentExplicit:   true,
	})
	cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		RequestedModel: "xai/grok-4",
		Tags:           []string{"swarm:swm-test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	runTurnAndWait(t, d, cid, "pinned user prompt")

	reqs := mh.requests()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 rounds, got %d", len(reqs))
	}
	round2 := reqs[2].Decoded
	if !validateAtomicPairing(round2.Messages) {
		t.Fatalf("round 2 outbound messages broke atomic tool-call/tool-result pairing: %+v", round2.Messages)
	}

	hasUser, hasP1, hasP2, hasP3 := false, false, false, false
	for _, m := range round2.Messages {
		if m.Role == "user" && extractMessageText(m.Content) == "pinned user prompt" {
			hasUser = true
		}
		for _, tc := range m.ToolCalls {
			switch tc.ID {
			case "call-p1":
				hasP1 = true
			case "call-p2":
				hasP2 = true
			case "call-p3":
				hasP3 = true
			}
		}
		if m.Role == "tool" {
			switch m.ToolCallID {
			case "call-p1":
				hasP1 = true
			case "call-p2":
				hasP2 = true
			case "call-p3":
				hasP3 = true
			}
		}
	}
	if !hasUser {
		t.Fatal("TierL0 user message must stay pinned")
	}
	if hasP1 || hasP2 {
		t.Fatalf("consumed parallel group grp_1_0 must be demoted atomically; hasP1=%v hasP2=%v msgs=%+v", hasP1, hasP2, round2.Messages)
	}
	if !hasP3 {
		t.Fatal("unconsumed current tool group grp_1_1 must remain in outbound request")
	}

	// Partial / unpaired tool group protection unit check.
	partialMsgs := []chatMessage{
		{Role: "user", Content: "u"},
		{Role: "assistant", ToolCalls: []chatToolCall{
			makeToolCall("c1", "unknown_tool", "{}"),
			makeToolCall("c2", "unknown_tool", "{}"),
		}},
		{Role: "tool", ToolCallID: "c1", Name: "unknown_tool", Content: "only one response"},
		{Role: "assistant", Content: "follow-up"},
	}
	groups, skipped := parseCanonicalToolGroups(partialMsgs)
	if len(groups) != 1 || groups[0].complete || len(skipped) != 1 {
		t.Fatalf("expected 1 incomplete partial group skipped, got groups=%+v skipped=%v", groups, skipped)
	}

	// Verifier session stays read-only and unmutated even in ModeExperiment.
	verID, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		RequestedModel: "xai/grok-4",
		Tags:           []string{"role:verifier"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if caps := d.ContextCapabilities(verID); caps.Has(contextelastic.CapProjectMessages) || caps.Has(contextelastic.CapAdmitOwned) {
		t.Fatalf("verifier session must permanently disable admit/project caps: %+v", caps)
	}
}

func TestContextElastic_RetryKeyedViewReuseAndInvalidation(t *testing.T) {
	buildOut := largeBuildOutput("retry")

	// Subtest A: transient 503 retry reuses keyed projection byte-identically.
	t.Run("reuse_on_503_retry", func(t *testing.T) {
		llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
			switch callIdx {
			case 0:
				return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-r-b1", "run_build", `{"target":"//pkg/r"}`))
			case 1:
				return http.StatusServiceUnavailable, chatCompletionResp{}
			default:
				return http.StatusOK, assistantTextResp("recovered", 0, 0)
			}
		}
		mh := newMockVertexMCPHarness(t, nil, llm, func(name string, args map[string]any) (string, bool) {
			return buildOut, false
		})
		d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
			Mode: contextelastic.ModeExperiment,
			Toggles: contextelastic.FeatureToggles{
				Admission: true,
			},
			MaxRequestRetries: 1,
		})
		cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		runTurnAndWait(t, d, cid, "trigger transient 503")

		reqs := mh.requests()
		if len(reqs) != 3 {
			t.Fatalf("expected 3 HTTP calls (round0, round1 attempt0 503, round1 attempt1 200), got %d", len(reqs))
		}
		if !bytes.Equal(reqs[1].Raw, reqs[2].Raw) {
			t.Fatalf("retry attempt must reuse exact outbound HTTP bytes:\nattempt0=%s\nattempt1=%s", reqs[1].Raw, reqs[2].Raw)
		}
		snap, err := d.ContextElasticInspect(cid)
		if err != nil {
			t.Fatal(err)
		}
		var retriedProj *RoundProjection
		for i := range snap.RoundProjections {
			rp := &snap.RoundProjections[i]
			if rp.Key.Round == 1 && rp.Key.Attempt == 1 {
				retriedProj = rp
				break
			}
		}
		if retriedProj == nil || !retriedProj.CacheReused || retriedProj.ReusedFromAttempt != 0 {
			t.Fatalf("expected CacheReused=true ReusedFromAttempt=0 on round=1 attempt=1, got %+v", snap.RoundProjections)
		}
	})

	// Subtest B: invalidation (via RestoreContextBlock) bumps sourceRev and forces recomputation on retry.
	t.Run("recompute_when_invalidated_on_retry", func(t *testing.T) {
		var drv *Driver
		llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
			switch callIdx {
			case 0:
				return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-inv-b1", "run_build", `{"target":"//pkg/inv"}`))
			case 1:
				return http.StatusServiceUnavailable, chatCompletionResp{}
			default:
				return http.StatusOK, assistantTextResp("restored retry ok", 0, 0)
			}
		}
		mh := newMockVertexMCPHarness(t, nil, llm, func(name string, args map[string]any) (string, bool) {
			return buildOut, false
		})
		var revBefore, revAfter uint64
		drv = mh.newDriver(t, harness.Config{}, ContextElasticConfig{
			Mode: contextelastic.ModeExperiment,
			Toggles: contextelastic.FeatureToggles{
				Admission: true,
			},
			MaxRequestRetries: 1,
			OnRetryAttempt: func(convID string, turnGen uint64, round, attempt int) {
				snap, _ := drv.ContextElasticInspect(convID)
				revBefore = snap.SourceRev
				if _, err := drv.RestoreContextBlock(context.Background(), convID, RestoreBlockRequest{
					BlockID:               "blk_msg_2",
					ExpectedSourceVersion: 1,
				}); err != nil {
					t.Errorf("RestoreContextBlock in OnRetryAttempt: %v", err)
				}
				snap2, _ := drv.ContextElasticInspect(convID)
				revAfter = snap2.SourceRev
			},
		})
		cid, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		runTurnAndWait(t, drv, cid, "retry with restore invalidation")

		reqs := mh.requests()
		if len(reqs) != 3 {
			t.Fatalf("expected 3 HTTP calls, got %d", len(reqs))
		}
		if bytes.Equal(reqs[1].Raw, reqs[2].Raw) {
			t.Fatal("invalidated retry must recompute outbound HTTP payload with restored full text")
		}
		if !bytes.Contains(reqs[2].Raw, []byte("build succeeded for //retry/cmd/worker")) || !strings.Contains(string(reqs[2].Raw), "step 23") {
			t.Fatalf("expected recomputed retry request to re-materialize restored full build output, got %s", reqs[2].Raw)
		}
		if revAfter <= revBefore {
			t.Fatalf("expected SourceRev to advance on invalidation: before=%d after=%d", revBefore, revAfter)
		}
		snap, err := drv.ContextElasticInspect(cid)
		if err != nil {
			t.Fatal(err)
		}
		for _, rp := range snap.RoundProjections {
			if rp.Key.Round == 1 && rp.Key.Attempt == 1 && rp.CacheReused {
				t.Fatalf("invalidated retry round must NOT report CacheReused=true: %+v", rp)
			}
		}
	})

	// Subtest C: explicit projection invalidation / source update bumps sourceRev on retry.
	t.Run("recompute_on_explicit_invalidation_on_retry", func(t *testing.T) {
		var drv *Driver
		llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
			switch callIdx {
			case 0:
				return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-inv2-b1", "run_build", `{"target":"//pkg/inv2"}`))
			case 1:
				return http.StatusServiceUnavailable, chatCompletionResp{}
			default:
				return http.StatusOK, assistantTextResp("invalidated retry ok", 0, 0)
			}
		}
		mh := newMockVertexMCPHarness(t, nil, llm, func(name string, args map[string]any) (string, bool) {
			return buildOut, false
		})
		var revBefore, revAfter uint64
		drv = mh.newDriver(t, harness.Config{}, ContextElasticConfig{
			Mode: contextelastic.ModeExperiment,
			Toggles: contextelastic.FeatureToggles{
				Admission: true,
			},
			MaxRequestRetries: 1,
			OnRetryAttempt: func(convID string, turnGen uint64, round, attempt int) {
				snap, _ := drv.ContextElasticInspect(convID)
				revBefore = snap.SourceRev
				if err := drv.InvalidateSessionProjection(convID, "manual_test_invalidation"); err != nil {
					t.Errorf("InvalidateSessionProjection: %v", err)
				}
				snap2, _ := drv.ContextElasticInspect(convID)
				revAfter = snap2.SourceRev
			},
		})
		cid, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		runTurnAndWait(t, drv, cid, "retry with explicit invalidation")

		if revAfter <= revBefore {
			t.Fatalf("expected SourceRev increment on InvalidateSessionProjection: before=%d after=%d", revBefore, revAfter)
		}
		snap, err := drv.ContextElasticInspect(cid)
		if err != nil {
			t.Fatal(err)
		}
		sawFreshAttempt := false
		for _, rp := range snap.RoundProjections {
			if rp.Key.Round == 1 && rp.Key.Attempt == 1 {
				sawFreshAttempt = true
				if rp.CacheReused || rp.Key.SourceRev != revAfter {
					t.Fatalf("invalidated retry must recompute fresh projection at rev=%d, got %+v", revAfter, rp)
				}
			}
		}
		if !sawFreshAttempt {
			t.Fatalf("missing retry round projection at round=1 attempt=1: %+v", snap.RoundProjections)
		}
	})
}

func TestContextElastic_ForkInheritsLawfulProjectionAndIsolatesScope(t *testing.T) {
	largeOldPayload := strings.Repeat("old parallel group evidence line\n", 18)
	buildOut := largeBuildOutput("forksurvive")

	var mu sync.Mutex
	phase := "parent"
	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		mu.Lock()
		curPhase := phase
		mu.Unlock()
		if curPhase != "parent" {
			return http.StatusOK, assistantTextResp("child response", 0, 0)
		}
		switch callIdx {
		case 0:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-old-1", "unknown_tool", `{"k":"old"}`))
		case 1:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-surv-b1", "run_build", `{"target":"//pkg/survive"}`))
		default:
			return http.StatusOK, assistantTextResp("parent finished", 0, 0)
		}
	}
	toolFn := func(name string, args map[string]any) (string, bool) {
		if name == "run_build" {
			return buildOut, false
		}
		return largeOldPayload, false
	}

	mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
	d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode: contextelastic.ModeExperiment,
		Toggles: contextelastic.FeatureToggles{
			Admission:  true,
			Projection: true,
		},
		ElasticTargetTokens:  40,
		KeepRecentToolGroups: 1,
		KeepRecentExplicit:   true,
	})

	parentID, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		RequestedModel: "xai/grok-4",
		Tags:           []string{"swarm:swm-fork", "context-scope:alpha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	runTurnAndWait(t, d, parentID, "parent turn 1")

	parentSnap, err := d.ContextElasticInspect(parentID)
	if err != nil {
		t.Fatal(err)
	}
	var parentSurviveHandle string
	demotedOld := false
	for _, rec := range parentSnap.InventoryRecords {
		if rec.Meta.BlockID == "blk_msg_2" && rec.Meta.Tier == contextelastic.TierL3 {
			demotedOld = true
		}
		if rec.Meta.BlockID == "blk_msg_4" {
			parentSurviveHandle = rec.Meta.Scope.HandleID
			if !rec.Meta.Shortened {
				t.Fatalf("expected parent blk_msg_4 (build_success) to be shortened: %+v", rec.Meta)
			}
		}
	}
	if !demotedOld || parentSurviveHandle == "" {
		t.Fatalf("expected parent demoted old group and shortened surviving block; demotedOld=%v handle=%q", demotedOld, parentSurviveHandle)
	}

	mu.Lock()
	phase = "child"
	mu.Unlock()

	// Case A: Same-scope fork inherits demotion (no reintroduction) + admitted view + restore handle.
	sameScopeChild, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		ForkFromID: parentID,
		Tags:       []string{"swarm:swm-fork", "context-scope:alpha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	beforeCount := len(mh.requests())
	runTurnAndWait(t, d, sameScopeChild, "same scope child turn")
	childReqs := mh.requests()[beforeCount:]
	if len(childReqs) != 1 {
		t.Fatalf("expected 1 child LLM call, got %d", len(childReqs))
	}
	for _, m := range childReqs[0].Decoded.Messages {
		if m.ToolCallID == "call-old-1" || (len(m.ToolCalls) > 0 && m.ToolCalls[0].ID == "call-old-1") {
			t.Fatal("same-scope fork reintroduced parent's evicted tool group!")
		}
		if m.ToolCallID == "call-surv-b1" {
			txt := extractMessageText(m.Content)
			if len(txt) >= len(buildOut) || !strings.Contains(txt, "retrieval:") || !strings.Contains(txt, "restore_ref") {
				t.Fatalf("same-scope fork must preserve admitted shortened view until restored, got %q", txt)
			}
		}
	}
	restSame, err := d.RestoreContextBlock(context.Background(), sameScopeChild, RestoreBlockRequest{
		BlockID:               "blk_msg_4",
		ExpectedSourceVersion: 1,
	})
	if err != nil || !restSame.ExactVersionMatched || string(restSame.Payload) != buildOut {
		t.Fatalf("same-scope fork restore failed: err=%v matched=%v len=%d", err, restSame.ExactVersionMatched, len(restSame.Payload))
	}

	// Case B: Cross-scope fork does NOT reintroduce evictions, clears un-restorable
	// admitted views referencing parent handles, and fails closed on restore.
	crossScopeChild, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		ForkFromID: parentID,
		Tags:       []string{"swarm:swm-fork", "context-scope:beta"},
	})
	if err != nil {
		t.Fatal(err)
	}
	preCrossSnap, err := d.ContextElasticInspect(crossScopeChild)
	if err != nil {
		t.Fatal(err)
	}
	if len(preCrossSnap.ActiveHandleIDs) != 0 {
		t.Fatalf("cross-scope fork must inherit zero parent active handles at fork time, got %v", preCrossSnap.ActiveHandleIDs)
	}
	beforeCross := len(mh.requests())
	runTurnAndWait(t, d, crossScopeChild, "cross scope child turn")
	crossReqs := mh.requests()[beforeCross:]
	sawCrossSurviveFull := false
	for _, m := range crossReqs[0].Decoded.Messages {
		if m.ToolCallID == "call-old-1" || (len(m.ToolCalls) > 0 && m.ToolCalls[0].ID == "call-old-1") {
			t.Fatal("cross-scope fork reintroduced parent's evicted tool group!")
		}
		if m.ToolCallID == "call-surv-b1" {
			txt := extractMessageText(m.Content)
			if strings.Contains(txt, parentSurviveHandle) || strings.Contains(txt, "restore_ref") {
				t.Fatalf("cross-scope fork served shortened view with un-restorable parent handle: %q", txt)
			}
			if txt == buildOut {
				sawCrossSurviveFull = true
			}
		}
	}
	if !sawCrossSurviveFull {
		t.Fatal("cross-scope fork must serve canonical unshortened text for non-demoted parent block")
	}
	crossSnap, err := d.ContextElasticInspect(crossScopeChild)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(crossSnap.ActiveHandleIDs, parentSurviveHandle) {
		t.Fatalf("cross-scope fork must not hold parent handle %q: %v", parentSurviveHandle, crossSnap.ActiveHandleIDs)
	}
	for _, rec := range crossSnap.InventoryRecords {
		if rec.Meta.BlockID == "blk_msg_4" {
			if rec.Meta.Shortened || rec.Meta.RestoreAvailable || !rec.Meta.Scope.Revoked {
				t.Fatalf("cross-scope blk_msg_4 must clear Shortened/RestoreAvailable and mark Revoked: %+v", rec.Meta)
			}
		}
	}
	if _, err := d.RestoreContextBlock(context.Background(), crossScopeChild, RestoreBlockRequest{
		HandleID:              parentSurviveHandle,
		ExpectedSourceVersion: 1,
	}); err == nil {
		t.Fatal("cross-scope fork must fail closed when restoring parent handle")
	}

	// Case C: Verifier fork receives original unshortened canonical evidence.
	verifierChild, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		ForkFromID: parentID,
		Tags:       []string{"swarm:swm-fork", "context-scope:alpha", "role:verifier"},
	})
	if err != nil {
		t.Fatal(err)
	}
	beforeVer := len(mh.requests())
	runTurnAndWait(t, d, verifierChild, "verifier child turn")
	verReqs := mh.requests()[beforeVer:]
	sawOriginalBuild := false
	for _, m := range verReqs[0].Decoded.Messages {
		if m.ToolCallID == "call-surv-b1" && extractMessageText(m.Content) == buildOut {
			sawOriginalBuild = true
		}
	}
	if !sawOriginalBuild {
		t.Fatal("verifier fork must receive original unshortened canonical evidence")
	}

	// Case D: ForkStepIndex splitting a group resets partial protocol group cleanly to TierL1.
	partialForkChild, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		ForkFromID:    parentID,
		ForkStepIndex: 2, // includes user + assistant(call-old-1) without its tool result
		Tags:          []string{"swarm:swm-fork", "context-scope:alpha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	pSnap, err := d.ContextElasticInspect(partialForkChild)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range pSnap.InventoryRecords {
		if rec.Meta.BlockID == "blk_msg_1" && (rec.Meta.ProtocolGroupID != "" || rec.Meta.Tier != contextelastic.TierL1) {
			t.Fatalf("partial group prefix at ForkStepIndex must reset to TierL1 without ProtocolGroupID: %+v", rec.Meta)
		}
	}

	// Case E: ZDR fork from a parent with shortened views skips un-restorable admittedViews.
	d.mu.Lock()
	d.ceConfig.ZeroRetention = true
	d.mu.Unlock()
	zdrForkChild, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{
		ForkFromID: parentID,
		Tags:       []string{"swarm:swm-fork", "context-scope:alpha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	beforeZDR := len(mh.requests())
	runTurnAndWait(t, d, zdrForkChild, "zdr fork child turn")
	zdrReqs := mh.requests()[beforeZDR:]
	sawZDRFull := false
	for _, m := range zdrReqs[0].Decoded.Messages {
		if m.ToolCallID == "call-surv-b1" {
			txt := extractMessageText(m.Content)
			if strings.Contains(txt, "restore_ref") || txt != buildOut {
				t.Fatalf("ZDR fork must not serve admitted parent view: %q", txt)
			}
			sawZDRFull = true
		}
	}
	if !sawZDRFull {
		t.Fatal("ZDR fork expected unshortened canonical build output")
	}
	zdrSnap, err := d.ContextElasticInspect(zdrForkChild)
	if err != nil {
		t.Fatal(err)
	}
	if len(zdrSnap.ActiveHandleIDs) != 0 {
		t.Fatalf("ZDR fork must copy zero active handles, got %v", zdrSnap.ActiveHandleIDs)
	}
}

func TestContextElastic_RestoreExactVersionScopeAndZDRCompliance(t *testing.T) {
	v1Read := strings.Repeat("package spec\nconst Version = 1\n", 14)
	v2Read := strings.Repeat("package spec\nconst Version = 2\n", 14)

	t.Run("exact_version_and_rematerialization", func(t *testing.T) {
		var mu sync.Mutex
		readCount := 0
		turnPhase := 1
		llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
			mu.Lock()
			tp := turnPhase
			mu.Unlock()
			if tp == 2 {
				return http.StatusOK, assistantTextResp("turn 2 ok", 0, 0)
			}
			switch callIdx {
			case 0:
				return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-spec-v1", "read_file", `{"path":"repo/spec.go"}`))
			case 1:
				return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-spec-v2", "read_file", `{"path":"repo/spec.go"}`))
			default:
				return http.StatusOK, assistantTextResp("turn 1 ok", 0, 0)
			}
		}
		toolFn := func(name string, args map[string]any) (string, bool) {
			mu.Lock()
			defer mu.Unlock()
			readCount++
			if readCount == 1 {
				return v1Read, false
			}
			return v2Read, false
		}

		mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
		d := mh.newDriver(t, harness.Config{
			ExtraEnv: map[string]string{"NECTERE_OPENAI_ZDR_ATTESTED": "0"},
		}, ContextElasticConfig{
			Mode: contextelastic.ModeExperiment,
			Toggles: contextelastic.FeatureToggles{
				Admission:  true,
				Projection: true,
			},
			ElasticTargetTokens:  40,
			KeepRecentToolGroups: 1,
			KeepRecentExplicit:   true,
		})
		cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		runTurnAndWait(t, d, cid, "read spec v1 then v2")

		// Version mismatch fails closed.
		wrongRes, err := d.RestoreContextBlock(context.Background(), cid, RestoreBlockRequest{
			BlockID:               "blk_msg_2",
			ExpectedSourceVersion: 2,
		})
		if err == nil || !wrongRes.Missing {
			t.Fatalf("version mismatch must fail closed with Missing=true, got res=%+v err=%v", wrongRes, err)
		}

		// Exact historical version v1 succeeds.
		okRes, err := d.RestoreContextBlock(context.Background(), cid, RestoreBlockRequest{
			BlockID:               "blk_msg_2",
			ExpectedSourceVersion: 1,
		})
		if err != nil || !okRes.ExactVersionMatched || !okRes.Historical || string(okRes.Payload) != v1Read {
			t.Fatalf("exact historical restore v1 failed: res=%+v err=%v", okRes, err)
		}

		// Unattested commercial OpenAI model target fails closed with ErrZDRPolicyDenied on RestoreContextBlock.
		if _, err := d.RestoreContextBlock(context.Background(), cid, RestoreBlockRequest{
			BlockID:               "blk_msg_4",
			ExpectedSourceVersion: 2,
			TargetModel:           "openai/gpt-4o",
		}); !errors.Is(err, ErrZDRPolicyDenied) {
			t.Fatalf("restore targeting non-ZDR model must return ErrZDRPolicyDenied, got %v", err)
		}

		// Turn 2 re-materializes restored group (call-spec-v1 + v1Read) into outbound HTTP request.
		mu.Lock()
		turnPhase = 2
		mu.Unlock()
		beforeT2 := len(mh.requests())
		runTurnAndWait(t, d, cid, "confirm restored content visible")
		t2Reqs := mh.requests()[beforeT2:]
		if len(t2Reqs) != 1 {
			t.Fatalf("expected 1 turn-2 LLM call, got %d", len(t2Reqs))
		}
		if !validateAtomicPairing(t2Reqs[0].Decoded.Messages) {
			t.Fatal("restored outbound messages must preserve atomic pairing")
		}
		foundV1 := false
		for _, m := range t2Reqs[0].Decoded.Messages {
			if m.Role == "tool" && m.ToolCallID == "call-spec-v1" && extractMessageText(m.Content) == v1Read {
				foundV1 = true
			}
		}
		if !foundV1 {
			t.Fatal("restored group was not re-materialized into subsequent outbound HTTP request")
		}
	})

	t.Run("zero_retention_no_store_blocks_persistence_and_restore", func(t *testing.T) {
		buildOut := largeBuildOutput("zdr")
		testOut := largeFailedTestOutput()
		readOut := v1Read

		for _, tc := range []struct {
			name string
			cfg  ContextElasticConfig
		}{
			{
				name: "zero_retention",
				cfg: ContextElasticConfig{
					Mode: contextelastic.ModeExperiment,
					Toggles: contextelastic.FeatureToggles{
						Admission:  true,
						Projection: true,
					},
					ElasticTargetTokens:  20,
					KeepRecentToolGroups: 0,
					KeepRecentExplicit:   true,
					ZeroRetention:        true,
				},
			},
			{
				name: "no_store",
				cfg: ContextElasticConfig{
					Mode: contextelastic.ModeExperiment,
					Toggles: contextelastic.FeatureToggles{
						Admission:  true,
						Projection: true,
					},
					ElasticTargetTokens:  20,
					KeepRecentToolGroups: 0,
					KeepRecentExplicit:   true,
					NoStore:              true,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				llm, toolFn := threeRoundConversationScript(buildOut, testOut, readOut)
				mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
				d := mh.newDriver(t, harness.Config{}, tc.cfg)
				cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
				if err != nil {
					t.Fatal(err)
				}
				runTurnAndWait(t, d, cid, "run under zdr")

				snap, err := d.ContextElasticInspect(cid)
				if err != nil {
					t.Fatal(err)
				}
				if len(snap.ActiveHandleIDs) != 0 {
					t.Fatalf("%s must not persist active handles, got %v", tc.name, snap.ActiveHandleIDs)
				}
				for _, rec := range snap.InventoryRecords {
					if rec.Meta.Shortened || rec.Meta.Tier == contextelastic.TierL3 || rec.Meta.RestoreAvailable {
						t.Fatalf("%s must not shorten, demote, or mark RestoreAvailable=true: %+v", tc.name, rec.Meta)
					}
				}
				reqs := mh.requests()
				lastReq := reqs[len(reqs)-1].Decoded
				foundFullBuild := false
				for _, m := range lastReq.Messages {
					if m.ToolCallID == "call-build-1" && extractMessageText(m.Content) == buildOut {
						foundFullBuild = true
					}
				}
				if !foundFullBuild {
					t.Fatalf("%s must retain full unshortened build output in outbound HTTP JSON", tc.name)
				}
				if _, err := d.RestoreContextBlock(context.Background(), cid, RestoreBlockRequest{
					BlockID:               "blk_msg_2",
					ExpectedSourceVersion: 1,
				}); err == nil {
					t.Fatalf("%s RestoreContextBlock must fail closed", tc.name)
				}
			})
		}
	})
}

func TestContextElastic_EmergencyStopDisablesMutationsImmediately(t *testing.T) {
	buildOut := largeBuildOutput("estop")
	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		switch callIdx {
		case 0:
			return http.StatusOK, assistantToolResp(0, 0, 0, makeToolCall("call-es-1", "run_build", `{"target":"//pkg/es"}`))
		default:
			return http.StatusOK, assistantTextResp("ok", 0, 0)
		}
	}
	mh := newMockVertexMCPHarness(t, nil, llm, func(name string, args map[string]any) (string, bool) {
		return buildOut, false
	})
	d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode: contextelastic.ModeExperiment,
		Toggles: contextelastic.FeatureToggles{
			Admission:  true,
			Projection: true,
		},
	})
	cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
	if err != nil {
		t.Fatal(err)
	}
	runTurnAndWait(t, d, cid, "before emergency stop")

	stopRec, _, err := d.EmergencyStopContextElastic("operator_abort")
	if err != nil || stopRec.FenceEpoch == 0 || stopRec.FencedPolicyRev == "" {
		t.Fatalf("EmergencyStopContextElastic failed: rec=%+v err=%v", stopRec, err)
	}
	res, err := d.RestoreContextBlock(context.Background(), cid, RestoreBlockRequest{
		BlockID:               "blk_msg_2",
		ExpectedSourceVersion: 1,
	})
	if err != nil || !res.ExactVersionMatched || string(res.Payload) != buildOut {
		t.Fatalf("authorized restore after emergency stop failed: err=%v matched=%v len=%d", err, res.ExactVersionMatched, len(res.Payload))
	}
	before := len(mh.requests())
	runTurnAndWait(t, d, cid, "after emergency stop")
	afterReqs := mh.requests()[before:]
	if len(afterReqs) != 1 {
		t.Fatalf("expected 1 request after stop, got %d", len(afterReqs))
	}
	if !slices.ContainsFunc(afterReqs[0].Decoded.Messages, func(m chatMessage) bool {
		return m.ToolCallID == "call-es-1" && extractMessageText(m.Content) == buildOut
	}) {
		t.Fatal("after emergency stop, outbound request must remain unmutated")
	}
}

func TestContextElastic_EmergencyStopConcurrentWithActiveTurnLoopRace(t *testing.T) {
	buildOut := largeBuildOutput("raceestop")
	inFlightStarted := make(chan struct{}, 8)
	proceedGate := make(chan struct{})
	var closeGate sync.Once

	var callMu sync.Mutex
	roundPerSession := make(map[string]int)

	llm := func(callIdx int, req chatCompletionReq) (int, chatCompletionResp) {
		key := ""
		if len(req.Messages) > 0 {
			key = extractMessageText(req.Messages[0].Content)
		}
		callMu.Lock()
		round := roundPerSession[key]
		roundPerSession[key] = round + 1
		callMu.Unlock()

		// Signal emergency stop goroutine once active turn loops are mid-flight,
		// then yield briefly so EmergencyStopContextElastic races directly against
		// confirmRoundCompletion, tool-loop admission, and subsequent rounds.
		select {
		case inFlightStarted <- struct{}{}:
		default:
		}
		<-proceedGate

		switch round {
		case 0:
			return http.StatusOK, assistantToolResp(20, 5, 0, makeToolCall("call-race-1", "run_build", `{"target":"//pkg/r1"}`))
		case 1:
			return http.StatusOK, assistantToolResp(40, 5, 0, makeToolCall("call-race-2", "run_build", `{"target":"//pkg/r2"}`))
		default:
			return http.StatusOK, assistantTextResp("done", 60, 5)
		}
	}
	toolFn := func(name string, args map[string]any) (string, bool) {
		time.Sleep(5 * time.Millisecond)
		return buildOut, false
	}

	mh := newMockVertexMCPHarness(t, nil, llm, toolFn)
	d := mh.newDriver(t, harness.Config{}, ContextElasticConfig{
		Mode: contextelastic.ModeExperiment,
		Toggles: contextelastic.FeatureToggles{
			Admission:  true,
			Projection: true,
		},
		MaxRequestRetries: 1,
	})

	const numSessions = 4
	cids := make([]string, numSessions)
	for i := range numSessions {
		cid, err := d.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
		if err != nil {
			t.Fatal(err)
		}
		cids[i] = cid
	}

	var wg sync.WaitGroup
	for i, cid := range cids {
		wg.Add(1)
		go func(idx int, id string) {
			defer wg.Done()
			runTurnAndWait(t, d, id, fmt.Sprintf("concurrent race turn %d", idx))
		}(i, cid)
	}

	// Wait until multiple turn loops are actively inside HTTP calls, release gate,
	// and hammer EmergencyStopContextElastic concurrently across active tool loops.
	for i := 0; i < numSessions; i++ {
		<-inFlightStarted
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		closeGate.Do(func() { close(proceedGate) })
		for range 8 {
			if _, _, err := d.EmergencyStopContextElastic("concurrent_race_stop"); err != nil {
				t.Errorf("EmergencyStopContextElastic concurrent err: %v", err)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	wg.Wait()

	if mode := d.contextElasticConfig().Mode.OrDefault(); mode != contextelastic.ModeOff {
		t.Fatalf("after concurrent emergency stop, mode = %s, want off", mode)
	}
}
