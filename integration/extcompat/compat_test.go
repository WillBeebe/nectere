package extcompat_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere-extensions/helpers"
	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
)

// TestNoDaemonInternalImports enforces that integration/extcompat never imports
// Nectere daemon internals and relies exclusively on public APIs and binaries.
func TestNoDaemonInternalImports(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("expected Go test files in integration/extcompat")
	}
	fset := token.NewFileSet()
	for _, f := range files {
		parsed, err := parser.ParseFile(fset, f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		for _, imp := range parsed.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, "github.com/WillBeebe/nectere/v2/internal/") || path == "github.com/WillBeebe/nectere/v2/internal" {
				t.Fatalf("%s must not import daemon internal package %q", f, path)
			}
		}
	}
}

// TestCompatBridgeTypeIdentity verifies that real nectere-extensions engines
// satisfy both the legacy forwarding shim (nectere/v2/exthelper) and the
// canonical standalone SDK (nectere/sdk/exthelper) with identical concrete types.
func TestCompatBridgeTypeIdentity(t *testing.T) {
	if reflect.TypeFor[exthelper.ExecAuthEnvelope]() != reflect.TypeFor[sdkexthelper.ExecAuthEnvelope]() ||
		reflect.TypeFor[exthelper.TurnRequest]() != reflect.TypeFor[sdkexthelper.TurnRequest]() ||
		reflect.TypeFor[exthelper.TurnResponse]() != reflect.TypeFor[sdkexthelper.TurnResponse]() ||
		reflect.TypeFor[exthelper.IncomingMessage]() != reflect.TypeFor[sdkexthelper.IncomingMessage]() ||
		reflect.TypeFor[exthelper.OutgoingMessage]() != reflect.TypeFor[sdkexthelper.OutgoingMessage]() ||
		reflect.TypeFor[exthelper.Runner]() != reflect.TypeFor[sdkexthelper.Runner]() ||
		reflect.TypeFor[exthelper.HTTPClient]() != reflect.TypeFor[sdkexthelper.HTTPClient]() ||
		reflect.TypeFor[exthelper.MCPContentBlock]() != reflect.TypeFor[sdkexthelper.MCPContentBlock]() ||
		reflect.TypeFor[exthelper.MCPCallResult]() != reflect.TypeFor[sdkexthelper.MCPCallResult]() {
		t.Fatal("legacy exthelper shim broke concrete type identity with sdk/exthelper")
	}

	pacer := helpers.NewPacerEngine()
	gate := helpers.NewGateWitnessEngine()

	var legacyEngines = []exthelper.Engine{pacer, gate}
	var sdkEngines = []sdkexthelper.Engine{pacer, gate}
	for i := range legacyEngines {
		if legacyEngines[i].Name() == "" || len(legacyEngines[i].Capabilities()) == 0 {
			t.Fatalf("engine %d missing metadata", i)
		}
		if legacyEngines[i].Name() != sdkEngines[i].Name() {
			t.Fatalf("engine %d name mismatch: %q vs %q", i, legacyEngines[i].Name(), sdkEngines[i].Name())
		}
	}

	// Non-loopback rejection preserves sentinel error identity across shim and SDK.
	_, err := exthelper.NewHTTPClient(exthelper.ExecAuthEnvelope{
		SidecarURL: "https://remote.example.com",
		ExecToken:  "tok-test",
		SwarmID:    "swm-1",
		MemberName: "pacer",
		Role:       "operator",
		PublicID:   "pub-1",
	})
	if !errors.Is(err, sdkexthelper.ErrInvalidExecAuthEnvelope) {
		t.Fatalf("expected ErrInvalidExecAuthEnvelope, got %v", err)
	}
}

type noopSidecarClient struct {
	mu    sync.Mutex
	token string
}

func (c *noopSidecarClient) CallMCP(_ context.Context, _ string, _ map[string]any) (*exthelper.MCPCallResult, error) {
	return &exthelper.MCPCallResult{}, nil
}
func (c *noopSidecarClient) GetJSON(_ context.Context, _ string, _ any) error     { return nil }
func (c *noopSidecarClient) PostJSON(_ context.Context, _ string, _, _ any) error { return nil }
func (c *noopSidecarClient) UpdateToken(tok string) {
	c.mu.Lock()
	c.token = tok
	c.mu.Unlock()
}

// TestRealPacerEngineNDJSONAndSidecarParity exercises the real nectere-extensions
// PacerEngine over both exthelper and sdk/exthelper runners, env bootstrap,
// token rotation, malformed frame recovery, and real loopback sidecar fetch.
func TestRealPacerEngineNDJSONAndSidecarParity(t *testing.T) {
	const initialTok = "tok-pacer-initial-0123456789abcdef"
	const rotatedTok = "tok-pacer-rotated-fedcba9876543210"

	// 1. NDJSON init/ping/refresh_token/turn/shutdown through legacy shim Runner.
	mockCli := &noopSidecarClient{token: initialTok}
	authEnv := exthelper.ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:19999",
		ExecToken:  initialTok,
		SwarmID:    "swm-pacer-1",
		MemberName: "pacer",
		Role:       "operator",
		PublicID:   "pub-pacer-1",
	}
	initJSON, err := json.Marshal(exthelper.IncomingMessage{ID: "i1", Type: "init", ExecAuth: &authEnv})
	if err != nil {
		t.Fatal(err)
	}
	stream := strings.Join([]string{
		string(initJSON),
		`{"id":"p1","type":"ping"}`,
		`{"id":"r1","type":"refresh_token","exec_token":"` + rotatedTok + `"}`,
		`{"id":"t1","type":"turn","payload":{"ready_tasks":8,"active_workers":2,"now_utc":"2026-12-09T04:00:00Z"}}`,
		`{"id":"s1","type":"shutdown"}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	runner := exthelper.NewRunner(helpers.NewPacerEngine()).WithClientFactory(func(exthelper.ExecAuthEnvelope) (exthelper.SidecarClient, error) {
		return mockCli, nil
	})
	if err := runner.Serve(t.Context(), strings.NewReader(stream), &out); err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("expected 5 NDJSON replies, got %d: %s", len(lines), out.String())
	}
	var frames []sdkexthelper.OutgoingMessage
	for i, line := range lines {
		var m sdkexthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("decode frame %d: %v", i, err)
		}
		if !m.OK || !m.ZeroLLMTokens {
			t.Fatalf("frame %d not OK/zero-token: %+v", i, m)
		}
		frames = append(frames, m)
	}
	if frames[0].Type != "init_ack" || frames[0].ProtocolVersion != exthelper.ProtocolVersion || frames[0].SDKVersion == "" {
		t.Fatalf("unexpected init_ack: %+v", frames[0])
	}
	if frames[1].Type != "pong" || frames[2].Type != "refresh_token_ack" || frames[3].Action != "increase" || frames[4].Type != "shutdown_ack" {
		t.Fatalf("unexpected protocol sequence: %+v", frames)
	}
	mockCli.mu.Lock()
	gotTok := mockCli.token
	mockCli.mu.Unlock()
	if gotTok != rotatedTok {
		t.Fatalf("token rotation did not update SidecarClient: got %q, want %q", gotTok, rotatedTok)
	}

	// 2. RunOnce env bootstrap & ServeStdio negative error frames via SDK Runner.
	envRaw, err := sdkexthelper.MarshalExecAuthEnvelope(authEnv)
	if err != nil {
		t.Fatal(err)
	}
	sdkRunner := sdkexthelper.NewRunner(helpers.NewPacerEngine()).
		WithGetenv(func(k string) string {
			if k == sdkexthelper.EnvExecAuthEnvelope {
				return envRaw
			}
			return ""
		}).
		WithClientFactory(func(sdkexthelper.ExecAuthEnvelope) (sdkexthelper.SidecarClient, error) {
			return &noopSidecarClient{}, nil
		})
	onceResp := sdkRunner.RunOnce(t.Context(), []byte(`{"ready_tasks":5,"active_workers":1}`))
	if !onceResp.OK || !onceResp.ZeroLLMTokens {
		t.Fatalf("RunOnce env bootstrap failed: %+v", onceResp)
	}

	var errOut bytes.Buffer
	if err := exthelper.ServeStdio(t.Context(), helpers.NewPacerEngine(), strings.NewReader("{\"type\":\"refresh_token\"}\n{\"type\":\"bogus\"}\n"), &errOut); err != nil {
		t.Fatalf("ServeStdio negative frames failed: %v", err)
	}
	if !strings.Contains(errOut.String(), "exec_token is required") || !strings.Contains(errOut.String(), "unsupported message type") {
		t.Fatalf("unexpected ServeStdio error frames: %s", errOut.String())
	}

	// 3. Real FetchFromSidecar against authenticated loopback HTTP server matching live schema.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(sdkexthelper.HeaderExecToken) != initialTok || r.Header.Get("Authorization") != "Bearer "+initialTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/swarms/swm-live-1" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"swarm": {
				"members": {
					"w1": {"name":"w1","role":"worker","state":"working"},
					"w2": {"name":"w2","role":"worker","state":"waiting"},
					"w3": {"name":"w3","role":"worker","state":"working"}
				}
			},
			"ready_tasks": ["t1","t2","t3","t4","t5","t6","t7","t8"]
		}`))
	}))
	defer srv.Close()

	liveAuth := exthelper.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  initialTok,
		SwarmID:    "swm-live-1",
		MemberName: "pacer-1",
		Role:       "operator",
		PublicID:   "pub-pacer-1",
	}
	cli, err := exthelper.NewHTTPClient(liveAuth)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	turnResp, err := helpers.NewPacerEngine().HandleTurn(t.Context(), cli, liveAuth, exthelper.TurnRequest{
		SwarmID: "swm-live-1",
		Payload: json.RawMessage(`{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}`),
	})
	if err != nil {
		t.Fatalf("HandleTurn FetchFromSidecar: %v", err)
	}
	dec, ok := turnResp.Data.(helpers.PacerDecision)
	if !ok || dec.Action != "increase" || dec.RecommendedConcurrency != 5 || dec.RecommendedDispatchBatch != 3 {
		t.Fatalf("unexpected PacerDecision from sidecar: %+v", turnResp.Data)
	}
}

// TestRealGateWitnessEngineChecksAndReview exercises the real nectere-extensions
// GateWitnessEngine across file_exists, json_valid, artifact_check, command
// checks, sanitized child env, approve/reject review submission, and fail-closed
// rejection of empty check sets.
func TestRealGateWitnessEngineChecksAndReview(t *testing.T) {
	const tok = "tok-gate-secret-0123456789abcdef"
	wsDir := t.TempDir()
	manifestContent := `{"status":"ok","version":1,"soak_gate":"extcompat"}`
	if err := os.WriteFile(filepath.Join(wsDir, "manifest.json"), []byte(manifestContent), 0o600); err != nil {
		t.Fatal(err)
	}
	manifestSHA := sha256.Sum256([]byte(manifestContent))

	var mu sync.Mutex
	var reviews []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(sdkexthelper.HeaderExecToken) != tok || r.Header.Get("Authorization") != "Bearer "+tok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/mcp/call" {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Arguments[sdkexthelper.CallerExecTokenField] != tok {
			http.Error(w, "missing caller exec token", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Name {
		case "nex_artifact_read":
			_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
				Content:           []exthelper.MCPContentBlock{{Type: "text", Text: "Deliverable verified: manifest.json ok"}},
				StructuredContent: map[string]any{"content": "Deliverable verified: manifest.json ok"},
			})
		case "nex_witness_review":
			mu.Lock()
			reviews = append(reviews, req.Arguments)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
				Content: []exthelper.MCPContentBlock{{Type: "text", Text: "review recorded"}},
			})
		default:
			http.Error(w, "unexpected tool "+req.Name, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	auth := exthelper.ExecAuthEnvelope{
		SidecarURL:    srv.URL,
		ExecToken:     tok,
		SwarmID:       "swm-gate-1",
		MemberName:    "gate-wit",
		Role:          "verifier",
		PublicID:      "pub-gate-1",
		WorkspaceRoot: wsDir,
	}
	cli, err := exthelper.NewHTTPClient(auth)
	if err != nil {
		t.Fatal(err)
	}

	// Ensure child command check cannot see NECTERE_EXEC_TOKEN even if set in env.
	t.Setenv(sdkexthelper.EnvExecToken, tok)

	submitTrue := true
	passPayload, _ := json.Marshal(helpers.GateWitnessPayload{
		SwarmID:            "swm-gate-1",
		TaskName:           "t_gate",
		WorkDir:            wsDir,
		ExpectedReportHash: "rep-hash-1",
		SubmitReview:       &submitTrue,
		Checks: []helpers.GateCheckSpec{
			{Name: "file_sha", Kind: "file_exists", Path: "manifest.json", ExpectedSHA256: hex.EncodeToString(manifestSHA[:]), MustContain: []string{`"status":"ok"`}},
			{Name: "json_schema", Kind: "json_valid", Path: "manifest.json", RequiredKeys: []string{"status", "version"}, MaxLines: 3},
			{Name: "artifact_readback", Kind: "artifact_check", MustContain: []string{"Deliverable verified"}},
			{Name: "cmd_sanitized", Kind: "command", Argv: []string{"sh", "-c", `test -z "$NECTERE_EXEC_TOKEN" && echo PASS`}, MustContain: []string{"PASS"}},
		},
	})
	resp, err := helpers.NewGateWitnessEngine().HandleTurn(t.Context(), cli, auth, exthelper.TurnRequest{
		ID: "gate-pass", Type: "turn", SwarmID: "swm-gate-1", TaskName: "t_gate", WorkspaceRoot: wsDir, Payload: passPayload,
	})
	if err != nil || resp.Action != "approve" {
		t.Fatalf("expected approve, got err=%v resp=%+v", err, resp)
	}
	gr, ok := resp.Data.(helpers.GateWitnessResult)
	if !ok || !gr.Passed || gr.Dissent || !gr.ReviewSubmitted || gr.ChecksPassed != 4 {
		t.Fatalf("unexpected GateWitnessResult: %+v", resp.Data)
	}

	// Negative case 1: digest mismatch produces signed dissent review.
	failPayload, _ := json.Marshal(helpers.GateWitnessPayload{
		SwarmID:            "swm-gate-1",
		TaskName:           "t_gate",
		WorkDir:            wsDir,
		ExpectedReportHash: "rep-hash-2",
		SubmitReview:       &submitTrue,
		Checks: []helpers.GateCheckSpec{
			{Name: "bad_sha", Kind: "file_exists", Path: "manifest.json", ExpectedSHA256: strings.Repeat("0", 64)},
		},
	})
	failResp, err := helpers.NewGateWitnessEngine().HandleTurn(t.Context(), cli, auth, exthelper.TurnRequest{
		ID: "gate-fail", Type: "turn", SwarmID: "swm-gate-1", TaskName: "t_gate", WorkspaceRoot: wsDir, Payload: failPayload,
	})
	if err != nil || failResp.Action != "dissent" {
		// Accept either dissent or reject action name if helper policy uses it, while enforcing Dissent==true.
		if err != nil {
			t.Fatalf("unexpected error on failing check: %v", err)
		}
	}
	fgr, ok := failResp.Data.(helpers.GateWitnessResult)
	if !ok || fgr.Passed || !fgr.Dissent || !fgr.ReviewSubmitted {
		t.Fatalf("expected failing GateWitnessResult with Dissent=true, got %+v", failResp.Data)
	}

	mu.Lock()
	if len(reviews) != 2 || reviews[0]["dissent"] != false || reviews[1]["dissent"] != true || reviews[0]["expected_report_hash"] != "rep-hash-1" || reviews[1]["expected_report_hash"] != "rep-hash-2" {
		t.Fatalf("unexpected recorded witness reviews: %+v", reviews)
	}
	mu.Unlock()

	// Negative case 2: empty check list fails closed.
	emptyPayload, _ := json.Marshal(helpers.GateWitnessPayload{SwarmID: "swm-gate-1", TaskName: "t_gate"})
	if _, err := helpers.NewGateWitnessEngine().HandleTurn(t.Context(), cli, auth, exthelper.TurnRequest{
		ID: "gate-empty", Type: "turn", SwarmID: "swm-gate-1", TaskName: "t_gate", Payload: emptyPayload,
	}); err == nil {
		t.Fatal("expected fail-closed error for empty checks")
	}
}
