package execagents

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"go/ast"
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
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nexum/v3/nex"
)

const testExecSecret = "execagents-test-secret-0123456789abcdef0123456789abcdef"

func TestHTTPClient_LoopbackAuthAndTokenRefresh(t *testing.T) {
	iss, err := execauth.NewIssuer(testExecSecret)
	if err != nil {
		t.Fatal(err)
	}
	tok1, claims1, err := iss.Mint(execauth.MintRequest{
		SwarmID:    "swm-http-1",
		MemberName: "gate-witness",
		Role:       "verifier",
		PublicID:   "pub-gw-1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var seenTokens []string
	var seenTools []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTok := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
		c, verr := iss.VerifyForMember(gotTok, "swm-http-1", "gate-witness", "verifier", "pub-gw-1")
		if verr != nil {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		if r.URL.Path == "/api/mcp/call" {
			var body struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			argTok, ok := activeconv.ExtractAndStripExecToken(body.Arguments)
			if !ok || argTok != gotTok {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"missing _caller_exec_token"}`))
				return
			}
			mu.Lock()
			seenTokens = append(seenTokens, c.TokenID)
			seenTools = append(seenTools, body.Name)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(MCPCallResult{
				Content: []MCPContentBlock{{Type: "text", Text: "ok"}},
			})
			return
		}
		if r.URL.Path == "/api/redirect-leak" {
			http.Redirect(w, r, "https://evil.example.com/steal", http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	// Reject non-loopback sidecar URLs fail closed.
	if _, err := NewHTTPClient(activeconv.ExecAuthEnvelope{
		SidecarURL: "https://remote.example.com",
		ExecToken:  tok1,
		SwarmID:    "swm-http-1",
		MemberName: "gate-witness",
		Role:       "verifier",
		PublicID:   "pub-gw-1",
	}); err == nil {
		t.Fatal("expected non-loopback sidecar URL rejection")
	}

	cli, err := NewHTTPClient(activeconv.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  tok1,
		SwarmID:    "swm-http-1",
		MemberName: "gate-witness",
		Role:       "verifier",
		PublicID:   "pub-gw-1",
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	res, err := cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1", "dissent": false})
	if err != nil || res.FirstText() != "ok" {
		t.Fatalf("CallMCP(tok1): err=%v res=%+v", err, res)
	}

	// Rotate member token -> old token revoked, new token succeeds after UpdateToken.
	tok2, claims2, err := iss.RotateMember(execauth.MintRequest{
		SwarmID:    "swm-http-1",
		MemberName: "gate-witness",
		Role:       "verifier",
		PublicID:   "pub-gw-1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1"}); err == nil {
		t.Fatal("expected revoked old token to fail HTTP 401")
	}
	cli.UpdateToken(tok2)
	if _, err := cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1"}); err != nil {
		t.Fatalf("CallMCP(tok2) after UpdateToken: %v", err)
	}

	// HTTPClient must NOT follow redirects (prevents X-Nectere-Exec-Token / 307 body exfiltration).
	if err := cli.PostJSON(context.Background(), "/api/redirect-leak", map[string]any{"secret": "x"}, nil); err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("expected HTTP 307 non-followed redirect error, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenTokens) != 2 || seenTokens[0] != claims1.TokenID || seenTokens[1] != claims2.TokenID {
		t.Fatalf("unexpected verified token sequence: %v", seenTokens)
	}
	if len(seenTools) != 2 || seenTools[0] != "nex_witness_review" {
		t.Fatalf("unexpected tools: %v", seenTools)
	}
}

func TestProtocol_InteractiveNDJSONAndCLI(t *testing.T) {
	iss, _ := execauth.NewIssuer(testExecSecret)
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:    "swm-proto",
		MemberName: "pacer-1",
		Role:       "worker",
		PublicID:   "pub-pacer-1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	lines := []string{
		`{"id":"1","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:19999","exec_token":"` + tok + `","swarm_id":"swm-proto","member_name":"pacer-1","role":"worker","public_id":"pub-pacer-1"}}`,
		`{"id":"2","type":"ping"}`,
		`{not-valid-json`,
		`{"id":"3","type":"turn","payload":{"ready_tasks":8,"active_workers":2,"now_utc":"2026-12-09T04:00:00Z"}}`,
		`{"id":"4","type":"refresh_token","exec_token":"` + tok + `"}`,
		`{"id":"5","type":"shutdown"}`,
	}

	var out bytes.Buffer
	runner := NewRunner(NewPacerEngine())
	if err := runner.Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	rawLines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(rawLines) != 6 {
		t.Fatalf("expected 6 NDJSON output lines, got %d:\n%s", len(rawLines), out.String())
	}

	var msgs []OutgoingMessage
	for _, rl := range rawLines {
		var m OutgoingMessage
		if err := json.Unmarshal([]byte(rl), &m); err != nil {
			t.Fatalf("unmarshal output %q: %v", rl, err)
		}
		if !m.ZeroLLMTokens {
			t.Fatalf("expected zero_llm_tokens=true on frame %+v", m)
		}
		msgs = append(msgs, m)
	}

	if msgs[0].Type != "init_ack" || !msgs[0].OK {
		t.Fatalf("msgs[0] = %+v, want ok init_ack", msgs[0])
	}
	if msgs[1].Type != "pong" || !msgs[1].OK {
		t.Fatalf("msgs[1] = %+v, want ok pong", msgs[1])
	}
	if msgs[2].Type != "error" || msgs[2].OK {
		t.Fatalf("msgs[2] = %+v, want recoverable error", msgs[2])
	}
	if msgs[3].Type != "turn_result" || !msgs[3].OK || msgs[3].Action != "increase" {
		t.Fatalf("msgs[3] = %+v, want ok increase turn_result", msgs[3])
	}
	if msgs[4].Type != "refresh_token_ack" || !msgs[4].OK {
		t.Fatalf("msgs[4] = %+v, want ok refresh_token_ack", msgs[4])
	}
	if msgs[5].Type != "shutdown_ack" || !msgs[5].OK {
		t.Fatalf("msgs[5] = %+v, want ok shutdown_ack", msgs[5])
	}

	// Verify RunCLI --version and --oneshot modes.
	var cliOut, cliErr bytes.Buffer
	if code := RunCLI("nectere-pacer", NewPacerEngine(), []string{"--version"}, strings.NewReader(""), &cliOut, &cliErr); code != 0 || !strings.Contains(cliOut.String(), "nectere-pacer ") {
		t.Fatalf("RunCLI --version: code=%d out=%q err=%q", code, cliOut.String(), cliErr.String())
	}
	cliOut.Reset()
	cliErr.Reset()
	code := RunCLI("nectere-pacer", NewPacerEngine(), []string{"--oneshot"}, strings.NewReader(`{"ready_tasks":5,"active_workers":1}`), &cliOut, &cliErr)
	if code != 0 || !strings.Contains(cliOut.String(), `"zero_llm_tokens":true`) {
		t.Fatalf("RunCLI --oneshot: code=%d out=%q err=%q", code, cliOut.String(), cliErr.String())
	}
}

type mockSidecarClient struct {
	mu       sync.Mutex
	mcpCalls []struct {
		Tool string
		Args map[string]any
	}
	mcpHandler func(tool string, args map[string]any) (*MCPCallResult, error)
	getHandler func(path string) (any, error)
}

func (m *mockSidecarClient) CallMCP(_ context.Context, toolName string, args map[string]any) (*MCPCallResult, error) {
	m.mu.Lock()
	cp := make(map[string]any, len(args))
	for k, v := range args {
		cp[k] = v
	}
	m.mcpCalls = append(m.mcpCalls, struct {
		Tool string
		Args map[string]any
	}{Tool: toolName, Args: cp})
	handler := m.mcpHandler
	m.mu.Unlock()
	if handler != nil {
		return handler(toolName, cp)
	}
	return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
}

func (m *mockSidecarClient) GetJSON(_ context.Context, path string, out any) error {
	if m.getHandler == nil {
		return nil
	}
	val, err := m.getHandler(path)
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(val)
	return json.Unmarshal(raw, out)
}

func (m *mockSidecarClient) PostJSON(_ context.Context, _ string, _ any, _ any) error { return nil }
func (m *mockSidecarClient) UpdateToken(string)                                      {}

func TestGateWitnessEngine_ApproveDissentAndPathGuard(t *testing.T) {
	wsDir := t.TempDir()
	deliverablePath := filepath.Join(wsDir, "deliverable.json")
	content := `{"status":"ok","tests":12}`
	if err := os.WriteFile(deliverablePath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(content))
	wantSHA := hex.EncodeToString(sum[:])

	eng := NewGateWitnessEngine()
	eng.CommandRunner = func(_ context.Context, argv []string, _ string, _ time.Duration) (int, string, error) {
		if len(argv) > 0 && argv[0] == "failcmd" {
			return 1, "FAIL: race detected", nil
		}
		return 0, "PASS: all 12 tests ok", nil
	}

	mockCli := &mockSidecarClient{
		mcpHandler: func(tool string, _ map[string]any) (*MCPCallResult, error) {
			if tool == "nex_artifact_read" {
				return &MCPCallResult{
					Content:           []MCPContentBlock{{Type: "text", Text: content}},
					StructuredContent: map[string]any{"content": content},
				}, nil
			}
			return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "recorded"}}}, nil
		},
	}

	// 1. Fail closed on empty checks.
	if _, err := eng.HandleTurn(context.Background(), mockCli, activeconv.ExecAuthEnvelope{}, TurnRequest{
		SwarmID:  "swm-gw",
		TaskName: "t1",
		Payload:  json.RawMessage(`{"checks":[]}`),
	}); err == nil {
		t.Fatal("expected fail-closed error when checks list is empty")
	}

	// 2. All checks pass -> submits nex_witness_review with dissent=false.
	passPayload, _ := json.Marshal(GateWitnessPayload{
		SwarmID:  "swm-gw",
		TaskName: "t1",
		Checks: []GateCheckSpec{
			{Name: "unit_tests", Kind: "command", Argv: []string{"go", "test"}, MustContain: []string{"PASS"}},
			{Name: "file_sha", Kind: "file_exists", Path: "deliverable.json", ExpectedSHA256: wantSHA},
			{Name: "artifact_json", Kind: "json_valid", RequiredKeys: []string{"status", "tests"}, MaxLines: 5},
		},
	})
	resp, err := eng.HandleTurn(context.Background(), mockCli, activeconv.ExecAuthEnvelope{SwarmID: "swm-gw", WorkspaceRoot: wsDir}, TurnRequest{
		TaskName: "t1",
		Payload:  passPayload,
		Park:     true,
	})
	if err != nil {
		t.Fatalf("HandleTurn(pass): %v", err)
	}
	if resp.Action != "approve" {
		t.Fatalf("Action = %q, want approve", resp.Action)
	}
	gwRes := resp.Data.(GateWitnessResult)
	if !gwRes.Passed || gwRes.Dissent || !gwRes.ReviewSubmitted || gwRes.ChecksPassed != 3 {
		t.Fatalf("unexpected pass GateWitnessResult: %+v", gwRes)
	}
	lastCall := mockCli.mcpCalls[len(mockCli.mcpCalls)-1]
	if lastCall.Tool != "nex_witness_review" || lastCall.Args["dissent"] != false || lastCall.Args["park"] != true {
		t.Fatalf("unexpected witness review call: %+v", lastCall)
	}

	// 3. Failing command + path traversal check -> submits nex_witness_review with dissent=true.
	failPayload, _ := json.Marshal(GateWitnessPayload{
		SwarmID:  "swm-gw",
		TaskName: "t2",
		Checks: []GateCheckSpec{
			{Name: "failing_tests", Kind: "command", Argv: []string{"failcmd"}},
			{Name: "escape_attempt", Kind: "file_exists", Path: "../../etc/passwd"},
		},
	})
	resp2, err := eng.HandleTurn(context.Background(), mockCli, activeconv.ExecAuthEnvelope{SwarmID: "swm-gw", WorkspaceRoot: wsDir}, TurnRequest{
		TaskName: "t2",
		Payload:  failPayload,
	})
	if err != nil {
		t.Fatalf("HandleTurn(fail): %v", err)
	}
	if resp2.Action != "dissent" {
		t.Fatalf("Action = %q, want dissent", resp2.Action)
	}
	gwRes2 := resp2.Data.(GateWitnessResult)
	if gwRes2.Passed || !gwRes2.Dissent || gwRes2.ChecksFailed != 2 || !gwRes2.ReviewSubmitted {
		t.Fatalf("unexpected fail GateWitnessResult: %+v", gwRes2)
	}
	if !strings.Contains(gwRes2.Results[1].Detail, "escapes workspace root") {
		t.Fatalf("expected path escape error, got %q", gwRes2.Results[1].Detail)
	}
	lastCall2 := mockCli.mcpCalls[len(mockCli.mcpCalls)-1]
	if lastCall2.Tool != "nex_witness_review" || lastCall2.Args["dissent"] != true {
		t.Fatalf("expected dissent=true witness review call, got %+v", lastCall2)
	}
}

func TestGateWitnessEngine_RealRunnerNonZeroExpectedExitAndSymlinkGuard(t *testing.T) {
	wsDir := t.TempDir()
	outsideDir := t.TempDir()
	outsideSecret := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideSecret, filepath.Join(wsDir, "escape-link.txt")); err != nil {
		t.Fatal(err)
	}

	// Use the REAL default runSanitizedCommand (no mock!).
	eng := NewGateWitnessEngine()
	submitFalse := false

	// 1. Nonzero expected_exit=3 with `sh -c 'exit 3'` MUST PASS.
	passPayload, _ := json.Marshal(GateWitnessPayload{
		TaskName:     "t-exit3",
		SubmitReview: &submitFalse,
		Checks: []GateCheckSpec{
			{Name: "expect_exit_3", Kind: "command", Argv: []string{"sh", "-c", "echo expected-nonzero; exit 3"}, ExpectedExit: 3, MustContain: []string{"expected-nonzero"}},
		},
	})
	respPass, err := eng.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{WorkspaceRoot: wsDir}, TurnRequest{Payload: passPayload})
	if err != nil {
		t.Fatalf("real runner expected_exit=3 HandleTurn: %v", err)
	}
	resPass := respPass.Data.(GateWitnessResult)
	if !resPass.Passed || resPass.Dissent || resPass.Results[0].ExitCode != 3 {
		t.Fatalf("expected nonzero expected_exit=3 to PASS, got %+v", resPass)
	}

	// 2. Nonzero exit 3 when expected_exit=0 MUST FAIL, and symlink escaping wsDir MUST FAIL.
	failPayload, _ := json.Marshal(GateWitnessPayload{
		TaskName:     "t-exit0-and-symlink",
		SubmitReview: &submitFalse,
		Checks: []GateCheckSpec{
			{Name: "expect_exit_0", Kind: "command", Argv: []string{"sh", "-c", "exit 3"}, ExpectedExit: 0},
			{Name: "symlink_escape", Kind: "file_exists", Path: "escape-link.txt"},
		},
	})
	respFail, err := eng.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{WorkspaceRoot: wsDir}, TurnRequest{Payload: failPayload})
	if err != nil {
		t.Fatalf("real runner fail HandleTurn: %v", err)
	}
	resFail := respFail.Data.(GateWitnessResult)
	if resFail.Passed || !resFail.Dissent || resFail.ChecksFailed != 2 || resFail.Results[0].ExitCode != 3 {
		t.Fatalf("expected exit_code mismatch + symlink escape to FAIL, got %+v", resFail)
	}
	if !strings.Contains(resFail.Results[1].Detail, "escapes workspace root") {
		t.Fatalf("expected symlink escape detail, got %q", resFail.Results[1].Detail)
	}
}

func TestProofVerifierEngine_OfflineNexumHandoffsAccordsRollupsAndRationales(t *testing.T) {
	// 1. Build a real finalized Nexum TaskHandoff.
	handoff, artifactRaw := buildRealTaskHandoff(t)
	resultHash := nex.Hash(handoff.Result)

	// 2. Build a real terminal Nexum AccordBundle.
	accordBundle, accordID, accordHead := buildRealAccordBundle(t)

	// 3. Build a real signed ChildSwarmProofRollup (v1 inline AND v2 gzip+json).
	coordID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	coordPub, err := coordID.Public()
	if err != nil {
		t.Fatal(err)
	}
	workerPubs := []string{"pub-alpha", "pub-beta"}
	rollupV1 := ChildSwarmProofRollup{
		Version:                 1,
		ParentSwarmID:           "swm-root",
		ParentTaskName:          "parent_t1",
		ParentTaskID:            handoff.Task.ID(),
		ParentGeneration:        1,
		DelegationGrantHash:     nex.Hash("grant-1"),
		ChildSwarmID:            "swm-child-1",
		ChildGoalID:             handoff.Task.GoalID,
		ChildPlanHead:           handoff.Task.GoalID,
		ChildStatus:             "completed",
		DirectLeafHandoffs:      []RollupHandoffRef{{TaskName: "leaf1", TaskID: handoff.Task.ID(), ProtocolID: handoff.Claim.ProtocolID, Generation: 1, Head: handoff.Result.Head, Outcome: handoff.Result.Outcome, ResultHash: resultHash}},
		DescendantWorkerPubIDs:  workerPubs,
		DescendantWorkerConvIDs: []string{"conv-a", "conv-b"},
		DescendantWorkersDigest: nex.Hash(workerPubs),
		DescendantWorkerCount:   len(workerPubs),
		SealedAtUTC:             "2026-12-09T04:00:00Z",
	}
	sigV1 := nex.Sign(coordID, childRollupDomain, rollupV1)
	rollupV1.SignatureHex = hex.EncodeToString(sigV1)

	// Build v2 gzip+json rollup.
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	rawPubsJSON, _ := json.Marshal(workerPubs)
	_, _ = gzw.Write(rawPubsJSON)
	_ = gzw.Close()
	gzBytes := gzBuf.Bytes()
	gzSum := sha256.Sum256(gzBytes)
	rollupV2 := rollupV1
	rollupV2.Version = 2
	rollupV2.ChildSwarmID = "swm-child-2"
	rollupV2.DescendantWorkerPubIDs = nil
	rollupV2.DescendantWorkersArtifactSHA256 = hex.EncodeToString(gzSum[:])
	rollupV2.DescendantWorkersEncoding = "gzip+json"
	rollupV2.SignatureHex = ""
	sigV2 := nex.Sign(coordID, childRollupDomain, rollupV2)
	rollupV2.SignatureHex = hex.EncodeToString(sigV2)

	// 4. Build valid salted ReleasedRationales (revealed + anonymous).
	salt1 := strings.Repeat("ab", 32)
	text1 := "Option A preserves strict cryptographic invariants."
	hash1 := ComputeSealedRationaleHash(salt1, text1)

	payload, err := json.Marshal(ProofVerifierPayload{
		TaskHandoffs: []TaskHandoffVerifyInput{{
			Name:                "leaf_handoff",
			Handoff:             handoff,
			ExpectedTaskID:      handoff.Task.ID(),
			ExpectedResultHash:  resultHash,
			ArtifactBytesBase64: map[string]string{"output": base64.StdEncoding.EncodeToString(artifactRaw)},
		}},
		AccordBundles: []AccordBundleVerifyInput{{
			Name:             "release_accord",
			Bundle:           accordBundle,
			ExpectedAccordID: accordID,
			ExpectedHead:     accordHead,
		}},
		ChildRollups: []ChildRollupVerifyInput{
			{Name: "child_v1", Rollup: rollupV1, ChildCoordinatorPub: coordPub, AncestorWitnessPubIDs: []string{"pub-witness-root"}},
			{Name: "child_v2", Rollup: rollupV2, ChildCoordinatorPub: coordPub, DescendantWorkersArtifactGzipB64: base64.StdEncoding.EncodeToString(gzBytes)},
		},
		ReleasedRationales: []ReleasedRationalesVerifyInput{
			{
				Name:                   "revealed_ok",
				RevealRationaleAuthors: true,
				ParticipatingCount:     2,
				CommittedHashes:        []string{hash1},
				Rationales:             []ReleasedRationaleRecord{{Author: "v1", Text: text1, RationaleHash: hash1, Salt: salt1, Verified: true}},
			},
			{
				Name:                   "anonymous_ok",
				RevealRationaleAuthors: false,
				ParticipatingCount:     3,
				Rationales:             []ReleasedRationaleRecord{{Text: "Anonymous rationale", Verified: true}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	eng := NewProofVerifierEngine()
	resp, err := eng.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{}, TurnRequest{Payload: payload})
	if err != nil {
		t.Fatalf("HandleTurn(all valid): %v", err)
	}
	res := resp.Data.(ProofVerifierResult)
	if !res.AllVerified || res.TotalChecked != 6 || res.VerifiedCount != 6 || res.FailedCount != 0 {
		t.Fatalf("expected 6/6 proofs verified, got %+v", res)
	}

	// Negative fail-closed tests: tampered handoff pin, tampered accord head, cross-tree witness overlap, leaked anonymous author, tampered rationale hash.
	badPayload, _ := json.Marshal(ProofVerifierPayload{
		TaskHandoffs: []TaskHandoffVerifyInput{{
			Name:               "bad_pin",
			Handoff:            handoff,
			ExpectedTaskID:     handoff.Task.ID(),
			ExpectedResultHash: nex.Hash("wrong-result"),
		}},
		AccordBundles: []AccordBundleVerifyInput{{
			Name:             "bad_accord",
			Bundle:           accordBundle,
			ExpectedAccordID: accordID,
			ExpectedHead:     nex.Hash("wrong-head"),
		}},
		ChildRollups: []ChildRollupVerifyInput{{
			Name:                  "sod_violation",
			Rollup:                rollupV1,
			ChildCoordinatorPub:   coordPub,
			AncestorWitnessPubIDs: []string{"pub-beta"}, // overlaps descendant worker!
		}},
		ReleasedRationales: []ReleasedRationalesVerifyInput{
			{
				Name:                   "anon_leak",
				RevealRationaleAuthors: false,
				ParticipatingCount:     2,
				Rationales:             []ReleasedRationaleRecord{{Author: "leaked!", Text: "x", Verified: true}},
			},
			{
				Name:                   "tampered_hash",
				RevealRationaleAuthors: true,
				ParticipatingCount:     2,
				Rationales:             []ReleasedRationaleRecord{{Author: "v1", Text: "tampered text", RationaleHash: hash1, Salt: salt1, Verified: true}},
			},
			{
				Name:                   "omitted_participating_count",
				RevealRationaleAuthors: false,
				// ParticipatingCount intentionally omitted (0) -> must fail closed!
				Rationales: []ReleasedRationaleRecord{{Text: "leaked single-voter rationale", Verified: true}},
			},
			{
				Name:                   "single_participant",
				RevealRationaleAuthors: false,
				ParticipatingCount:     1,
				Rationales:             []ReleasedRationaleRecord{{Text: "single voter", Verified: true}},
			},
		},
	})
	badResp, err := eng.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{}, TurnRequest{Payload: badPayload})
	if err != nil {
		t.Fatalf("HandleTurn(negative): %v", err)
	}
	badRes := badResp.Data.(ProofVerifierResult)
	if badRes.AllVerified || badRes.FailedCount != 7 {
		t.Fatalf("expected all 7 tampered/invalid proofs to fail closed, got %+v", badRes)
	}
}

// TestProofVerifier_SwarmRollupAndRationaleSchemaParity verifies via Go AST
// inspection (with zero compile-time coupling to internal/swarm) that
// execagents.ChildSwarmProofRollup matches internal/swarm/types.go field-for-field
// and JSON tag-for-tag in exact order, and domain constants match verbatim.
func TestProofVerifier_SwarmRollupAndRationaleSchemaParity(t *testing.T) {
	fset := token.NewFileSet()
	typesFile, err := parser.ParseFile(fset, filepath.Join("..", "swarm", "types.go"), nil, 0)
	if err != nil {
		t.Fatalf("parse ../swarm/types.go: %v", err)
	}

	type fieldMeta struct {
		name string
		tag  string
	}
	extractStruct := func(file *ast.File, structName string) []fieldMeta {
		for _, decl := range file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gd.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok || ts.Name.Name != structName {
					continue
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				var out []fieldMeta
				for _, fl := range st.Fields.List {
					tag := ""
					if fl.Tag != nil {
						tag = strings.Trim(fl.Tag.Value, "`")
					}
					for _, nm := range fl.Names {
						out = append(out, fieldMeta{name: nm.Name, tag: tag})
					}
				}
				return out
			}
		}
		return nil
	}

	swarmFields := extractStruct(typesFile, "ChildSwarmProofRollup")
	if len(swarmFields) == 0 {
		t.Fatal("failed to locate ChildSwarmProofRollup in ../swarm/types.go")
	}

	rt := reflect.TypeOf(ChildSwarmProofRollup{})
	if rt.NumField() != len(swarmFields) {
		t.Fatalf("ChildSwarmProofRollup field count drift: execagents=%d swarm=%d", rt.NumField(), len(swarmFields))
	}
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		sf := swarmFields[i]
		if f.Name != sf.name || string(f.Tag) != sf.tag {
			t.Fatalf("ChildSwarmProofRollup field[%d] drift:\n execagents: %s %q\n      swarm: %s %q",
				i, f.Name, string(f.Tag), sf.name, sf.tag)
		}
	}

	// Verify exact domain constants in ../swarm/lineage.go and ../swarm/accords.go.
	checkConst := func(relPath, constName, want string) {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "swarm", relPath))
		if err != nil {
			t.Fatalf("read ../swarm/%s: %v", relPath, err)
		}
		needle := constName + ` = "` + want + `"`
		if !strings.Contains(string(raw), needle) {
			t.Fatalf("domain constant drift in ../swarm/%s: expected %q", relPath, needle)
		}
	}
	checkConst("lineage.go", "ChildRollupDomain", childRollupDomain)
	checkConst("accords.go", "sealedRationaleHashDomain", sealedRationaleHashDomain)
}

func TestPacerEngine_AIMDCycleAndQuotaGuards(t *testing.T) {
	eng := NewPacerEngine()
	cli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-pace"}

	runTick := func(in PacerInput) PacerDecision {
		t.Helper()
		raw, _ := json.Marshal(in)
		resp, err := eng.HandleTurn(context.Background(), cli, auth, TurnRequest{SwarmID: "swm-pace", Payload: raw})
		if err != nil {
			t.Fatalf("pacer HandleTurn: %v", err)
		}
		return resp.Data.(PacerDecision)
	}

	// 1. Clean backlog -> additive increase 4 -> 5.
	d1 := runTick(PacerInput{
		NowUTC:        "2026-12-09T04:00:00Z",
		ReadyTasks:    10,
		ActiveWorkers: 2,
		QuotaBuckets:  []QuotaBucketSample{{BucketID: "google-pro", RemainingPct: 80}},
	})
	if d1.Action != "increase" || d1.PreviousConcurrency != 4 || d1.RecommendedConcurrency != 5 || d1.RecommendedDispatchBatch != 3 {
		t.Fatalf("tick1 unexpected: %+v", d1)
	}

	// 2. 429 congestion -> multiplicative decrease 5 -> 2 + cooldown.
	d2 := runTick(PacerInput{
		NowUTC:            "2026-12-09T04:00:10Z",
		ReadyTasks:        10,
		ActiveWorkers:     4,
		RateLimit429Count: 2,
		EmitAdvisory:      true,
	})
	if d2.Action != "decrease" || d2.RecommendedConcurrency != 2 || d2.BackoffMs <= 0 || !d2.AdvisoryPosted {
		t.Fatalf("tick2 unexpected: %+v", d2)
	}

	// 3. During cooldown -> hold.
	d3 := runTick(PacerInput{
		NowUTC:        "2026-12-09T04:00:20Z",
		ReadyTasks:    10,
		ActiveWorkers: 1,
	})
	if d3.Action != "hold" || d3.RecommendedConcurrency != 2 {
		t.Fatalf("tick3 cooldown unexpected: %+v", d3)
	}

	// 4. After cooldown, bucket inside verifier reserve (30% <= 40%) -> hold & protect_verifier_reserve=true.
	d4 := runTick(PacerInput{
		NowUTC:        "2026-12-09T04:01:00Z",
		ReadyTasks:    10,
		ActiveWorkers: 1,
		QuotaBuckets:  []QuotaBucketSample{{BucketID: "opus-wtu", Unit: "WTU", RemainingPct: 30}},
	})
	if d4.Action != "hold" || !d4.ProtectVerifierReserve {
		t.Fatalf("tick4 verifier reserve unexpected: %+v", d4)
	}

	// 5. Hard quota floor (3% <= 5%) -> emergency pause.
	d5 := runTick(PacerInput{
		NowUTC:        "2026-12-09T04:01:10Z",
		ReadyTasks:    10,
		ActiveWorkers: 1,
		QuotaBuckets:  []QuotaBucketSample{{BucketID: "opus-wtu", Unit: "WTU", RemainingPct: 3}},
	})
	if d5.Action != "pause" || !d5.PauseNonCritical || d5.RecommendedConcurrency != 1 || d5.RecommendedDispatchBatch != 0 {
		t.Fatalf("tick5 hard floor unexpected: %+v", d5)
	}
}

func TestBudgetTreasurerEngine_ThresholdsBurnRateAndChildCaps(t *testing.T) {
	eng := NewBudgetTreasurerEngine()
	cli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-bud"}

	eval := func(in BudgetTreasurerInput) BudgetTreasurerReport {
		t.Helper()
		raw, _ := json.Marshal(in)
		resp, err := eng.HandleTurn(context.Background(), cli, auth, TurnRequest{SwarmID: "swm-bud", Payload: raw})
		if err != nil {
			t.Fatalf("budget HandleTurn: %v", err)
		}
		return resp.Data.(BudgetTreasurerReport)
	}

	// 1. Healthy baseline (50%).
	r1 := eval(BudgetTreasurerInput{
		NowUTC: "2026-12-09T04:00:00Z",
		Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 50000, MaxWeightedUnits: 100000, UsedWeightedUnits: 50000},
	})
	if r1.Status != "ok" || r1.EffectiveUtilizationPct != 50.0 {
		t.Fatalf("r1 unexpected: %+v", r1)
	}

	// 2. Two minutes later: 84,000 tokens -> warn_80, NewlyCrossedWarn=true, burn=17000/min, TTE~56s.
	r2 := eval(BudgetTreasurerInput{
		NowUTC:       "2026-12-09T04:02:00Z",
		Budget:       TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 84000},
		EmitAdvisory: true,
	})
	if r2.Status != "warn_80" || !r2.NewlyCrossedWarn || r2.TokensPerMinute != 17000.0 || r2.EstimatedTTESeconds <= 0 || !r2.AdvisoryPosted {
		t.Fatalf("r2 unexpected: %+v", r2)
	}

	// 3. Second tick still in warn_80 -> NewlyCrossedWarn=false (deduplicated!).
	r3 := eval(BudgetTreasurerInput{
		NowUTC:       "2026-12-09T04:02:30Z",
		Budget:       TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 86000},
		EmitAdvisory: true,
	})
	if r3.Status != "warn_80" || r3.NewlyCrossedWarn || r3.AdvisoryPosted {
		t.Fatalf("r3 deduplication failed: %+v", r3)
	}

	// 4. Child exceeds optional cap + root hits exceeded via canonical WTU weights (sonnet-5.1=2.5, critical=8).
	r4 := eval(BudgetTreasurerInput{
		NowUTC: "2026-12-09T04:03:00Z",
		Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 90000, MaxWeightedUnits: 100000},
		MemberUsages: []MemberUsageSample{
			{MemberName: "sonnet-v", Model: "Claude Sonnet 5.1 (High)", CostTier: "critical", Tokens: 10000}, // 10k * 2.5 * 8 = 200k WTU
		},
		Children: []ChildBudgetSnapshot{{
			ChildSwarmID: "swm-child-over",
			Status:       "active",
			Budget:       TreeBudgetSnapshot{BaselineTokens: 10000, OptionalCapTokens: 5000, UsedTokens: 16000},
		}},
	})
	if r4.Status != "exceeded" || r4.EffectiveUsedWTU != 200000 {
		t.Fatalf("r4 WTU exceeded unexpected: %+v", r4)
	}
	foundPrune := false
	for _, a := range r4.RecommendedActions {
		if a.Kind == "prune_child" && a.Target == "swm-child-over" {
			foundPrune = true
		}
	}
	if !foundPrune {
		t.Fatalf("expected prune_child action for over-cap child, got %+v", r4.RecommendedActions)
	}
}

func TestBudgetTreasurer_CostTierAndModelWTUParity(t *testing.T) {
	// Exact parity with internal/swarm/cost.go:138-188 (NormalizeCostTier / CostTierWeight).
	tierCases := []struct {
		tier string
		want uint64
	}{
		{"", 1},
		{"unknown", 1},
		{"trivial", 1},
		{"cheap", 1},
		{"low", 1},
		{"tier1", 1},
		{"standard", 2},
		{"medium", 2},
		{"tier2", 2},
		{"complex", 4},
		{"high", 4},
		{"tier3", 4},
		{"critical", 8},
		{"max", 8},
		{"pro", 8},
		{"tier4", 8},
	}
	for _, tc := range tierCases {
		if got := CostTierWeight(tc.tier); got != tc.want {
			t.Errorf("CostTierWeight(%q) = %d, want %d", tc.tier, got, tc.want)
		}
	}

	// Exact parity with internal/swarm/cost.go:462-475 (ModelWTUWeight).
	modelCases := []struct {
		model string
		want  float64
	}{
		{"Claude Opus 5.5 (High)", 1.0},
		{"MODEL_CLAUDE_OPUS_5_5_HIGH", 1.0},
		{"Claude Sonnet 5.5 (High)", 2.0},
		{"MODEL_CLAUDE_SONNET_5_5_HIGH", 2.0},
		{"Claude Sonnet 5.1 (High)", 2.5},
		{"sonnet-5.1-low", 2.5},
		{"Gemini 4 Hydrogen (High)", 1.0},
		{"Gemini Flash Lite", 1.0},
		{"other", 1.0},
	}
	for _, mc := range modelCases {
		if got := ModelWTUWeight(mc.model); got != mc.want {
			t.Errorf("ModelWTUWeight(%q) = %.1f, want %.1f", mc.model, got, mc.want)
		}
	}
}

// TestFetchFromSidecar_RealServerSchemaParity exercises fetch_from_sidecar=true
// across pacer, budget-treasurer, and liveness-detector against an httptest server
// returning the exact JSON envelopes produced by internal/server/server.go:893-896
// ({"swarm": <SwarmSnapshot>, "ready_tasks": [...]}) and internal/server/usage.go:146
// ({"total": <lsclient.TokenUsage>}).
func TestFetchFromSidecar_RealServerSchemaParity(t *testing.T) {
	iss, err := execauth.NewIssuer(testExecSecret)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:    "swm-live-1",
		MemberName: "daemon-1",
		Role:       "worker",
		PublicID:   "pub-daemon-1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTok := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
		if _, verr := iss.Verify(gotTok); verr != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/swarms/swm-live-1":
			// Exact handleGetSwarm envelope: {"swarm": {...}, "ready_tasks": [...]}
			_, _ = w.Write([]byte(`{
				"swarm": {
					"swarm_id": "swm-live-1",
					"status": "active",
					"budget": {
						"max_tokens": 100000,
						"used_tokens": 20000,
						"max_weighted_units": 50000,
						"used_weighted_units": 10000
					},
					"members": {
						"w1": {"name": "w1", "role": "worker", "state": "working", "last_active_at": "2026-12-09T04:09:30Z"},
						"w2": {"name": "w2", "role": "worker", "state": "waiting", "last_active_at": "2026-12-09T04:09:30Z"},
						"dead_w": {"name": "dead_w", "role": "worker", "state": "killed"}
					},
					"tasks": {
						"t_ready_1": {"name": "t_ready_1", "status": "unclaimed", "updated_at": "2026-12-09T04:09:30Z"},
						"t_ready_2": {"name": "t_ready_2", "status": "unclaimed", "updated_at": "2026-12-09T04:09:30Z"},
						"t_cycle_a": {"name": "t_cycle_a", "status": "waiting_gate", "gate_deps": [{"gate_id": "g_cyc"}], "updated_at": "2026-12-09T04:09:30Z"},
						"t_cycle_b": {"name": "t_cycle_b", "status": "waiting_deps", "pending_deps": [{"task_name": "t_cycle_a"}], "updated_at": "2026-12-09T04:09:30Z"},
						"t_orphan": {"name": "t_orphan", "status": "active", "assignee": "dead_w", "updated_at": "2026-12-09T04:09:30Z"}
					},
					"accords": {
						"g_cyc": {"gate_id": "g_cyc", "phase": "open", "evidence_tasks": ["t_cycle_b"], "voters": ["w2"], "updated_at": "2026-12-09T04:09:30Z"}
					}
				},
				"ready_tasks": ["t_ready_1", "t_ready_2", "t_ready_3", "t_ready_4", "t_ready_5"]
			}`))
		case "/api/swarms/swm-live-1/usage":
			// Exact UsageReport envelope: {"total": <lsclient.TokenUsage>, ...}
			// Input+Output = 85,000 (warn_80); CacheRead = 900,000 must NOT inflate UsedTokens to exceeded!
			_, _ = w.Write([]byte(`{
				"total": {
					"input_tokens": 60000,
					"output_tokens": 25000,
					"cache_read_tokens": 900000,
					"cache_write_tokens": 12000,
					"thinking_tokens": 8000,
					"model_calls": 14
				},
				"conversations": 3
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	auth := activeconv.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  tok,
		SwarmID:    "swm-live-1",
		MemberName: "daemon-1",
		Role:       "worker",
		PublicID:   "pub-daemon-1",
	}
	cli, err := NewHTTPClient(auth)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	// 1. Pacer unwraps {"swarm":...,"ready_tasks":[...]} -> ReadyTasks=5, ActiveWorkers=1, expands concurrency 4->5.
	pacerEng := NewPacerEngine()
	pacerResp, err := pacerEng.HandleTurn(context.Background(), cli, auth, TurnRequest{
		SwarmID: "swm-live-1",
		Payload: json.RawMessage(`{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}`),
	})
	if err != nil {
		t.Fatalf("pacer fetch_from_sidecar: %v", err)
	}
	pDec := pacerResp.Data.(PacerDecision)
	if pDec.Action != "increase" || pDec.RecommendedConcurrency != 5 || pDec.RecommendedDispatchBatch != 4 {
		t.Fatalf("pacer sidecar decode failed: got %+v, want increase 4->5 batch=4", pDec)
	}

	// 2. BudgetTreasurer unwraps {"swarm":{"budget":...}} AND {"total":{"input_tokens":60000,"output_tokens":25000,...}} -> 85,000/100,000 = 85.0% warn_80 (not inflated by cache_read_tokens).
	budEng := NewBudgetTreasurerEngine()
	budResp, err := budEng.HandleTurn(context.Background(), cli, auth, TurnRequest{
		SwarmID: "swm-live-1",
		Payload: json.RawMessage(`{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}`),
	})
	if err != nil {
		t.Fatalf("budget fetch_from_sidecar: %v", err)
	}
	bRep := budResp.Data.(BudgetTreasurerReport)
	if bRep.Status != "warn_80" || bRep.EffectiveUsedTokens != 85000 || bRep.TokenUtilizationPct != 85.0 {
		t.Fatalf("budget sidecar decode failed: got %+v, want warn_80 used=85000 util=85.0%%", bRep)
	}

	// 3. LivenessDetector unwraps {"swarm":{"tasks":...,"members":...,"accords":...}} -> catches BOTH the deadlock cycle and orphan_assignee!
	liveEng := NewLivenessDetectorEngine()
	liveResp, err := liveEng.HandleTurn(context.Background(), cli, auth, TurnRequest{
		SwarmID: "swm-live-1",
		Payload: json.RawMessage(`{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}`),
	})
	if err != nil {
		t.Fatalf("liveness fetch_from_sidecar: %v", err)
	}
	lRep := liveResp.Data.(LivenessReport)
	if lRep.Healthy || lRep.NodeCount == 0 || len(lRep.Cycles) != 1 || len(lRep.Stalls) != 1 || lRep.Stalls[0].Kind != "orphan_assignee" {
		t.Fatalf("liveness sidecar decode failed: got %+v, want unhealthy with 1 cycle + 1 orphan_assignee", lRep)
	}
}

func TestLivenessDetectorEngine_CyclesStallsOrphansAndScale(t *testing.T) {
	now := time.Date(2026, 12, 9, 4, 10, 0, 0, time.UTC)

	// 1. Healthy acyclic swarm.
	healthy := AnalyzeWaitForGraph("swm-ok", LivenessInput{
		Tasks: []LivenessTaskNode{
			{Name: "t1", Status: "claimed", Assignee: "w1", UpdatedAtUTC: "2026-12-09T04:09:00Z"},
			{Name: "t2", Status: "pending", PendingDepTasks: []string{"t1"}, UpdatedAtUTC: "2026-12-09T04:09:00Z"},
		},
		Members: []LivenessMemberNode{
			{Name: "w1", Role: "worker", State: "working", LastActiveUTC: "2026-12-09T04:09:30Z"},
		},
	}, now)
	if !healthy.Healthy || len(healthy.Cycles) != 0 || len(healthy.Stalls) != 0 {
		t.Fatalf("expected healthy graph, got %+v", healthy)
	}

	// 2. Multi-node deadlock cycle (task:a -> accord:g1 -> task:b -> task:a), self-loop, orphan assignee, orphan witness, stalled accord, and reverse-BFS impact.
	unhealthy := AnalyzeWaitForGraph("swm-bad", LivenessInput{
		StallThresholdSeconds: 120,
		Tasks: []LivenessTaskNode{
			{Name: "a", Status: "waiting_gate", GateDepIDs: []string{"g1"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{Name: "b", Status: "pending", PendingDepTasks: []string{"a"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{Name: "self", Status: "pending", PendingDepTasks: []string{"self"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{Name: "orphan_work", Status: "claimed", Assignee: "dead_worker", UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{Name: "downstream_of_orphan", Status: "pending", PendingDepTasks: []string{"orphan_work"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{Name: "orphan_review", Status: "reported", RequiredWitnesses: []string{"dead_witness"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
		},
		Members: []LivenessMemberNode{
			{Name: "dead_worker", Role: "worker", State: "killed"},
			{Name: "dead_witness", Role: "verifier", State: "killed"},
			{Name: "live_voter", Role: "verifier", State: "waiting", LastActiveUTC: "2026-12-09T04:09:30Z"},
		},
		Accords: []LivenessAccordNode{
			{GateID: "g1", Phase: "open", EvidenceTasks: []string{"b"}, Voters: []string{"live_voter"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
			{GateID: "g_dead", Phase: "open", Voters: []string{"dead_witness"}, UpdatedAtUTC: "2026-12-09T04:09:30Z"},
		},
	}, now)
	if unhealthy.Healthy {
		t.Fatal("expected unhealthy=false")
	}
	if len(unhealthy.Cycles) != 2 {
		t.Fatalf("expected 2 cycles (a-g1-b + self-loop), got %d: %+v", len(unhealthy.Cycles), unhealthy.Cycles)
	}
	kinds := make(map[string]StallFinding)
	for _, s := range unhealthy.Stalls {
		kinds[s.Kind] = s
	}
	for _, want := range []string{"orphan_assignee", "orphan_witness", "stalled_accord"} {
		if _, ok := kinds[want]; !ok {
			t.Errorf("missing expected stall kind %q in %+v", want, unhealthy.Stalls)
		}
	}
	if len(kinds["orphan_assignee"].ImpactedNodes) == 0 || kinds["orphan_assignee"].ImpactedNodes[0] != "task:downstream_of_orphan" {
		t.Fatalf("expected reverse-BFS impact to include task:downstream_of_orphan, got %+v", kinds["orphan_assignee"].ImpactedNodes)
	}

	// 3. O(V+E) scale test: 1000-node chain with one back-edge completes in milliseconds.
	const nNodes = 1000
	edges := make([]WaitEdge, 0, nNodes)
	for i := 0; i < nNodes-1; i++ {
		edges = append(edges, WaitEdge{From: nodeName(i), To: nodeName(i + 1), Reason: "task_dep"})
	}
	edges = append(edges, WaitEdge{From: nodeName(nNodes - 1), To: nodeName(500), Reason: "path_lease"})
	t0 := time.Now()
	bigRep := AnalyzeWaitForGraph("swm-big", LivenessInput{ExplicitEdges: edges}, now)
	elapsed := time.Since(t0)
	if bigRep.Healthy || len(bigRep.Cycles) != 1 || len(bigRep.Cycles[0].Nodes) != 500 {
		t.Fatalf("expected 1 cycle of length 500, got healthy=%v cycles=%d len=%d", bigRep.Healthy, len(bigRep.Cycles), len(bigRep.Cycles[0].Nodes))
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("O(V+E) wait-for detector too slow on 1000 nodes: %v", elapsed)
	}
}

func nodeName(i int) string {
	return "task:n" + string(rune('0'+(i/1000)%10)) + string(rune('0'+(i/100)%10)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
}

// --- Real Nexum v2.4.2 cryptographic fixture helpers ---

func mustNewNexActor(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	return id, pub
}

func buildRealTaskHandoff(t *testing.T) (nex.TaskHandoff, []byte) {
	t.Helper()
	ownerID, ownerPub := mustNewNexActor(t)
	workerID, workerPub := mustNewNexActor(t)
	witnessID, witnessPub := mustNewNexActor(t)

	dir := t.TempDir()
	key := bytes.Repeat([]byte{77}, 32)
	goals, err := nex.OpenGoalStore(filepath.Join(dir, "goals"), key)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := nex.OpenProtocolStore(filepath.Join(dir, "attempts"), key)
	if err != nil {
		t.Fatal(err)
	}
	coord, err := nex.OpenCoordinationStore(filepath.Join(dir, "tasks"), key, goals, attempts)
	if err != nil {
		t.Fatal(err)
	}

	goalID, err := goals.Create(nex.GoalSpec{
		Nonce:                "proof-test-goal",
		Purpose:              "Verify offline TaskHandoff",
		ConstraintsHash:      nex.Hash("constraints"),
		CompletionPolicyHash: nex.Hash("policy"),
		Planners:             []nex.Public{ownerPub},
	})
	if err != nil {
		t.Fatal(err)
	}
	scope := "test/proof"
	taskSpec := nex.TaskSpec{
		GoalID:            goalID,
		Nonce:             "t-proof",
		Purpose:           "Produce verified output",
		Scope:             scope,
		SpecificationHash: nex.Hash("spec"),
		AcceptanceHash:    nex.Hash("acc"),
		FailurePolicyHash: nex.Hash("fail"),
		Authority:         ownerPub,
		Outputs:           []string{"output"},
		FailureOutputs:    []string{"partial"},
	}
	rev := nex.PlanRevision{GoalID: goalID, Head: goalID, Planner: ownerPub.ID(), RequestID: "plan-1", Tasks: []nex.TaskSpec{taskSpec}}
	if _, err := goals.Apply(rev, nex.Sign(ownerID, nex.PlanSignatureDomain, rev)); err != nil {
		t.Fatal(err)
	}

	grant := func(id string, pub nex.Public, perms ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{
			ID: id, Actor: pub.ID(), Label: id, Scope: scope, Permissions: perms,
			ExpiresAtHeight: 40, LimitsHash: nex.Hash(scope + ":" + id), EvidenceObligation: nex.Hash("ev"),
		}
	}
	ps := nex.ProtocolSpec{
		Version:           nex.ProtocolVersionV2,
		Nonce:             "attempt-1",
		TaskID:            taskSpec.ID(),
		Generation:        1,
		Purpose:           taskSpec.Purpose,
		IntendedOutcome:   "Verified artifact",
		Scope:             scope,
		SpecificationHash: taskSpec.SpecificationHash,
		AcceptanceHash:    taskSpec.AcceptanceHash,
		FailurePolicyHash: taskSpec.FailurePolicyHash,
		Initiator:         ownerPub.ID(),
		Participants:      []nex.Public{ownerPub, workerPub, witnessPub},
		Roles: []nex.RoleGrant{
			grant("owner", ownerPub, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
			grant("worker", workerPub, nex.PermitWork, nex.PermitReturn),
			grant("witness", witnessPub, nex.PermitReview),
		},
		WorkByHeight:      20,
		ReturnByHeight:    40,
		RequiredWitnesses: []string{witnessPub.ID()},
		DissentPolicy:     "block",
		MaxEvents:         16,
		Return: nex.ReturnRequirements{
			SuccessArtifacts:   []string{"output"},
			FailureArtifacts:   []string{"partial"},
			AllowedDisposition: []string{"continue", "retry", "refuse"},
			AllowSuccessors:    true,
		},
	}

	p, err := nex.NewProtocol(ps)
	if err != nil {
		t.Fatal(err)
	}
	claimReq := nex.ClaimRequest{
		GoalID:           goalID,
		TaskID:           taskSpec.ID(),
		WorkerID:         workerPub.ID(),
		RequestID:        "claim-1",
		ProtocolID:       p.View().ID,
		LeaseUntilHeight: 41,
	}
	claimSig := nex.Sign(ownerID, nex.ClaimSignatureDomain, claimReq)
	lease, err := coord.Claim(claimReq, claimSig, ps, 1)
	if err != nil {
		t.Fatal(err)
	}

	apply := func(actor nex.Identity, pub nex.Public, grantID, action, reqID string, mutate func(*nex.ProtocolCommand)) {
		t.Helper()
		v := p.View()
		sc := scope
		if action == "admit" {
			grantID = ""
			sc = ""
		}
		cmd := p.Prepare(pub.ID(), grantID, sc, action, reqID, v.Height+1)
		if mutate != nil {
			mutate(&cmd)
		}
		if _, err := p.Apply(cmd, nex.Sign(actor, "protocol", cmd), cmd.Height); err != nil {
			t.Fatalf("protocol apply %s: %v", action, err)
		}
	}

	apply(ownerID, ownerPub, "", "admit", "r-admit-owner", nil)
	apply(workerID, workerPub, "", "admit", "r-admit-worker", nil)
	apply(witnessID, witnessPub, "", "admit", "r-admit-witness", nil)
	apply(ownerID, ownerPub, "owner", "commit", "r-commit", nil)

	artifactRaw := []byte("verified deliverable payload")
	artSum := sha256.Sum256(artifactRaw)
	artRef := nex.ArtifactRef{
		MediaType: "text/plain",
		Digest:    hex.EncodeToString(artSum[:]),
		Size:      uint64(len(artifactRaw)),
	}
	apply(workerID, workerPub, "worker", "report", "r-report", func(c *nex.ProtocolCommand) {
		c.Report = &nex.WorkReport{
			Outcome:    nex.WorkCompleted,
			Stage:      "work",
			ReasonHash: nex.Hash("done"),
			Evidence:   []string{artRef.Digest},
			Manifest: &nex.EvidenceManifest{
				MethodHash: nex.Hash("method"),
				Outputs:    []nex.NamedArtifact{{Name: "output", Ref: artRef}},
			},
		}
	})
	reportHash := nex.Hash(*p.View().Report)
	apply(witnessID, witnessPub, "witness", "review", "r-review", func(c *nex.ProtocolCommand) {
		c.Review = &nex.WitnessReview{
			ReportHash:     reportHash,
			AssessmentHash: nex.Hash("approved"),
			Dissent:        false,
		}
	})
	apply(ownerID, ownerPub, "owner", "resolve", "r-resolve", func(c *nex.ProtocolCommand) {
		c.Resolution = &nex.Resolution{
			Outcome:    "accept",
			ReportHash: reportHash,
			ReasonHash: nex.Hash("accept"),
		}
	})
	apply(workerID, workerPub, "worker", "return", "r-return", func(c *nex.ProtocolCommand) {
		v := p.View()
		c.Return = &nex.ReturnManifest{
			ResolutionHash:  nex.Hash(*v.Resolution),
			ReviewsHash:     nex.Hash(v.Reviews),
			Evidence:        []string{artRef.Digest},
			Uncertainty:     "Only declared evidence checked",
			SafeAssumptions: []string{"No authority transfers"},
			Disposition:     "continue",
			Artifacts: []nex.ReturnArtifact{{
				ID:                "output",
				Commitment:        artRef.Digest,
				ReuseRestrictions: "Reuse with citation",
			}},
		}
	})

	// Persist protocol events into attempts store and finalize in coordination store.
	bundle := p.Bundle()
	for _, ev := range bundle.Events {
		if _, err := attempts.Apply(p.View().ID, ev.Command, ev.Signature, ev.Command.Height); err != nil {
			t.Fatalf("attempts.Apply(%s): %v", ev.Command.Action, err)
		}
	}
	if _, err := coord.Finalize(lease, p.View().Head, p.View().Height); err != nil {
		t.Fatalf("coord.Finalize: %v", err)
	}
	ho, err := coord.ExportHandoff(claimReq, claimSig)
	if err != nil {
		t.Fatalf("coord.ExportHandoff: %v", err)
	}
	return ho, artifactRaw
}

func buildRealAccordBundle(t *testing.T) (nex.AccordBundle, string, string) {
	t.Helper()
	coordID, coordPub := mustNewNexActor(t)
	v1ID, v1Pub := mustNewNexActor(t)
	v2ID, v2Pub := mustNewNexActor(t)

	scope := "accord/test"
	spec := nex.AccordSpec{
		Version:         nex.AccordVersion,
		Nonce:           "accord-test-1",
		Purpose:         "Choose deployment option",
		Scope:           scope,
		PolicyHash:      nex.Hash("policy-1"),
		VoteByHeight:    10,
		ResolveByHeight: 20,
		MaxEvents:       16,
		Participants:    []nex.Public{coordPub, v1Pub, v2Pub},
		Roles: []nex.AccordRoleGrant{
			{ID: "resolver", Actor: coordPub.ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitResolve}, ExpiresAtHeight: 20, LimitsHash: nex.Hash("r")},
			{ID: "v1", Actor: v1Pub.ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v1")},
			{ID: "v2", Actor: v2Pub.ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v2")},
		},
		Options: []nex.AccordOption{
			{
				ID:      "opt_a",
				Title:   "Option A",
				Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("opt_a"), ParametersHash: nex.Hash("params_a")},
			},
			{
				ID:      "opt_b",
				Title:   "Option B",
				Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("opt_b"), ParametersHash: nex.Hash("params_b")},
			},
		},
		Rules: nex.DecisionRules{
			BallotPrivacy:              nex.BallotPrivacyPublic,
			BallotMode:                 nex.BallotApproval,
			MinParticipationCount:      2,
			MinParticipationWeight:     2,
			MinApprovalCount:           2,
			MinApprovalWeight:          2,
			Veto:                       nex.VetoPolicy{Mode: nex.VetoDisabled},
			TieBreak:                   nex.TieBreakDeadlock,
			RequireIndependentResolver: true,
		},
	}

	ac, err := nex.NewAccord(spec)
	if err != nil {
		t.Fatalf("NewAccord: %v", err)
	}
	acID := ac.View().ID

	vote := func(id nex.Identity, pub nex.Public, grantID, reqID string, height uint64) {
		t.Helper()
		cmd := nex.AccordCommand{
			RequestID: reqID,
			AccordID:  acID,
			Head:      ac.View().Head,
			Actor:     pub.ID(),
			GrantID:   grantID,
			Scope:     scope,
			Action:    "vote",
			Height:    height,
			Vote: &nex.VotePayload{
				OptionID:      "opt_a",
				Position:      nex.BallotApprove,
				RationaleHash: nex.Hash("good"),
			},
		}
		if _, err := ac.Apply(cmd, nex.Sign(id, nex.AccordCommandDomain, cmd), height); err != nil {
			t.Fatalf("accord vote %s: %v", grantID, err)
		}
	}
	vote(v1ID, v1Pub, "v1", "vote-1", 2)
	vote(v2ID, v2Pub, "v2", "vote-2", 3)

	resCmd := nex.AccordCommand{
		RequestID: "res-1",
		AccordID:  acID,
		Head:      ac.View().Head,
		Actor:     coordPub.ID(),
		GrantID:   "resolver",
		Scope:     scope,
		Action:    "resolve",
		Height:    11,
		Resolve: &nex.ResolvePayload{
			ReasonHash: nex.Hash("decided"),
		},
	}
	if _, err := ac.Apply(resCmd, nex.Sign(coordID, nex.AccordCommandDomain, resCmd), 11); err != nil {
		t.Fatalf("accord resolve: %v", err)
	}

	return ac.Bundle(), acID, ac.View().Head
}
