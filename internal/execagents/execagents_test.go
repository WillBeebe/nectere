package execagents

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/accordaction"
	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nexum/v3/nex"
)

const testExecSecret = "execagents-test-secret-0123456789abcdef0123456789abcdef"

func check(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func must[T any](t *testing.T) func(T, error) T {
	t.Helper()
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	return must[[]byte](t)(json.Marshal(v))
}

func mustTurn(t *testing.T, eng Engine, cli SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) TurnResponse {
	t.Helper()
	return must[TurnResponse](t)(eng.HandleTurn(context.Background(), cli, auth, req))
}

func mustIss(t *testing.T) *execauth.Issuer {
	t.Helper()
	return must[*execauth.Issuer](t)(execauth.NewIssuer(testExecSecret))
}

func mustMintToken(t *testing.T, iss *execauth.Issuer, swarmID, member, role, pubID string) (string, execauth.Claims) {
	t.Helper()
	tok, claims, err := iss.Mint(execauth.MintRequest{SwarmID: swarmID, MemberName: member, Role: role, PublicID: pubID, TTL: 5 * time.Minute})
	check(t, err == nil, "Mint: %v", err)
	return tok, claims
}

func mustNewNexActors(t *testing.T, n int) ([]nex.Identity, []nex.Public) {
	t.Helper()
	ids, pubs := make([]nex.Identity, n), make([]nex.Public, n)
	for i := range n {
		ids[i] = must[nex.Identity](t)(nex.NewIdentity())
		pubs[i] = must[nex.Public](t)(ids[i].Public())
	}
	return ids, pubs
}

func gzipJSON(t *testing.T, v any) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	_, _ = gzw.Write(mustJSON(t, v))
	_ = gzw.Close()
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func writeJSONHandler(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

func newAuthTestServer(t *testing.T, authCheck func(string) (execauth.Claims, error), routes map[string]http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
		if _, err := authCheck(tok); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if h := routes[r.URL.Path]; h != nil {
			h(w, r)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	return srv
}

type mockMCPCall struct {
	Tool string
	Args map[string]any
}

type mockSidecarClient struct {
	mu         sync.Mutex
	mcpCalls   []mockMCPCall
	mcpHandler func(tool string, args map[string]any) (*MCPCallResult, error)
}

func (m *mockSidecarClient) CallMCP(_ context.Context, toolName string, args map[string]any) (*MCPCallResult, error) {
	m.mu.Lock()
	cp := maps.Clone(args)
	m.mcpCalls = append(m.mcpCalls, mockMCPCall{toolName, cp})
	h := m.mcpHandler
	m.mu.Unlock()
	if h != nil {
		return h(toolName, cp)
	}
	return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
}

func (m *mockSidecarClient) GetJSON(context.Context, string, any) error       { return nil }
func (m *mockSidecarClient) PostJSON(context.Context, string, any, any) error { return nil }
func (m *mockSidecarClient) UpdateToken(string)                               {}

func TestHTTPClient_LoopbackAuthAndTokenRefresh(t *testing.T) {
	iss := mustIss(t)
	tok1, claims1 := mustMintToken(t, iss, "swm-http-1", "gate-witness", "verifier", "pub-gw-1")
	var mu sync.Mutex
	var seenTokens, seenTools []string
	srv := newAuthTestServer(t, func(tok string) (execauth.Claims, error) {
		return iss.VerifyForMember(tok, "swm-http-1", "gate-witness", "verifier", "pub-gw-1")
	}, map[string]http.HandlerFunc{
		"/api/mcp/call": func(w http.ResponseWriter, r *http.Request) {
			gotTok := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
			c, _ := iss.Verify(gotTok)
			var body struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if argTok, ok := activeconv.ExtractAndStripExecToken(body.Arguments); !ok || argTok != gotTok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			mu.Lock()
			seenTokens, seenTools = append(seenTokens, c.TokenID), append(seenTools, body.Name)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}})
		},
		"/api/redirect-leak": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://evil.example.com/steal", http.StatusTemporaryRedirect)
		},
	})

	env := activeconv.ExecAuthEnvelope{SidecarURL: srv.URL, ExecToken: tok1, SwarmID: "swm-http-1", MemberName: "gate-witness", Role: "verifier", PublicID: "pub-gw-1"}
	badEnv := env
	badEnv.SidecarURL = "https://remote.example.com"
	_, badErr := NewHTTPClient(badEnv)
	check(t, badErr != nil, "expected non-loopback URL rejection")
	cli := must[*HTTPClient](t)(NewHTTPClient(env))
	res := must[*MCPCallResult](t)(cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1"}))
	check(t, res.FirstText() == "ok", "CallMCP(tok1) = %+v", res)
	tok2, claims2, err := iss.RotateMember(execauth.MintRequest{SwarmID: "swm-http-1", MemberName: "gate-witness", Role: "verifier", PublicID: "pub-gw-1", TTL: 5 * time.Minute})
	check(t, err == nil, "RotateMember: %v", err)
	_, revokedErr := cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1"})
	check(t, revokedErr != nil, "expected revoked old token HTTP 401")
	cli.UpdateToken(tok2)
	must[*MCPCallResult](t)(cli.CallMCP(context.Background(), "nex_witness_review", map[string]any{"task_name": "t1"}))
	redirErr := cli.PostJSON(context.Background(), "/api/redirect-leak", map[string]any{"secret": "x"}, nil)
	check(t, redirErr != nil && strings.Contains(redirErr.Error(), "HTTP 307"), "redirect rejection got %v", redirErr)
	mu.Lock()
	defer mu.Unlock()
	check(t, slices.Equal(seenTokens, []string{claims1.TokenID, claims2.TokenID}) && slices.Equal(seenTools, []string{"nex_witness_review", "nex_witness_review"}), "tokens=%v tools=%v", seenTokens, seenTools)
}

func TestExecAgents_NDJSONProtocolAndCLI(t *testing.T) {
	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-proto", "exec-1", "operator", "pub-exec-1")
	bundle, acID, acHead := buildRealAccordBundle(t)
	actPayload := string(mustJSON(t, ActuatorPayload{Bundle: bundle, ExpectedAccordID: acID, ExpectedHead: acHead, ActionKind: "verify_only", DryRun: true, NowUTC: "2026-12-09T15:00:00Z"}))

	for _, tc := range []struct {
		bin, turnRaw, wantAction, oneshotIn string
		engine                              Engine
		withRefresh                         bool
	}{
		{"nectere-pacer", `{"ready_tasks":8,"active_workers":2,"now_utc":"2026-12-09T04:00:00Z"}`, "increase", `{"ready_tasks":5,"active_workers":1}`, NewPacerEngine(), true},
		{"nectere-actuator", actPayload, "verified_dry_run", "", NewActuatorEngine(), false},
		{"nectere-mesh-broker", `{"now_utc":"2026-12-09T15:00:00Z","peers":[{"peer_num":"peer-01","state":"online","proto_version":2,"hello_verified":true,"free_slots":4,"updated_at_utc":"2026-12-09T14:59:30Z"}]}`, "select_peer", "", NewMeshBrokerEngine(), false},
		{"nectere-event-sentinel", `{"now_utc":"2026-12-09T15:00:00Z","health":{"status":"ok","ls_connected":true,"active_sse_subscribers":2}}`, "healthy", "", NewEventSentinelEngine(), false},
	} {
		t.Run(tc.bin, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := RunCLI(tc.bin, tc.engine, []string{"--version"}, strings.NewReader(""), &out, &errBuf)
			check(t, code == 0 && strings.Contains(out.String(), tc.bin+" "+activeconv.BinaryVersion), "--version: code=%d out=%q", code, out.String())
			if tc.oneshotIn != "" {
				out.Reset()
				code = RunCLI(tc.bin, tc.engine, []string{"--oneshot"}, strings.NewReader(tc.oneshotIn), &out, &errBuf)
				check(t, code == 0 && strings.Contains(out.String(), `"zero_llm_tokens":true`), "--oneshot: code=%d out=%q", code, out.String())
			}
			lines := []string{
				`{"id":"1","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:19999","exec_token":"` + tok + `","swarm_id":"swm-proto","member_name":"exec-1","role":"operator","public_id":"pub-exec-1"}}`,
				`{"id":"2","type":"ping"}`, `{not-valid-json`, `{"id":"3","type":"turn","payload":` + tc.turnRaw + `}`,
			}
			wantTypes := []string{"init_ack", "pong", "error", "turn_result"}
			if tc.withRefresh {
				lines, wantTypes = append(lines, `{"id":"4","type":"refresh_token","exec_token":"`+tok+`"}`), append(wantTypes, "refresh_token_ack")
			}
			lines, wantTypes = append(lines, `{"id":"5","type":"shutdown"}`), append(wantTypes, "shutdown_ack")

			var ndOut bytes.Buffer
			check(t, NewRunner(tc.engine).Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &ndOut) == nil, "Serve failed")
			rawLines := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
			check(t, len(rawLines) == len(wantTypes), "got %d frames, want %d:\n%s", len(rawLines), len(wantTypes), ndOut.String())
			for i, rl := range rawLines {
				var m OutgoingMessage
				check(t, json.Unmarshal([]byte(rl), &m) == nil, "unmarshal frame")
				check(t, m.ZeroLLMTokens && m.Type == wantTypes[i] && m.OK == (m.Type != "error") && (m.Type != "turn_result" || m.Action == tc.wantAction), "frame[%d]=%+v want %s/%s", i, m, wantTypes[i], tc.wantAction)
			}
		})
	}
	for _, eng := range []Engine{NewGateWitnessEngine(), NewBudgetTreasurerEngine(), NewLivenessDetectorEngine(), NewProofVerifierEngine(), NewPacerEngine()} {
		check(t, eng.Name() != "" && len(eng.Capabilities()) > 0, "empty engine metadata: %s", eng.Name())
	}
	envJSON := string(mustJSON(t, activeconv.ExecAuthEnvelope{SidecarURL: "http://127.0.0.1:19999", ExecToken: tok, SwarmID: "swm-env", MemberName: "m", Role: "worker", PublicID: "p"}))
	r := NewRunner(NewPacerEngine()).WithGetenv(func(k string) string { return map[string]string{activeconv.EnvExecAuthEnvelope: envJSON}[k] }).
		WithClientFactory(func(activeconv.ExecAuthEnvelope) (SidecarClient, error) { return &mockSidecarClient{}, nil })
	resp := r.RunOnce(context.Background(), []byte(`{"ready_tasks":2}`))
	check(t, resp.OK && resp.ZeroLLMTokens, "RunOnce env bootstrap: %+v", resp)
	var stdioOut bytes.Buffer
	check(t, ServeStdio(context.Background(), NewPacerEngine(), strings.NewReader("{\"type\":\"refresh_token\"}\n{\"type\":\"bogus\"}\n"), &stdioOut) == nil, "ServeStdio failed")
	check(t, strings.Contains(stdioOut.String(), "exec_token is required") && strings.Contains(stdioOut.String(), "unsupported message type"), "ServeStdio unexpected output: %s", stdioOut.String())
}

func TestGateWitnessEngine_ChecksReviewsAndPathContainment(t *testing.T) {
	wsDir, content := t.TempDir(), `{"status":"ok","tests":12}`
	check(t, os.WriteFile(filepath.Join(wsDir, "deliverable.json"), []byte(content), 0o600) == nil, "WriteFile")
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
				return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: content}}, StructuredContent: map[string]any{"content": content}}, nil
			}
			return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "recorded"}}}, nil
		},
	}
	_, emptyErr := eng.HandleTurn(context.Background(), mockCli, activeconv.ExecAuthEnvelope{}, TurnRequest{SwarmID: "swm-gw", TaskName: "t1", Payload: json.RawMessage(`{"checks":[]}`)})
	check(t, emptyErr != nil, "expected fail-closed error on empty checks")

	outside := filepath.Join(t.TempDir(), "secret.txt")
	check(t, os.WriteFile(outside, []byte("secret"), 0o600) == nil && os.Symlink(outside, filepath.Join(wsDir, "escape-link.txt")) == nil, "outside/symlink setup")
	realEng, submitFalse := NewGateWitnessEngine(), false

	for _, tc := range []struct {
		runner    Engine
		cli       SidecarClient
		task, act string
		checks    []GateCheckSpec
		pass      bool
		failed    int
		park      bool
		submitRev *bool
		wantExit0 int
		detailSub string
	}{
		{eng, mockCli, "t1", "approve", []GateCheckSpec{
			{Name: "unit_tests", Kind: "command", Argv: []string{"go", "test"}, MustContain: []string{"PASS"}},
			{Name: "file_sha", Kind: "file_exists", Path: "deliverable.json", ExpectedSHA256: wantSHA},
			{Name: "artifact_json", Kind: "json_valid", RequiredKeys: []string{"status", "tests"}, MaxLines: 5},
		}, true, 0, true, nil, 0, ""},
		{eng, mockCli, "t2", "dissent", []GateCheckSpec{
			{Name: "failing_tests", Kind: "command", Argv: []string{"failcmd"}},
			{Name: "escape_attempt", Kind: "file_exists", Path: "../../etc/passwd"},
		}, false, 2, false, nil, 0, "escapes workspace root"},
		{realEng, nil, "t-exit3", "approve", []GateCheckSpec{{Name: "expect_exit_3", Kind: "command", Argv: []string{"sh", "-c", "echo expected-nonzero; exit 3"}, ExpectedExit: 3, MustContain: []string{"expected-nonzero"}}}, true, 0, false, &submitFalse, 3, ""},
		{realEng, nil, "t-fail", "dissent", []GateCheckSpec{{Name: "expect_exit_0", Kind: "command", Argv: []string{"sh", "-c", "exit 3"}, ExpectedExit: 0}, {Name: "symlink_escape", Kind: "file_exists", Path: "escape-link.txt"}}, false, 2, false, &submitFalse, 3, "escapes workspace root"},
	} {
		resp := mustTurn(t, tc.runner, tc.cli, activeconv.ExecAuthEnvelope{SwarmID: "swm-gw", WorkspaceRoot: wsDir}, TurnRequest{
			TaskName: tc.task, Park: tc.park,
			Payload: mustJSON(t, GateWitnessPayload{SwarmID: "swm-gw", TaskName: tc.task, SubmitReview: tc.submitRev, Checks: tc.checks}),
		})
		res := resp.Data.(GateWitnessResult)
		check(t, resp.Action == tc.act && res.Passed == tc.pass && res.Dissent != tc.pass && res.ChecksFailed == tc.failed, "%s: resp=%+v res=%+v", tc.task, resp, res)
		if tc.cli != nil {
			last := mockCli.mcpCalls[len(mockCli.mcpCalls)-1]
			check(t, res.ReviewSubmitted && last.Tool == "nex_witness_review" && last.Args["dissent"] == !tc.pass && (!tc.park || last.Args["park"] == true), "%s review: res=%+v call=%+v", tc.task, res, last)
		}
		check(t, tc.wantExit0 == 0 || res.Results[0].ExitCode == tc.wantExit0, "%s exit=%d want %d", tc.task, res.Results[0].ExitCode, tc.wantExit0)
		check(t, tc.detailSub == "" || strings.Contains(res.Results[len(res.Results)-1].Detail, tc.detailSub), "%s detail: %+v", tc.task, res.Results)
	}
}

func TestProofVerifierEngine_OfflineNexumHandoffsAccordsRollupsAndRationales(t *testing.T) {
	handoff, artifactRaw := buildRealTaskHandoff(t)
	resultHash := nex.Hash(handoff.Result)
	accordBundle, accordID, accordHead := buildRealAccordBundle(t)
	ids, pubs := mustNewNexActors(t, 1)
	coordID, coordPub := ids[0], pubs[0]
	workerPubs := []string{"pub-alpha", "pub-beta"}

	rollupV1 := ChildSwarmProofRollup{
		Version: 1, ParentSwarmID: "swm-root", ParentTaskName: "parent_t1", ParentTaskID: handoff.Task.ID(), ParentGeneration: 1,
		DelegationGrantHash: nex.Hash("grant-1"), ChildSwarmID: "swm-child-1", ChildGoalID: handoff.Task.GoalID, ChildPlanHead: handoff.Task.GoalID, ChildStatus: "completed",
		DirectLeafHandoffs:     []RollupHandoffRef{{TaskName: "leaf1", TaskID: handoff.Task.ID(), ProtocolID: handoff.Claim.ProtocolID, Generation: 1, Head: handoff.Result.Head, Outcome: handoff.Result.Outcome, ResultHash: resultHash}},
		DescendantWorkerPubIDs: workerPubs, DescendantWorkerConvIDs: []string{"conv-a", "conv-b"},
		DescendantWorkersDigest: nex.Hash(workerPubs), DescendantWorkerCount: len(workerPubs), SealedAtUTC: "2026-12-09T04:00:00Z",
	}
	rollupV1.SignatureHex = hex.EncodeToString(nex.Sign(coordID, childRollupDomain, rollupV1))

	gzBytes, gzSHA := gzipJSON(t, workerPubs)
	rollupV2 := rollupV1
	rollupV2.Version, rollupV2.ChildSwarmID, rollupV2.DescendantWorkerPubIDs = 2, "swm-child-2", nil
	rollupV2.DescendantWorkersArtifactSHA256, rollupV2.DescendantWorkersEncoding, rollupV2.SignatureHex = gzSHA, "gzip+json", ""
	rollupV2.SignatureHex = hex.EncodeToString(nex.Sign(coordID, childRollupDomain, rollupV2))

	salt1, text1 := strings.Repeat("ab", 32), "Option A preserves strict cryptographic invariants."
	hash1 := ComputeSealedRationaleHash(salt1, text1)

	eng := NewProofVerifierEngine()
	for _, tc := range []struct {
		wantOK    bool
		wantCount int
		payload   ProofVerifierPayload
	}{
		{true, 6, ProofVerifierPayload{
			TaskHandoffs:  []TaskHandoffVerifyInput{{Name: "leaf_handoff", Handoff: handoff, ExpectedTaskID: handoff.Task.ID(), ExpectedResultHash: resultHash, ArtifactBytesBase64: map[string]string{"output": base64.StdEncoding.EncodeToString(artifactRaw)}}},
			AccordBundles: []AccordBundleVerifyInput{{Name: "release_accord", Bundle: accordBundle, ExpectedAccordID: accordID, ExpectedHead: accordHead}},
			ChildRollups: []ChildRollupVerifyInput{
				{Name: "child_v1", Rollup: rollupV1, ChildCoordinatorPub: coordPub, AncestorWitnessPubIDs: []string{"pub-witness-root"}},
				{Name: "child_v2", Rollup: rollupV2, ChildCoordinatorPub: coordPub, DescendantWorkersArtifactGzipB64: base64.StdEncoding.EncodeToString(gzBytes)},
			},
			ReleasedRationales: []ReleasedRationalesVerifyInput{
				{Name: "revealed_ok", RevealRationaleAuthors: true, ParticipatingCount: 2, CommittedHashes: []string{hash1}, Rationales: []ReleasedRationaleRecord{{Author: "v1", Text: text1, RationaleHash: hash1, Salt: salt1, Verified: true}}},
				{Name: "anonymous_ok", ParticipatingCount: 3, Rationales: []ReleasedRationaleRecord{{Text: "Anonymous rationale", Verified: true}}},
			},
		}},
		{false, 7, ProofVerifierPayload{
			TaskHandoffs:  []TaskHandoffVerifyInput{{Name: "bad_pin", Handoff: handoff, ExpectedTaskID: handoff.Task.ID(), ExpectedResultHash: nex.Hash("wrong-result")}},
			AccordBundles: []AccordBundleVerifyInput{{Name: "bad_accord", Bundle: accordBundle, ExpectedAccordID: accordID, ExpectedHead: nex.Hash("wrong-head")}},
			ChildRollups:  []ChildRollupVerifyInput{{Name: "sod_violation", Rollup: rollupV1, ChildCoordinatorPub: coordPub, AncestorWitnessPubIDs: []string{"pub-beta"}}},
			ReleasedRationales: []ReleasedRationalesVerifyInput{
				{Name: "anon_leak", ParticipatingCount: 2, Rationales: []ReleasedRationaleRecord{{Author: "leaked!", Text: "x", Verified: true}}},
				{Name: "tampered_hash", RevealRationaleAuthors: true, ParticipatingCount: 2, Rationales: []ReleasedRationaleRecord{{Author: "v1", Text: "tampered text", RationaleHash: hash1, Salt: salt1, Verified: true}}},
				{Name: "omitted_participating_count", Rationales: []ReleasedRationaleRecord{{Text: "leaked single-voter rationale", Verified: true}}},
				{Name: "single_participant", ParticipatingCount: 1, Rationales: []ReleasedRationaleRecord{{Text: "single voter", Verified: true}}},
			},
		}},
	} {
		res := mustTurn(t, eng, nil, activeconv.ExecAuthEnvelope{}, TurnRequest{Payload: mustJSON(t, tc.payload)}).Data.(ProofVerifierResult)
		check(t, res.AllVerified == tc.wantOK && res.TotalChecked == tc.wantCount && (!tc.wantOK || res.VerifiedCount == tc.wantCount) && (tc.wantOK || res.FailedCount == tc.wantCount), "proof verifier (wantOK=%v): %+v", tc.wantOK, res)
	}
}

// TestProofVerifier_SwarmRollupAndRationaleSchemaParity checks the canonical
// model definitions; the public swarm types are compatibility aliases.
func TestProofVerifier_SwarmRollupAndRationaleSchemaParity(t *testing.T) {
	typesFile := must[*ast.File](t)(parser.ParseFile(token.NewFileSet(), filepath.Join("..", "swarm", "model", "types.go"), nil, 0))
	type fieldMeta struct{ name, tag string }
	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"ChildSwarmProofRollup", reflect.TypeOf(ChildSwarmProofRollup{})},
		{"RollupHandoffRef", reflect.TypeOf(RollupHandoffRef{})},
		{"ChildRollupRef", reflect.TypeOf(ChildRollupRef{})},
		{"RollupAccordRef", reflect.TypeOf(RollupAccordRef{})},
		{"ReleasedRationale", reflect.TypeOf(ReleasedRationaleRecord{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var swarmFields []fieldMeta
			ast.Inspect(typesFile, func(n ast.Node) bool {
				ts, ok := n.(*ast.TypeSpec)
				if !ok || ts.Name.Name != tc.name {
					return true
				}
				definition, ok := ts.Type.(*ast.StructType)
				check(t, ok, "%s canonical definition is %T, want struct", tc.name, ts.Type)
				for _, fl := range definition.Fields.List {
					tag := ""
					if fl.Tag != nil {
						tag = strings.Trim(fl.Tag.Value, "`")
					}
					for _, nm := range fl.Names {
						swarmFields = append(swarmFields, fieldMeta{nm.Name, tag})
					}
				}
				return false
			})
			check(t, len(swarmFields) > 0 && tc.typ.NumField() == len(swarmFields), "%s count: %d vs %d", tc.name, tc.typ.NumField(), len(swarmFields))
			for i := range tc.typ.NumField() {
				f, sf := tc.typ.Field(i), swarmFields[i]
				check(t, f.Name == sf.name && string(f.Tag) == sf.tag, "%s field[%d] drift: (%s %q) vs (%s %q)", tc.name, i, f.Name, string(f.Tag), sf.name, sf.tag)
			}
		})
	}
	for _, c := range [][3]string{{"lineage/proofs.go", "ChildRollupDomain", childRollupDomain}, {"accords.go", "sealedRationaleHashDomain", sealedRationaleHashDomain}} {
		raw := must[[]byte](t)(os.ReadFile(filepath.Join("..", "swarm", c[0])))
		check(t, strings.Contains(string(raw), c[1]+` = "`+c[2]+`"`), "domain drift ../swarm/%s: want %s", c[0], c[1])
	}
}

func TestPacerEngine_AIMDCycleAndQuotaGuards(t *testing.T) {
	eng, cli, auth := NewPacerEngine(), &mockSidecarClient{}, activeconv.ExecAuthEnvelope{SwarmID: "swm-pace"}
	for idx, tc := range []struct {
		in                                      PacerInput
		wantAction                              string
		wantPrev, wantRec, wantBatch            int
		wantBackoff, wantAdv, wantRes, wantStop bool
	}{
		{PacerInput{NowUTC: "2026-12-09T04:00:00Z", ReadyTasks: 10, ActiveWorkers: 2, QuotaBuckets: []QuotaBucketSample{{BucketID: "google-pro", RemainingPct: 80}}}, "increase", 4, 5, 3, false, false, false, false},
		{PacerInput{NowUTC: "2026-12-09T04:00:10Z", ReadyTasks: 10, ActiveWorkers: 4, RateLimit429Count: 2, EmitAdvisory: true}, "decrease", 5, 2, 0, true, true, false, false},
		{PacerInput{NowUTC: "2026-12-09T04:00:20Z", ReadyTasks: 10, ActiveWorkers: 1}, "hold", 2, 2, 1, false, false, false, false},
		{PacerInput{NowUTC: "2026-12-09T04:01:00Z", ReadyTasks: 10, ActiveWorkers: 1, QuotaBuckets: []QuotaBucketSample{{BucketID: "opus-wtu", Unit: "WTU", RemainingPct: 30}}}, "hold", 2, 2, 1, false, false, true, false},
		{PacerInput{NowUTC: "2026-12-09T04:01:10Z", ReadyTasks: 10, ActiveWorkers: 1, QuotaBuckets: []QuotaBucketSample{{BucketID: "opus-wtu", Unit: "WTU", RemainingPct: 3}}}, "pause", 2, 1, 0, true, false, true, true},
	} {
		d := mustTurn(t, eng, cli, auth, TurnRequest{SwarmID: "swm-pace", Payload: mustJSON(t, tc.in)}).Data.(PacerDecision)
		check(t, d.Action == tc.wantAction && d.PreviousConcurrency == tc.wantPrev && d.RecommendedConcurrency == tc.wantRec && d.RecommendedDispatchBatch == tc.wantBatch && (d.BackoffMs > 0) == tc.wantBackoff && d.AdvisoryPosted == tc.wantAdv && d.ProtectVerifierReserve == tc.wantRes && d.PauseNonCritical == tc.wantStop, "tick[%d]: %+v", idx, d)
	}
}

func TestBudgetTreasurerEngine_ThresholdsBurnRateChildCapsAndWTUParity(t *testing.T) {
	eng, cli, auth := NewBudgetTreasurerEngine(), &mockSidecarClient{}, activeconv.ExecAuthEnvelope{SwarmID: "swm-bud"}
	for idx, tc := range []struct {
		in             BudgetTreasurerInput
		wantStatus     string
		wantPct        float64
		wantNew, wantA bool
		wantTPM        float64
	}{
		{BudgetTreasurerInput{NowUTC: "2026-12-09T04:00:00Z", Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 50000, MaxWeightedUnits: 100000, UsedWeightedUnits: 50000}}, "ok", 50.0, false, false, 0},
		{BudgetTreasurerInput{NowUTC: "2026-12-09T04:02:00Z", Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 84000}, EmitAdvisory: true}, "warn_80", 84.0, true, true, 17000.0},
		{BudgetTreasurerInput{NowUTC: "2026-12-09T04:02:30Z", Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 86000}, EmitAdvisory: true}, "warn_80", 86.0, false, false, 4000.0},
	} {
		r := mustTurn(t, eng, cli, auth, TurnRequest{SwarmID: "swm-bud", Payload: mustJSON(t, tc.in)}).Data.(BudgetTreasurerReport)
		check(t, r.Status == tc.wantStatus && r.EffectiveUtilizationPct == tc.wantPct && r.NewlyCrossedWarn == tc.wantNew && r.AdvisoryPosted == tc.wantA && (tc.wantTPM == 0 || r.TokensPerMinute == tc.wantTPM), "r[%d]: %+v", idx, r)
	}
	restoreWeights := SetModelWTUWeightResolver(func(model string) float64 {
		lo := strings.ToLower(strings.TrimSpace(model))
		switch {
		case strings.Contains(lo, "synthetic-heavy-v1"):
			return 2.5
		case strings.Contains(lo, "synthetic-heavy-v2"):
			return 2.0
		default:
			return 1.0
		}
	})
	defer restoreWeights()
	r4 := mustTurn(t, eng, cli, auth, TurnRequest{SwarmID: "swm-bud", Payload: mustJSON(t, BudgetTreasurerInput{
		NowUTC: "2026-12-09T04:03:00Z", Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 90000, MaxWeightedUnits: 100000},
		MemberUsages: []MemberUsageSample{{MemberName: "heavy-v", Model: "synthetic-heavy-v1", CostTier: "critical", Tokens: 10000}},
		Children:     []ChildBudgetSnapshot{{ChildSwarmID: "swm-child-over", Status: "active", Budget: TreeBudgetSnapshot{BaselineTokens: 10000, OptionalCapTokens: 5000, UsedTokens: 16000}}},
	})}).Data.(BudgetTreasurerReport)
	check(t, r4.Status == "exceeded" && r4.EffectiveUsedWTU == 200000 && slices.ContainsFunc(r4.RecommendedActions, func(a BudgetAction) bool { return a.Kind == "prune_child" && a.Target == "swm-child-over" }), "r4: %+v", r4)
	rDl := mustTurn(t, eng, cli, auth, TurnRequest{SwarmID: "swm-dl", Payload: mustJSON(t, BudgetTreasurerInput{NowUTC: "2026-12-09T04:05:00Z", Budget: TreeBudgetSnapshot{DeadlineAtUTC: "2026-12-09T04:04:00Z"}})}).Data.(BudgetTreasurerReport)
	rIdle := mustTurn(t, eng, cli, auth, TurnRequest{SwarmID: "swm-idle", Payload: mustJSON(t, BudgetTreasurerInput{NowUTC: "2026-12-09T04:05:00Z", Budget: TreeBudgetSnapshot{IdleTTLSeconds: 30, LastActivityAtUTC: "2026-12-09T04:04:00Z"}})}).Data.(BudgetTreasurerReport)
	check(t, rDl.Status == "deadline_exceeded" && rDl.DeadlineExceeded && rIdle.Status == "idle_expired" && rIdle.IdleExpired, "expiry: dl=%+v idle=%+v", rDl, rIdle)

	for tier, want := range map[string]uint64{
		"": 1, "unknown": 1, "trivial": 1, "cheap": 1, "low": 1, "tier1": 1, "standard": 2, "medium": 2, "tier2": 2, "complex": 4, "high": 4, "tier3": 4, "critical": 8, "max": 8, "pro": 8, "tier4": 8,
	} {
		check(t, CostTierWeight(tier) == want, "CostTierWeight(%q)", tier)
	}
	for model, want := range map[string]float64{
		"Claude Opus (High)": 1.0, "MODEL_CLAUDE_OPUS_HIGH": 1.0, "synthetic-heavy-v2": 2.0, "MODEL_SYNTHETIC_HEAVY_V2": 1.0,
		"synthetic-heavy-v1": 2.5, "Gemini Pro": 1.0, "Gemini Flash Lite": 1.0, "other": 1.0,
	} {
		check(t, ModelWTUWeight(model) == want, "ModelWTUWeight(%q)", model)
	}
	restoreWeights()
	check(t, ModelWTUWeight("synthetic-heavy-v1") == 1.0 && ModelWTUWeight("Gemini Pro") == 1.0, "default ModelWTUWeight should be 1.0")
}

func TestFetchFromSidecar_RealServerSchemaParity(t *testing.T) {
	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-live-1", "daemon-1", "worker", "pub-daemon-1")
	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-live-1":       writeJSONHandler(`{"swarm":{"swarm_id":"swm-live-1","status":"active","budget":{"max_tokens":100000,"used_tokens":20000,"max_weighted_units":50000,"used_weighted_units":10000},"members":{"w1":{"name":"w1","role":"worker","state":"working","last_active_at":"2026-12-09T04:09:30Z"},"w2":{"name":"w2","role":"worker","state":"waiting","last_active_at":"2026-12-09T04:09:30Z"},"dead_w":{"name":"dead_w","role":"worker","state":"killed"}},"tasks":{"t_ready_1":{"name":"t_ready_1","status":"unclaimed","updated_at":"2026-12-09T04:09:30Z"},"t_ready_2":{"name":"t_ready_2","status":"unclaimed","updated_at":"2026-12-09T04:09:30Z"},"t_cycle_a":{"name":"t_cycle_a","status":"waiting_gate","gate_deps":[{"gate_id":"g_cyc"}],"updated_at":"2026-12-09T04:09:30Z"},"t_cycle_b":{"name":"t_cycle_b","status":"waiting_deps","pending_deps":[{"task_name":"t_cycle_a"}],"updated_at":"2026-12-09T04:09:30Z"},"t_orphan":{"name":"t_orphan","status":"active","assignee":"dead_w","updated_at":"2026-12-09T04:09:30Z"}},"accords":{"g_cyc":{"gate_id":"g_cyc","phase":"open","evidence_tasks":["t_cycle_b"],"voters":["w2"],"updated_at":"2026-12-09T04:09:30Z"}}},"ready_tasks":["t_ready_1","t_ready_2","t_ready_3","t_ready_4","t_ready_5"]}`),
		"/api/swarms/swm-live-1/usage": writeJSONHandler(`{"total":{"input_tokens":60000,"output_tokens":25000,"cache_read_tokens":900000,"cache_write_tokens":12000,"thinking_tokens":8000,"model_calls":14},"conversations":3}`),
	})
	auth := activeconv.ExecAuthEnvelope{SidecarURL: srv.URL, ExecToken: tok, SwarmID: "swm-live-1", MemberName: "daemon-1", Role: "worker", PublicID: "pub-daemon-1"}
	cli := must[*HTTPClient](t)(NewHTTPClient(auth))
	req := TurnRequest{SwarmID: "swm-live-1", Payload: json.RawMessage(`{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}`)}
	p := mustTurn(t, NewPacerEngine(), cli, auth, req).Data.(PacerDecision)
	check(t, p.Action == "increase" && p.RecommendedConcurrency == 5 && p.RecommendedDispatchBatch == 4, "pacer sidecar: %+v", p)
	b := mustTurn(t, NewBudgetTreasurerEngine(), cli, auth, req).Data.(BudgetTreasurerReport)
	check(t, b.Status == "warn_80" && b.EffectiveUsedTokens == 85000 && b.TokenUtilizationPct == 85.0, "budget sidecar: %+v", b)
	l := mustTurn(t, NewLivenessDetectorEngine(), cli, auth, req).Data.(LivenessReport)
	check(t, !l.Healthy && l.NodeCount > 0 && len(l.Cycles) == 1 && len(l.Stalls) == 1 && l.Stalls[0].Kind == "orphan_assignee", "liveness sidecar: %+v", l)
}

func TestLivenessDetectorEngine_CyclesStallsOrphansAndScale(t *testing.T) {
	now, ts := time.Date(2026, 12, 9, 4, 10, 0, 0, time.UTC), "2026-12-09T04:09:30Z"
	h := AnalyzeWaitForGraph("swm-ok", LivenessInput{
		Tasks:   []LivenessTaskNode{{Name: "t1", Status: "claimed", Assignee: "w1", UpdatedAtUTC: ts}, {Name: "t2", Status: "pending", PendingDepTasks: []string{"t1"}, UpdatedAtUTC: ts}},
		Members: []LivenessMemberNode{{Name: "w1", Role: "worker", State: "working", LastActiveUTC: ts}},
	}, now)
	check(t, h.Healthy && len(h.Cycles) == 0 && len(h.Stalls) == 0, "expected healthy graph: %+v", h)
	unhealthy := AnalyzeWaitForGraph("swm-bad", LivenessInput{
		StallThresholdSeconds: 120,
		Tasks: []LivenessTaskNode{
			{Name: "a", Status: "waiting_gate", GateDepIDs: []string{"g1"}, UpdatedAtUTC: ts},
			{Name: "b", Status: "pending", PendingDepTasks: []string{"a"}, UpdatedAtUTC: ts},
			{Name: "self", Status: "pending", PendingDepTasks: []string{"self"}, UpdatedAtUTC: ts},
			{Name: "orphan_work", Status: "claimed", Assignee: "dead_worker", UpdatedAtUTC: ts},
			{Name: "downstream_of_orphan", Status: "pending", PendingDepTasks: []string{"orphan_work"}, UpdatedAtUTC: ts},
			{Name: "orphan_review", Status: "reported", RequiredWitnesses: []string{"dead_witness"}, UpdatedAtUTC: ts},
		},
		Members: []LivenessMemberNode{{Name: "dead_worker", Role: "worker", State: "killed"}, {Name: "dead_witness", Role: "verifier", State: "killed"}, {Name: "live_voter", Role: "verifier", State: "waiting", LastActiveUTC: ts}},
		Accords: []LivenessAccordNode{{GateID: "g1", Phase: "open", EvidenceTasks: []string{"b"}, Voters: []string{"live_voter"}, UpdatedAtUTC: ts}, {GateID: "g_dead", Phase: "open", Voters: []string{"dead_witness"}, UpdatedAtUTC: ts}},
	}, now)
	check(t, !unhealthy.Healthy && len(unhealthy.Cycles) == 2, "expected 2 cycles: %+v", unhealthy)
	for _, want := range []string{"orphan_assignee", "orphan_witness", "stalled_accord"} {
		check(t, slices.ContainsFunc(unhealthy.Stalls, func(s StallFinding) bool { return s.Kind == want }), "missing stall kind %q in %+v", want, unhealthy.Stalls)
	}
	idx := slices.IndexFunc(unhealthy.Stalls, func(s StallFinding) bool { return s.Kind == "orphan_assignee" })
	check(t, idx >= 0 && len(unhealthy.Stalls[idx].ImpactedNodes) > 0 && unhealthy.Stalls[idx].ImpactedNodes[0] == "task:downstream_of_orphan", "reverse-BFS: %+v", unhealthy.Stalls[idx].ImpactedNodes)

	const nNodes = 1000
	edges := make([]WaitEdge, nNodes)
	for i := range nNodes - 1 {
		edges[i] = WaitEdge{From: fmt.Sprintf("task:n%04d", i), To: fmt.Sprintf("task:n%04d", i+1), Reason: "task_dep"}
	}
	edges[nNodes-1] = WaitEdge{From: fmt.Sprintf("task:n%04d", nNodes-1), To: fmt.Sprintf("task:n%04d", 500), Reason: "path_lease"}
	t0 := time.Now()
	bigRep := AnalyzeWaitForGraph("swm-big", LivenessInput{ExplicitEdges: edges}, now)
	check(t, !bigRep.Healthy && len(bigRep.Cycles) == 1 && len(bigRep.Cycles[0].Nodes) == 500 && time.Since(t0) <= 1000*time.Millisecond, "1000-node waitfor failed: healthy=%v cycles=%d", bigRep.Healthy, len(bigRep.Cycles))
}

func buildRealTaskHandoff(t *testing.T) (nex.TaskHandoff, []byte) {
	t.Helper()
	ids, pubs := mustNewNexActors(t, 3)
	dir, key := t.TempDir(), bytes.Repeat([]byte{77}, 32)
	goals := must[*nex.GoalStore](t)(nex.OpenGoalStore(filepath.Join(dir, "goals"), key))
	attempts := must[*nex.ProtocolStore](t)(nex.OpenProtocolStore(filepath.Join(dir, "attempts"), key))
	coord := must[*nex.CoordinationStore](t)(nex.OpenCoordinationStore(filepath.Join(dir, "tasks"), key, goals, attempts))
	goalID := must[string](t)(goals.Create(nex.GoalSpec{Nonce: "proof-test-goal", Purpose: "Verify offline TaskHandoff", ConstraintsHash: nex.Hash("constraints"), CompletionPolicyHash: nex.Hash("policy"), Planners: []nex.Public{pubs[0]}}))
	scope := "test/proof"
	taskSpec := nex.TaskSpec{GoalID: goalID, Nonce: "t-proof", Purpose: "Produce verified output", Scope: scope, SpecificationHash: nex.Hash("spec"), AcceptanceHash: nex.Hash("acc"), FailurePolicyHash: nex.Hash("fail"), Authority: pubs[0], Outputs: []string{"output"}, FailureOutputs: []string{"partial"}}
	rev := nex.PlanRevision{GoalID: goalID, Head: goalID, Planner: pubs[0].ID(), RequestID: "plan-1", Tasks: []nex.TaskSpec{taskSpec}}
	must[string](t)(goals.Apply(rev, nex.Sign(ids[0], nex.PlanSignatureDomain, rev)))
	grant := func(id string, pub nex.Public, perms ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{ID: id, Actor: pub.ID(), Label: id, Scope: scope, Permissions: perms, ExpiresAtHeight: 40, LimitsHash: nex.Hash(scope + ":" + id), EvidenceObligation: nex.Hash("ev")}
	}
	ps := nex.ProtocolSpec{
		Version: nex.ProtocolVersionV2, Nonce: "attempt-1", TaskID: taskSpec.ID(), Generation: 1, Purpose: taskSpec.Purpose, IntendedOutcome: "Verified artifact", Scope: scope,
		SpecificationHash: taskSpec.SpecificationHash, AcceptanceHash: taskSpec.AcceptanceHash, FailurePolicyHash: taskSpec.FailurePolicyHash,
		Initiator: pubs[0].ID(), Participants: pubs, WorkByHeight: 20, ReturnByHeight: 40, RequiredWitnesses: []string{pubs[2].ID()}, DissentPolicy: "block", MaxEvents: 16,
		Roles:  []nex.RoleGrant{grant("owner", pubs[0], nex.PermitCommit, nex.PermitDecide, nex.PermitReturn), grant("worker", pubs[1], nex.PermitWork, nex.PermitReturn), grant("witness", pubs[2], nex.PermitReview)},
		Return: nex.ReturnRequirements{SuccessArtifacts: []string{"output"}, FailureArtifacts: []string{"partial"}, AllowedDisposition: []string{"continue", "retry", "refuse"}, AllowSuccessors: true},
	}
	p := must[*nex.Protocol](t)(nex.NewProtocol(ps))
	claimReq := nex.ClaimRequest{GoalID: goalID, TaskID: taskSpec.ID(), WorkerID: pubs[1].ID(), RequestID: "claim-1", ProtocolID: p.View().ID, LeaseUntilHeight: 41}
	claimSig := nex.Sign(ids[0], nex.ClaimSignatureDomain, claimReq)
	lease := must[nex.TaskLease](t)(coord.Claim(claimReq, claimSig, ps, 1))
	artifactRaw := []byte("verified deliverable payload")
	artSum := sha256.Sum256(artifactRaw)
	artRef := nex.ArtifactRef{MediaType: "text/plain", Digest: hex.EncodeToString(artSum[:]), Size: uint64(len(artifactRaw))}
	applyCmd := func(i int, g, sc, act, rq string, mut func(*nex.ProtocolCommand)) {
		cmd := p.Prepare(pubs[i].ID(), g, sc, act, rq, p.View().Height+1)
		if mut != nil {
			mut(&cmd)
		}
		must[string](t)(p.Apply(cmd, nex.Sign(ids[i], "protocol", cmd), cmd.Height))
	}
	for i := range 3 {
		applyCmd(i, "", "", "admit", fmt.Sprintf("r-admit-%d", i), nil)
	}
	applyCmd(0, "owner", scope, "commit", "r-commit", nil)
	applyCmd(1, "worker", scope, "report", "r-report", func(c *nex.ProtocolCommand) {
		c.Report = &nex.WorkReport{Outcome: nex.WorkCompleted, Stage: "work", ReasonHash: nex.Hash("done"), Evidence: []string{artRef.Digest}, Manifest: &nex.EvidenceManifest{MethodHash: nex.Hash("method"), Outputs: []nex.NamedArtifact{{Name: "output", Ref: artRef}}}}
	})
	applyCmd(2, "witness", scope, "review", "r-review", func(c *nex.ProtocolCommand) {
		c.Review = &nex.WitnessReview{ReportHash: nex.Hash(*p.View().Report), AssessmentHash: nex.Hash("approved")}
	})
	applyCmd(0, "owner", scope, "resolve", "r-resolve", func(c *nex.ProtocolCommand) {
		c.Resolution = &nex.Resolution{Outcome: "accept", ReportHash: nex.Hash(*p.View().Report), ReasonHash: nex.Hash("accept")}
	})
	applyCmd(1, "worker", scope, "return", "r-return", func(c *nex.ProtocolCommand) {
		v := p.View()
		c.Return = &nex.ReturnManifest{ResolutionHash: nex.Hash(*v.Resolution), ReviewsHash: nex.Hash(v.Reviews), Evidence: []string{artRef.Digest}, Uncertainty: "Only declared evidence checked", SafeAssumptions: []string{"No authority transfers"}, Disposition: "continue", Artifacts: []nex.ReturnArtifact{{ID: "output", Commitment: artRef.Digest, ReuseRestrictions: "Reuse with citation"}}}
	})
	for _, ev := range p.Bundle().Events {
		must[string](t)(attempts.Apply(p.View().ID, ev.Command, ev.Signature, ev.Command.Height))
	}
	must[nex.TaskResult](t)(coord.Finalize(lease, p.View().Head, p.View().Height))
	return must[nex.TaskHandoff](t)(coord.ExportHandoff(claimReq, claimSig)), artifactRaw
}

func buildRealAccordBundle(t *testing.T) (nex.AccordBundle, string, string) {
	t.Helper()
	ids, pubs := mustNewNexActors(t, 3)
	scope := "accord/test"
	ac := must[*nex.Accord](t)(nex.NewAccord(nex.AccordSpec{
		Version: nex.AccordVersion, Nonce: "accord-test-1", Purpose: "Choose deployment option", Scope: scope,
		PolicyHash: nex.Hash("policy-1"), VoteByHeight: 10, ResolveByHeight: 20, MaxEvents: 16, Participants: pubs,
		Roles: []nex.AccordRoleGrant{
			{ID: "resolver", Actor: pubs[0].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitResolve}, ExpiresAtHeight: 20, LimitsHash: nex.Hash("r")},
			{ID: "v1", Actor: pubs[1].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v1")},
			{ID: "v2", Actor: pubs[2].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v2")},
		},
		Options: []nex.AccordOption{
			{ID: "opt_a", Title: "Option A", Binding: accordaction.ExternalBinding("swm-act-1", "ci", "repo/release-pipeline", map[string]any{"branch": "main"})},
			{ID: "opt_b", Title: "Option B", Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("opt_b"), ParametersHash: nex.Hash("params_b")}},
		},
		Rules: nex.DecisionRules{BallotPrivacy: nex.BallotPrivacyPublic, BallotMode: nex.BallotApproval, MinParticipationCount: 2, MinParticipationWeight: 2, MinApprovalCount: 2, MinApprovalWeight: 2, Veto: nex.VetoPolicy{Mode: nex.VetoDisabled}, TieBreak: nex.TieBreakDeadlock, RequireIndependentResolver: true},
	}))
	acID := ac.View().ID
	for i, g := range []string{"v1", "v2"} {
		cmd := nex.AccordCommand{RequestID: "vote-" + g, AccordID: acID, Head: ac.View().Head, Actor: pubs[i+1].ID(), GrantID: g, Scope: scope, Action: "vote", Height: uint64(i + 2), Vote: &nex.VotePayload{OptionID: "opt_a", Position: nex.BallotApprove, RationaleHash: nex.Hash("good")}}
		must[string](t)(ac.Apply(cmd, nex.Sign(ids[i+1], nex.AccordCommandDomain, cmd), cmd.Height))
	}
	resCmd := nex.AccordCommand{RequestID: "res-1", AccordID: acID, Head: ac.View().Head, Actor: pubs[0].ID(), GrantID: "resolver", Scope: scope, Action: "resolve", Height: 11, Resolve: &nex.ResolvePayload{ReasonHash: nex.Hash("decided")}}
	must[string](t)(ac.Apply(resCmd, nex.Sign(ids[0], nex.AccordCommandDomain, resCmd), 11))
	return ac.Bundle(), acID, ac.View().Head
}
