package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestWave2ExecAgents_ZeroInternalImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	forbidden := []string{
		"github.com/WillBeebe/nectere/internal/swarm",
		"github.com/WillBeebe/nectere/internal/comlinkbridge",
		"github.com/WillBeebe/nectere/internal/server",
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbidden {
				if p == bad {
					t.Errorf("%s must not import %s (zero-import Style #3 invariant)", name, bad)
				}
			}
		}
	}
}

func TestWave2ExecAgents_ProtocolNDJSONAndVersionCLI(t *testing.T) {
	iss, err := execauth.NewIssuer(testExecSecret)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:    "swm-w2-proto",
		MemberName: "w2-exec-1",
		Role:       "operator",
		PublicID:   "pub-w2-1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	bundle, acID, acHead := buildRealAccordBundle(t)
	actPayload, _ := json.Marshal(ActuatorPayload{
		Bundle:           bundle,
		ExpectedAccordID: acID,
		ExpectedHead:     acHead,
		ActionKind:       "verify_only",
		DryRun:           true,
		NowUTC:           "2026-12-09T15:00:00Z",
	})
	meshPayload := `{"now_utc":"2026-12-09T15:00:00Z","peers":[{"peer_num":"peer-01","state":"online","proto_version":2,"hello_verified":true,"free_slots":4,"updated_at_utc":"2026-12-09T14:59:30Z"}]}`
	sentinelPayload := `{"now_utc":"2026-12-09T15:00:00Z","health":{"status":"ok","ls_connected":true,"active_sse_subscribers":2}}`

	cases := []struct {
		binName    string
		engine     Engine
		turnRaw    string
		wantAction string
	}{
		{"nectere-actuator", NewActuatorEngine(), string(actPayload), "verified_dry_run"},
		{"nectere-mesh-broker", NewMeshBrokerEngine(), meshPayload, "select_peer"},
		{"nectere-event-sentinel", NewEventSentinelEngine(), sentinelPayload, "healthy"},
	}

	for _, tc := range cases {
		t.Run(tc.binName, func(t *testing.T) {
			// 1. --version check
			var outBuf, errBuf bytes.Buffer
			code := RunCLI(tc.binName, tc.engine, []string{"--version"}, strings.NewReader(""), &outBuf, &errBuf)
			if code != 0 || !strings.Contains(outBuf.String(), tc.binName+" "+activeconv.BinaryVersion) {
				t.Fatalf("--version failed: code=%d out=%q err=%q", code, outBuf.String(), errBuf.String())
			}

			// 2. Interactive NDJSON init -> ping -> malformed -> turn -> shutdown
			lines := []string{
				`{"id":"1","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:19999","exec_token":"` + tok + `","swarm_id":"swm-w2-proto","member_name":"w2-exec-1","role":"operator","public_id":"pub-w2-1"}}`,
				`{"id":"2","type":"ping"}`,
				`{malformed-json`,
				`{"id":"3","type":"turn","payload":` + tc.turnRaw + `}`,
				`{"id":"4","type":"shutdown"}`,
			}
			var ndOut bytes.Buffer
			if err := NewRunner(tc.engine).Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &ndOut); err != nil {
				t.Fatalf("Serve: %v", err)
			}
			rawLines := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
			if len(rawLines) != 5 {
				t.Fatalf("expected 5 NDJSON frames, got %d:\n%s", len(rawLines), ndOut.String())
			}
			var msgs []OutgoingMessage
			for _, rl := range rawLines {
				var m OutgoingMessage
				if err := json.Unmarshal([]byte(rl), &m); err != nil {
					t.Fatalf("unmarshal frame %q: %v", rl, err)
				}
				if !m.ZeroLLMTokens {
					t.Fatalf("expected zero_llm_tokens=true on frame %+v", m)
				}
				msgs = append(msgs, m)
			}
			if msgs[0].Type != "init_ack" || !msgs[0].OK {
				t.Fatalf("frame[0]=%+v, want ok init_ack", msgs[0])
			}
			if msgs[1].Type != "pong" || !msgs[1].OK {
				t.Fatalf("frame[1]=%+v, want ok pong", msgs[1])
			}
			if msgs[2].Type != "error" || msgs[2].OK {
				t.Fatalf("frame[2]=%+v, want recoverable error", msgs[2])
			}
			if msgs[3].Type != "turn_result" || !msgs[3].OK || msgs[3].Action != tc.wantAction {
				t.Fatalf("frame[3]=%+v, want ok action=%q", msgs[3], tc.wantAction)
			}
			if msgs[4].Type != "shutdown_ack" || !msgs[4].OK {
				t.Fatalf("frame[4]=%+v, want ok shutdown_ack", msgs[4])
			}
		})
	}
}

func TestActuatorEngine_VerifyExecuteIdempotencyAndFailClosed(t *testing.T) {
	bundle, acID, acHead := buildRealAccordBundle(t)
	verifiedView, err := nex.VerifyAccordBundle(bundle, acID, acHead)
	if err != nil {
		t.Fatalf("VerifyAccordBundle fixture: %v", err)
	}
	wantCommit := verifiedView.Outcome.WinningBinding.Commitment()

	eng := NewActuatorEngine()
	mockCli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-act-1", MemberName: "act-1", Role: "actuator"}

	// 1. Fail-closed on missing fields / malformed JSON / tampered bundle / mismatched commitment.
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: json.RawMessage(`{bad`)}); err == nil {
		t.Fatal("expected error on malformed JSON")
	}
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("expected fail-closed error on empty payload")
	}
	badCommitPayload, _ := json.Marshal(ActuatorPayload{
		Bundle:                    bundle,
		ExpectedAccordID:          acID,
		ExpectedHead:              acHead,
		ExpectedWinningCommitment: "0000000000000000000000000000000000000000000000000000000000000000",
		DryRun:                    true,
	})
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: badCommitPayload}); err == nil {
		t.Fatal("expected fail-closed error on mismatched winning_commitment")
	}
	tampered := bundle
	tampered.Spec.Purpose = "tampered purpose"
	tamperedPayload, _ := json.Marshal(ActuatorPayload{
		Bundle:           tampered,
		ExpectedAccordID: acID,
		ExpectedHead:     acHead,
		DryRun:           true,
	})
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: tamperedPayload}); err == nil {
		t.Fatal("expected fail-closed error on tampered AccordBundle")
	}

	// 2. Live execution via nex_external_effect + blackboard receipt recording.
	execPayload, _ := json.Marshal(ActuatorPayload{
		SwarmID:                   "swm-act-1",
		NowUTC:                    "2026-12-09T15:10:00Z",
		Bundle:                    bundle,
		ExpectedAccordID:          acID,
		ExpectedHead:              acHead,
		ExpectedPolicyHash:        bundle.Spec.PolicyHash,
		ExpectedWinningOptionID:   "opt_a",
		ExpectedWinningCommitment: wantCommit,
		ExpectedDisposition:       "continue",
		ActionKind:                "external_effect",
		EffectType:                "ci_trigger",
		Target:                    "repo/release-pipeline",
		Parameters:                map[string]any{"branch": "main"},
		RecordReceipt:             true,
	})
	resp1, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: execPayload})
	if err != nil {
		t.Fatalf("HandleTurn execute: %v", err)
	}
	if resp1.Action != "executed" || resp1.MCPCalls != 2 {
		t.Fatalf("unexpected execute response: %+v", resp1)
	}
	rec1 := resp1.Data.(ActuationReceipt)
	if rec1.Status != "executed" || rec1.WinningCommitment != wantCommit || rec1.MCPToolCalled != "nex_external_effect" || !rec1.ReceiptRecorded || rec1.ReceiptSHA256 == "" {
		t.Fatalf("unexpected receipt1: %+v", rec1)
	}

	// 3. Idempotent replay with same commitment/key suppresses duplicate MCP side effects!
	resp2, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: execPayload})
	if err != nil {
		t.Fatalf("HandleTurn replay: %v", err)
	}
	if resp2.Action != "duplicate_suppressed" || resp2.MCPCalls != 0 {
		t.Fatalf("expected duplicate_suppressed with 0 MCP calls, got %+v", resp2)
	}
	rec2 := resp2.Data.(ActuationReceipt)
	if !rec2.Duplicate || rec2.IdempotencyKey != rec1.IdempotencyKey || rec2.ReceiptSHA256 != rec1.ReceiptSHA256 {
		t.Fatalf("unexpected replay receipt: %+v", rec2)
	}

	// 4. task_create and blackboard_put paths + concurrent race safety.
	taskPayload, _ := json.Marshal(ActuatorPayload{
		SwarmID:          "swm-act-1",
		NowUTC:           "2026-12-09T15:10:05Z",
		Bundle:           bundle,
		ExpectedAccordID: acID,
		ExpectedHead:     acHead,
		ActionKind:       "task_create",
		TaskCreateArgs:   map[string]any{"name": "t_actuated", "purpose": "Run release verification"},
	})
	resp3, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: taskPayload})
	if err != nil || resp3.Action != "executed" {
		t.Fatalf("task_create actuation failed: err=%v resp=%+v", err, resp3)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p, _ := json.Marshal(ActuatorPayload{
				SwarmID:          "swm-act-1",
				NowUTC:           "2026-12-09T15:10:10Z",
				Bundle:           bundle,
				ExpectedAccordID: acID,
				ExpectedHead:     acHead,
				ActionKind:       "blackboard_put",
				IdempotencyKey:   fmt.Sprintf("k-%d", idx%2),
			})
			_, _ = eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: p})
		}(i)
	}
	wg.Wait()
}

func TestMeshBrokerEngine_ScoringFiltersTieBreakFallbackAndMCP(t *testing.T) {
	now := time.Date(2026, 12, 9, 15, 20, 0, 0, time.UTC)
	fresh := now.Add(-30 * time.Second).Format(time.RFC3339)
	stale := now.Add(-91 * time.Second).Format(time.RFC3339) // >90s rejected
	offline := false

	// 1. All-filtered peers -> fail-closed local fallback.
	allBad := ScoreComlinkPeers(MeshBrokerInput{
		SelfPeer:      "peer-self",
		TargetFamily:  "anthropic",
		TargetBucket:  "claude_opus",
		RequireGitRef: true,
		ExcludePeers:  []string{"peer-excluded"},
		Peers: []MeshPeerSnapshot{
			{PeerNum: "peer-stale", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: stale},
			{PeerNum: "peer-low-bucket", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, BucketQuotaPct: map[string]int{"claude_opus": 2}, UpdatedAtUTC: fresh},
			{PeerNum: "peer-zero-fam", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, FamilyQuotaPct: map[string]int{"anthropic": 0}, UpdatedAtUTC: fresh},
			{PeerNum: "peer-v1", State: "online", ProtoVersion: 1, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
			{PeerNum: "peer-unverified", State: "online", ProtoVersion: 2, HelloVerified: false, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
			{PeerNum: "peer-offline", Online: &offline, ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
			{PeerNum: "peer-self", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
			{PeerNum: "peer-excluded", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
			{PeerNum: "peer-nogit", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 8, SupportsGitRefRemote: false, UpdatedAtUTC: fresh},
			{PeerNum: "peer-full", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 0, SupportsGitRefRemote: true, UpdatedAtUTC: fresh},
		},
	}, now)
	if !allBad.FallbackLocal || allBad.Transport != "local" || allBad.SelectedPeer != "" || allBad.EligibleCount != 0 || len(allBad.RejectedPeers) != 10 {
		t.Fatalf("expected fail-closed local fallback with 10 rejected peers, got %+v", allBad)
	}

	// 2. Deterministic scoring & lexicographical peerNum tie-break.
	tied := ScoreComlinkPeers(MeshBrokerInput{
		TargetFamily:  "google",
		TargetBucket:  "hydrogen",
		PreferredRole: "verifier_farm",
		Peers: []MeshPeerSnapshot{
			{PeerNum: "peer-z", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 10, RoleHint: "verifier_farm", SupportsGitRefRemote: true, BucketQuotaPct: map[string]int{"hydrogen": 80}, FamilyQuotaPct: map[string]int{"google": 90}, WakeP95Ms: 500, RTTMs: 20, UpdatedAtUTC: fresh},
			{PeerNum: "peer-a", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 10, RoleHint: "verifier_farm", SupportsGitRefRemote: true, BucketQuotaPct: map[string]int{"hydrogen": 80}, FamilyQuotaPct: map[string]int{"google": 90}, WakeP95Ms: 500, RTTMs: 20, UpdatedAtUTC: fresh},
			{PeerNum: "peer-edge", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 16, RoleHint: "edge", SupportsGitRefRemote: true, BucketQuotaPct: map[string]int{"hydrogen": 80}, FamilyQuotaPct: map[string]int{"google": 90}, UpdatedAtUTC: fresh},
		},
	}, now)
	if tied.FallbackLocal || tied.SelectedPeer != "peer-a" || tied.EligibleCount != 3 {
		t.Fatalf("expected deterministic tie-break winner peer-a, got %+v", tied)
	}

	// 3. CallMCP("nex_federation_peers") + blackboard digest at 0 LLM tokens.
	eng := NewMeshBrokerEngine()
	mockCli := &mockSidecarClient{
		mcpHandler: func(tool string, _ map[string]any) (*MCPCallResult, error) {
			if tool == "nex_federation_peers" {
				return &MCPCallResult{
					StructuredContent: map[string]any{
						"peers": []MeshPeerSnapshot{
							{PeerNum: "peer-mcp-1", State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: 6, RoleHint: "worker", BucketQuotaPct: map[string]int{"flash": 75}, UpdatedAtUTC: fresh},
						},
					},
				}, nil
			}
			return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
		},
	}
	resp, err := eng.HandleTurn(context.Background(), mockCli, activeconv.ExecAuthEnvelope{SwarmID: "swm-mesh-1"}, TurnRequest{
		Payload: json.RawMessage(`{"now_utc":"2026-12-09T15:20:00Z","target_bucket":"flash","preferred_role":"worker","fetch_from_sidecar":true,"emit_digest":true}`),
	})
	if err != nil {
		t.Fatalf("mesh broker MCP turn: %v", err)
	}
	dec := resp.Data.(MeshPlacementDecision)
	if resp.Action != "select_peer" || dec.SelectedPeer != "peer-mcp-1" || !dec.FetchedFromMCP || !dec.DigestPosted || resp.MCPCalls != 2 {
		t.Fatalf("unexpected MCP mesh broker decision: resp=%+v dec=%+v", resp, dec)
	}

	// 4. <1ms scoring speed check across 200 candidate peers.
	peers := make([]MeshPeerSnapshot, 200)
	for i := range peers {
		peers[i] = MeshPeerSnapshot{
			PeerNum:        fmt.Sprintf("peer-%03d", i),
			State:          "online",
			ProtoVersion:   2,
			HelloVerified:  true,
			FreeSlots:      (i % 16) + 1,
			RoleHint:       "worker",
			BucketQuotaPct: map[string]int{"hydrogen": 50 + (i % 40)},
			UpdatedAtUTC:   fresh,
		}
	}
	start := time.Now()
	fastDec := ScoreComlinkPeers(MeshBrokerInput{TargetBucket: "hydrogen", PreferredRole: "worker", Peers: peers}, now)
	elapsed := time.Since(start)
	if fastDec.FallbackLocal || fastDec.SelectedPeer == "" {
		t.Fatalf("expected valid peer selection across 200 peers, got %+v", fastDec)
	}
	if elapsed > 25*time.Millisecond {
		t.Fatalf("peer placement scoring too slow for 200 peers: %v", elapsed)
	}
}

func TestEventSentinelEngine_AllSignalsCooldownAndSidecarParity(t *testing.T) {
	eng := NewEventSentinelEngine()
	mockCli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-sent-1", MemberName: "sentinel-1", Role: "operator"}

	// 1. Fail-closed on empty payload / malformed JSON / invalid now_utc.
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("expected fail-closed error on empty sentinel payload")
	}
	if _, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: json.RawMessage(`{"now_utc":"bad","health":{"status":"ok"}}`)}); err == nil {
		t.Fatal("expected error on invalid now_utc")
	}

	// 2. Trigger all 6 hazard categories: health, telemetry, waitfor, restarts, slow_http, revisions.
	lsFalse := false
	wfFalse := false
	budgetPct := 96.5
	payload, _ := json.Marshal(EventSentinelInput{
		SwarmID:     "swm-sent-1",
		ScopeKey:    "mesh-prod",
		NowUTC:      "2026-12-09T15:30:00Z",
		EmitHazards: true,
		Health: &SentinelHealthSnapshot{
			Status:               "degraded",
			LSConnected:          &lsFalse,
			ActiveSSESubscribers: 60,
		},
		Telemetry: &SentinelTelemetrySnapshot{
			TamperedRationales:      1,
			MissingObligationsCount: 2,
			PendingReclaimCount:     1,
			BudgetPct:               &budgetPct,
			AttentionKindCounts:     map[string]int{"pending_permission": 1},
		},
		WaitFor: &SentinelWaitForSnapshot{
			Healthy:    &wfFalse,
			CycleCount: 1,
			StallCount: 2,
		},
		Signals: &SentinelProcessSignals{
			RestartCount:     4,
			SlowHTTPCount:    7,
			SlowHTTPP95Ms:    2600,
			ExpectedRevision: "v0.6.0",
			ObservedRevision: "v0.5.0",
		},
	})

	resp1, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: payload})
	if err != nil {
		t.Fatalf("sentinel HandleTurn: %v", err)
	}
	rep1 := resp1.Data.(EventSentinelReport)
	if resp1.Action != "critical_hazards_detected" || rep1.Healthy || rep1.HazardsEmitted == 0 || rep1.HazardsEmitted != rep1.HazardCount {
		t.Fatalf("unexpected sentinel rep1: action=%q rep=%+v", resp1.Action, rep1)
	}
	cats := make(map[string]bool)
	for _, h := range rep1.Hazards {
		cats[h.Category] = true
	}
	for _, wantCat := range []string{"health", "telemetry", "waitfor", "restarts", "slow_http", "revisions"} {
		if !cats[wantCat] {
			t.Errorf("missing expected hazard category %q in %+v", wantCat, rep1.Hazards)
		}
	}

	// 3. Re-evaluate 10s later (inside 60s cooldown) -> all identical hazards suppressed, 0 duplicate MCP calls!
	payloadCooldown := strings.Replace(string(payload), "15:30:00Z", "15:30:10Z", 1)
	resp2, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: json.RawMessage(payloadCooldown)})
	if err != nil {
		t.Fatalf("sentinel cooldown turn: %v", err)
	}
	rep2 := resp2.Data.(EventSentinelReport)
	if rep2.HazardsEmitted != 0 || rep2.HazardsSuppressed != rep2.HazardCount || resp2.MCPCalls != 0 {
		t.Fatalf("expected full cooldown suppression, got resp=%+v rep=%+v", resp2, rep2)
	}

	// 4. Live loopback FetchFromSidecar parity with execauth + /api/health, /telemetry, /waitfor.
	iss, _ := execauth.NewIssuer(testExecSecret)
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:    "swm-live-sent",
		MemberName: "sentinel-live",
		Role:       "operator",
		PublicID:   "pub-sent-1",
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
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok","uptime_seconds":120,"ls_connected":true,"active_sse_subscribers":3}`))
		case "/api/swarms/swm-live-sent/telemetry":
			_, _ = w.Write([]byte(`{"status":"active","budget_pct":84.5,"tampered_rationales":0}`))
		case "/api/swarms/swm-live-sent/waitfor":
			_, _ = w.Write([]byte(`{"swarm_id":"swm-live-sent","healthy":false,"cycles":[{"nodes":["task:a","task:b"]}]}`))
		case "/api/mcp/call":
			_ = json.NewEncoder(w).Encode(MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "recorded"}}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	liveAuth := activeconv.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  tok,
		SwarmID:    "swm-live-sent",
		MemberName: "sentinel-live",
		Role:       "operator",
		PublicID:   "pub-sent-1",
	}
	cli, err := NewHTTPClient(liveAuth)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	liveResp, err := eng.HandleTurn(context.Background(), cli, liveAuth, TurnRequest{
		SwarmID: "swm-live-sent",
		Payload: json.RawMessage(`{"fetch_from_sidecar":true,"emit_hazards":true,"now_utc":"2026-12-09T15:35:00Z"}`),
	})
	if err != nil {
		t.Fatalf("live fetch_from_sidecar sentinel: %v", err)
	}
	liveRep := liveResp.Data.(EventSentinelReport)
	if liveRep.Healthy || len(liveRep.SidecarSources) != 3 || liveRep.HazardsEmitted != 2 || liveRep.CriticalCount != 1 {
		t.Fatalf("unexpected live sidecar sentinel report: %+v", liveRep)
	}

	// Ensure cmd/* Wave-2 main files exist on disk.
	for _, bin := range []string{"nectere-actuator", "nectere-mesh-broker", "nectere-event-sentinel"} {
		p := filepath.Join("..", "..", "cmd", bin, "main.go")
		if _, err := os.Stat(p); err != nil {
			t.Errorf("missing Wave-2 binary entrypoint %s: %v", p, err)
		}
	}
}

func TestProofVerifierEngine_V3OfflineVerificationAndFailClosed(t *testing.T) {
	eng := NewProofVerifierEngine()
	caps := eng.Capabilities()
	capSet := make(map[string]bool, len(caps))
	for _, c := range caps {
		capSet[c] = true
	}
	for _, want := range []string{
		"verify_task_handoffs",
		"verify_accord_bundle",
		"verify_child_rollup",
		"verify_released_rationales",
		"verify_causal_sod",
		"verify_two_phase_sealed_accord",
		"verify_two_phase_threshold_accord",
		"verify_streaming_work_report",
		"verify_protocol_v3_transcript",
		"verify_epoch_chain",
		"offline_zero_private_key",
	} {
		if !capSet[want] {
			t.Fatalf("ProofVerifierEngine missing capability %q in %v", want, caps)
		}
	}

	mustID := func() (nex.Identity, nex.Public) {
		t.Helper()
		id, err := nex.NewIdentity()
		if err != nil {
			t.Fatalf("NewIdentity: %v", err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatalf("Public: %v", err)
		}
		return id, pub
	}

	workerID, workerPub := mustID()
	reviewer1ID, reviewer1Pub := mustID()
	reviewer2ID, reviewer2Pub := mustID()
	deciderID, deciderPub := mustID()
	auth1ID, auth1Pub := mustID()
	auth2ID, auth2Pub := mustID()
	auth3ID, auth3Pub := mustID()

	// Build BFT AuthorityCluster & ReplicatedAuthorityLog for anchored v3 proofs & EpochCommit chains.
	authPubs := []nex.Public{auth1Pub, auth2Pub, auth3Pub}
	authSet, err := nex.NewAuthoritySetFromPublics(authPubs)
	if err != nil {
		t.Fatalf("NewAuthoritySetFromPublics: %v", err)
	}
	authSigners, err := nex.SignersFromIdentities([]nex.Identity{auth1ID, auth2ID, auth3ID})
	if err != nil {
		t.Fatalf("SignersFromIdentities: %v", err)
	}
	cluster, err := nex.NewAuthorityCluster(nex.AuthorityClusterConfig{
		ClusterID:   "cl-v3-verify",
		Mode:        nex.QuorumBFT,
		Authorities: authSet,
	})
	if err != nil {
		t.Fatalf("NewAuthorityCluster: %v", err)
	}
	authLog, err := nex.NewReplicatedAuthorityLog(cluster)
	if err != nil {
		t.Fatalf("NewReplicatedAuthorityLog: %v", err)
	}

	// 1. CausalSoDProofBundle (valid cross-family DAG + fail-closed fork-tainted reviewer).
	sodBundle := nex.CausalSoDProofBundle{
		Actors: []nex.ActorIdentity{
			{ID: workerPub.ID(), PubKey: ed25519.PublicKey(workerPub.Signing), ModelFamily: "google", ConvID: "conv-w1", ForkRootConvID: "root-w"},
			{ID: reviewer1Pub.ID(), PubKey: ed25519.PublicKey(reviewer1Pub.Signing), ModelFamily: "anthropic", ConvID: "conv-r1", ForkRootConvID: "root-r1"},
			{ID: deciderPub.ID(), PubKey: ed25519.PublicKey(deciderPub.Signing), ModelFamily: "google", ConvID: "conv-d1", ForkRootConvID: "root-d1"},
		},
		Stages: []nex.StageArtifactEvent{
			{
				StageID:    "stage-build",
				Generation: 1,
				WorkerID:   workerPub.ID(),
				Reviewers:  []string{reviewer1Pub.ID()},
				Deciders:   []string{deciderPub.ID()},
			},
		},
		Policy: nex.CausalSoDPolicy{RequireCrossFamilyAllStages: true},
	}

	// 2. TwoPhaseSealedAccordBundle (dynamic proposals -> freeze -> sealed NXOR01 ballots -> GMR tally).
	sealedKey, err := nex.NewSealedTallyKey(3072)
	if err != nil {
		t.Fatalf("NewSealedTallyKey(3072): %v", err)
	}
	tpSpec := nex.TwoPhaseSealedAccordSpec{
		AccordID:            "accord-tp-sealed",
		Nonce:               "tp-nonce-1",
		Purpose:             "Select release strategy",
		Scope:               "scope-rel",
		Participants:        []nex.Public{workerPub, reviewer1Pub, deciderPub},
		AuthorizedProposers: []string{workerPub.ID(), reviewer1Pub.ID()},
		FreezeAuthority:     deciderPub.ID(),
		TallyAuthority:      deciderPub.ID(),
		PaillierPublicKey:   sealedKey.PublicKey(),
		Voters: []nex.TwoPhaseVoter{
			{Actor: workerPub.ID(), Weight: 1},
			{Actor: reviewer1Pub.ID(), Weight: 2},
			{Actor: deciderPub.ID(), Weight: 1},
		},
		MinProposals: 2,
		MaxOptions:   4,
		BallotMode:   nex.BallotSingleChoice,
	}
	tpAccord, err := nex.NewTwoPhaseSealedAccord(tpSpec)
	if err != nil {
		t.Fatalf("NewTwoPhaseSealedAccord: %v", err)
	}
	makeOpt := func(id, title string, prio uint32) nex.AccordOption {
		return nex.AccordOption{
			ID:       id,
			Title:    title,
			Priority: prio,
			Binding: nex.OptionBinding{
				Kind:        nex.BindingDisposition,
				Disposition: "continue",
				ActionHash:  nex.Hash("action:" + id + ":" + title),
			},
		}
	}
	if _, err := tpAccord.ProposeOption(workerID, makeOpt("opt-a", "Alpha", 1), 1000); err != nil {
		t.Fatalf("ProposeOption opt-a: %v", err)
	}
	if _, err := tpAccord.ProposeOption(reviewer1ID, makeOpt("opt-b", "Beta", 2), 1005); err != nil {
		t.Fatalf("ProposeOption opt-b: %v", err)
	}
	tpFreeze, err := tpAccord.FreezeProposals(deciderID, 1010)
	if err != nil {
		t.Fatalf("FreezeProposals: %v", err)
	}
	tpB1, err := nex.EncryptTwoPhaseSealedBallot(tpSpec, tpFreeze, workerID, map[string]nex.BallotPosition{"opt-b": nex.BallotApprove}, nex.Hash("r-w"), 1020)
	if err != nil {
		t.Fatalf("EncryptTwoPhaseSealedBallot w: %v", err)
	}
	tpB2, err := nex.EncryptTwoPhaseSealedBallot(tpSpec, tpFreeze, reviewer1ID, map[string]nex.BallotPosition{"opt-b": nex.BallotApprove}, nex.Hash("r-r1"), 1021)
	if err != nil {
		t.Fatalf("EncryptTwoPhaseSealedBallot r1: %v", err)
	}
	if err := tpAccord.CastSealedBallot(tpB1); err != nil {
		t.Fatalf("CastSealedBallot 1: %v", err)
	}
	if err := tpAccord.CastSealedBallot(tpB2); err != nil {
		t.Fatalf("CastSealedBallot 2: %v", err)
	}
	tpTally, err := tpAccord.Tally(deciderID, sealedKey, 1030)
	if err != nil {
		t.Fatalf("tpAccord.Tally: %v", err)
	}
	if tpTally.WinningOptionID != "opt-b" {
		t.Fatalf("unexpected sealed winner %q", tpTally.WinningOptionID)
	}
	tpBundle := tpAccord.Bundle()

	// 3. TwoPhaseThresholdAccordBundle + CertifiedCheckpoint anchor.
	threshDist, err := nex.NewThresholdKeyDistribution(3072, 2, authPubs)
	if err != nil {
		t.Fatalf("NewThresholdKeyDistribution: %v", err)
	}
	ttSpec := nex.TwoPhaseSealedAccordSpec{
		AccordID:             "accord-tp-thresh",
		Nonce:                "tt-nonce-1",
		Purpose:              "Threshold quorum governance",
		Scope:                "scope-thr",
		Participants:         []nex.Public{workerPub, reviewer1Pub, deciderPub},
		AuthorizedProposers:  []string{workerPub.ID()},
		FreezeAuthority:      deciderPub.ID(),
		TallyAuthority:       deciderPub.ID(),
		PaillierPublicKey:    threshDist.PublicKey.NBytes(),
		ThresholdPublicKey:   threshDist.PublicKey,
		ThresholdAuthorities: threshDist.Authorities,
		Voters: []nex.TwoPhaseVoter{
			{Actor: workerPub.ID(), Weight: 1},
			{Actor: reviewer1Pub.ID(), Weight: 1},
		},
		MinProposals: 1,
		MaxOptions:   4,
		BallotMode:   nex.BallotSingleChoice,
	}
	ttAccord, err := nex.NewTwoPhaseSealedAccord(ttSpec)
	if err != nil {
		t.Fatalf("NewTwoPhaseSealedAccord threshold: %v", err)
	}
	if _, err := ttAccord.ProposeOption(workerID, makeOpt("ship", "Ship v3", 1), 2000); err != nil {
		t.Fatalf("ProposeOption ship: %v", err)
	}
	ttFreeze, err := ttAccord.FreezeProposals(deciderID, 2010)
	if err != nil {
		t.Fatalf("ttAccord.FreezeProposals: %v", err)
	}
	ttB1, err := nex.EncryptTwoPhaseSealedBallot(ttSpec, ttFreeze, workerID, map[string]nex.BallotPosition{"ship": nex.BallotApprove}, nex.Hash("thr-1"), 2020)
	if err != nil {
		t.Fatalf("EncryptTwoPhaseSealedBallot tt1: %v", err)
	}
	ttB2, err := nex.EncryptTwoPhaseSealedBallot(ttSpec, ttFreeze, reviewer1ID, map[string]nex.BallotPosition{"ship": nex.BallotApprove}, nex.Hash("thr-2"), 2021)
	if err != nil {
		t.Fatalf("EncryptTwoPhaseSealedBallot tt2: %v", err)
	}
	if err := ttAccord.CastSealedBallot(ttB1); err != nil {
		t.Fatalf("ttAccord.CastSealedBallot 1: %v", err)
	}
	if err := ttAccord.CastSealedBallot(ttB2); err != nil {
		t.Fatalf("ttAccord.CastSealedBallot 2: %v", err)
	}
	ttSnap, err := nex.PrepareTwoPhaseThresholdSnapshot(ttAccord, threshDist.PublicKey)
	if err != nil {
		t.Fatalf("PrepareTwoPhaseThresholdSnapshot: %v", err)
	}
	part1, err := nex.ComputeTwoPhaseThresholdPartial(threshDist.PublicKey, threshDist.Authorities, ttSnap, auth1ID, threshDist.Shares[auth1Pub.ID()], 2030)
	if err != nil {
		t.Fatalf("ComputeTwoPhaseThresholdPartial 1: %v", err)
	}
	part2, err := nex.ComputeTwoPhaseThresholdPartial(threshDist.PublicKey, threshDist.Authorities, ttSnap, auth2ID, threshDist.Shares[auth2Pub.ID()], 2035)
	if err != nil {
		t.Fatalf("ComputeTwoPhaseThresholdPartial 2: %v", err)
	}
	ttBundle, err := nex.FinalizeTwoPhaseThresholdTally(ttAccord, threshDist.PublicKey, threshDist.Authorities, []nex.TwoPhaseThresholdPartialDecryption{part1, part2}, 0)
	if err != nil {
		t.Fatalf("FinalizeTwoPhaseThresholdTally: %v", err)
	}
	baseTS := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)
	ttCP, err := nex.AnchorTwoPhaseThresholdAccord(authLog, ttBundle, authSigners, baseTS)
	if err != nil {
		t.Fatalf("AnchorTwoPhaseThresholdAccord: %v", err)
	}

	// 4. StreamingWorkReport (signed chunks + SealSigned + AnchorStreamingWorkReport).
	streamRep, err := nex.NewStreamingWorkReport("task-stream-v3", 1, workerPub.ID())
	if err != nil {
		t.Fatalf("NewStreamingWorkReport: %v", err)
	}
	chunk1 := []byte("chunk-1-payload")
	chunk2 := []byte("chunk-2-payload")
	if _, err := streamRep.AppendCheckpoint(workerID, chunk1, "step 1", baseTS); err != nil {
		t.Fatalf("AppendCheckpoint 1: %v", err)
	}
	if _, err := streamRep.AppendCheckpoint(workerID, chunk2, "step 2", baseTS.Add(time.Second)); err != nil {
		t.Fatalf("AppendCheckpoint 2: %v", err)
	}
	sealedRoot, err := streamRep.SealSigned(workerID, "completed all chunks")
	if err != nil {
		t.Fatalf("SealSigned: %v", err)
	}
	streamCP, err := nex.AnchorStreamingWorkReport(authLog, workerPub, streamRep, authSigners, baseTS.Add(2*time.Second))
	if err != nil {
		t.Fatalf("AnchorStreamingWorkReport: %v", err)
	}

	// 5. ProtocolV3Transcript + CausalSoDValidator + AnchorProtocolV3Transcript.
	protoSpec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   "proto-v3-Verify",
		Nonce:        "pv3-nonce",
		Purpose:      "Two stage SoD pipeline",
		Participants: []nex.Public{workerPub, reviewer1Pub, reviewer2Pub, deciderPub},
		Stages: []nex.StageSpec{
			{
				ID:     "build",
				Kind:   nex.StageKindWork,
				Entry:  true,
				Quorum: &nex.WitnessQuorum{RequiredM: 1, TotalN: 1},
			},
			{
				ID:       "audit",
				Kind:     nex.StageKindTerminal,
				Terminal: true,
			},
		},
		Transitions: []nex.TransitionRule{
			{From: "build", To: "audit", Condition: nex.TransitionOnAccepted},
		},
	}
	protoSoD := nex.CausalSoDProofBundle{
		Actors: []nex.ActorIdentity{
			{ID: workerPub.ID(), PubKey: ed25519.PublicKey(workerPub.Signing), ModelFamily: "google", ConvID: "c-w", ForkRootConvID: "rf-w"},
			{ID: reviewer1Pub.ID(), PubKey: ed25519.PublicKey(reviewer1Pub.Signing), ModelFamily: "anthropic", ConvID: "c-r1", ForkRootConvID: "rf-r1"},
			{ID: reviewer2Pub.ID(), PubKey: ed25519.PublicKey(reviewer2Pub.Signing), ModelFamily: "google", ConvID: "c-r2-tainted", ForkSourceConvID: "c-w", ForkRootConvID: "rf-w"},
			{ID: deciderPub.ID(), PubKey: ed25519.PublicKey(deciderPub.Signing), ModelFamily: "google", ConvID: "c-d", ForkRootConvID: "rf-d"},
		},
		Stages: []nex.StageArtifactEvent{
			{StageID: "build", Generation: 1},
			{StageID: "audit", Generation: 1, ParentStageIDs: []string{"build"}},
		},
	}
	specDigest, err := protoSpec.Digest()
	if err != nil {
		t.Fatalf("protoSpec.Digest: %v", err)
	}
	stageDigest := nex.Hash("build-artifact")
	chalDigest, err := nex.ComputeReviewChallengeDigest(protoSpec, "build", stageDigest)
	if err != nil {
		t.Fatalf("ComputeReviewChallengeDigest: %v", err)
	}
	stRep, err := nex.SignStageReport(workerID, nex.StageReport{
		ProtocolID:  protoSpec.ProtocolID,
		SpecDigest:  specDigest,
		StageID:     "build",
		ModelFamily: "google",
		Digest:      stageDigest,
		Summary:     "built artifact",
		SubmittedAt: 3000,
	})
	if err != nil {
		t.Fatalf("SignStageReport: %v", err)
	}
	stRev, err := nex.SignGradedReview(reviewer1ID, nex.GradedReview{
		ProtocolID:      protoSpec.ProtocolID,
		StageID:         "build",
		TargetDigest:    stageDigest,
		ModelFamily:     "anthropic",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           0.98,
		Assessment:      "clean independent verification",
		ChallengeDigest: chalDigest,
	})
	if err != nil {
		t.Fatalf("SignGradedReview: %v", err)
	}
	stTrans, err := nex.SignStageTransition(deciderID, nex.StageTransitionRecord{
		ProtocolID: protoSpec.ProtocolID,
		SpecDigest: specDigest,
		FromStage:  "build",
		ToStage:    "audit",
		Condition:  nex.TransitionOnAccepted,
		Timestamp:  3010,
	})
	if err != nil {
		t.Fatalf("SignStageTransition: %v", err)
	}
	protoTranscript := nex.ProtocolV3Transcript{
		ProtocolID: protoSpec.ProtocolID,
		Stages: []nex.StageExecution{
			{StageID: "build", Report: &stRep, Reviews: []nex.GradedReview{stRev}, Status: nex.QuorumAccepted},
			{StageID: "audit"},
		},
		Transitions: []nex.StageTransitionRecord{stTrans},
	}
	sodGraph, err := nex.NewCausalSoDGraph(protoSoD.Actors, protoSoD.Stages, protoSoD.Edges, protoSoD.Policy)
	if err != nil {
		t.Fatalf("NewCausalSoDGraph: %v", err)
	}
	anchoredProtoSpec := protoSpec
	anchoredProtoSpec.SoDValidator = nex.NewCausalSoDValidator(sodGraph)
	protoCP, err := nex.AnchorProtocolV3Transcript(authLog, anchoredProtoSpec, protoTranscript, authSigners, baseTS.Add(3*time.Second))
	if err != nil {
		t.Fatalf("AnchorProtocolV3Transcript: %v", err)
	}

	// 6. Full EpochCommit chain + CertifiedCheckpoints from ReplicatedAuthorityLog.
	allCPs := authLog.Checkpoints()
	allCommits := cluster.Commits()
	tailStateRoot := allCommits[len(allCommits)-1].StateRoot

	// Assemble full mixed v3 payload and run via HandleTurn + NDJSON Runner.
	v3PayloadObj := ProofVerifierPayload{
		CausalSoDBundles: []CausalSoDVerifyInput{{
			Name:      "sod_cross_family",
			Bundle:    sodBundle,
			MinActors: 3,
			MinStages: 1,
		}},
		TwoPhaseSealedAccords: []TwoPhaseSealedAccordVerifyInput{{
			Name:                           "tp_sealed",
			Bundle:                         tpBundle,
			ExpectedAccordID:               "accord-tp-sealed",
			ExpectedFreezeCommitmentDigest: tpFreeze.CommitmentDigest,
			ExpectedWinningOptionID:        "opt-b",
			RequireTallied:                 true,
		}},
		TwoPhaseThresholdAccords: []TwoPhaseThresholdAccordVerifyInput{{
			Name:                    "tp_threshold_anchored",
			Bundle:                  ttBundle,
			ExpectedAccordID:        "accord-tp-thresh",
			ExpectedWinningOptionID: "ship",
			ExpectedTallyDigest:     ttBundle.ThresholdTally.TallyDigest,
			AuthoritySet:            &authSet,
			AnchoredCheckpoint:      &ttCP,
		}},
		StreamingWorkReports: []StreamingWorkReportVerifyInput{{
			Name:               "streaming_anchored",
			Report:             streamRep,
			WorkerPub:          workerPub,
			ExpectedTaskID:     "task-stream-v3",
			ExpectedGeneration: 1,
			ExpectedSealedRoot: sealedRoot,
			Strict:             true,
			MinCheckpoints:     2,
			ChunkBytesBase64: map[uint64]string{
				1: base64.StdEncoding.EncodeToString(chunk1),
				2: base64.StdEncoding.EncodeToString(chunk2),
			},
			AuthoritySet:       &authSet,
			AnchoredCheckpoint: &streamCP,
		}},
		ProtocolV3Transcripts: []ProtocolV3TranscriptVerifyInput{{
			Name:               "proto_v3_sod_anchored",
			Spec:               protoSpec,
			Transcript:         protoTranscript,
			CausalSoD:          &protoSoD,
			ExpectedProtocolID: protoSpec.ProtocolID,
			AuthoritySet:       &authSet,
			AnchoredCheckpoint: &protoCP,
		}},
		EpochChains: []EpochChainVerifyInput{{
			Name:              "epoch_bft_chain",
			AuthoritySet:      &authSet,
			QuorumCert:        &allCommits[len(allCommits)-1].PrepareQC,
			Commits:           allCommits,
			Checkpoints:       allCPs,
			ExpectedClusterID: "cl-v3-verify",
			ExpectedStateRoot: tailStateRoot,
		}},
	}
	v3PayloadBytes, err := json.Marshal(v3PayloadObj)
	if err != nil {
		t.Fatalf("marshal v3 payload: %v", err)
	}
	initJSON, err := json.Marshal(IncomingMessage{ID: "init-1", Type: "init"})
	if err != nil {
		t.Fatalf("marshal init IncomingMessage: %v", err)
	}
	reqJSON, err := json.Marshal(IncomingMessage{ID: "turn-v3", Type: "turn", Payload: v3PayloadBytes})
	if err != nil {
		t.Fatalf("marshal turn IncomingMessage: %v", err)
	}

	var stdoutBuf bytes.Buffer
	runner := NewRunner(eng)
	inputStream := strings.NewReader(string(initJSON) + "\n" + string(reqJSON) + "\n")
	if err := runner.Serve(context.Background(), inputStream, &stdoutBuf); err != nil {
		t.Fatalf("runner.Serve v3 proofs: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdoutBuf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON response lines (init + turn), got %d:\n%s", len(lines), stdoutBuf.String())
	}
	var initResp OutgoingMessage
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil {
		t.Fatalf("decode init OutgoingMessage: %v (%s)", err, lines[0])
	}
	if !initResp.OK || !initResp.ZeroLLMTokens || len(initResp.Capabilities) < len(caps) {
		t.Fatalf("unexpected init response: %+v", initResp)
	}
	var turnResp OutgoingMessage
	if err := json.Unmarshal([]byte(lines[1]), &turnResp); err != nil {
		t.Fatalf("decode turn OutgoingMessage: %v (%s)", err, lines[1])
	}
	if !turnResp.OK || !turnResp.ZeroLLMTokens || turnResp.Action != "verified" || turnResp.MCPCalls != 0 {
		t.Fatalf("expected verified with 0 MCPCalls, got %+v", turnResp)
	}
	dataBytes, _ := json.Marshal(turnResp.Data)
	var parsedRes ProofVerifierResult
	if err := json.Unmarshal(dataBytes, &parsedRes); err != nil {
		t.Fatalf("decode ProofVerifierResult: %v", err)
	}
	if !parsedRes.AllVerified || parsedRes.TotalChecked != 6 || parsedRes.VerifiedCount != 6 || parsedRes.FailedCount != 0 {
		t.Fatalf("unexpected v3 ProofVerifierResult: %+v", parsedRes)
	}

	// Negative fail-closed tests for every v3 verifier.
	t.Run("FailClosedNegativeCases", func(t *testing.T) {
		// A. Empty CausalSoD & Same-Actor self-review SoD.
		if it := VerifyCausalSoDInput("empty", CausalSoDVerifyInput{}); it.Verified {
			t.Fatal("empty CausalSoDProofBundle must fail closed")
		}
		badSoD := sodBundle
		badSoD.Stages = []nex.StageArtifactEvent{{
			StageID: "stage-build", Generation: 1, WorkerID: workerPub.ID(), Reviewers: []string{workerPub.ID()},
		}}
		if it := VerifyCausalSoDInput("self_review", CausalSoDVerifyInput{Bundle: badSoD}); it.Verified {
			t.Fatal("self-review CausalSoDProofBundle must fail closed")
		}

		// B. TwoPhaseSealedAccord wrong winner pin & tampered ballot signature.
		if it := VerifyTwoPhaseSealedAccordInput("wrong_winner", TwoPhaseSealedAccordVerifyInput{
			Bundle: tpBundle, ExpectedWinningOptionID: "opt-a",
		}); it.Verified {
			t.Fatal("mismatched ExpectedWinningOptionID must fail closed")
		}
		badTP := tpBundle
		badTP.Ballots = append([]nex.TwoPhaseSealedBallot(nil), tpBundle.Ballots...)
		badTP.Ballots[0].Signature = append([]byte(nil), tpBundle.Ballots[0].Signature...)
		badTP.Ballots[0].Signature[0] ^= 0xff
		if it := VerifyTwoPhaseSealedAccordInput("tampered_ballot", TwoPhaseSealedAccordVerifyInput{Bundle: badTP}); it.Verified {
			t.Fatal("tampered TwoPhaseSealedBallot signature must fail closed")
		}

		// C. TwoPhaseThresholdAccord wrong authority_set on anchor & tampered partial.
		otherID, otherPub := mustID()
		badSet, _ := nex.NewAuthoritySetFromPublics([]nex.Public{otherPub, auth2Pub, auth3Pub})
		_ = otherID
		if it := VerifyTwoPhaseThresholdAccordInput("wrong_authset", TwoPhaseThresholdAccordVerifyInput{
			Bundle: ttBundle, AuthoritySet: &badSet, AnchoredCheckpoint: &ttCP,
		}); it.Verified {
			t.Fatal("wrong AuthoritySet for anchored TwoPhaseThresholdAccord must fail closed")
		}
		badTT := ttBundle
		badTT.ThresholdTally = &nex.TwoPhaseThresholdTallyResult{TallyDigest: "forged"}
		if it := VerifyTwoPhaseThresholdAccordInput("tampered_tally", TwoPhaseThresholdAccordVerifyInput{Bundle: badTT}); it.Verified {
			t.Fatal("tampered TwoPhaseThresholdAccord must fail closed")
		}

		// D. StreamingWorkReport unsealed under Strict, wrong chunk bytes, and swapped anchor.
		unsealed, _ := nex.NewStreamingWorkReport("t-unsealed", 1, workerPub.ID())
		_, _ = unsealed.AppendCheckpoint(workerID, []byte("part"), "p", baseTS)
		if it := VerifyStreamingWorkReportInput("unsealed_strict", StreamingWorkReportVerifyInput{
			Report: unsealed, WorkerPub: workerPub, Strict: true,
		}); it.Verified {
			t.Fatal("unsealed StreamingWorkReport with Strict=true must fail closed")
		}
		if it := VerifyStreamingWorkReportInput("bad_chunk_bytes", StreamingWorkReportVerifyInput{
			Report: streamRep, WorkerPub: workerPub, Strict: true,
			ChunkBytesBase64: map[uint64]string{1: base64.StdEncoding.EncodeToString([]byte("WRONG"))},
		}); it.Verified {
			t.Fatal("tampered ChunkBytesBase64 must fail closed")
		}
		if it := VerifyStreamingWorkReportInput("wrong_anchor", StreamingWorkReportVerifyInput{
			Report: streamRep, WorkerPub: workerPub, AuthoritySet: &authSet, AnchoredCheckpoint: &ttCP,
		}); it.Verified {
			t.Fatal("mismatched CertifiedCheckpoint for StreamingWorkReport must fail closed")
		}

		// E. ProtocolV3Transcript CausalSoD fork-tainted reviewer MUST fail closed!
		taintedRev, err := nex.SignGradedReview(reviewer2ID, nex.GradedReview{
			ProtocolID:      protoSpec.ProtocolID,
			StageID:         "build",
			TargetDigest:    stageDigest,
			ModelFamily:     "google",
			Severity:        nex.SeverityAdvisory,
			Approve:         true,
			Score:           0.99,
			Assessment:      "fork-tainted review from worker lineage",
			ChallengeDigest: chalDigest,
		})
		if err != nil {
			t.Fatalf("SignGradedReview tainted: %v", err)
		}
		taintedTranscript := nex.ProtocolV3Transcript{
			ProtocolID: protoSpec.ProtocolID,
			Stages: []nex.StageExecution{
				{StageID: "build", Report: &stRep, Reviews: []nex.GradedReview{taintedRev}, Status: nex.QuorumAccepted},
				{StageID: "audit"},
			},
			Transitions: []nex.StageTransitionRecord{stTrans},
		}
		if it := VerifyProtocolV3TranscriptInput("fork_tainted_sod", ProtocolV3TranscriptVerifyInput{
			Spec: protoSpec, Transcript: taintedTranscript, CausalSoD: &protoSoD,
		}); it.Verified {
			t.Fatal("fork-tainted reviewer in ProtocolV3Transcript + CausalSoDValidator must fail closed")
		}

		// F. EpochChain empty input, wrong ExpectedStateRoot, and subchain continuity gap.
		if it := VerifyEpochChainInput("empty_epoch", EpochChainVerifyInput{AuthoritySet: &authSet}); it.Verified {
			t.Fatal("empty EpochChainVerifyInput must fail closed")
		}
		if it := VerifyEpochChainInput("bad_state_root", EpochChainVerifyInput{
			AuthoritySet: &authSet, Commits: allCommits, ExpectedStateRoot: strings.Repeat("f", 64),
		}); it.Verified {
			t.Fatal("wrong ExpectedStateRoot must fail closed")
		}
		if len(allCommits) >= 2 {
			// Verify valid subchain starting at height 2, and reject wrong anchor_prev_hash.
			if it := VerifyEpochChainInput("valid_subchain", EpochChainVerifyInput{
				AuthoritySet:   &authSet,
				Commits:        allCommits[1:],
				AnchorPrevHash: allCommits[0].CommitHash,
				StartHeight:    allCommits[1].Height,
			}); !it.Verified {
				t.Fatalf("expected valid EpochSubchain, got error: %s", it.Error)
			}
			if it := VerifyEpochChainInput("bad_subchain_anchor", EpochChainVerifyInput{
				AuthoritySet:   &authSet,
				Commits:        allCommits[1:],
				AnchorPrevHash: strings.Repeat("0", 64),
				StartHeight:    allCommits[1].Height,
			}); it.Verified {
				t.Fatal("wrong AnchorPrevHash on EpochSubchain must fail closed")
			}
		}
	})
}
