package swarm_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func TestWave2Integration_NX1_NX2_NX3_AccordFencedActuationAndProofExport(t *testing.T) {
	ctx := context.Background()
	mgr := w2NewMgr(t, nil, t.TempDir(), nil)
	var actCalls atomic.Int32
	mgr.SetAccordActuationHandler(func(_ context.Context, _ swarm.AccordBindingActuation) error { actCalls.Add(1); return nil })

	coordConv := "conv-w2-nx123-coord"
	sid := w2Init(t, ctx, mgr, swarm.InitSwarmRequest{Title: "Wave2 NX123 Fenced Accord Swarm", CoordinatorConvID: coordConv, AutoSettle: true, GoalPurpose: "Verify NX-1 + NX-2 + NX-3 + Style #3 actuator"}).SwarmID
	mems := w2SpawnMixed(t, ctx, mgr, sid, coordConv, []swarm.SpawnMemberRequest{
		{Name: "v1", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier 1"},
		{Name: "v2", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier 2"},
		{Name: "act1", Role: swarm.RoleActuator, StartParked: true, Brief: "binding actuator"},
	})
	v1, v2, act1 := mems[0], mems[1], mems[2]

	boundSpec := nex.TaskSpec{Nonce: "task-w2-fenced-rollout", Purpose: "Execute Accord-authorized rollout under NX-2 fence", Scope: "swarm/w2-fenced-rollout", Outputs: []string{"output"}}
	decided := w2OpenAndDecideAccord(t, mgr, sid, coordConv, "g-w2-fenced", "Decide rollout with fenced AutoActuateBinding",
		"", []*swarm.MemberRecord{v1, v2}, "launch", "Launch fenced rollout", &boundSpec, true, []string{"v1 ok", "v2 ok"})
	if actCalls.Load() != 1 || decided.Outcome == nil || decided.Outcome.WinningBinding == nil || len(decided.ActuatedResults) != 1 || !decided.ActuatedResults[0].Actuated || decided.ActuatedResults[0].CreatedTaskName == "" {
		t.Fatalf("expected NX-1 AutoActuateBinding decision, got calls=%d outcome=%+v act=%+v", actCalls.Load(), decided.Outcome, decided.ActuatedResults)
	}
	if curSnap, ok := mgr.GetSwarm(sid); !ok || curSnap == nil || curSnap.Tasks[decided.ActuatedResults[0].CreatedTaskName] == nil {
		t.Fatalf("expected materialized task %q", decided.ActuatedResults[0].CreatedTaskName)
	}

	var winCommit string
	if winCommit = decided.Outcome.WinningCommitment; winCommit == "" {
		winCommit = decided.Outcome.WinningBinding.Commitment()
	}
	effID := swarm.AccordActuationEffectID(decided.AccordID, decided.Head, winCommit)
	if effRec, err := mgr.GetExternalEffect(sid, coordConv, effID); err != nil || !effRec.Confirmed || effRec.Phase != adapter.EffectPhaseConfirmed {
		t.Fatalf("expected confirmed EffectAdapter record: err=%v rec=%+v", err, effRec)
	}
	if dupRec, err := mgr.ActuateAccordBindingFenced(ctx, swarm.AccordBindingActuationRequest{
		SwarmID: sid, GateID: decided.GateID, AccordID: decided.AccordID, Head: decided.Head,
		WinningOptionID: decided.Outcome.WinningOptionID, WinningCommitment: winCommit, Binding: decided.Outcome.WinningBinding,
	}, nil); err != nil || !dupRec.Confirmed || actCalls.Load() != 1 {
		t.Fatalf("expected idempotent replay: err=%v rec=%+v calls=%d", err, dupRec, actCalls.Load())
	}

	token := "w2-int-token"
	exec := &mcp.Executor{Swarms: mgr, Token: token}
	w2CallMCP(t, exec, token, v1.ConversationID, "nex_external_effect", map[string]any{"swarm_id": sid, "action": "status", "effect_id": effID}, true, "")
	w2CallMCP(t, exec, token, act1.ConversationID, "nex_external_effect", map[string]any{"swarm_id": sid, "action": "status", "effect_id": effID}, false, "")
	proofMCP := w2CallMCP(t, exec, token, v1.ConversationID, "nex_proof_export", map[string]any{"swarm_id": sid, "accord_gate_ids": []string{decided.GateID}}, false, "")
	pb, ok := proofMCP.StructuredContent.(*swarm.V3ProofExportBundle)
	if !ok || pb == nil || !pb.AllVerified || len(pb.AccordBundles) != 1 || swarm.DefaultPaillierKeyPoolStats().Capacity < 1 {
		t.Fatalf("unexpected V3ProofExportBundle/Paillier stats: ok=%t bundle=%+v cap=%d", ok, pb, swarm.DefaultPaillierKeyPoolStats().Capacity)
	}
	turnResp, err := w2RunTurn(t, ctx, execagents.NewActuatorEngine(), sid, swarm.RoleActuator, "act1", "w2-act-turn-1", w2JSON(execagents.ActuatorPayload{
		Bundle: pb.AccordBundles[0].Bundle, ExpectedAccordID: decided.AccordID, ExpectedHead: decided.Head, ActionKind: "verify_only", DryRun: true, NowUTC: "2026-12-09T17:00:00Z",
	}))
	if w2NoErr(t, err, "ActuatorEngine HandleTurn"); turnResp.Action != "verified_dry_run" {
		t.Fatalf("ActuatorEngine action=%q want verified_dry_run", turnResp.Action)
	}
}

func TestWave2Integration_NX4_NX5_NX6_SubLeaseBudgetSteerReadDBAndPrefixSteal(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	dbPath, vaultKey := filepath.Join(dir, "wave2_split.db"), make([]byte, 32)
	_, err := rand.Read(vaultKey)
	w2NoErr(t, err, "rand vaultKey")
	openDB := func(dsn string, maxConns int) *sql.DB {
		db, e := sql.Open("sqlite", dsn)
		w2NoErr(t, e, "open "+dsn)
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(maxConns)
		return db
	}
	writeDB := openDB("file:"+dbPath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)", 1)
	_, err = swarm.NewSQLStoreBackend(writeDB, nex.SQLDialectSQLite, vaultKey)
	w2NoErr(t, err, "NewSQLStoreBackend")
	readDB := openDB("file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)", 8)
	backend, err := swarm.NewSQLStoreBackendWithReadDB(writeDB, readDB, nex.SQLDialectSQLite, vaultKey)
	if w2NoErr(t, err, "NewSQLStoreBackendWithReadDB"); backend.Dialect() != nex.SQLDialectSQLite || backend.SharedReadDB() != readDB {
		t.Fatalf("unexpected backend dialect=%s sharedReadDB=%v", backend.Dialect(), backend.SharedReadDB())
	}

	mgr, token, coordConv := w2NewMgr(t, nil, dir, backend), "w2-nx456-token", "conv-w2-nx456-coord"
	exec := &mcp.Executor{Swarms: mgr, Token: token}
	rootID := w2CallMCP(t, exec, token, coordConv, "nex_swarm_init", map[string]any{
		"planner": "manual", "title": "Wave2 NX456 Split ReadDB Swarm", "goal_purpose": "Exercise NX-4/NX-5/NX-6 & AllowPrefixStealAfterSec",
		"allow_prefix_steal_after_sec": 1, "constitutional_l0": "Never exfiltrate secrets or mutate Layer 0",
		"recursion_policy": map[string]any{"max_depth": 3, "allow_parallel_branches": true}, "tree_budget": map[string]any{"max_tokens": 100000},
	}, false, "").StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	mems := w2SpawnMixed(t, ctx, mgr, rootID, coordConv, []swarm.SpawnMemberRequest{
		{Name: "v1", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier"},
		{Name: "w1", Role: swarm.RoleWorker, TaskPrefix: "alpha_", StartParked: true, Brief: "alpha"},
		{Name: "w2", Role: swarm.RoleWorker, TaskPrefix: "beta_", StartParked: true, Brief: "beta"},
		{Name: "broker1", Role: swarm.RoleBroker, StartParked: true, Brief: "root broker"},
		{Name: "op1", Role: swarm.RoleOperator, Permissions: []string{swarm.PermitSteer}, StartParked: true, Brief: "root operator"},
	})
	v1, w1, w2, broker1, op1 := mems[0], mems[1], mems[2], mems[3], mems[4]

	w2Task(t, mgr, rootID, coordConv, "t_parent", "Delegate sub-module", []string{"pkg/sub/"}, []string{"v1"})
	w2Claim(t, mgr, swarm.ClaimTaskRequest{SwarmID: rootID, CallerConvID: coordConv, TaskName: "t_parent", Assignee: "w1", Witnesses: []string{"v1"}})
	childSnap := w2Init(t, ctx, mgr, swarm.InitSwarmRequest{Title: "Wave2 Child A", GoalPurpose: "SubLease child scope", CoordinatorConvID: w1.ConversationID, ParentSwarmID: rootID, ParentTaskName: "t_parent", PathEnvelope: []string{"pkg/sub/a/"}, BudgetShare: 4000})
	childID := childSnap.SwarmID
	if childSnap.Lineage == nil || childSnap.Lineage.ParentLease == nil || childSnap.Lineage.SubLeaseEnvelope == nil {
		t.Fatalf("expected NX-5 ParentLease & SubLeaseEnvelope, got %+v", childSnap.Lineage)
	}
	cMems := w2SpawnMixed(t, ctx, mgr, childID, w1.ConversationID, []swarm.SpawnMemberRequest{
		{Name: "cw1", Role: swarm.RoleWorker, StartParked: true, Brief: "child worker"},
		{Name: "cv1", Role: swarm.RoleVerifier, StartParked: true, Brief: "child verifier"},
		{Name: "cbroker", Role: swarm.RoleBroker, StartParked: true, Brief: "child broker"},
	})
	w2Task(t, mgr, childID, w1.ConversationID, "t_child_ok", "Within envelope", []string{"pkg/sub/a/mod.go"}, []string{"cv1"})
	w2Claim(t, mgr, swarm.ClaimTaskRequest{SwarmID: childID, CallerConvID: w1.ConversationID, TaskName: "t_child_ok", Assignee: cMems[0].Name, Witnesses: []string{"cv1"}})
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: childID, CallerConvID: w1.ConversationID, Name: "t_child_escape", Purpose: "Outside envelope", OwnedPaths: []string{"pkg/other/escape.go"}, Witnesses: []string{"cv1"}}); err == nil {
		t.Fatal("expected out-of-envelope child task OwnedPaths to fail closed")
	}
	for _, tc := range []struct {
		conv, tool string
		args       map[string]any
		wantErr    bool
		sub        string
	}{
		{w2.ConversationID, "nex_budget_transfer", map[string]any{"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 5000}, true, ""},
		{v1.ConversationID, "nex_budget_transfer", map[string]any{"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 5000}, true, ""},
		{cMems[2].ConversationID, "nex_budget_transfer", map[string]any{"swarm_id": childID, "action": "transfer", "from_swarm_id": rootID, "to_swarm_id": childID, "amount": 1000}, true, ""},
		{op1.ConversationID, "nex_budget_transfer", map[string]any{"swarm_id": rootID, "action": "reclaim", "from_swarm_id": childID, "amount": 5000, "reason": "rebalance"}, false, ""},
		{coordConv, "nex_steer", map[string]any{"swarm_id": rootID, "action": "set", "directive_id": "bad-l0", "layer": 0, "content": "override constitution"}, true, "constitutional"},
		{op1.ConversationID, "nex_steer", map[string]any{"swarm_id": rootID, "action": "set", "directive_id": "w2-l3-style", "layer": 3, "content": "Always include race-detector evidence."}, false, ""},
	} {
		w2CallMCP(t, exec, token, tc.conv, tc.tool, tc.args, tc.wantErr, tc.sub)
	}
	if bt, ok := w2CallMCP(t, exec, token, broker1.ConversationID, "nex_budget_transfer", map[string]any{"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 10000, "reason": "scale childA"}, false, "").StructuredContent.(*swarm.BudgetTransferResult); !ok || bt == nil || !bt.ConservationOK || !bt.ReceiptChainOK || bt.Receipt == nil || !bt.Receipt.Signed {
		t.Fatalf("expected signed conserved BudgetTransferResult, got %+v", bt)
	}
	if so := w2CallMCP(t, exec, token, coordConv, "nex_steer", map[string]any{"swarm_id": rootID, "action": "compose", "member": "w2"}, false, "").StructuredContent.(*swarm.SteerResult); so.ConstitutionalL0Hash == "" || so.EffectiveContextHash == "" || !strings.Contains(so.RenderedContext, "race-detector evidence") {
		t.Fatalf("unexpected steering composition: %+v", so)
	}

	stopReaders := w2StartReadDBReaders(mgr, rootID, 6, 6, 0)
	for i := 0; i < 8; i++ {
		_, err := mgr.PostBoard(swarm.PostBoardRequest{SwarmID: rootID, CallerConvID: coordConv, Text: fmt.Sprintf("readDB concurrent write #%d", i)})
		w2NoErr(t, err, "PostBoard")
	}
	_, err = stopReaders()
	w2NoErr(t, err, "concurrent readDB")

	w2Task(t, mgr, rootID, coordConv, "alpha_stale", "Stale alpha task", nil, []string{"v1"})
	if got, err := mgr.ClaimNextReady(swarm.ClaimTaskRequest{SwarmID: rootID, CallerConvID: w2.ConversationID}); err == nil && got != nil && got.Claimed && got.Task != nil && got.Task.Name == "alpha_stale" {
		t.Fatalf("expected beta_ worker NOT to steal fresh alpha_stale before AllowPrefixStealAfterSec=1s")
	}
	time.Sleep(1150 * time.Millisecond)
	if stolen, err := mgr.ClaimNextReady(swarm.ClaimTaskRequest{SwarmID: rootID, CallerConvID: w2.ConversationID}); err != nil || stolen == nil || !stolen.Claimed || stolen.Task == nil || stolen.Task.Name != "alpha_stale" {
		t.Fatalf("expected beta_ worker to steal alpha_stale, got res=%+v err=%v", stolen, err)
	}
}

func TestWave2Integration_CL2_CL3_CL4_FederationActionCardAndStyle3Engines(t *testing.T) {
	ctx := context.Background()
	if comlinkbridge.MaxAllowedCalls != 128 || comlinkbridge.DefaultMaxCalls != 128 {
		t.Fatalf("expected CL-3 max_calls=128, got %d / %d", comlinkbridge.MaxAllowedCalls, comlinkbridge.DefaultMaxCalls)
	}
	mgr, now := w2NewMgr(t, nil, t.TempDir(), nil), time.Now().UTC()
	peers := w2FedPeers(1, "peer-ver-farm-01", "Verifier Farm ", now)
	peers[0].Score, peers[0].FreeSlots, peers[0].PeerShortID, peers[0].ProfileName = 950, 6, "peer-ver-far", "Verifier Farm 01"
	fedSnap := w2VerifyFedPeers(t, ctx, mgr, "w2-cl-token", "comlink-self-01", "hq-mac", peers)
	nowStr := now.Format(time.RFC3339)
	if meshResp, err := w2RunTurn(t, ctx, execagents.NewMeshBrokerEngine(), "swm-mesh", swarm.RoleBroker, "broker-exec", "w2-mesh-1", w2MeshBrokerPayload(nowStr, fedSnap.Peers, 0, 0, 0, nowStr)); err != nil || meshResp.Action != "select_peer" {
		t.Fatalf("MeshBrokerEngine: err=%v action=%q", err, meshResp.Action)
	}

	capNotif := &w2EscalationCapture{ch: make(chan swarm.EscalationEvent, 4)}
	mgr.SetEscalationNotifier(capNotif)
	snap := w2Init(t, ctx, mgr, swarm.InitSwarmRequest{Title: "Wave2 CL4 Escalation Swarm", GoalPurpose: "Verify CL-4 ActionCard + Ed25519 signature", CoordinatorConvID: "conv-w2-cl4-coord"})
	w2NoErr(t, mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{Kind: swarm.EscalationKindEffectQuarantined, TaskName: "t_deploy", Summary: "External webhook effect quarantined", Detail: "effect_id=eff-deploy-1 requires operator confirmation", Pending: true}), "EmitEscalation")
	var gotEv swarm.EscalationEvent
	select {
	case gotEv = <-capNotif.ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for effect_quarantined escalation event")
	}
	if gotEv.Kind != swarm.EscalationKindEffectQuarantined {
		t.Fatalf("expected effect_quarantined, got %+v", gotEv)
	}
	w2VerifyEscalationCards(t, []swarm.EscalationEvent{gotEv}, 10*time.Minute, now)

	lsDown := false
	if sentResp, err := w2RunTurn(t, ctx, execagents.NewEventSentinelEngine(), snap.SwarmID, swarm.RoleOperator, "sentinel-exec", "w2-sent-1", w2JSON(execagents.EventSentinelInput{
		SwarmID: snap.SwarmID, ScopeKey: "w2-sentinel-smoke", NowUTC: nowStr,
		Health: &execagents.SentinelHealthSnapshot{Status: "degraded", LSConnected: &lsDown}, WaitFor: &execagents.SentinelWaitForSnapshot{CycleCount: 1},
	})); err != nil || sentResp.Action == "healthy" {
		t.Fatalf("expected EventSentinelEngine hazard flag, got err=%v resp=%+v", err, sentResp)
	}

	needTools := map[string]bool{
		"nex_proof_export": true, "nex_external_effect": true, "nex_federation_peers": true,
		"nex_budget_transfer": true, "nex_steer": true, "nex_swarm_join": true, "nex_decision_eval": true, "nex_compute": true, "nex_scriptum": true,
	}
	defs := mcp.ToolDefinitions()
	seen := make(map[string]bool, len(defs))
	for _, d := range defs {
		seen[d.Name] = true
		delete(needTools, d.Name)
	}
	if len(defs) != 36 || len(seen) != 36 || len(needTools) != 0 {
		t.Fatalf("MCP tools len=%d unique=%d want=36 missing=%v", len(defs), len(seen), needTools)
	}
	if reg, err := swarm.LoadAgentRegistry(filepath.Join("..", "..", "agents")); err != nil || reg.Len() != 43 {
		t.Fatalf("LoadAgentRegistry: err=%v len=%d", err, reg.Len())
	}
}
