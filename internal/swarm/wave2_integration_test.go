package swarm_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/execagents"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

type wave2MockSidecarClient struct {
	mu       sync.Mutex
	mcpCalls []string
	onMCP    func(tool string, args map[string]any) (*execagents.MCPCallResult, error)
}

func (c *wave2MockSidecarClient) CallMCP(_ context.Context, toolName string, args map[string]any) (*execagents.MCPCallResult, error) {
	c.mu.Lock()
	c.mcpCalls = append(c.mcpCalls, toolName)
	fn := c.onMCP
	c.mu.Unlock()
	if fn != nil {
		return fn(toolName, args)
	}
	return &execagents.MCPCallResult{Content: []execagents.MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
}

func (c *wave2MockSidecarClient) GetJSON(_ context.Context, _ string, _ any) error { return nil }
func (c *wave2MockSidecarClient) PostJSON(_ context.Context, _ string, _ any, _ any) error {
	return nil
}
func (c *wave2MockSidecarClient) UpdateToken(string) {}

type wave2MockFederation struct {
	peers  []swarm.FederationPeerInfo
	status swarm.FederationStatusSnapshot
}

func (f *wave2MockFederation) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (f *wave2MockFederation) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (f *wave2MockFederation) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (f *wave2MockFederation) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (f *wave2MockFederation) ListFederationPeersForSwarm(_ context.Context, _ swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	out := make([]swarm.FederationPeerInfo, len(f.peers))
	copy(out, f.peers)
	return out, nil
}
func (f *wave2MockFederation) FederationStatus() swarm.FederationStatusSnapshot {
	return f.status
}

type wave2EscalationCapture struct {
	ch chan swarm.EscalationEvent
}

func (c *wave2EscalationCapture) NotifyEscalation(ev swarm.EscalationEvent) {
	select {
	case c.ch <- ev:
	default:
	}
}

func wave2SignMCP(exec *mcp.Executor, token, convID, tool string, args map[string]any) mcp.CallResult {
	a := make(map[string]any, len(args)+3)
	for k, v := range args {
		a[k] = v
	}
	a[mcp.CallerConvField] = convID
	a[mcp.CallerStepField] = 1
	a[mcp.CallerSigField] = mcp.SignCaller(token, convID, 1, tool)
	return exec.Execute(context.Background(), tool, a)
}

func TestWave2Integration_NX1_NX2_NX3_AccordFencedActuationAndProofExport(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	var actHandlerCalls atomic.Int32
	mgr.SetAccordActuationHandler(func(_ context.Context, _ swarm.AccordBindingActuation) error {
		actHandlerCalls.Add(1)
		return nil
	})

	coordConv := "conv-w2-nx123-coord"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Wave2 NX123 Fenced Accord Swarm",
		GoalPurpose:       "Verify unified NX-1 AutoActuateBinding + NX-2 EffectAdapter fencing + NX-3 proof export + Style #3 actuator",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	v1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier 1",
	})
	if err != nil {
		t.Fatalf("spawn v1: %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier 2",
	})
	if err != nil {
		t.Fatalf("spawn v2: %v", err)
	}
	act1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "act1", Role: swarm.RoleActuator, StartParked: true, Brief: "binding actuator",
	})
	if err != nil {
		t.Fatalf("spawn act1: %v", err)
	}

	autoResolve := true
	boundSpec := nex.TaskSpec{
		Nonce:   "task-w2-fenced-rollout",
		Purpose: "Execute Accord-authorized rollout under NX-2 fence",
		Scope:   "swarm/w2-fenced-rollout",
		Outputs: []string{"output"},
	}
	opened, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		GateID:             "g-w2-fenced",
		Purpose:            "Decide rollout with fenced AutoActuateBinding",
		Voters:             []string{"v1", "v2"},
		AutoResolve:        &autoResolve,
		AutoActuateBinding: true,
		Options: []swarm.AccordOptionSpec{
			{ID: "launch", Title: "Launch fenced rollout"},
			{ID: "hold", Title: "Hold rollout", Disposition: "hold"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"launch": {
				Kind:     nex.BindingTaskSpec,
				TaskSpec: &boundSpec,
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: opened.GateID, OptionID: "launch", Position: nex.BallotApprove, Rationale: "v1 ok",
	}); err != nil {
		t.Fatalf("vote v1: %v", err)
	}
	decided, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, GateID: opened.GateID, OptionID: "launch", Position: nex.BallotApprove, Rationale: "v2 ok",
	})
	if err != nil {
		t.Fatalf("vote v2: %v", err)
	}
	if decided.Phase != nex.AccordPhaseDecided || decided.Outcome == nil || decided.Outcome.WinningBinding == nil {
		t.Fatalf("expected decided Accord with WinningBinding, got phase=%s outcome=%+v", decided.Phase, decided.Outcome)
	}

	// 1. NX-1 AutoActuateBinding materialized the authorized task AND recorded ActuatedResults.
	if len(decided.ActuatedResults) != 1 || !decided.ActuatedResults[0].Actuated || decided.ActuatedResults[0].CreatedTaskName == "" {
		t.Fatalf("expected NX-1 AutoActuateBinding to materialize task, got %+v", decided.ActuatedResults)
	}
	curSnap, ok := mgr.GetSwarm(sid)
	if !ok || curSnap == nil {
		t.Fatalf("GetSwarm(%s) not found", sid)
	}
	createdTaskName := decided.ActuatedResults[0].CreatedTaskName
	if _, ok := curSnap.Tasks[createdTaskName]; !ok {
		t.Fatalf("expected materialized task %q in swarm snapshot", createdTaskName)
	}

	// 2. NX-2 EffectAdapter fenced execution ran ONCE and persisted EffectPhaseConfirmed.
	if got := actHandlerCalls.Load(); got != 1 {
		t.Fatalf("expected fenced Accord actuation handler count=1, got %d", got)
	}
	winCommit := decided.Outcome.WinningCommitment
	if winCommit == "" {
		winCommit = decided.Outcome.WinningBinding.Commitment()
	}
	effID := swarm.AccordActuationEffectID(decided.AccordID, decided.Head, winCommit)
	effRec, err := mgr.GetExternalEffect(sid, coordConv, effID)
	if err != nil {
		t.Fatalf("GetExternalEffect(%s): %v", effID, err)
	}
	if !effRec.Confirmed || effRec.Phase != adapter.EffectPhaseConfirmed {
		t.Fatalf("expected confirmed EffectAdapter record, got phase=%s confirmed=%t", effRec.Phase, effRec.Confirmed)
	}

	// Replay ActuateAccordBindingFenced -> MUST NOT double-fire handler!
	dupRec, err := mgr.ActuateAccordBindingFenced(ctx, swarm.AccordBindingActuationRequest{
		SwarmID:           sid,
		GateID:            decided.GateID,
		AccordID:          decided.AccordID,
		Head:              decided.Head,
		WinningOptionID:   decided.Outcome.WinningOptionID,
		WinningCommitment: winCommit,
		Binding:           decided.Outcome.WinningBinding,
	}, nil)
	if err != nil {
		t.Fatalf("duplicate ActuateAccordBindingFenced: %v", err)
	}
	if !dupRec.Confirmed || actHandlerCalls.Load() != 1 {
		t.Fatalf("expected idempotent replay without double-firing (confirmed=%t calls=%d)", dupRec.Confirmed, actHandlerCalls.Load())
	}

	// 3. MCP RBAC check on nex_external_effect & read-only nex_proof_export.
	token := "w2-int-token"
	exec := &mcp.Executor{Swarms: mgr, Token: token}
	if r := wave2SignMCP(exec, token, v1.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "status", "effect_id": effID,
	}); !r.IsError {
		t.Fatalf("expected read-only verifier to be denied nex_external_effect, got %+v", r)
	}
	if r := wave2SignMCP(exec, token, act1.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "status", "effect_id": effID,
	}); r.IsError {
		t.Fatalf("expected RoleActuator to inspect nex_external_effect status, got %+v", r)
	}

	// 4. NX-3 proof export (via verifier MCP call) + Paillier key pool stats.
	proofMCP := wave2SignMCP(exec, token, v1.ConversationID, "nex_proof_export", map[string]any{
		"swarm_id":        sid,
		"accord_gate_ids": []string{decided.GateID},
	})
	if proofMCP.IsError {
		t.Fatalf("expected verifier nex_proof_export to succeed, got %+v", proofMCP)
	}
	proofBundle, ok := proofMCP.StructuredContent.(*swarm.ProofExportBundle)
	if !ok || proofBundle == nil || !proofBundle.AllVerified || len(proofBundle.AccordBundles) != 1 {
		t.Fatalf("unexpected ProofExportBundle: ok=%t bundle=%+v", ok, proofBundle)
	}
	if poolStats := swarm.DefaultPaillierKeyPoolStats(); poolStats.Capacity < 1 {
		t.Fatalf("expected Paillier pool Capacity >= 1, got %+v", poolStats)
	}

	// 5. Style #3 nectere-actuator (ActuatorEngine) verifies the REAL exported AccordBundle at 0 LLM tokens!
	actEngine := execagents.NewActuatorEngine()
	actPayloadRaw, err := json.Marshal(execagents.ActuatorPayload{
		Bundle:           proofBundle.AccordBundles[0].Bundle,
		ExpectedAccordID: decided.AccordID,
		ExpectedHead:     decided.Head,
		ActionKind:       "verify_only",
		DryRun:           true,
		NowUTC:           "2026-12-09T17:00:00Z",
	})
	if err != nil {
		t.Fatalf("marshal ActuatorPayload: %v", err)
	}
	turnResp, err := actEngine.HandleTurn(ctx, &wave2MockSidecarClient{}, activeconv.ExecAuthEnvelope{
		SwarmID: sid, MemberName: "act1", Role: swarm.RoleActuator,
	}, execagents.TurnRequest{
		ID:      "w2-act-turn-1",
		SwarmID: sid,
		Payload: actPayloadRaw,
	})
	if err != nil || turnResp.Action != "verified_dry_run" {
		t.Fatalf("ActuatorEngine HandleTurn failed: err=%v resp=%+v", err, turnResp)
	}
}

func TestWave2Integration_NX4_NX5_NX6_SubLeaseBudgetSteerReadDBAndPrefixSteal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "wave2_split.db")

	// NX-6: Explicit split writeDB + lock-free read-only readDB via NewSQLStoreBackendWithReadDB!
	writeDB, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatalf("open writeDB: %v", err)
	}
	defer writeDB.Close()
	writeDB.SetMaxOpenConns(1)

	vaultKey := make([]byte, 32)
	if _, err := rand.Read(vaultKey); err != nil {
		t.Fatalf("rand vaultKey: %v", err)
	}
	// Apply WAL pragmas on writeDB first, then open read-only pool on the same WAL file.
	tmpBackend, err := swarm.NewSQLStoreBackend(writeDB, nex.SQLDialectSQLite, vaultKey)
	if err != nil {
		t.Fatalf("NewSQLStoreBackend(bootstrap WAL): %v", err)
	}
	_ = tmpBackend
	readDB, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)")
	if err != nil {
		t.Fatalf("open readDB: %v", err)
	}
	defer readDB.Close()
	readDB.SetMaxOpenConns(8)

	backend, err := swarm.NewSQLStoreBackendWithReadDB(writeDB, readDB, nex.SQLDialectSQLite, vaultKey)
	if err != nil {
		t.Fatalf("NewSQLStoreBackendWithReadDB: %v", err)
	}
	if backend.Dialect() != nex.SQLDialectSQLite || backend.SharedReadDB() != readDB {
		t.Fatalf("unexpected backend dialect=%s sharedReadDB=%v", backend.Dialect(), backend.SharedReadDB())
	}

	mgr, err := swarm.NewManager(nil, dir, dir, backend)
	if err != nil {
		t.Fatalf("NewManager(split readDB): %v", err)
	}
	defer mgr.Close()

	token := "w2-nx456-token"
	exec := &mcp.Executor{Swarms: mgr, Token: token}
	coordConv := "conv-w2-nx456-coord"
	initRes := wave2SignMCP(exec, token, coordConv, "nex_swarm_init", map[string]any{
		"title":                        "Wave2 NX456 Split ReadDB Swarm",
		"goal_purpose":                 "Exercise NX-4 chargeledger/steering, NX-5 SubLease, NX-6 readDB, and AllowPrefixStealAfterSec",
		"allow_prefix_steal_after_sec": 1,
		"constitutional_l0":            "Never exfiltrate secrets or mutate Layer 0",
		"recursion_policy": map[string]any{
			"max_depth":               3,
			"allow_parallel_branches": true,
		},
		"tree_budget": map[string]any{
			"max_tokens": 100000,
		},
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	rootSnap := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	rootID := rootSnap.SwarmID

	v1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, StartParked: true, Brief: "verifier",
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, TaskPrefix: "alpha_", StartParked: true, Brief: "alpha worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "w2", Role: swarm.RoleWorker, TaskPrefix: "beta_", StartParked: true, Brief: "beta worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	broker1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "broker1", Role: swarm.RoleBroker, StartParked: true, Brief: "root broker",
	})
	if err != nil {
		t.Fatal(err)
	}
	op1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "op1", Role: swarm.RoleOperator, StartParked: true, Brief: "root operator",
	})
	if err != nil {
		t.Fatal(err)
	}

	// NX-5: Parent task with OwnedPaths -> child swarm with narrowed PathEnvelope -> Attenuated SubLease!
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "t_parent", Purpose: "Delegate sub-module",
		OwnedPaths: []string{"pkg/sub/"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(t_parent): %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, TaskName: "t_parent", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask(t_parent): %v", err)
	}
	childSnap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Wave2 Child A",
		GoalPurpose:       "SubLease child scope",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     rootID,
		ParentTaskName:    "t_parent",
		PathEnvelope:      []string{"pkg/sub/a/"},
		BudgetShare:       4000,
	})
	if err != nil {
		t.Fatalf("InitSwarm(childA): %v", err)
	}
	childID := childSnap.SwarmID
	if childSnap.Lineage == nil || childSnap.Lineage.ParentLease == nil || childSnap.Lineage.SubLeaseEnvelope == nil {
		t.Fatalf("expected NX-5 ParentLease & SubLeaseEnvelope on child swarm lineage, got %+v", childSnap.Lineage)
	}
	// Spawn child worker & verifier & verify narrowed path succeeds while out-of-envelope path fails closed!
	cw1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cw1", Role: swarm.RoleWorker, StartParked: true, Brief: "child worker",
	})
	if err != nil {
		t.Fatalf("spawn cw1: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cv1", Role: swarm.RoleVerifier, StartParked: true, Brief: "child verifier",
	}); err != nil {
		t.Fatalf("spawn cv1: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "t_child_ok", Purpose: "Within envelope",
		OwnedPaths: []string{"pkg/sub/a/mod.go"}, Witnesses: []string{"cv1"},
	}); err != nil {
		t.Fatalf("CreateTask(t_child_ok): %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, TaskName: "t_child_ok", Assignee: cw1.Name, Witnesses: []string{"cv1"},
	}); err != nil {
		t.Fatalf("ClaimTask(t_child_ok): %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "t_child_escape", Purpose: "Outside envelope",
		OwnedPaths: []string{"pkg/other/escape.go"}, Witnesses: []string{"cv1"},
	}); err == nil {
		t.Fatal("expected out-of-envelope child task OwnedPaths to fail closed")
	}

	// NX-4 ChargeLedger: subtree-scoped nex_budget_transfer with conservation + signed receipts!
	if r := wave2SignMCP(exec, token, w2.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 5000,
	}); !r.IsError {
		t.Fatalf("expected worker to be denied nex_budget_transfer, got %+v", r)
	}
	if r := wave2SignMCP(exec, token, v1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 5000,
	}); !r.IsError {
		t.Fatalf("expected verifier to be denied nex_budget_transfer, got %+v", r)
	}
	txRes := wave2SignMCP(exec, token, broker1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": rootID, "action": "transfer", "to_swarm_id": childID, "amount": 10000, "reason": "scale childA",
	})
	if txRes.IsError {
		t.Fatalf("root broker nex_budget_transfer failed: %+v", txRes)
	}
	bt, ok := txRes.StructuredContent.(*swarm.BudgetTransferResult)
	if !ok || bt == nil || !bt.ConservationOK || !bt.ReceiptChainOK || bt.Receipt == nil || !bt.Receipt.Signed {
		t.Fatalf("expected signed conserved BudgetTransferResult, got %+v", txRes.StructuredContent)
	}
	childBroker, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cbroker", Role: swarm.RoleBroker, StartParked: true, Brief: "child broker",
	})
	if err != nil {
		t.Fatalf("spawn childBroker: %v", err)
	}
	// Subtree scoping: child broker MUST NOT pull funds out of root!
	if r := wave2SignMCP(exec, token, childBroker.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": childID, "action": "transfer", "from_swarm_id": rootID, "to_swarm_id": childID, "amount": 1000,
	}); !r.IsError {
		t.Fatalf("expected child broker cross-subtree transfer from root to fail closed, got %+v", r)
	}
	if r := wave2SignMCP(exec, token, op1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": rootID, "action": "reclaim", "from_swarm_id": childID, "amount": 5000, "reason": "rebalance",
	}); r.IsError {
		t.Fatalf("operator reclaim failed: %+v", r)
	}

	// NX-4 Signed Steering: L0 ErrConstitutionalLock + L2 set & compose!
	if r := wave2SignMCP(exec, token, coordConv, "nex_steer", map[string]any{
		"swarm_id": rootID, "action": "set", "directive_id": "bad-l0", "layer": 0, "content": "override constitution",
	}); !r.IsError || !strings.Contains(strings.ToLower(r.Content[0].Text), "constitutional") {
		t.Fatalf("expected ErrConstitutionalLock on L0 steer, got %+v", r)
	}
	if r := wave2SignMCP(exec, token, op1.ConversationID, "nex_steer", map[string]any{
		"swarm_id": rootID, "action": "set", "directive_id": "w2-l2-style", "layer": 2, "content": "Always include race-detector evidence.",
	}); r.IsError {
		t.Fatalf("operator L2 nex_steer set failed: %+v", r)
	}
	compRes := wave2SignMCP(exec, token, coordConv, "nex_steer", map[string]any{
		"swarm_id": rootID, "action": "compose", "member": "w2",
	})
	if compRes.IsError {
		t.Fatalf("nex_steer compose failed: %+v", compRes)
	}
	steerOut := compRes.StructuredContent.(*swarm.SteerResult)
	if steerOut.ConstitutionalL0Hash == "" || steerOut.EffectiveContextHash == "" || !strings.Contains(steerOut.RenderedContext, "race-detector evidence") {
		t.Fatalf("unexpected steering composition: %+v", steerOut)
	}

	// NX-6: Concurrent lock-free readDB queries alongside continuous board writes under -race!
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			if _, pErr := mgr.PostBoard(swarm.PostBoardRequest{
				SwarmID: rootID, CallerConvID: coordConv, Text: fmt.Sprintf("readDB concurrent write #%d", i),
			}); pErr != nil {
				errCh <- pErr
				return
			}
		}
	}()
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 6; j++ {
				if _, dErr := mgr.DiscoverSwarmGoal(rootID); dErr != nil {
					errCh <- dErr
					return
				}
				if _, _, bErr := mgr.ReadBoard(rootID, coordConv, 0, "", "", "", 10); bErr != nil {
					errCh <- bErr
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		t.Fatalf("concurrent readDB error: %v", rErr)
	}

	// AllowPrefixStealAfterSec=1: w2 ("beta_") can steal stale "alpha_stale" once >1s old!
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "alpha_stale", Purpose: "Stale alpha task", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(alpha_stale): %v", err)
	}
	// Immediately before threshold: w2 (beta_) should NOT steal alpha_stale.
	if got, err := mgr.ClaimNextReady(swarm.ClaimTaskRequest{
		SwarmID: rootID, CallerConvID: w2.ConversationID,
	}); err == nil && got != nil && got.Claimed && got.Task != nil && got.Task.Name == "alpha_stale" {
		t.Fatalf("expected beta_ worker NOT to steal fresh alpha_stale before AllowPrefixStealAfterSec=1s")
	}
	time.Sleep(1150 * time.Millisecond)
	stolen, err := mgr.ClaimNextReady(swarm.ClaimTaskRequest{
		SwarmID: rootID, CallerConvID: w2.ConversationID,
	})
	if err != nil || stolen == nil || !stolen.Claimed || stolen.Task == nil || stolen.Task.Name != "alpha_stale" {
		t.Fatalf("expected beta_ worker to steal alpha_stale after AllowPrefixStealAfterSec=1s, got res=%+v err=%v", stolen, err)
	}
}

func TestWave2Integration_CL2_CL3_CL4_FederationActionCardAndStyle3Engines(t *testing.T) {
	ctx := context.Background()

	// 1. CL-3: max_calls=128 constants.
	if comlinkbridge.MaxAllowedCalls != 128 || comlinkbridge.DefaultMaxCalls != 128 {
		t.Fatalf("expected CL-3 MaxAllowedCalls/DefaultMaxCalls == 128, got %d / %d",
			comlinkbridge.MaxAllowedCalls, comlinkbridge.DefaultMaxCalls)
	}

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	// 2. CL-2: FederationPeerDirectory + nex_federation_peers (unverified read-only) + Style #3 nectere-mesh-broker!
	now := time.Now().UTC()
	mockFed := &wave2MockFederation{
		status: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "comlink-self-01",
			HostLabel:          "hq-mac",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           128,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:           "peer-ver-farm-01",
				PeerShortID:          "peer-ver-far",
				State:                "online",
				Online:               true,
				ProtoVersion:         2,
				HelloVerified:        true,
				DualLaneActive:       true,
				Score:                950,
				Eligible:             true,
				FreeSlots:            6,
				RoleHint:             "verifier_farm",
				FamilyQuotaPct:       map[string]int{"anthropic": 80, "google": 90},
				SupportsGitRefRemote: true,
				ProfileName:          "Verifier Farm 01",
				ProfileVerified:      true,
				CapacityUpdatedAt:    now,
			},
		},
	}
	mgr.SetFederationDispatcher(mockFed)

	exec := &mcp.Executor{Swarms: mgr, Token: "w2-cl-token"}
	// Unverified read-only call without swarm_id MUST succeed for nex_federation_peers!
	fedRes := exec.Execute(ctx, "nex_federation_peers", map[string]any{
		"require_online":           true,
		"require_verified_profile": true,
	})
	if fedRes.IsError {
		t.Fatalf("nex_federation_peers failed: %+v", fedRes)
	}
	fedSnap, ok := fedRes.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok || !fedSnap.Configured || !fedSnap.OutcomesNegotiated || fedSnap.MaxCalls != 128 || len(fedSnap.Peers) != 1 {
		t.Fatalf("unexpected FederationPeersSnapshot: ok=%t snap=%+v", ok, fedSnap)
	}

	// Style #3 nectere-mesh-broker (MeshBrokerEngine) selects peer at 0 LLM tokens!
	meshEngine := execagents.NewMeshBrokerEngine()
	meshPayloadRaw, _ := json.Marshal(execagents.MeshBrokerInput{
		NowUTC:        now.Format(time.RFC3339),
		TargetFamily:  "anthropic",
		PreferredRole: "verifier_farm",
		Peers: []execagents.MeshPeerSnapshot{
			{
				PeerNum:              fedSnap.Peers[0].PeerNumber,
				State:                "online",
				ProtoVersion:         2,
				HelloVerified:        true,
				FreeSlots:            fedSnap.Peers[0].FreeSlots,
				RoleHint:             fedSnap.Peers[0].RoleHint,
				FamilyQuotaPct:       fedSnap.Peers[0].FamilyQuotaPct,
				SupportsGitRefRemote: true,
				UpdatedAtUTC:         now.Format(time.RFC3339),
			},
		},
	})
	meshResp, err := meshEngine.HandleTurn(ctx, &wave2MockSidecarClient{}, activeconv.ExecAuthEnvelope{
		SwarmID: "swm-mesh", MemberName: "broker-exec", Role: swarm.RoleBroker,
	}, execagents.TurnRequest{
		ID: "w2-mesh-1", SwarmID: "swm-mesh", Payload: meshPayloadRaw,
	})
	if err != nil || meshResp.Action != "select_peer" {
		t.Fatalf("MeshBrokerEngine HandleTurn failed: err=%v resp=%+v", err, meshResp)
	}

	// 3. CL-4: Expanded Escalation kind -> ActionCard (<=3500 B) -> Ed25519 ActionCardReply verification!
	capNotif := &wave2EscalationCapture{ch: make(chan swarm.EscalationEvent, 4)}
	mgr.SetEscalationNotifier(capNotif)
	coordConv := "conv-w2-cl4-coord"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Wave2 CL4 Escalation Swarm", GoalPurpose: "Verify CL-4 ActionCard + Ed25519 signature", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm(cl4): %v", err)
	}
	if err := mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		Kind:     swarm.EscalationKindEffectQuarantined,
		TaskName: "t_deploy",
		Summary:  "External webhook effect quarantined after ambiguous timeout",
		Detail:   "effect_id=eff-deploy-1 requires operator confirmation",
		Pending:  true,
	}); err != nil {
		t.Fatalf("EmitEscalation: %v", err)
	}
	var gotEv swarm.EscalationEvent
	select {
	case gotEv = <-capNotif.ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for effect_quarantined escalation event")
	}
	if gotEv.Kind != swarm.EscalationKindEffectQuarantined {
		t.Fatalf("expected effect_quarantined escalation event, got %+v", gotEv)
	}
	card, err := comlinkbridge.BuildEscalationActionCard(gotEv, "nonce-w2-cl4", now.Add(10*time.Minute))
	if err != nil {
		t.Fatalf("BuildEscalationActionCard: %v", err)
	}
	cardRaw, err := card.MarshalJSONBounded()
	if err != nil || len(cardRaw) > comlinkbridge.MaxActionCardBytes {
		t.Fatalf("ActionCard bounded marshal failed: err=%v len=%d", err, len(cardRaw))
	}
	ownerPub, ownerPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signedReply, err := comlinkbridge.SignActionCardReplyWithKey(ownerPriv, comlinkbridge.ActionCardReply{
		CardID:   card.ID,
		ActionID: card.Actions[0].ID,
		Nonce:    card.Nonce,
		SwarmID:  snap.SwarmID,
		TaskName: "t_deploy",
		SignedAt: now,
	})
	if err != nil {
		t.Fatalf("SignActionCardReplyWithKey: %v", err)
	}
	if err := comlinkbridge.VerifyActionCardReply(signedReply, ownerPub); err != nil {
		t.Fatalf("VerifyActionCardReply(valid owner) failed: %v", err)
	}
	if err := comlinkbridge.VerifyActionCardReply(signedReply, wrongPub); err == nil {
		t.Fatal("expected VerifyActionCardReply to fail closed against mismatched owner public key")
	}

	// 4. Style #3 nectere-event-sentinel (EventSentinelEngine) detects deterministic hazards at 0 LLM tokens!
	sentEngine := execagents.NewEventSentinelEngine()
	lsDown := false
	sentPayloadRaw, _ := json.Marshal(execagents.EventSentinelInput{
		SwarmID:  snap.SwarmID,
		ScopeKey: "w2-sentinel-smoke",
		NowUTC:   now.Format(time.RFC3339),
		Health:   &execagents.SentinelHealthSnapshot{Status: "degraded", LSConnected: &lsDown},
		WaitFor:  &execagents.SentinelWaitForSnapshot{CycleCount: 1},
	})
	sentResp, err := sentEngine.HandleTurn(ctx, &wave2MockSidecarClient{}, activeconv.ExecAuthEnvelope{
		SwarmID: snap.SwarmID, MemberName: "sentinel-exec", Role: swarm.RoleOperator,
	}, execagents.TurnRequest{
		ID: "w2-sent-1", SwarmID: snap.SwarmID, Payload: sentPayloadRaw,
	})
	if err != nil || sentResp.Action == "healthy" {
		t.Fatalf("expected EventSentinelEngine to flag degraded health/cycle hazard, got err=%v resp=%+v", err, sentResp)
	}

	// 5. Complete Wave-2 MCP surface (27 tools) & AgentRegistry (38 shipped agents).
	defs := mcp.ToolDefinitions()
	if len(defs) != 27 {
		t.Fatalf("expected 27 MCP tools after Wave-2 merge, got %d", len(defs))
	}
	toolSet := make(map[string]bool, len(defs))
	for _, d := range defs {
		toolSet[d.Name] = true
	}
	for _, w2Tool := range []string{"nex_proof_export", "nex_external_effect", "nex_federation_peers", "nex_budget_transfer", "nex_steer"} {
		if !toolSet[w2Tool] {
			t.Fatalf("missing Wave-2 MCP tool %q from ToolDefinitions()", w2Tool)
		}
	}
	agentsRoot, err := filepath.Abs(filepath.Join("..", "..", "agents"))
	if err != nil {
		t.Fatal(err)
	}
	reg, err := swarm.LoadAgentRegistry(agentsRoot)
	if err != nil {
		t.Fatalf("LoadAgentRegistry: %v", err)
	}
	if reg.Len() != 38 {
		t.Fatalf("expected 38 shipped agents in AgentRegistry, got %d", reg.Len())
	}
}
