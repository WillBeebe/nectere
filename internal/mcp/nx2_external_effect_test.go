package mcp

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestMCP_NX2_ExternalEffect_SchemaAuthLifecycleAndReconcile(t *testing.T) {
	// 1. Verify ToolDefinitions() exposes nex_external_effect with all required & Wave-2 schema properties.
	var foundDef *ToolDef
	for i := range ToolDefinitions() {
		d := ToolDefinitions()[i]
		if d.Name == "nex_external_effect" {
			foundDef = &d
			break
		}
	}
	if foundDef == nil {
		t.Fatal("nex_external_effect missing from ToolDefinitions()")
	}
	props, _ := foundDef.InputSchema["properties"].(map[string]any)
	for _, wantProp := range []string{
		"swarm_id", "action", "effect_id", "namespace", "payload",
		"accord_gate_id", "idempotency_key", "accord_id", "accord_head",
		"winning_option_id", "winning_commitment", "effect_type", "target", "parameters", "dry_run",
	} {
		if _, ok := props[wantProp]; !ok {
			t.Fatalf("nex_external_effect schema missing property %q", wantProp)
		}
	}

	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	hmacKey := "nx2-mcp-hmac-key-0123456789abcdef0123456789"
	exec := &Executor{Swarms: mgr, HMACKey: hmacKey, Token: hmacKey}
	call := newSignedHelper(t, exec, hmacKey)

	coordConv := "conv-mcp-nx2-coord"
	initRes := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "NX2 MCP E2E Swarm",
		"goal_purpose": "Verify nex_external_effect MCP lifecycle, auth, and crash reconciliation",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	// Spawn RoleActuator (including Style #3 exec token), capability-scoped worker, plain worker, and read-only verifier.
	actMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "act-exec", Role: swarm.RoleActuator,
		Transport: swarm.TransportExec, Brief: "style3 actuator",
	})
	if err != nil {
		t.Fatalf("SpawnMember(act-exec): %v", err)
	}
	actEnv, ok := mgr.ExecAuthEnvelope(sid, "act-exec")
	if !ok || actEnv.ExecToken == "" {
		t.Fatal("expected ExecAuthEnvelope for Style #3 actuator")
	}
	scopedCIWorker, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w-ci", Role: swarm.RoleWorker,
		CapabilityTags: []string{"effect:ci"}, Brief: "ci-scoped worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-ci): %v", err)
	}
	plainWorker, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w-plain", Role: swarm.RoleWorker, Brief: "plain worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-plain): %v", err)
	}
	verifier, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v-ro", Role: swarm.RoleVerifier,
		StartParked: true, Brief: "read-only verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v-ro): %v", err)
	}

	// Register pluggable "ci" destination.
	var (
		ciMu       sync.Mutex
		ciDone     = map[string]bool{}
		ciExecs    int
		crashNext  bool
		webhookCnt int
	)
	if err := mgr.RegisterEffectDestination(&swarm.FuncEffectDestination{
		Space:      swarm.EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			ciExecs++
			ciDone[ref.Digest] = true
			shouldCrash := crashNext
			crashNext = false
			ciMu.Unlock()
			if shouldCrash {
				panic("simulated crash mid-apply via MCP")
			}
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			ok := ciDone[ref.Digest]
			ciMu.Unlock()
			if ok {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Unverified caller MUST fail closed.
	if res := exec.Execute(ctx, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "list",
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller") {
		t.Fatalf("expected unverified caller rejected, got %+v", res)
	}

	// 3. Read-only verifier MUST be denied on ALL actions (intend, apply, status, list, reconcile).
	for _, act := range []string{"intend", "apply", "status", "list", "reconcile"} {
		args := map[string]any{"swarm_id": sid, "action": act}
		if act == "intend" || act == "apply" {
			args["namespace"] = swarm.EffectNamespaceBlackboard
			args["effect_id"] = "v-denied"
		}
		if act == "status" {
			args["effect_id"] = "v-denied"
		}
		if res := call(verifier.ConversationID, "nex_external_effect", args); !res.IsError || !strings.Contains(res.Content[0].Text, "verifier") {
			t.Fatalf("verifier action=%q MUST be denied fail-closed, got %+v", act, res)
		}
	}

	// 4. Plain worker (no external_effect capability) MUST be denied.
	if res := call(plainWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "intend", "namespace": swarm.EffectNamespaceBlackboard,
		"payload": map[string]any{"title": "nope"},
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "lacks external_effect") {
		t.Fatalf("plain worker MUST be denied, got %+v", res)
	}

	// 5. Capability-scoped worker (effect:ci) denied for blackboard, ALLOWED for ci!
	if res := call(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "intend", "namespace": swarm.EffectNamespaceBlackboard,
		"payload": map[string]any{"title": "out-of-scope"},
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "lacks external_effect") {
		t.Fatalf("ci-only worker MUST be denied for blackboard, got %+v", res)
	}

	// 6. Unregistered namespace MUST fail closed even for coordinator.
	if res := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "intend", "namespace": "unregistered_sink",
		"payload": map[string]any{"x": 1},
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "unregistered") {
		t.Fatalf("unregistered namespace MUST fail closed, got %+v", res)
	}

	// 7. Full two-step intend -> status -> apply -> list via coordinator on built-in blackboard.
	intendRes := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id":        sid,
		"action":          "intend",
		"effect_id":       "mcp-bb-1",
		"namespace":       swarm.EffectNamespaceBlackboard,
		"idempotency_key": "idem-mcp-bb-1",
		"payload": map[string]any{
			"kind":   "contract",
			"domain": "mcp-nx2",
			"title":  "Fenced Blackboard Contract",
			"body":   "delivered via nex_external_effect",
		},
	})
	if intendRes.IsError {
		t.Fatalf("intend failed: %+v", intendRes)
	}
	recInt := intendRes.StructuredContent.(*swarm.ExternalEffectRecord)
	if recInt.Phase != adapter.EffectPhaseIntended {
		t.Fatalf("expected phase=intended, got %+v", recInt)
	}

	statusRes := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id":  sid,
		"action":    "status",
		"effect_id": "mcp-bb-1",
	})
	if statusRes.IsError {
		t.Fatalf("status failed: %+v", statusRes)
	}

	applyRes := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id":  sid,
		"action":    "apply",
		"effect_id": "mcp-bb-1",
	})
	if applyRes.IsError {
		t.Fatalf("apply failed: %+v", applyRes)
	}
	recApp := applyRes.StructuredContent.(*swarm.ExternalEffectRecord)
	if recApp.Phase != adapter.EffectPhaseConfirmed || !recApp.Confirmed {
		t.Fatalf("expected confirmed, got %+v", recApp)
	}

	// Verify blackboard entry landed with matching EvidenceRef!
	bbEntries, err := mgr.QueryBlackboard(swarm.QueryBlackboardRequest{
		SwarmID: sid, CallerConvID: coordConv, Kind: swarm.BlackboardKindContract, Domain: "mcp-nx2",
	})
	if err != nil || len(bbEntries) != 1 || bbEntries[0].EvidenceRef != recApp.Digest {
		t.Fatalf("expected 1 blackboard entry with evidence_ref=%s, got %+v err=%v", recApp.Digest, bbEntries, err)
	}

	// Scoped CI-only worker MUST NOT read status of a blackboard effect, MUST NOT see it in list,
	// and MUST NOT trigger swarm-wide reconcile across other namespaces!
	if denyStatus := call(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "status", "effect_id": "mcp-bb-1",
	}); !denyStatus.IsError || !strings.Contains(denyStatus.Content[0].Text, "lacks external_effect") {
		t.Fatalf("expected ci-only worker denied status on blackboard effect, got %+v", denyStatus)
	}
	if ciList := call(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "list",
	}); ciList.IsError || ciList.StructuredContent.(map[string]any)["count"].(int) != 0 {
		t.Fatalf("expected ci-only worker list to hide blackboard effects, got %+v", ciList)
	}
	if denyRec := call(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "reconcile",
	}); !denyRec.IsError || !strings.Contains(denyRec.Content[0].Text, "lacks external_effect") {
		t.Fatalf("expected ci-only worker denied swarm-wide reconcile, got %+v", denyRec)
	}

	// 8. Scoped CI worker dry_run=true (zero exec) -> dry_run=false (executes once) -> replay (idempotent, still 1 exec).
	dryRes := call(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id":        sid,
		"action":          "apply",
		"namespace":       swarm.EffectNamespaceCI,
		"idempotency_key": "ci-idem-mcp-1",
		"parameters":      map[string]any{"job": "unit-tests"},
		"dry_run":         true,
	})
	if dryRes.IsError {
		t.Fatalf("dry_run failed: %+v", dryRes)
	}
	if recDry := dryRes.StructuredContent.(*swarm.ExternalEffectRecord); recDry.Phase != adapter.EffectPhaseIntended || !recDry.DryRun {
		t.Fatalf("expected intended dry_run record, got %+v", recDry)
	}
	ciMu.Lock()
	afterDry := ciExecs
	ciMu.Unlock()
	if afterDry != 0 {
		t.Fatalf("expected 0 executions on dry_run=true, got %d", afterDry)
	}

	// Reusing the same idempotency_key with a DIFFERENT target MUST fail closed with adapter.ErrConflict!
	if conflictRes := exec.Execute(ctx, "nex_external_effect", map[string]any{
		activeconv.CallerExecTokenField: actEnv.ExecToken,
		"swarm_id":                      sid,
		"effect_type":                   swarm.EffectNamespaceCI,
		"idempotency_key":               "ci-idem-mcp-1",
		"target":                        "tampered-different-target",
		"parameters":                    map[string]any{"job": "unit-tests"},
		"dry_run":                       false,
	}); !conflictRes.IsError || !strings.Contains(conflictRes.Content[0].Text, "different content") {
		t.Fatalf("expected ErrConflict when reusing idempotency_key with mutated target, got %+v", conflictRes)
	}

	// Style #3 RoleActuator executing via NC-2 exec_token using Wave-2 actuator-style arguments (no explicit action)!
	actRes := exec.Execute(ctx, "nex_external_effect", map[string]any{
		activeconv.CallerExecTokenField: actEnv.ExecToken,
		"swarm_id":                      sid,
		"effect_type":                   swarm.EffectNamespaceCI,
		"idempotency_key":               "ci-idem-actuator-1",
		"target":                        "github-actions/race",
		"parameters":                    map[string]any{"job": "unit-tests"},
		"dry_run":                       false,
	})
	if actRes.IsError {
		t.Fatalf("RoleActuator exec_token nex_external_effect failed: %+v", actRes)
	}
	if recAct := actRes.StructuredContent.(*swarm.ExternalEffectRecord); recAct.Phase != adapter.EffectPhaseConfirmed || recAct.RequestedBy != actMem.Name {
		t.Fatalf("expected confirmed from RoleActuator %s, got %+v", actMem.Name, recAct)
	}
	// Idempotent duplicate replay via RoleActuator suppresses double execution (ciExecs stays 1).
	actReplay := exec.Execute(ctx, "nex_external_effect", map[string]any{
		activeconv.CallerExecTokenField: actEnv.ExecToken,
		"swarm_id":                      sid,
		"effect_type":                   swarm.EffectNamespaceCI,
		"idempotency_key":               "ci-idem-actuator-1",
		"target":                        "github-actions/race",
		"parameters":                    map[string]any{"job": "unit-tests"},
		"dry_run":                       false,
	})
	if actReplay.IsError {
		t.Fatalf("idempotent replay failed: %+v", actReplay)
	}
	ciMu.Lock()
	afterActReplay := ciExecs
	ciMu.Unlock()
	if afterActReplay != 1 {
		t.Fatalf("expected exactly 1 execution after idempotent actuator replay, got %d", afterActReplay)
	}

	// List via RoleActuator exec_token.
	listRes := exec.Execute(ctx, "nex_external_effect", map[string]any{
		activeconv.CallerExecTokenField: actEnv.ExecToken,
		"action":                        "list",
	})
	if listRes.IsError {
		t.Fatalf("list via RoleActuator failed: %+v", listRes)
	}
	listMap := listRes.StructuredContent.(map[string]any)
	if listMap["count"].(int) < 2 {
		t.Fatalf("expected >=2 external effects in list, got %+v", listMap)
	}

	// 9. Simulated crash + restart + nex_external_effect(action="reconcile") via MCP!
	if err := mgr.RegisterEffectDestination(&swarm.FuncEffectDestination{
		Space:      swarm.EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			webhookCnt++
			ciMu.Unlock()
			return adapter.OutcomeUnknown, adapter.ErrLostResponse
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Intend and crash a CI effect mid-dispatch (after remote mutation) and lose response on a webhook effect.
	if res := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "intend", "effect_id": "mcp-crash-ci", "namespace": swarm.EffectNamespaceCI,
		"payload": map[string]any{"run": 99},
	}); res.IsError {
		t.Fatalf("intend mcp-crash-ci: %+v", res)
	}
	ciMu.Lock()
	crashNext = true
	beforeCrashCI := ciExecs
	ciMu.Unlock()
	func() {
		defer func() { _ = recover() }()
		_ = call(coordConv, "nex_external_effect", map[string]any{
			"swarm_id": sid, "action": "apply", "effect_id": "mcp-crash-ci",
		})
	}()
	if res := call(coordConv, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "apply", "effect_id": "mcp-crash-wh", "namespace": swarm.EffectNamespaceWebhook,
		"payload": map[string]any{"hook": "deploy"},
	}); !res.IsError {
		t.Fatalf("expected lost-response error on webhook apply, got %+v", res)
	}

	// Reboot Manager & Executor on same dir!
	mgr.Close()
	mgr2, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(mgr2): %v", err)
	}
	defer mgr2.Close()

	if err := mgr2.RegisterEffectDestination(&swarm.FuncEffectDestination{
		Space:      swarm.EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			ciExecs++
			ciMu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			ok := ciDone[ref.Digest]
			ciMu.Unlock()
			if ok {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mgr2.RegisterEffectDestination(&swarm.FuncEffectDestination{
		Space:      swarm.EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			ciMu.Lock()
			webhookCnt++
			ciMu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	exec2 := &Executor{Swarms: mgr2, HMACKey: hmacKey, Token: hmacKey}
	call2 := newSignedHelper(t, exec2, hmacKey)

	// Scoped CI-only worker calling reconcile(namespace="ci") MUST reconcile ONLY "ci" effects
	// and leave pending "webhook" effects untouched!
	if denyWHRec := call2(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "reconcile", "namespace": swarm.EffectNamespaceWebhook,
	}); !denyWHRec.IsError || !strings.Contains(denyWHRec.Content[0].Text, "lacks external_effect") {
		t.Fatalf("expected ci-only worker denied reconcile on webhook namespace, got %+v", denyWHRec)
	}
	ciRecRes := call2(scopedCIWorker.ConversationID, "nex_external_effect", map[string]any{
		"swarm_id": sid, "action": "reconcile", "namespace": swarm.EffectNamespaceCI,
	})
	if ciRecRes.IsError {
		t.Fatalf("scoped ci reconcile failed: %+v", ciRecRes)
	}
	ciRep := ciRecRes.StructuredContent.(*swarm.ReconcileEffectsReport)
	if ciRep.FenceGeneration != 2 || ciRep.Checked != 1 || ciRep.Confirmed != 1 || ciRep.Quarantined != 0 {
		t.Fatalf("expected scoped ci reconcile to touch ONLY mcp-crash-ci (checked=1, confirmed=1, quarantined=0), got %+v", ciRep)
	}
	// Verify mcp-crash-wh is STILL unknown (untouched by ci-scoped reconcile!).
	whBefore, err := mgr2.GetExternalEffect(sid, coordConv, "mcp-crash-wh")
	if err != nil || whBefore.Phase != adapter.EffectPhaseUnknown {
		t.Fatalf("expected mcp-crash-wh untouched in unknown after ci-scoped reconcile, got rec=%+v err=%v", whBefore, err)
	}

	// Coordinator swarm-wide reconcile now quarantines the remaining ambiguous webhook effect!
	recRes := call2(coordConv, "nex_external_effect", map[string]any{
		"swarm_id": sid,
		"action":   "reconcile",
	})
	if recRes.IsError {
		t.Fatalf("nex_external_effect(reconcile) failed: %+v", recRes)
	}
	rep := recRes.StructuredContent.(*swarm.ReconcileEffectsReport)
	if rep.FenceGeneration != 2 || rep.Checked != 1 || rep.Confirmed != 0 || rep.Quarantined != 1 {
		t.Fatalf("unexpected coordinator reconcile report for remaining webhook effect: %+v", rep)
	}
	ciMu.Lock()
	afterReconcileCI := ciExecs
	afterReconcileWH := webhookCnt
	ciMu.Unlock()
	if afterReconcileCI != beforeCrashCI+1 {
		t.Fatalf("expected zero double-execution on mcp-crash-ci (want %d, got %d)", beforeCrashCI+1, afterReconcileCI)
	}
	if afterReconcileWH != 1 {
		t.Fatalf("expected ambiguous webhook never double-fired (want 1, got %d)", afterReconcileWH)
	}

	// Verify Accord gate_id binding validation fails closed on mismatched winning_commitment.
	openRes := call2(coordConv, "nex_accord_open", map[string]any{
		"swarm_id":     sid,
		"gate_id":      "g-deploy",
		"purpose":      "Approve deploy effect",
		"privacy":      string(nex.BallotPrivacyPublic),
		"voters":       []string{"v-ro"},
		"auto_resolve": true,
		"options": []map[string]any{
			{"id": "go", "title": "Go", "disposition": "continue"},
		},
	})
	if openRes.IsError {
		t.Fatalf("nex_accord_open: %+v", openRes)
	}
	if vRes := call2(verifier.ConversationID, "nex_accord_vote", map[string]any{
		"swarm_id": sid, "gate_id": "g-deploy", "option_id": "go", "rationale": "approved",
	}); vRes.IsError {
		t.Fatalf("nex_accord_vote: %+v", vRes)
	}
	if badCommit := call2(coordConv, "nex_external_effect", map[string]any{
		"swarm_id":           sid,
		"action":             "intend",
		"namespace":          swarm.EffectNamespaceCI,
		"accord_gate_id":     "g-deploy",
		"winning_commitment": "0000000000000000000000000000000000000000000000000000000000000000",
		"payload":            map[string]any{"deploy": true},
	}); !badCommit.IsError || !strings.Contains(badCommit.Content[0].Text, "winning_commitment mismatch") {
		t.Fatalf("expected winning_commitment mismatch fail-closed, got %+v", badCommit)
	}
}
