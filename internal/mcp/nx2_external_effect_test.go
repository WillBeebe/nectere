package mcp

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestMCP_NX2_ExternalEffect_SchemaAuthLifecycleAndReconcile(t *testing.T) {
	assertToolProps(t, "nex_external_effect",
		"swarm_id", "action", "effect_id", "namespace", "payload",
		"accord_gate_id", "idempotency_key", "accord_id", "accord_head",
		"winning_option_id", "winning_commitment", "effect_type", "target", "parameters", "dry_run",
	)

	ctx, h, coordConv := context.Background(), newMCPTestHarness(t), "conv-mcp-nx2-coord"
	sid, convs := h.initWithMembers(t, coordConv, "NX2 MCP E2E Swarm", "Verify nex_external_effect", nil, []map[string]any{
		{"name": "act-exec", "role": swarm.RoleActuator, "transport": swarm.TransportExec, "brief": "act"},
		{"name": "w-ci", "role": swarm.RoleWorker, "capability_tags": []string{"effect:ci"}, "brief": "ci"},
		{"name": "w-plain", "role": swarm.RoleWorker, "brief": "plain"},
		{"name": "v-ro", "role": swarm.RoleVerifier, "start_parked": true, "brief": "ro"},
	})
	actEnv, ok := h.Mgr.ExecAuthEnvelope(sid, "act-exec")
	if !ok || actEnv.ExecToken == "" {
		t.Fatal("expected ExecAuthEnvelope")
	}
	ciConv, plainConv, verConv := convs["w-ci"], convs["w-plain"], convs["v-ro"]

	var (
		ciMu                sync.Mutex
		ciDone              = map[string]bool{}
		ciExecs, webhookCnt int
		crashNext           bool
	)
	getCounts := func() (int, int) { ciMu.Lock(); defer ciMu.Unlock(); return ciExecs, webhookCnt }
	registerDests := func(m *swarm.Manager, whErr error) {
		if err := m.RegisterEffectDestination(&swarm.FuncEffectDestination{
			Space: swarm.EffectNamespaceCI, Idempotent: true,
			ExecFn: func(_ adapter.EffectIntent, ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
				ciMu.Lock()
				ciExecs++
				crash := crashNext
				ciDone[ref.Digest], crashNext = true, false
				ciMu.Unlock()
				if crash {
					panic("simulated crash mid-apply via MCP")
				}
				return adapter.OutcomeConfirmed, nil
			},
			QueryFn: func(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
				ciMu.Lock()
				done := ciDone[ref.Digest]
				ciMu.Unlock()
				if done {
					return adapter.OutcomeConfirmed, nil
				}
				return adapter.OutcomeNotDispatched, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if whErr != nil || m != h.Mgr {
			if err := m.RegisterEffectDestination(&swarm.FuncEffectDestination{
				Space: swarm.EffectNamespaceWebhook,
				ExecFn: func(adapter.EffectIntent, adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error) {
					ciMu.Lock()
					webhookCnt++
					ciMu.Unlock()
					if whErr != nil {
						return adapter.OutcomeUnknown, whErr
					}
					return adapter.OutcomeConfirmed, nil
				},
				QueryFn: func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error) {
					return adapter.OutcomeUnknown, nil
				},
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	registerDests(h.Mgr, nil)
	if res := h.Exec.Execute(ctx, "nex_external_effect", map[string]any{"swarm_id": sid, "action": "list"}); !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller") {
		t.Fatalf("expected unverified caller rejected, got %+v", res)
	}
	ef := func(dst *mcpTestHarness, conv, action string, extra map[string]any) CallResult {
		t.Helper()
		return dst.mustCall(t, conv, "nex_external_effect", mergeArgs(map[string]any{"swarm_id": sid, "action": action}, extra))
	}
	efErr := func(dst *mcpTestHarness, conv, action string, extra map[string]any, want string) {
		t.Helper()
		dst.assertErr(t, conv, "nex_external_effect", mergeArgs(map[string]any{"swarm_id": sid, "action": action}, extra), want)
	}
	for _, act := range []string{"intend", "apply", "status", "list", "reconcile"} {
		extra := map[string]any{}
		if act == "intend" || act == "apply" {
			extra["namespace"], extra["effect_id"] = swarm.EffectNamespaceBlackboard, "v-denied"
		} else if act == "status" {
			extra["effect_id"] = "v-denied"
		}
		efErr(h, verConv, act, extra, "verifier")
	}
	for _, tc := range []struct{ conv, ns, want string }{
		{plainConv, swarm.EffectNamespaceBlackboard, "lacks external_effect"},
		{ciConv, swarm.EffectNamespaceBlackboard, "lacks external_effect"},
		{coordConv, "unregistered_sink", "unregistered"},
	} {
		efErr(h, tc.conv, "intend", map[string]any{"namespace": tc.ns, "payload": map[string]any{"x": 1}}, tc.want)
	}

	if recInt := ef(h, coordConv, "intend", map[string]any{
		"effect_id": "mcp-bb-1", "namespace": swarm.EffectNamespaceBlackboard, "idempotency_key": "idem-mcp-bb-1",
		"payload": map[string]any{"kind": "contract", "domain": "mcp-nx2", "title": "Fenced Blackboard Contract", "body": "delivered"},
	}).StructuredContent.(*swarm.ExternalEffectRecord); recInt.Phase != adapter.EffectPhaseIntended {
		t.Fatalf("expected intended, got %+v", recInt)
	}
	ef(h, coordConv, "status", map[string]any{"effect_id": "mcp-bb-1"})
	recApp := ef(h, coordConv, "apply", map[string]any{"effect_id": "mcp-bb-1"}).StructuredContent.(*swarm.ExternalEffectRecord)
	if recApp.Phase != adapter.EffectPhaseConfirmed || !recApp.Confirmed {
		t.Fatalf("expected confirmed, got %+v", recApp)
	}
	if bb, err := h.Mgr.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: sid, CallerConvID: coordConv, Kind: swarm.BlackboardKindContract, Domain: "mcp-nx2"}); err != nil || len(bb) != 1 || bb[0].EvidenceRef != recApp.Digest {
		t.Fatalf("expected blackboard entry matching %s: %+v err=%v", recApp.Digest, bb, err)
	}

	efErr(h, ciConv, "status", map[string]any{"effect_id": "mcp-bb-1"}, "lacks external_effect")
	if ef(h, ciConv, "list", nil).StructuredContent.(map[string]any)["count"].(int) != 0 {
		t.Fatalf("expected ci-only worker list empty for blackboard")
	}
	efErr(h, ciConv, "reconcile", nil, "lacks external_effect")

	if recDry := ef(h, ciConv, "apply", map[string]any{
		"namespace": swarm.EffectNamespaceCI, "idempotency_key": "ci-idem-mcp-1", "parameters": map[string]any{"job": "unit-tests"}, "dry_run": true,
	}).StructuredContent.(*swarm.ExternalEffectRecord); recDry.Phase != adapter.EffectPhaseIntended || !recDry.DryRun {
		t.Fatalf("expected intended dry_run: %+v", recDry)
	}
	if c, _ := getCounts(); c != 0 {
		t.Fatalf("expected 0 execs on dry_run, got %d", c)
	}

	execTok := func(args map[string]any) CallResult {
		args[activeconv.CallerExecTokenField] = actEnv.ExecToken
		return h.Exec.Execute(ctx, "nex_external_effect", args)
	}
	if res := execTok(map[string]any{"swarm_id": sid, "effect_type": swarm.EffectNamespaceCI, "idempotency_key": "ci-idem-mcp-1", "target": "tampered", "parameters": map[string]any{"job": "unit-tests"}, "dry_run": false}); !res.IsError || !strings.Contains(res.Content[0].Text, "different content") {
		t.Fatalf("expected ErrConflict, got %+v", res)
	}
	actArgs := func() map[string]any {
		return map[string]any{"swarm_id": sid, "effect_type": swarm.EffectNamespaceCI, "idempotency_key": "ci-idem-actuator-1", "target": "github-actions/race", "parameters": map[string]any{"job": "unit-tests"}, "dry_run": false}
	}
	if actRes := execTok(actArgs()); actRes.IsError || actRes.StructuredContent.(*swarm.ExternalEffectRecord).RequestedBy != "act-exec" {
		t.Fatalf("RoleActuator apply failed: %+v", actRes)
	}
	if rep := execTok(actArgs()); rep.IsError {
		t.Fatalf("idempotent replay failed: %+v", rep)
	}
	if c, _ := getCounts(); c != 1 {
		t.Fatalf("expected 1 exec after replay, got %d", c)
	}
	if lr := execTok(map[string]any{"action": "list"}); lr.IsError || lr.StructuredContent.(map[string]any)["count"].(int) < 2 {
		t.Fatalf("list via RoleActuator failed: %+v", lr)
	}

	registerDests(h.Mgr, adapter.ErrLostResponse)
	ef(h, coordConv, "intend", map[string]any{"effect_id": "mcp-crash-ci", "namespace": swarm.EffectNamespaceCI, "payload": map[string]any{"run": 99}})
	ciMu.Lock()
	crashNext = true
	beforeCrashCI := ciExecs
	ciMu.Unlock()
	func() {
		defer func() { _ = recover() }()
		ef(h, coordConv, "apply", map[string]any{"effect_id": "mcp-crash-ci"})
	}()
	efErr(h, coordConv, "apply", map[string]any{"effect_id": "mcp-crash-wh", "namespace": swarm.EffectNamespaceWebhook, "payload": map[string]any{"hook": "deploy"}}, "")

	h.Mgr.Close()
	mgr2, err := swarm.NewManager(nil, h.Dir, h.Dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()
	registerDests(mgr2, nil)
	h2 := &mcpTestHarness{Dir: h.Dir, Mgr: mgr2, Exec: &Executor{Swarms: mgr2, HMACKey: h.Token, Token: h.Token}, Token: h.Token, HMACKey: h.Token, step: h.step}

	efErr(h2, ciConv, "reconcile", map[string]any{"namespace": swarm.EffectNamespaceWebhook}, "lacks external_effect")
	ciRep := ef(h2, ciConv, "reconcile", map[string]any{"namespace": swarm.EffectNamespaceCI}).StructuredContent.(*swarm.ReconcileEffectsReport)
	if ciRep.FenceGeneration != 2 || ciRep.Checked != 1 || ciRep.Confirmed != 1 || ciRep.Quarantined != 0 {
		t.Fatalf("unexpected scoped ci reconcile report: %+v", ciRep)
	}
	if whBefore, err := mgr2.GetExternalEffect(sid, coordConv, "mcp-crash-wh"); err != nil || whBefore.Phase != adapter.EffectPhaseUnknown {
		t.Fatalf("expected mcp-crash-wh unknown: %+v err=%v", whBefore, err)
	}
	rep := ef(h2, coordConv, "reconcile", nil).StructuredContent.(*swarm.ReconcileEffectsReport)
	afterCI, afterWH := getCounts()
	if rep.FenceGeneration != 2 || rep.Checked != 1 || rep.Confirmed != 0 || rep.Quarantined != 1 || afterCI != beforeCrashCI+1 || afterWH != 1 {
		t.Fatalf("unexpected reconcile/double-exec check: rep=%+v ci=%d/%d wh=%d", rep, afterCI, beforeCrashCI+1, afterWH)
	}

	h2.runAll(t, sid,
		stepMCP{coordConv, "nex_accord_open", map[string]any{"gate_id": "g-deploy", "purpose": "Deploy", "privacy": string(nex.BallotPrivacyPublic), "voters": []string{"v-ro"}, "auto_resolve": true, "options": []map[string]any{{"id": "go", "title": "Go", "disposition": "continue"}}}},
		stepMCP{verConv, "nex_accord_vote", map[string]any{"gate_id": "g-deploy", "option_id": "go", "rationale": "approved"}},
	)
	efErr(h2, coordConv, "intend", map[string]any{"namespace": swarm.EffectNamespaceCI, "accord_gate_id": "g-deploy", "winning_commitment": strings.Repeat("0", 64), "payload": map[string]any{"deploy": true}}, "winning_commitment mismatch")
}
