package swarm

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/adapter"
)

func TestDeliveryTargetsPersistDetachedAndImmutable(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	const target = "private/registry"
	req := InitSwarmRequest{CoordinatorConvID: "c", GoalPurpose: "Prepare release", DeliveryTargets: []DeliveryTargetRequest{
		{Namespace: EffectNamespaceRelease, Target: target, ExpectedInputSHA256: strings.Repeat("a", 64)},
	}}
	s, err := h.mgr.InitSwarm(h.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(s)
	if len(s.DeliveryTargets) != 1 || strings.Contains(string(raw), target) || s.DeliveryTargets[0].TargetSHA256 != deliveryTargetDigest(target) || !s.DeliveryTargets[0].Required {
		t.Fatalf("bad declaration %+v", s.DeliveryTargets)
	}
	s.DeliveryTargets[0].TargetSHA256 = "changed"
	replayed, err := h.mgr.InitSwarm(h.ctx, req)
	if err != nil || replayed.SwarmID != s.SwarmID || replayed.DeliveryTargets[0].TargetSHA256 != deliveryTargetDigest(target) {
		t.Fatalf("detached replay %v", err)
	}
	req.DeliveryTargets[0].Target = "private/app"
	if _, err = h.mgr.InitSwarm(h.ctx, req); err == nil {
		t.Fatal("changed active plan")
	}
	reopened, ok := h.reopen(withNoLS()).GetSwarm(s.SwarmID)
	if !ok || !slices.Equal(replayed.DeliveryTargets, reopened.DeliveryTargets) {
		t.Fatalf("plan did not survive restart %+v", reopened)
	}
	o := h.mgr.OutcomeForCaller(reopened, ComputeEffectiveTaskStats(reopened), "c")
	if o.Delivery != "unknown" || o.Deliveries[0].State != "unknown" {
		t.Fatalf("invented delivery %+v", o)
	}
}

func TestDeliveryTargetsExactReceiptsAndPartialDelivery(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	const registry, app = "private/registry", "private/app"
	payload := json.RawMessage(`{"version":"v1"}`)
	_, input, _ := lifecycle.NormalizeEffectPayload(payload)
	opt := false
	s := h.initSwarm("c", "Publish", "Release", func(req *InitSwarmRequest) {
		req.DeliveryTargets = []DeliveryTargetRequest{
			{Namespace: "release", Target: registry, ExpectedInputSHA256: input},
			{Namespace: "release", Target: app, ExpectedInputSHA256: input},
			{Namespace: "ci", Target: "private/ci", Required: &opt},
		}
	}).snap
	calls := 0
	if err := h.mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space: "release", Idempotent: true,
		ExecFn: func(adapter.EffectIntent, adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error) {
			calls++
			return adapter.OutcomeConfirmed, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	view := func() Outcome { return h.mgr.OutcomeForCaller(s, ComputeEffectiveTaskStats(s), "c") }
	apply := func(id, target string, payload json.RawMessage) {
		t.Helper()
		_, err := h.mgr.EnqueueExternalEffect(h.ctx, EnqueueExternalEffectRequest{SwarmID: s.SwarmID, CallerConvID: "c", EffectID: id, Namespace: "release", Target: target, Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.mgr.ApplyExternalEffect(h.ctx, ApplyExternalEffectRequest{SwarmID: s.SwarmID, CallerConvID: "c", EffectID: id}); err != nil {
			t.Fatal(err)
		}
	}
	apply("different", "private/other", payload)
	if got := view(); got.Delivery != "unknown" || got.Deliveries[0].State != "unknown" {
		t.Fatalf("matched by namespace: %+v", got)
	}
	apply("registry", registry, payload)
	partial := view()
	if partial.Delivery != "partial" || partial.Deliveries[0].State != "observed" || partial.Deliveries[1].State != "unknown" || *partial.Deliveries[2].Required {
		t.Fatalf("partial %+v", partial)
	}
	if raw, _ := json.Marshal(partial); strings.Contains(string(raw), "private/") {
		t.Fatal("raw destination leaked")
	}
	apply("app", app, payload)
	if got := view(); got.Delivery != "observed" || got.Deliveries[2].State != "unknown" {
		t.Fatalf("optional destination %+v", got)
	}
	apply("changed", app, json.RawMessage(`{"version":"v2"}`))
	stale := view()
	if stale.Delivery != "partial" || stale.Deliveries[1].State != "stale" || stale.Deliveries[1].Ref != "" || stale.Deliveries[1].AttemptRef != "" {
		t.Fatalf("reused old or unrelated receipt %+v", stale)
	}
	if calls != 4 {
		t.Fatalf("status triggered an effect: %d", calls)
	}
}

func TestDeliveryTargetsValidation(t *testing.T) {
	good := DeliveryTargetRequest{Namespace: "git_push", Target: "origin/main"}
	for _, bad := range [][]DeliveryTargetRequest{
		{good, good}, {{Namespace: "release", Target: " "}}, {{Namespace: "release", Target: "a\nb"}}, {{Namespace: "release", Target: "ok", ExpectedInputSHA256: "wrong"}},
		{{Namespace: "blackboard", Target: "unrelated"}}, {{Namespace: "release", Target: strings.Repeat("x", 1025)}}, make([]DeliveryTargetRequest, 9),
	} {
		if _, err := normalizeDeliveryTargets(bad); err == nil {
			t.Fatalf("invalid targets accepted %+v", bad)
		}
	}
}
