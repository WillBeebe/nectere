package server

import (
	"context"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"io/fs"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestHandleResolveAttention_CoordinatorOnlyIgnoredAndHumanResolved(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "attn-tok"
		c.LS = &attentionStubLS{}
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Coordinator-only & human attention HTTP test",
		GoalPurpose:       "Verify coordinator-only kinds never become pending HTTP escalations while human kinds resolve with revision checks",
		CoordinatorConvID: "conv-coord-http",
	})
	convs := map[string]string{}
	for _, name := range []string{"v1", "v2"} {
		m := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: "conv-coord-http", Name: name,
			Role: swarm.RoleVerifier, Brief: "Voter " + name, StartParked: true,
		})
		convs[name] = m.ConversationID
	}

	// A 0-ballot deadlocked Accord (and any coordinator-only EmitEscalation) must NOT create a pending attention item.
	autoResFalse := false
	tryV(h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-http", GateID: "slate_s1_public",
		Purpose: "Select architecture", Voters: []string{"v1", "v2"}, AutoResolve: &autoResFalse,
		Options: []swarm.AccordOptionSpec{{ID: "opt_a", Title: "Option A"}, {ID: "opt_b", Title: "Option B"}},
	}))(t, "OpenAccord")
	tryV(h.Swarms.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-http", GateID: "slate_s1_public",
	}))(t, "ResolveAccord")
	for _, kind := range []string{swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted, swarm.EscalationKindSpecDefectReported} {
		if err := h.Swarms.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: "coord-" + kind, Kind: kind, Summary: "Coordinator-only " + kind}); err == nil {
			t.Fatalf("expected EmitEscalation(%q) to fail", kind)
		}
	}

	if err := h.Swarms.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		ID: "eff-http-1", Kind: swarm.EscalationKindEffectQuarantined, MemberName: "w1", TaskName: "deploy",
		Summary: "External effect quarantined",
	}); err != nil {
		t.Fatalf("EmitEscalation(effect_quarantined): %v", err)
	}

	cur, ok := h.Swarms.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("swarm not found")
	}
	var humanEvID, revision string
	for _, ev := range cur.Attention {
		if ev.Pending && swarm.IsCoordinatorOnlyAttentionKind(ev.Kind) {
			t.Fatalf("coordinator-only kind %q must never be pending: %+v", ev.Kind, ev)
		}
		if ev.Pending && ev.ID == "eff-http-1" {
			humanEvID, revision = ev.ID, ev.Revision
		}
	}
	if humanEvID == "" {
		t.Fatalf("expected pending eff-http-1 attention event, got %+v", cur.Attention)
	}

	ts := mustLiveServer(t, h.Handler)
	var parsed struct {
		Resolved bool                 `json:"resolved"`
		Swarm    *swarm.SwarmSnapshot `json:"swarm"`
	}
	path := "/api/swarms/" + snap.SwarmID + "/attention/" + humanEvID
	if revision == "" {
		t.Fatal("missing revision")
	}
	for _, invalid := range []string{`{"allow":true}`, `{"allow":true,"expected_revision":"stale","request_id":"a"}`} {
		if code := h.liveJSON(t, ts.URL, http.MethodPost, path, invalid, &parsed); code != http.StatusConflict || parsed.Swarm == nil || parsed.Resolved {
			t.Fatalf("stale decision: code=%d response=%+v", code, parsed)
		}
	}
	body := fmt.Sprintf(`{"allow":true,"answer":"","expected_revision":%q,"request_id":"a"}`, revision)
	for i := 0; i < 2; i++ {
		parsed.Swarm = nil // Pending=false is omitted on resolved records.
		if code := h.liveJSON(t, ts.URL, http.MethodPost, path, body, &parsed); code != http.StatusOK || !parsed.Resolved || parsed.Swarm == nil {
			t.Fatalf("expected 200 resolving eff-http-1: code=%d parsed=%+v", code, parsed)
		}
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, path, strings.Replace(body, "true", "false", 1), &parsed); code != http.StatusConflict {
		t.Fatalf("request ID reuse got %d", code)
	}
	for _, ev := range parsed.Swarm.Attention {
		if ev.ID == humanEvID && ev.Pending {
			t.Fatalf("expected %q to be non-pending after HTTP dismiss", humanEvID)
		}
	}
}

func TestSwarmJS_HidesAutonomousNoticesFromBlockers(t *testing.T) {
	var combined strings.Builder
	for _, mod := range append(appJSFamilyModules("swarm"), "assets/js/01_format.js") {
		raw, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil {
			t.Fatalf("read embedded %s: %v", mod, err)
		}
		combined.Write(raw)
		combined.WriteByte('\n')
	}
	src := combined.String()
	for _, want := range []string{
		"const isPerm = kind === 'pending_permission';",
		"isActionableAttention",
		"isMemberApprovalAttention",
	} {
		if !strings.Contains(src, want) {
			t.Fatalf("expected swarm JS modules to contain %q", want)
		}
	}
	// Deadlocked accords and exhausted rework are handled by the coordinator;
	// the dashboard must not render guidance/dismiss cards for them.
	for _, gone := range []string{
		"function mountEscalationCard(",
		"Rework limit reached",
		"data-attn-guide",
		"Optional guidance for @coordinator",
	} {
		if strings.Contains(src, gone) {
			t.Fatalf("expected swarm JS modules to drop %q", gone)
		}
	}
}

type decisionHost struct {
	attentionStubLS
	denials atomic.Int32
}

func (*decisionHost) GetAllCascadeTrajectoriesFresh(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{"conv-perm": {WaitingSteps: []lsclient.WaitingStep{{
		ConversationID: "conv-perm", TrajectoryID: "trajectory", StepIndex: 3, Kind: "permission",
		PermissionSpec: map[string]any{"action": "publish"},
	}}}}, nil
}

func (host *decisionHost) HandlePermission(_ context.Context, cid, trajectory string, step uint32, allow bool, scope, reason string) error {
	if cid != "conv-perm" || trajectory != "trajectory" || step != 3 || allow || scope != "PERMISSION_SCOPE_ONCE" || reason != "do not publish" {
		return fmt.Errorf("wrong permission binding")
	}
	host.denials.Add(1)
	return nil
}

func TestHandleResolveAttentionDenialAndRevision(t *testing.T) {
	host := &decisionHost{}
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = host })
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Permission", GoalPurpose: "manual denial", CoordinatorConvID: "conv-perm", PermissionPolicy: "strict"})
	ev := swarm.AttentionEvent{ID: "permit", Kind: "pending_permission", ConversationID: "conv-perm", MemberName: swarm.RoleCoordinator, TrajectoryID: "trajectory", StepIndex: 3, Summary: "Publish?", Detail: `{"action":"publish"}`}
	if err := h.Swarms.EmitEscalation(snap.SwarmID, ev); err != nil {
		t.Fatal(err)
	}
	cur, _ := h.Swarms.GetSwarm(snap.SwarmID)
	path := "/api/swarms/" + snap.SwarmID + "/attention/" + ev.ID
	payload := map[string]any{"expected_revision": cur.Attention[0].Revision, "request_id": "one", "answer": "do not publish"}
	if rec := h.doRec(http.MethodPost, path, payload); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing allow returned %d", rec.Code)
	}
	payload["allow"] = false
	for i := 0; i < 2; i++ {
		rec := h.doRec(http.MethodPost, path, payload)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"resolved":true`) {
			t.Fatalf("denial returned %d %s", rec.Code, rec.Body.String())
		}
	}
	payload["allow"] = true
	if rec := h.doRec(http.MethodPost, path, payload); rec.Code != http.StatusConflict {
		t.Fatalf("changed decision returned %d", rec.Code)
	}
	if host.denials.Load() != 1 {
		t.Fatalf("sent %d denials", host.denials.Load())
	}
}
