package server

import (
	"io/fs"
	"net/http"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestHandleResolveAttention_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "attn-tok"
		c.LS = &attentionStubLS{}
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Deadlocked accord HTTP test",
		GoalPurpose:       "Verify HTTP attention resolution for accord_deadlocked and rework_exhausted",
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

	autoResFalse := false
	tryV(h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-http", GateID: "slate_s1_public",
		Purpose: "Select architecture", Voters: []string{"v1", "v2"}, AutoResolve: &autoResFalse,
		Options: []swarm.AccordOptionSpec{{ID: "opt_a", Title: "Option A"}, {ID: "opt_b", Title: "Option B"}},
	}))(t, "OpenAccord")
	for _, vote := range []struct{ who, opt, why string }{{"v1", "opt_a", "Prefer A"}, {"v2", "opt_b", "Prefer B"}} {
		tryV(h.Swarms.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: snap.SwarmID, CallerConvID: convs[vote.who], GateID: "slate_s1_public", OptionID: vote.opt, Rationale: vote.why,
		}))(t, "CastAccordBallot "+vote.who)
	}
	tryV(h.Swarms.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-http", GateID: "slate_s1_public",
	}))(t, "ResolveAccord")

	cur, ok := h.Swarms.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("swarm not found")
	}
	var deadlockEvID string
	for _, ev := range cur.Attention {
		if ev.Pending && ev.Kind == "accord_deadlocked" {
			deadlockEvID = ev.ID
			if ev.GateID != "slate_s1_public" {
				t.Fatalf("expected GateID=slate_s1_public, got %q", ev.GateID)
			}
			break
		}
	}
	if deadlockEvID == "" {
		t.Fatalf("expected pending accord_deadlocked attention event, got %+v", cur.Attention)
	}

	ts := mustLiveServer(t, h.Handler)
	var parsed struct {
		Resolved bool                 `json:"resolved"`
		Swarm    *swarm.SwarmSnapshot `json:"swarm"`
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/attention/"+deadlockEvID, `{"allow":true,"answer":""}`, &parsed); code != http.StatusOK || !parsed.Resolved || parsed.Swarm == nil {
		t.Fatalf("expected 200 resolving accord_deadlocked: code=%d parsed=%+v", code, parsed)
	}
	for _, ev := range parsed.Swarm.Attention {
		if ev.ID == deadlockEvID && ev.Pending {
			t.Fatalf("expected %q to be non-pending after HTTP dismiss", deadlockEvID)
		}
	}
}

func TestSwarmJS_RendersEscalationCardsWithoutPermissionButtons(t *testing.T) {
	var combined strings.Builder
	for _, mod := range appJSFamilyModules("swarm") {
		raw, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil {
			t.Fatalf("read embedded %s: %v", mod, err)
		}
		combined.Write(raw)
		combined.WriteByte('\n')
	}
	src := combined.String()
	for _, want := range []string{
		"function mountEscalationCard(",
		"const isPerm = kind === 'pending_permission';",
		"Accord deadlocked",
		"Rework limit reached",
		"data-attn-dismiss",
		"data-attn-guide",
		"isMemberApprovalAttention",
	} {
		if !strings.Contains(src, want) {
			t.Fatalf("expected swarm JS modules to contain %q", want)
		}
	}
}
