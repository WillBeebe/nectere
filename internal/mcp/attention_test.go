package mcp

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type mcpAttnStubLS struct {
	seq atomic.Int64
}

func (l *mcpAttnStubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (l *mcpAttnStubLS) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{}, nil
}
func (l *mcpAttnStubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-mcp-attn-" + strconv.FormatInt(l.seq.Add(1), 10), nil
}
func (l *mcpAttnStubLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (l *mcpAttnStubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (l *mcpAttnStubLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (l *mcpAttnStubLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (l *mcpAttnStubLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (l *mcpAttnStubLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (l *mcpAttnStubLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func TestMCP_DismissAttentionAndStatusListing(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(&mcpAttnStubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "mcp-attn-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	initRes := call("conv-coord-mcp", "nex_swarm_init", map[string]any{
		"title":        "MCP Attention Test",
		"goal_purpose": "Verify dismiss_attention and pending attention status output",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	snap := initRes.StructuredContent.(*swarm.SwarmSnapshot)

	v1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-mcp",
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 1",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	v2, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-mcp",
		Name:         "v2",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 2",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v2: %v", err)
	}

	// Open and deadlock a real 1-1 tied Accord to produce an accord_deadlocked attention event.
	if res := call("conv-coord-mcp", "nex_accord_open", map[string]any{
		"swarm_id":     snap.SwarmID,
		"gate_id":      "slate_s1_public",
		"purpose":      "Pick option",
		"voters":       []string{"v1", "v2"},
		"auto_resolve": false,
		"options": []map[string]any{
			{"id": "opt_a", "title": "Option A"},
			{"id": "opt_b", "title": "Option B"},
		},
	}); res.IsError {
		t.Fatalf("nex_accord_open failed: %+v", res)
	}
	if res := call(v1.ConversationID, "nex_accord_vote", map[string]any{
		"swarm_id":  snap.SwarmID,
		"gate_id":   "slate_s1_public",
		"option_id": "opt_a",
		"rationale": "Vote A",
	}); res.IsError {
		t.Fatalf("nex_accord_vote v1 failed: %+v", res)
	}
	if res := call(v2.ConversationID, "nex_accord_vote", map[string]any{
		"swarm_id":  snap.SwarmID,
		"gate_id":   "slate_s1_public",
		"option_id": "opt_b",
		"rationale": "Vote B",
	}); res.IsError {
		t.Fatalf("nex_accord_vote v2 failed: %+v", res)
	}
	if res := call("conv-coord-mcp", "nex_accord_resolve", map[string]any{
		"swarm_id": snap.SwarmID,
		"gate_id":  "slate_s1_public",
	}); res.IsError {
		t.Fatalf("nex_accord_resolve failed: %+v", res)
	}

	// nex_swarm_status must list the pending attention event ID.
	statusRes := call("conv-coord-mcp", "nex_swarm_status", map[string]any{
		"swarm_id": snap.SwarmID,
	})
	if statusRes.IsError {
		t.Fatalf("nex_swarm_status failed: %+v", statusRes)
	}
	statusText := statusRes.Content[0].Text
	if !strings.Contains(statusText, "### Pending Attention") || !strings.Contains(statusText, "accord-deadlock-slate_s1_public-") {
		t.Fatalf("expected Pending Attention section with deadlock event ID in status output, got:\n%s", statusText)
	}

	cur, _ := mgr.GetSwarm(snap.SwarmID)
	var evID string
	for _, ev := range cur.Attention {
		if ev.Pending && ev.Kind == "accord_deadlocked" {
			evID = ev.ID
			break
		}
	}
	if evID == "" {
		t.Fatalf("missing pending accord_deadlocked event")
	}

	// Coordinator dismisses superseded deadlocked accord via nex_worker_manage.
	dismissRes := call("conv-coord-mcp", "nex_worker_manage", map[string]any{
		"swarm_id": snap.SwarmID,
		"action":   "dismiss_attention",
		"event_id": evID,
		"reason":   "Superseded by slate_s2_sealed",
	})
	if dismissRes.IsError {
		t.Fatalf("dismiss_attention failed: %+v", dismissRes)
	}
	if !strings.Contains(dismissRes.Content[0].Text, evID) {
		t.Fatalf("unexpected dismiss_attention text: %s", dismissRes.Content[0].Text)
	}

	// Status should no longer show Pending Attention.
	statusAfter := call("conv-coord-mcp", "nex_swarm_status", map[string]any{
		"swarm_id": snap.SwarmID,
	})
	if strings.Contains(statusAfter.Content[0].Text, "### Pending Attention") {
		t.Fatalf("expected Pending Attention section cleared after dismissal, got:\n%s", statusAfter.Content[0].Text)
	}
}
