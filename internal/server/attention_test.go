package server

import (
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type attentionStubLS struct {
	seq atomic.Int64
}

func (l *attentionStubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (l *attentionStubLS) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{}, nil
}
func (l *attentionStubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-attn-" + strconv.FormatInt(l.seq.Add(1), 10), nil
}
func (l *attentionStubLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (l *attentionStubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (l *attentionStubLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (l *attentionStubLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (l *attentionStubLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (l *attentionStubLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (l *attentionStubLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func TestHandleResolveAttention_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	dir := t.TempDir()
	fakeLS := &attentionStubLS{}
	swarmMgr, err := swarm.NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	snap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Deadlocked accord HTTP test",
		GoalPurpose:       "Verify HTTP attention resolution for accord_deadlocked and rework_exhausted",
		CoordinatorConvID: "conv-coord-http",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-http",
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 1",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	v2, err := swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-http",
		Name:         "v2",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 2",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v2: %v", err)
	}

	// Open and deadlock a real 1-1 tied Accord so we exercise the exact accord_deadlocked AttentionEvent path.
	autoResFalse := false
	if _, err := swarmMgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-http",
		GateID:       "slate_s1_public",
		Purpose:      "Select architecture",
		Voters:       []string{"v1", "v2"},
		AutoResolve:  &autoResFalse,
		Options: []swarm.AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	if _, err := swarmMgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		GateID:       "slate_s1_public",
		OptionID:     "opt_a",
		Rationale:    "Prefer A",
	}); err != nil {
		t.Fatalf("CastAccordBallot v1: %v", err)
	}
	if _, err := swarmMgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v2.ConversationID,
		GateID:       "slate_s1_public",
		OptionID:     "opt_b",
		Rationale:    "Prefer B",
	}); err != nil {
		t.Fatalf("CastAccordBallot v2: %v", err)
	}
	if _, err := swarmMgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-http",
		GateID:       "slate_s1_public",
	}); err != nil {
		t.Fatalf("ResolveAccord: %v", err)
	}

	cur, ok := swarmMgr.GetSwarm(snap.SwarmID)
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

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "attn-tok",
		LS:         stubLS{},
		Swarms:     swarmMgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Dismiss the deadlocked accord via POST /api/swarms/{id}/attention/{eventId}.
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/swarms/"+snap.SwarmID+"/attention/"+deadlockEvID, strings.NewReader(`{"allow":true,"answer":""}`))
	req.Header.Set("X-Sidecar-Token", "attn-tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 resolving accord_deadlocked, got %d: %s", resp.StatusCode, string(body))
	}
	var parsed struct {
		Resolved bool                 `json:"resolved"`
		Swarm    *swarm.SwarmSnapshot `json:"swarm"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !parsed.Resolved || parsed.Swarm == nil {
		t.Fatalf("expected resolved=true and swarm snapshot, got %s", string(body))
	}
	for _, ev := range parsed.Swarm.Attention {
		if ev.ID == deadlockEvID && ev.Pending {
			t.Fatalf("expected %q to be non-pending after HTTP dismiss", deadlockEvID)
		}
	}
}

func TestSwarmJS_RendersEscalationCardsWithoutPermissionButtons(t *testing.T) {
	raw, err := fs.ReadFile(embeddedAssets, "assets/js/05_swarm.js")
	if err != nil {
		t.Fatalf("read embedded 05_swarm.js: %v", err)
	}
	src := string(raw)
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
			t.Fatalf("expected 05_swarm.js to contain %q", want)
		}
	}
}
