package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// The list and get actions of nex_inbox are open to several callers that must
// not learn about invitations, so each one is tried here.
func TestPostaInboxViewIsRefusedByDefault(t *testing.T) {
	const hmacKey = "mcp-inbox-hmac-key-32-bytes-min!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatal(err)
	}
	h := newMCPTestHarnessWithLS(t, &tkMCPStubLS{}, false, func(e *Executor, m *swarm.Manager) {
		e.HMACKey, e.ExecAuth = hmacKey, iss
		m.SetExecAuthIssuer(iss)
	})
	ctx := context.Background()
	snap, err := h.Mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "S", GoalPurpose: "G", CoordinatorConvID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: "coord", Name: "w", Role: swarm.RoleWorker, Model: "auto", Transport: swarm.TransportLocal, Brief: "w", StartParked: true}); err != nil {
		t.Fatal(err)
	}
	cur, _ := h.Mgr.GetSwarm(snap.SwarmID)
	w := cur.Members["w"]
	tok, _, err := iss.Mint(execauth.MintRequest{SwarmID: snap.SwarmID, MemberName: w.Name, Role: w.Role, PublicID: w.PublicID, ConversationID: w.ConversationID, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	signed := func(conv, action string) map[string]any {
		return map[string]any{
			"action": action, "view": "invitations", activeconv.CallerConvField: conv, activeconv.CallerStepField: 1,
			activeconv.CallerSigField: activeconv.SignCaller(hmacKey, conv, 1, "nex_inbox"),
		}
	}

	if res := h.Exec.Execute(ctx, "nex_inbox", signed("coord", "list")); !res.IsError {
		t.Fatalf("no provider, but got %+v", res)
	}

	var asked []string
	h.Exec.SetPostaInboxProvider(func(_ context.Context, conv string) (PostaInboxView, error) {
		asked = append(asked, conv)
		if conv != "coord" {
			return PostaInboxView{}, ErrPostaInboxNotDelegated
		}
		return PostaInboxView{Scope: "counts", Pending: 2, Counts: map[string]int{"received": 2}}, nil
	})
	defer h.Exec.SetPostaInboxProvider(nil)

	res := h.Exec.Execute(ctx, "nex_inbox", signed("coord", "list"))
	raw, _ := json.Marshal(res)
	if res.IsError || !strings.Contains(string(raw), `"pending":2`) || strings.Contains(string(raw), "questions") {
		t.Fatalf("delegated view = %s", raw)
	}
	if res := h.Exec.Execute(ctx, "nex_inbox", signed("someone-else", "list")); !res.IsError {
		t.Fatalf("undelegated conversation got %+v", res)
	}
	asked = nil

	for name, c := range map[string]struct {
		ctx  context.Context
		args map[string]any
	}{
		// Remote operator reads arrive this way too, with caller fields removed.
		"unverified":          {ctx, map[string]any{"action": "list", "view": "invitations"}},
		"unverified, capital": {ctx, map[string]any{"action": "list", "view": " Invitations "}},
		"unsigned claim":      {ctx, map[string]any{"action": "list", "view": "invitations", activeconv.CallerConvField: "coord"}},
		"claimed argument":    {ctx, map[string]any{"action": "list", "view": "invitations", "caller_conv_id": "coord"}},
		"exec token":          {ctx, map[string]any{"action": "list", "view": "invitations", activeconv.CallerExecTokenField: tok}},
		"relay user":          {ctx, signed(activeconv.RelayConvIDPrefix+"user:abc", "list")},
		"comlink peer":        {ctx, signed("comlink:peer", "list")},
		"bridge session":      {WithBridgeSession(WithSidecarTokenAuth(ctx), "coord"), map[string]any{"action": "list", "view": "invitations"}},
		"get":                 {ctx, signed("coord", "get")},
		"answer":              {ctx, signed("coord", "answer")},
		"open":                {ctx, signed("coord", "open")},
		"decide":              {ctx, signed("coord", "decide")},
	} {
		if res := h.Exec.Execute(c.ctx, "nex_inbox", c.args); !res.IsError {
			t.Errorf("%s: got %+v", name, res)
		}
	}
	if len(asked) != 0 {
		t.Errorf("refused callers reached the provider: %v", asked)
	}

	// The question view keeps its behaviour, with or without view=questions.
	for _, args := range []map[string]any{{"action": "list"}, {"action": "list", "view": "questions"}} {
		res := h.Exec.Execute(ctx, "nex_inbox", args)
		raw, _ := json.Marshal(res)
		if res.IsError || !strings.Contains(string(raw), `"questions"`) {
			t.Errorf("questions = %s", raw)
		}
	}
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{"action": "list", "view": "all"}); !res.IsError {
		t.Error("unknown view accepted")
	}
}
