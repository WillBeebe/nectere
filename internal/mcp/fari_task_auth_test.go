package mcp

import (
	"context"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type scopedTaskTestBridge struct {
	swarm.RemoteControlBridge
	calls int
}

func (b *scopedTaskTestBridge) TaskFari(ctx context.Context, sid, caller string, req swarm.FariRequest) (*swarm.FariResponse, bool, error) {
	b.calls++
	if caller != "task-cascade" || sid != "assigned" || swarm.FariTaskDispatchID(ctx) != "operation" || req.Action != "inbox" {
		return nil, false, nil
	}
	return &swarm.FariResponse{}, true, nil
}

func TestFariTaskHostHookScope(t *testing.T) {
	h := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) { e.HMACKey = "test-host-key-123456789012345678901" })
	iss, err := execauth.NewIssuer(h.HMACKey)
	if err != nil {
		t.Fatal(err)
	}
	h.Mgr.SetExecAuthIssuer(iss)
	bridge := &scopedTaskTestBridge{}
	h.Mgr.SetRemoteControlBridge(bridge)
	g, err := h.Mgr.NewFariTaskGrant(t.Context(), "assigned", "worker", "operation")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	g.Bind("task-cascade")
	args := map[string]any{"swarm_id": "assigned", "action": "inbox"}
	h.Exec.Host = "codex"
	if res := h.call("task-cascade", "nex_fari", args); !res.IsError || bridge.calls != 0 {
		t.Fatal("ordinary signed caller resolved a task by cascade ID")
	}
	h.Exec.Host = "antigravity"
	if res := h.callWithKey(h.Token, "task-cascade", "nex_fari", args); !res.IsError || bridge.calls != 0 {
		t.Fatal("bearer-signed fallback resolved a task")
	}
	h.mustCall(t, "task-cascade", "nex_fari", args)
	if res := h.call("task-cascade", "nex_workspace", nil); !res.IsError || bridge.calls != 1 {
		t.Fatal("native scope allowed another tool")
	}
	other, err := h.Mgr.NewFariTaskGrant(t.Context(), "assigned", "worker", "another-operation")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	other.Bind("task-cascade")
	if res := h.call("task-cascade", "nex_fari", args); !res.IsError || bridge.calls != 1 {
		t.Fatal("ambiguous native identity reached task route")
	}
}
