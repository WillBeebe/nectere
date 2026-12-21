package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type meshLabelsStubFed struct {
	status swarm.FederationStatusSnapshot
	peers  []swarm.FederationPeerInfo
}

func (s *meshLabelsStubFed) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (s *meshLabelsStubFed) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (s *meshLabelsStubFed) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (s *meshLabelsStubFed) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (s *meshLabelsStubFed) FederationStatus() swarm.FederationStatusSnapshot {
	return s.status
}
func (s *meshLabelsStubFed) ListFederationPeersForSwarm(_ context.Context, _ swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return s.peers, nil
}

func TestFederationPeers_FreeSlotLabels(t *testing.T) {
	h := newMCPTestHarness(t)
	h.Mgr.SetMaxLocalActiveForTests(16)
	coord := "conv-coord-local-slots"
	sw := h.init(t, coord, "Local Slots Swarm", "Verify remote_free and free_slots telemetry labels", nil)
	sid := sw.SwarmID

	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid, "name": "t_local_slot", "purpose": "Occupy one local slot", "description": "test localActive occupancy",
	})
	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "w-loc", "role": "worker", "model": "flash", "brief": "Run t_local_slot",
		"task_name": "t_local_slot", "transport": "local",
	})

	h.Mgr.SetFederationDispatcher(&meshLabelsStubFed{
		status: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "peer0001self000011112222",
			HostLabel:          "node-ver",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           128,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber: "peer0001heavy10011112222", PeerShortID: "peer0001heavy100",
				HostLabel: "node-heavy-1", State: "online", Online: true, Eligible: true,
				Score: 1012, FreeSlots: 37, MaxLocalWorkers: 64, ActiveWorkers: 27, RoleHint: "worker", RTTMs: 97,
			},
			{
				PeerNumber: "peer0001hub0000011112222", PeerShortID: "peer0001hub00000",
				HostLabel: "node-hub", State: "online", Online: true, Eligible: true,
				Score: 1068, FreeSlots: 64, MaxLocalWorkers: 64, ActiveWorkers: 0, RoleHint: "general", RTTMs: 72,
			},
		},
	})

	res := h.mustCall(t, coord, "nex_federation_peers", map[string]any{"swarm_id": sid})
	txt := firstTextBlock(res.Content)
	for _, want := range []string{
		"2/2 eligible (2 total)",
		"remote_free=101/128",
		"score=1012 free_slots=37/64 role=worker",
		"score=1068 free_slots=64/64 role=general",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("nex_federation_peers text missing %q:\n%s", want, txt)
		}
	}
	snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok {
		t.Fatalf("StructuredContent = %T, want swarm.FederationPeersSnapshot", res.StructuredContent)
	}
	if _, localMax, _ := localSlotTelemetryFromSnapshot(snap); localMax > 0 {
		if !strings.Contains(txt, "local_free=15/16 (1 busy)") {
			t.Fatalf("expected local_free=15/16 (1 busy) when LocalMaxWorkers is populated:\n%s", txt)
		}
	}
}

func TestMeshCard_FreeBusyLocalAndRpcMaxLabels_JSRuntime(t *testing.T) {
	meshRes, err := ReadMCPAppResource(MCPAppMeshCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(mesh-card): %v", err)
	}
	mStart := strings.LastIndex(meshRes.Text, "<script>")
	mEnd := strings.LastIndex(meshRes.Text, "</script>")
	if mStart < 0 || mEnd <= mStart {
		t.Fatalf("mesh-card missing <script> block")
	}
	meshJS := meshRes.Text[mStart+len("<script>") : mEnd]

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => {
  const ls = {};
  return {
    id, value: "auto_resource", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
    setAttribute: () => {}, getAttribute: () => null,
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }),
  };
};
const elMap = {
  content: mkEl("content"),
  "mesh-policy-select": mkEl("mesh-policy-select"),
  "mesh-policy-pill": mkEl("mesh-policy-pill"),
  app: mkEl("app"),
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+meshJS+`

// 1. All remote peers idle + local self heavily utilized (15/16 busy -> 1/16 free, warn tone)
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        configured: true, count: 2, eligible_count: 2, max_calls: 128,
        host_label: "node-ver", self_number: "peer0001plybatpf00002s9s",
        local_active_workers: 15, local_max_workers: 16, local_free_slots: 1,
        peers: [
          { peer_number: "peer0001ljska68k00001111", host_label: "node-hub", online: true, state: "online", eligible: true, free_slots: 64, max_local_workers: 64 },
          { peer_number: "peer0001tmkrwh0g00001111", host_label: "node-heavy-1", online: true, state: "online", eligible: true, free_slots: 64, max_local_workers: 64 }
        ]
      }
    }
  }
});
let html = elMap.content.innerHTML;
assert(html.includes("128/128</strong> remote free"), "idle header shows 128/128 remote free: " + html);
assert(!html.includes("128/128</strong> slots"), "no ambiguous bare slots label in header");
assert(html.includes("64/64 free"), "idle peer row shows 64/64 free");
assert(!html.includes("64/64 slots"), "no ambiguous bare 64/64 slots label in peer row");
assert(html.includes("local <strong>1/16</strong> free (15 busy)"), "header displays local self slot occupancy");
assert(html.includes('class="m-warn"'), "local occupancy >=75% highlights with warn class");
assert(html.includes("rpc_max:128"), "max_calls labeled clearly as rpc_max:128");

// 2. Remote peer actively executing 27 tasks (37/64 free · 27 busy)
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        configured: true, count: 2, eligible_count: 2, max_calls: 128,
        host_label: "node-ver",
        local_active_workers: 1, local_max_workers: 16, local_free_slots: 15,
        peers: [
          { peer_number: "peer0001ljska68k00001111", host_label: "node-hub", online: true, state: "online", eligible: true, free_slots: 64, max_local_workers: 64 },
          { peer_number: "peer0001tmkrwh0g00001111", host_label: "node-heavy-1", online: true, state: "online", eligible: true, free_slots: 37, max_local_workers: 64 }
        ]
      }
    }
  }
});
html = elMap.content.innerHTML;
assert(html.includes("101/128</strong> remote free (27 busy)"), "busy header shows 101/128 remote free (27 busy): " + html);
assert(html.includes("37/64 free · 27 busy"), "busy peer row shows 37/64 free · 27 busy: " + html);
assert(html.includes("local <strong>15/16</strong> free (1 busy)"), "healthy local slot occupancy rendered");
`)
}
