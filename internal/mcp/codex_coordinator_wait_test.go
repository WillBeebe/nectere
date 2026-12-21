package mcp

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type waitTestHost struct {
	*tkMCPStubLS
	name string
}

func (h *waitTestHost) DriverMeta() harness.Meta { return harness.Meta{Name: h.name} }

func TestCodexCoordinatorWait(t *testing.T) {
	h := newMCPTestHarness(t)
	h.Exec.LS = &waitTestHost{tkMCPStubLS: &tkMCPStubLS{}, name: harness.HostCodex}
	const coord = "conv-codex-coordinator"
	sid, members := h.initWithMembers(t, coord, "Explore", "Report the findings in this chat",
		map[string]any{"auto_settle": false},
		[]map[string]any{{"name": "explorer", "role": "worker", "brief": "Explore"}})
	for _, scope := range []string{sid, "", "all"} {
		response := h.mustText(t, coord, "nex_wait", map[string]any{"swarm_id": scope},
			sid, "after_seq", "wait_seconds=20", "reply here")
		data := response.StructuredContent.(map[string]any)
		snapshot, _ := h.Mgr.GetSwarm(sid)
		if data["parked"] != false || data["swarm_id"] != sid || data["board_seq"] != snapshot.BoardSeq || snapshot.Members[swarm.RoleCoordinator].WaitingExplicit {
			t.Fatalf("scope %q: unexpected coordinator wait: %+v", scope, data)
		}
	}
	h.assertErr(t, coord, "nex_wait", map[string]any{"wake_mode": "invalid"}, "invalid wake_mode")

	worker := members["explorer"]
	if data := h.sc(t, worker, "nex_wait", map[string]any{"swarm_id": sid}); data["parked"] != true {
		t.Fatalf("worker should continue to park: %+v", data)
	}
	h.mustCall(t, worker, "nex_board_post", map[string]any{"swarm_id": sid, "text": "@coordinator findings ready"})
	data := h.sc(t, coord, "nex_wait", map[string]any{"swarm_id": sid})
	if data["has_blocking"] != true || data["parked"] != false {
		t.Fatalf("coordinator should see pending work in its chat: %+v", data)
	}
}

func TestCodexCoordinatorWaitAfterPriorPark(t *testing.T) {
	h := newMCPTestHarness(t)
	host := &waitTestHost{tkMCPStubLS: &tkMCPStubLS{}, name: harness.HostAntigravity}
	h.Exec.LS = host
	const coord = "conv-resuming-coordinator"
	sid := h.init(t, coord, "Explore", "Report the findings", map[string]any{"auto_settle": false}).SwarmID
	if data := h.sc(t, coord, "nex_wait", map[string]any{"swarm_id": sid}); data["parked"] != true {
		t.Fatalf("Antigravity coordinator should park: %+v", data)
	}
	host.name = harness.HostCodex
	data := h.sc(t, coord, "nex_wait", map[string]any{"swarm_id": sid})
	snapshot, _ := h.Mgr.GetSwarm(sid)
	if data["parked"] != false || snapshot.Members[swarm.RoleCoordinator].WaitingExplicit {
		t.Fatalf("resumed Codex coordinator is still parked: %+v", data)
	}
}

func TestCodexChildCoordinatorWait(t *testing.T) {
	h := newMCPTestHarness(t)
	h.Exec.LS = &waitTestHost{tkMCPStubLS: &tkMCPStubLS{}, name: harness.HostCodex}
	const coord = "conv-root-chat"
	root, members := h.initWithMembers(t, coord, "Parent", "Delegate a task",
		map[string]any{"recursion_policy": map[string]any{"max_depth": 2, "max_children_per_node": 1}},
		[]map[string]any{{"name": "lead", "role": "worker", "brief": "Delegate"}})
	lead := members["lead"]
	h.mustCall(t, coord, "nex_task_create", map[string]any{"swarm_id": root, "name": "delegated", "purpose": "Read source", "read_only": true})
	h.mustCall(t, lead, "nex_task_claim", map[string]any{"swarm_id": root, "task_name": "delegated"})
	child := h.init(t, lead, "Child", "Analyze files", map[string]any{"parent_swarm_id": root, "parent_task_name": "delegated", "auto_settle": false}).SwarmID
	for _, scope := range []string{child, "all"} {
		data := h.sc(t, lead, "nex_wait", map[string]any{"swarm_id": scope})
		if data["parked"] != true {
			t.Fatalf("nested coordinator with scope %q should park: %+v", scope, data)
		}
	}
}
