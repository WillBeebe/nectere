package mcp

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDeliveryTargetsInitAndScope(t *testing.T) {
	h := newMCPTestHarness(t)
	const coord = "c"
	rows := []map[string]any{{"namespace": "git_push", "target": "private/branch", "required": false}}
	s := h.init(t, coord, "Ship", "Publish changes", map[string]any{"delivery_targets": rows})
	if len(s.DeliveryTargets) != 1 || s.DeliveryTargets[0].Required || len(s.DeliveryTargets[0].TargetSHA256) != 64 {
		t.Fatalf("incorrect declaration %+v", s.DeliveryTargets)
	}
	if raw, _ := json.Marshal(s); strings.Contains(string(raw), "private/branch") {
		t.Fatal("target in snapshot")
	}
	base := map[string]any{"goal_purpose": "Publish changes", "delivery_targets": rows}
	h.assertErr(t, "other", "nex_swarm_init", mergeArgs(base, map[string]any{"host_peer": "private"}), "local root coordinator")
	h.assertErr(t, "other", "nex_swarm_init", mergeArgs(base, map[string]any{"parent_swarm_id": s.SwarmID}), "root coordinator")
	rows[0]["expected_sha"] = "wrong"
	h.assertErr(t, "other", "nex_swarm_init", base, "delivery_targets")
	delete(rows[0], "expected_sha")
	for _, missing := range []any{"", nil} {
		rows[0]["expected_input_sha256"] = missing
		h.assertErr(t, "other", "nex_swarm_init", base, "expected_input_sha256")
	}
}
