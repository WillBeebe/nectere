package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestNexWorkerSpawnSchema_StrictModelPin(t *testing.T) {
	t.Parallel()

	var spawnDef *ToolDef
	for _, d := range ToolDefinitions() {
		if d.Name == "nex_worker_spawn" {
			cp := d
			spawnDef = &cp
			break
		}
	}
	if spawnDef == nil {
		t.Fatal("nex_worker_spawn tool definition not found")
	}
	topProps, ok := spawnDef.InputSchema["properties"].(map[string]any)
	if !ok {
		t.Fatal("nex_worker_spawn InputSchema missing properties map")
	}

	checkBoolProp := func(label string, props map[string]any, key string) string {
		t.Helper()
		raw, ok := props[key].(map[string]any)
		if !ok {
			t.Fatalf("%s missing %s property", label, key)
		}
		if raw["type"] != "boolean" {
			t.Fatalf("%s.%s type = %v, want boolean", label, key, raw["type"])
		}
		desc, _ := raw["description"].(string)
		return desc
	}

	topStrictDesc := checkBoolProp("nex_worker_spawn", topProps, "strict_model_pin")
	if !strings.Contains(topStrictDesc, "allow_spillover") {
		t.Fatalf("top strict_model_pin description should mention allow_spillover conflict, got %q", topStrictDesc)
	}
	topAllowDesc := checkBoolProp("nex_worker_spawn", topProps, "allow_spillover")
	if !strings.Contains(topAllowDesc, "strict_model_pin") {
		t.Fatalf("top allow_spillover description should mention strict_model_pin, got %q", topAllowDesc)
	}
	modelProp := topProps["model"].(map[string]any)
	modelDesc, _ := modelProp["description"].(string)
	if !strings.Contains(modelDesc, "soft") || !strings.Contains(modelDesc, "strict_model_pin") {
		t.Fatalf("model description should describe soft worker hint and strict_model_pin, got %q", modelDesc)
	}

	poolsProp := topProps["pools"].(map[string]any)
	poolsDesc, _ := poolsProp["description"].(string)
	if !strings.Contains(poolsDesc, "strict_model_pin") {
		t.Fatalf("pools description should list strict_model_pin, got %q", poolsDesc)
	}

	for _, container := range []string{"members", "pools"} {
		arr := topProps[container].(map[string]any)
		items := ResolveSchemaNode(spawnDef.InputSchema, arr["items"].(map[string]any))
		itemProps := items["properties"].(map[string]any)
		checkBoolProp("nex_worker_spawn."+container+"[]", itemProps, "strict_model_pin")
		checkBoolProp("nex_worker_spawn."+container+"[]", itemProps, "allow_spillover")
	}
}

func TestDispatchWorkerSpawn_ModelPinPolicy(t *testing.T) {
	ls := &tkMCPStubLS{
		models: []lsclient.ModelInfo{
			{ModelEnum: "MODEL_PRO_NEXT", Label: "pro-next", QuotaKnown: true, QuotaPct: 90},
			{ModelEnum: "MODEL_OPUS_HIGH", Label: "opus-high", QuotaKnown: true, QuotaPct: 90},
		},
	}
	h := newMCPTestHarnessWithLS(t, ls, false)
	coordConv := "conv-coord-pin-mcp"
	sid := h.init(t, coordConv, "Pin Policy MCP", "Verify strict_model_pin and allow_spillover across spawn paths", nil).SwarmID

	assertMemberPin := func(name string, wantAllowSpillover, wantExplicitPin bool) {
		t.Helper()
		snap, ok := h.Mgr.GetSwarm(sid)
		if !ok {
			t.Fatalf("swarm %s not found", sid)
		}
		mem := snap.Members[name]
		if mem == nil {
			t.Fatalf("member %q not found in swarm", name)
		}
		if mem.AllowSpillover != wantAllowSpillover {
			t.Errorf("%s.AllowSpillover = %v, want %v", name, mem.AllowSpillover, wantAllowSpillover)
		}
		if mem.ExplicitModelPin != wantExplicitPin {
			t.Errorf("%s.ExplicitModelPin = %v, want %v", name, mem.ExplicitModelPin, wantExplicitPin)
		}
	}

	// 1. Single spawn path: soft worker, strict_model_pin, explicit allow_spillover:false, verifier, auto.
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-soft", "role": "worker", "model": "pro-next",
		"start_parked": true, "brief": "soft worker",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-strict", "role": "worker", "model": "pro-next",
		"strict_model_pin": true, "start_parked": true, "brief": "strict worker",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-optout", "role": "worker", "model": "pro-next",
		"allow_spillover": false, "start_parked": true, "brief": "explicit false opt-out",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-ver", "role": "verifier", "model": "opus-high",
		"start_parked": true, "brief": "verifier hard pin",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-auto", "role": "worker", "model": "auto",
		"strict_model_pin": true, "start_parked": true, "brief": "auto unaffected",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "s-auto-optout", "role": "worker", "model": "auto:complex",
		"allow_spillover": false, "start_parked": true, "brief": "auto:tier unaffected",
	})

	assertMemberPin("s-soft", true, true)
	assertMemberPin("s-strict", false, true)
	assertMemberPin("s-optout", false, true)
	assertMemberPin("s-ver", false, true)
	assertMemberPin("s-auto", false, false)
	assertMemberPin("s-auto-optout", false, false)

	// 2. n-batch path (both standard and scoped_paths expansion).
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "nb-soft", "n": 2, "role": "worker", "model": "pro-next",
		"start_parked": true, "brief": "batch soft",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "nb-strict", "n": 2, "role": "worker", "model": "pro-next",
		"strict_model_pin": true, "start_parked": true, "brief": "batch strict",
	})
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "nb-optout", "n": 2, "role": "worker", "model": "pro-next",
		"allow_spillover": false, "scoped_paths": []string{"internal/mcp"},
		"start_parked": true, "brief": "scoped batch opt-out",
	})
	assertMemberPin("nb-soft-1", true, true)
	assertMemberPin("nb-soft-2", true, true)
	assertMemberPin("nb-strict-1", false, true)
	assertMemberPin("nb-strict-2", false, true)
	assertMemberPin("nb-optout-1", false, true)
	assertMemberPin("nb-optout-2", false, true)

	// 3. members[] path: top-level inheritance + bidirectional item overrides.
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"strict_model_pin": true,
		"members": []map[string]any{
			{"name": "m-inh-strict", "role": "worker", "model": "pro-next", "start_parked": true, "brief": "inherits strict"},
			{"name": "m-ovr-soft", "role": "worker", "model": "pro-next", "strict_model_pin": false, "start_parked": true, "brief": "overrides strict to soft"},
			{"name": "m-auto", "role": "worker", "model": "auto", "start_parked": true, "brief": "auto unaffected"},
		},
	})
	assertMemberPin("m-inh-strict", false, true)
	assertMemberPin("m-ovr-soft", true, true)
	assertMemberPin("m-auto", false, false)

	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":        sid,
		"allow_spillover": false,
		"members": []map[string]any{
			{"name": "m-inh-optout", "role": "worker", "model": "pro-next", "start_parked": true, "brief": "inherits explicit false"},
			{"name": "m-ovr-spill", "role": "worker", "model": "pro-next", "allow_spillover": true, "start_parked": true, "brief": "overrides false with true"},
		},
	})
	assertMemberPin("m-inh-optout", false, true)
	assertMemberPin("m-ovr-spill", true, true)

	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":        sid,
		"allow_spillover": true,
		"members": []map[string]any{
			{"name": "m-ovr-strict", "role": "worker", "model": "pro-next", "allow_spillover": false, "start_parked": true, "brief": "item false overrides top true"},
		},
	})
	assertMemberPin("m-ovr-strict", false, true)

	// 4. pools[] path: top-level inheritance + bidirectional item overrides + verifier.
	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"strict_model_pin": true,
		"pools": []map[string]any{
			{"name": "p-inh", "n": 2, "role": "worker", "model": "pro-next", "start_parked": true, "brief": "pool inherits strict"},
			{"name": "p-ovr", "n": 1, "role": "worker", "model": "pro-next", "strict_model_pin": false, "start_parked": true, "brief": "pool overrides strict"},
			{"name": "p-ver", "n": 1, "role": "verifier", "model": "opus-high", "strict_model_pin": false, "start_parked": true, "brief": "verifier stays hard"},
		},
	})
	assertMemberPin("p-inh-1", false, true)
	assertMemberPin("p-inh-2", false, true)
	assertMemberPin("p-ovr", true, true)
	assertMemberPin("p-ver", false, true)

	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":        sid,
		"allow_spillover": true,
		"pools": []map[string]any{
			{"name": "p-item-false", "n": 1, "role": "worker", "model": "pro-next", "allow_spillover": false, "start_parked": true, "brief": "pool false overrides top true"},
		},
	})
	assertMemberPin("p-item-false", false, true)

	// 5. Conflict rejection before any member is enrolled across all paths.
	conflictCases := []struct {
		name      string
		args      map[string]any
		unbornMem string
	}{
		{
			name: "single",
			args: map[string]any{
				"swarm_id": sid, "name": "c-single", "role": "worker", "model": "pro-next",
				"strict_model_pin": true, "allow_spillover": true, "start_parked": true, "brief": "conflict",
			},
			unbornMem: "c-single",
		},
		{
			name: "n-batch",
			args: map[string]any{
				"swarm_id": sid, "name": "c-batch", "n": 2, "role": "worker", "model": "pro-next",
				"strict_model_pin": true, "allow_spillover": true, "start_parked": true, "brief": "conflict",
			},
			unbornMem: "c-batch-1",
		},
		{
			name: "members-inherited-conflict",
			args: map[string]any{
				"swarm_id":         sid,
				"strict_model_pin": true,
				"members": []map[string]any{
					{"name": "c-mem-ok", "role": "worker", "model": "pro-next", "start_parked": true, "brief": "valid first"},
					{"name": "c-mem-bad", "role": "worker", "model": "pro-next", "allow_spillover": true, "start_parked": true, "brief": "conflict second"},
				},
			},
			unbornMem: "c-mem-ok",
		},
		{
			name: "pools-inherited-conflict",
			args: map[string]any{
				"swarm_id":        sid,
				"allow_spillover": true,
				"pools": []map[string]any{
					{"name": "c-pool-ok", "n": 1, "role": "worker", "model": "pro-next", "allow_spillover": false, "start_parked": true, "brief": "valid first"},
					{"name": "c-pool-bad", "n": 1, "role": "worker", "model": "pro-next", "strict_model_pin": true, "start_parked": true, "brief": "conflict second"},
				},
			},
			unbornMem: "c-pool-ok",
		},
	}

	for _, tc := range conflictCases {
		h.assertErr(t, coordConv, "nex_worker_spawn", tc.args, "mutually exclusive")
		snap, _ := h.Mgr.GetSwarm(sid)
		if snap.Members[tc.unbornMem] != nil {
			t.Fatalf("%s: conflict must reject before enrolling %q", tc.name, tc.unbornMem)
		}
	}
}
