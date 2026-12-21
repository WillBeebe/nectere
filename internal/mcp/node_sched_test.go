package mcp_test

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type failClosedNodeStub struct {
	*modeaPeerDirectoryStub
	failErr string
}

func (s *failClosedNodeStub) SelectHostForTaskProfile(req swarm.RemoteHostProfileRequest) swarm.RemoteHostProfileSelection {
	if s.failErr != "" {
		s.mu.Lock()
		s.profileReqs = append(s.profileReqs, req)
		s.mu.Unlock()
		return swarm.RemoteHostProfileSelection{
			Reason:          "node_selector_mismatch",
			FailClosedError: s.failErr,
		}
	}
	return s.modeaPeerDirectoryStub.SelectHostForTaskProfile(req)
}

func TestNodeSchedulingSchemas(t *testing.T) {
	t.Parallel()
	defs := map[string]mcp.ToolDef{}
	for _, d := range mcp.ToolDefinitions() {
		defs[d.Name] = d
	}
	checkProp := func(loc string, props map[string]any, key, wantType string) {
		t.Helper()
		raw, ok := props[key].(map[string]any)
		if !ok {
			t.Fatalf("%s missing %s", loc, key)
		}
		if raw["type"] != wantType {
			t.Fatalf("%s.%s type = %v, want %s", loc, key, raw["type"], wantType)
		}
	}

	spawnDef := defs["nex_worker_spawn"]
	spawnProps := spawnDef.InputSchema["properties"].(map[string]any)
	for _, k := range []string{"node_selector", "preferred_node_selector", "tolerations"} {
		checkProp("nex_worker_spawn", spawnProps, k, "string")
		for _, c := range []string{"members", "pools"} {
			items := mcp.ResolveSchemaNode(spawnDef.InputSchema, spawnProps[c].(map[string]any)["items"].(map[string]any))
			checkProp("nex_worker_spawn."+c+"[]", items["properties"].(map[string]any), k, "string")
		}
	}

	peersProps := defs["nex_federation_peers"].InputSchema["properties"].(map[string]any)
	checkProp("nex_federation_peers", peersProps, "node_selector", "string")
	checkProp("nex_federation_peers", peersProps, "tolerations", "string")
	checkProp("nex_federation_peers", peersProps, "show_labels", "boolean")
}

func TestNodeSchedulingMCP_PeersAndSpawn(t *testing.T) {
	t.Setenv(mcp.EnvMeshPlacementPolicy, "")
	t.Setenv(swarm.EnvMeshPlacementPolicy, "")
	h := newMCPExtHarness(t, true, nil)
	coord := "conv-coord-nodesched"
	sid := h.initSwarm(t, coord, "Node Scheduling MCP", "Verify node_selector, preferred_node_selector, tolerations, and show_labels", nil)

	// Invalid syntax rejected upfront on both tools.
	h.assertErr(t, coord, "nex_federation_peers", map[string]any{
		"swarm_id":      sid,
		"node_selector": "k in (",
	}, "node_selector")
	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":    sid,
		"name":        "bad-tol",
		"brief":       "should reject",
		"tolerations": "x=y:Bogus",
	}, "tolerations")

	// Hard node_selector fails closed when federation dispatcher is absent.
	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":      sid,
		"name":          "no-disp",
		"brief":         "should fail closed",
		"start_parked":  true,
		"node_selector": "env=sandbox",
	}, "federation dispatcher unavailable")

	base := &modeaPeerDirectoryStub{
		federationStatus: swarm.FederationStatusSnapshot{
			Configured: true,
			SelfNumber: "+15550000010",
			HostLabel:  "coord-box",
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:      "+15550000011",
				PeerShortID:     "p11",
				HostLabel:       "sandbox-1",
				State:           "READY",
				Online:          true,
				Eligible:        true,
				Score:           600,
				FreeSlots:       4,
				MaxLocalWorkers: 4,
				NodeLabels:      map[string]string{"z": "last", "env": "sandbox", "a": "first"},
				NodeTaints:      []string{"ephemeral=true:PreferNoSchedule"},
			},
		},
		remotePeer: "+15550000011",
	}
	stub := &failClosedNodeStub{modeaPeerDirectoryStub: base}
	h.Mgr.SetFederationDispatcher(stub)

	// nex_federation_peers forwards trimmed args and renders sorted labels + taints.
	h.mustText(t, coord, "nex_federation_peers", map[string]any{
		"swarm_id":      sid,
		"node_selector": "  env=sandbox  ",
		"tolerations":   " ephemeral ",
		"show_labels":   true,
	},
		"labels=[a=first,env=sandbox,z=last]",
		"taints=[ephemeral=true:PreferNoSchedule]",
	)
	base.mu.Lock()
	gotQ := base.lastQuery
	base.mu.Unlock()
	if gotQ.NodeSelector != "env=sandbox" || gotQ.Tolerations != "ephemeral" || !gotQ.ShowLabels {
		t.Fatalf("unexpected FederationPeerQuery: %+v", gotQ)
	}

	// Unmatched hard selector fails closed even under default transport=auto.
	stub.failErr = "no eligible host candidate available (node_selector_mismatch=2)"
	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":      sid,
		"name":          "no-match",
		"brief":         "must not fall back locally",
		"start_parked":  true,
		"node_selector": "gpu=true",
	}, "node placement failed closed")

	// Forwarding across single, batch, members[], and pools[] with top-level defaults and overrides.
	stub.failErr = ""
	base.mu.Lock()
	base.profileReqs = nil
	base.mu.Unlock()
	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":                sid,
		"name":                    "w-one",
		"brief":                   "single",
		"start_parked":            true,
		"node_selector":           "env=sandbox",
		"preferred_node_selector": "owner=alice",
		"tolerations":             "ephemeral",
	})
	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":      sid,
		"name":          "w-batch",
		"n":             2,
		"brief":         "batch",
		"start_parked":  true,
		"node_selector": "env=sandbox",
		"tolerations":   "ephemeral",
	})
	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":      sid,
		"node_selector": "env=sandbox",
		"tolerations":   "ephemeral",
		"members": []any{
			map[string]any{"name": "m-inherit", "brief": "b", "start_parked": true},
			map[string]any{"name": "m-override", "brief": "b", "start_parked": true, "node_selector": "tier=gpu"},
		},
	})
	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":      sid,
		"node_selector": "env=sandbox",
		"tolerations":   "ephemeral",
		"pools": []any{
			map[string]any{"name": "p-inherit", "n": 1, "brief": "b", "start_parked": true},
			map[string]any{"name": "p-override", "n": 1, "brief": "b", "start_parked": true, "preferred_node_selector": "zone=a"},
		},
	})
	base.mu.Lock()
	reqs := append([]swarm.RemoteHostProfileRequest(nil), base.profileReqs...)
	base.mu.Unlock()
	if len(reqs) != 7 {
		t.Fatalf("expected 7 profile requests across single/batch/members/pools, got %d: %+v", len(reqs), reqs)
	}
	var sawSingle, sawBatchOrInherit, sawOverrideSel, sawOverridePref int
	for _, r := range reqs {
		if r.Tolerations != "ephemeral" {
			t.Errorf("expected tolerations=ephemeral on %+v", r)
		}
		switch {
		case r.NodeSelector == "env=sandbox" && r.PreferredNodeSelector == "owner=alice":
			sawSingle++
		case r.NodeSelector == "tier=gpu":
			sawOverrideSel++
		case r.NodeSelector == "env=sandbox" && r.PreferredNodeSelector == "zone=a":
			sawOverridePref++
		case r.NodeSelector == "env=sandbox" && r.PreferredNodeSelector == "":
			sawBatchOrInherit++
		default:
			t.Errorf("unexpected placement on %+v", r)
		}
	}
	if sawSingle != 1 || sawBatchOrInherit != 4 || sawOverrideSel != 1 || sawOverridePref != 1 {
		t.Fatalf("counts single=%d inherit=%d overrideSel=%d overridePref=%d", sawSingle, sawBatchOrInherit, sawOverrideSel, sawOverridePref)
	}
}
