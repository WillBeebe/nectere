package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestWirePlacementPolicyProvider_LiveUIPrefsUpdates(t *testing.T) {
	dataDir := t.TempDir()
	unsetTestEnvs(t, mcp.EnvMeshPlacementPolicy, swarm.EnvMeshPlacementPolicy)

	swarmMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(func() { swarmMgr.Close() })

	// Nil manager must be a safe no-op.
	wirePlacementPolicyProvider(nil, dataDir)

	wirePlacementPolicyProvider(swarmMgr, dataDir)
	drReq(t, swarmMgr.DefaultPlacementPolicy() == swarm.PlacementPolicyAutoResource,
		"initial DefaultPlacementPolicy() = %q, want %q", swarmMgr.DefaultPlacementPolicy(), swarm.PlacementPolicyAutoResource)

	// Swarms initialized without an explicit placement_policy stay empty so live UIPrefs updates flow through.
	emptyPolicySnap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Dynamic Policy Swarm",
		GoalPurpose:       "Inherit live UIPrefs placement policy",
		CoordinatorConvID: "conv-coord-dyn",
	})
	drReq(t, err == nil, "InitSwarm dynamic: %v", err)
	drReq(t, emptyPolicySnap.PlacementPolicy == "", "expected empty SwarmSnapshot.PlacementPolicy, got %q", emptyPolicySnap.PlacementPolicy)

	// Swarms initialized with an explicit placement_policy preserve their pinned override.
	pinnedSnap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Pinned Policy Swarm",
		GoalPurpose:       "Keep explicit placement policy",
		PlacementPolicy:   swarm.PlacementPolicyLocalOnly,
		CoordinatorConvID: "conv-coord-pinned",
	})
	drReq(t, err == nil, "InitSwarm pinned: %v", err)
	drReq(t, pinnedSnap.PlacementPolicy == swarm.PlacementPolicyLocalOnly, "expected pinned local_only, got %q", pinnedSnap.PlacementPolicy)

	// Persisted ui_prefs.json updates must reflect live in DefaultPlacementPolicy() without restarting swarmMgr.
	for _, want := range []string{
		mcp.MeshPlacementPreferMesh,
		mcp.MeshPlacementLocalOnly,
		mcp.MeshPlacementMeshOnly,
		mcp.MeshPlacementAutoResource,
	} {
		err := mcp.SaveUIPrefs(dataDir, mcp.UIPrefs{
			ModelIconPack:       mcp.ModelIconPackElements,
			MeshPlacementPolicy: want,
		})
		drReq(t, err == nil, "SaveUIPrefs(%q): %v", want, err)
		got := swarmMgr.DefaultPlacementPolicy()
		drReq(t, got == want, "DefaultPlacementPolicy() after SaveUIPrefs(%q) = %q, want %q", want, got, want)
	}

	// Clearing mesh_placement_policy in ui_prefs.json falls back to env when set, or auto_resource when unset.
	drReq(t, mcp.SaveUIPrefs(dataDir, mcp.UIPrefs{ModelIconPack: mcp.ModelIconPackPhysics, MeshPlacementPolicy: ""}) == nil, "clear policy")
	drReq(t, swarmMgr.DefaultPlacementPolicy() == swarm.PlacementPolicyAutoResource,
		"cleared DefaultPlacementPolicy() without env = %q, want auto_resource", swarmMgr.DefaultPlacementPolicy())

	t.Setenv(mcp.EnvMeshPlacementPolicy, mcp.MeshPlacementPreferMesh)
	drReq(t, swarmMgr.DefaultPlacementPolicy() == swarm.PlacementPolicyPreferMesh,
		"cleared DefaultPlacementPolicy() with env = %q, want prefer_mesh", swarmMgr.DefaultPlacementPolicy())
	drReq(t, filepath.Base(mcp.UIPrefsPath(dataDir)) == "ui_prefs.json", "unexpected prefs filename")
}
