package server

import (
	"encoding/json"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestServer_WorkspaceGraphEndpoint(t *testing.T) {
	t.Run("unauth_and_empty_workspace", func(t *testing.T) {
		hStandalone := newServerTestHarness(t, false, func(c *Config) {
			c.Token = "ws-graph-standalone-tok"
		})
		tsStandalone := mustLiveServer(t, hStandalone.Handler)
		assertUnauth(t, hStandalone, tsStandalone.URL, http.MethodGet, "/api/workspaces/graph", nil)

		if code, _, _ := hStandalone.doLive(t, tsStandalone.URL, http.MethodGet, "/api/workspaces/graph", nil, "wrong-tok"); code != http.StatusUnauthorized {
			t.Fatalf("GET /api/workspaces/graph invalid bearer token got %d, want 401", code)
		}

		var emptyResp WorkspaceGraphResponse
		mustLiveOK(t, hStandalone, tsStandalone.URL, http.MethodGet, "/api/workspaces/graph", nil, &emptyResp)
		if len(emptyResp.Swarms) != 0 || len(emptyResp.Solos) != 0 || len(emptyResp.Remotes) != 0 || len(emptyResp.Links) != 0 || len(emptyResp.Overlaps) != 0 {
			t.Fatalf("expected empty standalone workspace graph response, got %+v", emptyResp)
		}
		if emptyResp.GeneratedAt.IsZero() {
			t.Fatalf("expected non-zero generated_at in standalone empty response")
		}

		hEmptyMgr := newServerTestHarness(t, true, func(c *Config) {
			c.Token = "ws-graph-empty-mgr-tok"
		})
		tsEmptyMgr := mustLiveServer(t, hEmptyMgr.Handler)
		var mgrEmptyResp WorkspaceGraphResponse
		mustLiveOK(t, hEmptyMgr, tsEmptyMgr.URL, http.MethodGet, "/api/workspaces/graph?ws=nonexistent_ws", nil, &mgrEmptyResp)
		if len(mgrEmptyResp.Swarms) != 0 || len(mgrEmptyResp.Solos) != 0 || len(mgrEmptyResp.Remotes) != 0 || len(mgrEmptyResp.Links) != 0 || len(mgrEmptyResp.Overlaps) != 0 {
			t.Fatalf("expected empty swarm-manager workspace graph response, got %+v", mgrEmptyResp)
		}
	})

	t.Run("multi_swarm_waves_links_overlaps_lineage_solos_remotes", func(t *testing.T) {
		repo := initTestGitRepoForWorktrees(t)
		uri := "file://" + repo

		h := newServerTestHarness(t, true, func(c *Config) {
			c.Token = "ws-graph-full-tok"
		})
		ts := mustLiveServer(t, h.Handler)
		ctx := t.Context()

		// 1) Swarm A (root) with 3 topological waves: t1_design (accepted) -> t2_impl (active) -> t3_verify (waiting_deps).
		autoDispatch := false
		alphaSnap, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Alpha Core",
			GoalPurpose:       "Build multi-wave core DAG",
			WorkspaceURIs:     []string{uri},
			CoordinatorConvID: "conv-alpha-coord",
			CoordinatorModel:  "Gemini 2.5 Pro",
			AutoDispatch:      &autoDispatch,
			Budget:            &model.TreeBudget{MaxTokens: 120000, UsedTokens: 18500},
		})
		if err != nil {
			t.Fatalf("InitSwarm Alpha failed: %v", err)
		}

		wAlpha := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: "conv-alpha-coord",
			Name:         "w-alpha",
			Role:         swarm.RoleWorker,
			Model:        "Gemini 2.5 Pro",
			Brief:        "alpha implementation worker",
		})
		vAlpha := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
			SwarmID:        alphaSnap.SwarmID,
			CallerConvID:   "conv-alpha-coord",
			Name:           "v-alpha",
			Role:           swarm.RoleVerifier,
			Model:          "Gemini 2.5 Flash",
			Brief:          "alpha verifier",
			StartImmediate: true,
		})

		h.Swarms.UsageTracker().RecordExternalUsage(wAlpha.ConversationID, lsclient.TokenUsage{
			InputTokens:  12000,
			OutputTokens: 6400,
			ModelCalls:   1,
		})

		if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: "conv-alpha-coord",
			Name:         "t1_design",
			Purpose:      "Design interfaces",
			OwnedPaths:   []string{"pkg/core/design.go"},
			Witnesses:    []string{vAlpha.Name},
		}); err != nil {
			t.Fatalf("CreateTask t1_design: %v", err)
		}
		if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: "conv-alpha-coord",
			Name:         "t2_impl",
			Purpose:      "Implement core package",
			OwnedPaths:   []string{"pkg/core/impl.go"},
			ReadPaths:    []string{"pkg/shared/contract.go"},
			DependsOn:    []swarm.PendingTaskDep{{Input: "spec", TaskName: "t1_design", Outcome: nex.TaskAccepted, Slot: "output"}},
			Witnesses:    []string{vAlpha.Name},
		}); err != nil {
			t.Fatalf("CreateTask t2_impl: %v", err)
		}
		if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: "conv-alpha-coord",
			Name:         "t3_verify",
			Purpose:      "Verify core package",
			OwnedPaths:   []string{"pkg/core/verify_test.go"},
			DependsOn:    []swarm.PendingTaskDep{{Input: "impl", TaskName: "t2_impl", Outcome: nex.TaskAccepted, Slot: "output"}},
		}); err != nil {
			t.Fatalf("CreateTask t3_verify: %v", err)
		}

		if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: wAlpha.ConversationID,
			TaskName:     "t1_design",
		}); err != nil {
			t.Fatalf("ClaimTask t1_design: %v", err)
		}
		if _, err := h.Swarms.ReportWork(swarm.ReportWorkRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: wAlpha.ConversationID,
			TaskName:     "t1_design",
			Content:      "design spec verified",
			Summary:      "design ready",
			Outcome:      nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork t1_design: %v", err)
		}
		if _, err := h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: vAlpha.ConversationID,
			TaskName:     "t1_design",
			Dissent:      false,
			Assessment:   "LGTM",
		}); err != nil {
			t.Fatalf("WitnessReview t1_design: %v", err)
		}
		if _, err := h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: "conv-alpha-coord",
			TaskName:     "t1_design",
			Outcome:      "accept",
		}); err != nil {
			t.Fatalf("ResolveTask t1_design: %v", err)
		}
		if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      alphaSnap.SwarmID,
			CallerConvID: wAlpha.ConversationID,
			TaskName:     "t2_impl",
		}); err != nil {
			t.Fatalf("ClaimTask t2_impl: %v", err)
		}

		// 2) Child swarm C sprouted by leased worker wAlpha -> parent-child lineage link.
		childSnap, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Alpha Subtrace",
			GoalPurpose:       "Profile core child subtask",
			ParentSwarmID:     alphaSnap.SwarmID,
			ParentTaskName:    "t2_impl",
			WorkspaceURIs:     []string{uri},
			CoordinatorConvID: wAlpha.ConversationID,
			CoordinatorModel:  "Gemini 2.5 Flash",
			AutoDispatch:      &autoDispatch,
		})
		if err != nil {
			t.Fatalf("InitSwarm Child failed: %v", err)
		}

		// 3) Second root swarm B -> shared read lease overlap + dirty file overlap + bus handoff.
		betaSnap, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Beta API",
			GoalPurpose:       "Wire HTTP handlers",
			WorkspaceURIs:     []string{uri},
			CoordinatorConvID: "conv-beta-coord",
			CoordinatorModel:  "Claude Sonnet 4.6",
			AutoDispatch:      &autoDispatch,
		})
		if err != nil {
			t.Fatalf("InitSwarm Beta failed: %v", err)
		}
		wBeta := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
			SwarmID:      betaSnap.SwarmID,
			CallerConvID: "conv-beta-coord",
			Name:         "w-beta",
			Role:         swarm.RoleWorker,
			Model:        "Claude Sonnet 4.6",
			Brief:        "beta API worker",
		})
		if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      betaSnap.SwarmID,
			CallerConvID: "conv-beta-coord",
			Name:         "b1_api",
			Purpose:      "Expose beta endpoint",
			OwnedPaths:   []string{"pkg/api/handler.go"},
			ReadPaths:    []string{"pkg/shared/contract.go", "pkg/dirty/shared_dirty.go"},
		}); err != nil {
			t.Fatalf("CreateTask b1_api: %v", err)
		}
		if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      betaSnap.SwarmID,
			CallerConvID: wBeta.ConversationID,
			TaskName:     "b1_api",
		}); err != nil {
			t.Fatalf("ClaimTask b1_api: %v", err)
		}

		// 4) Bus handoff link from Alpha -> Beta.
		wsKey := activeconv.NormalizeWorkspaceKey(repo)
		if wsKey == "" {
			wsKey = repo
		}
		if _, err := h.Swarms.WorkspaceMessage(swarm.WorkspaceMessageRequest{
			WSKey:        wsKey,
			CallerConvID: wAlpha.ConversationID,
			SwarmID:      alphaSnap.SwarmID,
			To:           betaSnap.SwarmID,
			Intent:       "handoff",
			Paths:        []string{"pkg/api/handler.go"},
			Text:         "Schema contract locked, ready for beta wiring",
		}); err != nil {
			t.Fatalf("WorkspaceMessage handoff: %v", err)
		}

		// 5) Solo session + soft claim + RecordFileEdit overlap_notice + dirty file with multi-owner attribution.
		dirtyAbs := filepath.Join(repo, "pkg", "dirty", "shared_dirty.go")
		if err := os.MkdirAll(filepath.Dir(dirtyAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dirtyAbs, []byte("package dirty\nconst Flag = 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		if _, err := h.Swarms.WorkspaceJoin(swarm.WorkspaceJoinRequest{
			WSKey:         wsKey,
			WorkspaceURIs: []string{uri},
			CallerConvID:  "conv-solo-1",
			RootConvID:    "conv-solo-1",
			Label:         "solo-fixer",
			Goal:          "Fix dirty shared helper",
			Paths:         []string{"pkg/dirty/shared_dirty.go"},
		}); err != nil {
			t.Fatalf("WorkspaceJoin solo: %v", err)
		}
		if _, err := h.Swarms.WorkspaceClaim(swarm.WorkspaceClaimRequest{
			WSKey:         wsKey,
			WorkspaceURIs: []string{uri},
			CallerConvID:  "conv-solo-1",
			RootConvID:    "conv-solo-1",
			Label:         "solo-fixer",
			Paths:         []string{"pkg/dirty/shared_dirty.go"},
		}); err != nil {
			t.Fatalf("WorkspaceClaim solo: %v", err)
		}
		adv, err := h.Swarms.RecordFileEdit(swarm.FileEditHookRequest{
			ConversationID:     "conv-solo-1",
			RootConversationID: "conv-solo-1",
			WorkspacePaths:     []string{repo},
			ToolName:           "edit_file",
			EditedPath:         filepath.Join(repo, "pkg", "core", "impl.go"),
		})
		if err != nil {
			t.Fatalf("RecordFileEdit overlap_notice: %v", err)
		}
		if adv == nil || !adv.NoticePosted {
			t.Fatalf("expected RecordFileEdit to post overlap_notice, got %+v", adv)
		}

		// 6) Remote peer session via Comlink announce.
		wsRep, err := h.Swarms.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: wsKey, WorkspaceURIs: []string{uri}})
		if err != nil {
			t.Fatalf("WorkspaceStatus: %v", err)
		}
		if fp := wsRep.RepoFingerprint; fp != "" {
			now := time.Now().UTC()
			_ = h.Swarms.IngestRemoteWorkspaceAnnounce("peer1234567890ab", "pub-peer-1", swarm.RemoteWorkspaceAnnounce{
				HostLabel:       "edge-build-02",
				RepoFingerprint: fp,
				Branch:          wsRep.Branch,
				HeadSHA:         wsRep.HeadSHA,
				Timestamp:       now,
				TTLSeconds:      600,
				Sessions: []swarm.RemoteWorkspaceSession{{
					PeerNumber:      "peer1234567890ab",
					PeerPrefix:      "peer12345678",
					HostLabel:       "edge-build-02",
					RepoFingerprint: fp,
					SessionID:       "conv:rem-01",
					FullSessionID:   "conv:rem-01-full",
					Kind:            "swarm",
					Title:           "Remote Verifier Mesh",
					Branch:          wsRep.Branch,
					WritePaths:      []string{"pkg/remote/verify.go"},
					UpdatedAt:       now,
					ExpiresAt:       now.Add(10 * time.Minute),
				}},
			})
		}

		var got WorkspaceGraphResponse
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/workspaces/graph?ws="+wsKey, nil, &got)

		if got.WSKey == "" || got.RepoName == "" {
			t.Fatalf("expected non-empty ws_key and repo_name, got ws_key=%q repo_name=%q", got.WSKey, got.RepoName)
		}
		if len(got.Swarms) != 3 {
			t.Fatalf("expected 3 swarms (alpha, child, beta), got %d: %+v", len(got.Swarms), got.Swarms)
		}
		swarmByID := map[string]WorkspaceGraphSwarm{}
		for _, sw := range got.Swarms {
			swarmByID[sw.SwarmID] = sw
		}
		alpha := swarmByID[alphaSnap.SwarmID]
		if alpha.DoneTasks < 1 || alpha.TotalTasks < 3 || alpha.TotalAgents < 2 || alpha.EffectivePct <= 0 {
			t.Fatalf("unexpected alpha metrics: done=%d total=%d agents=%d eff=%d", alpha.DoneTasks, alpha.TotalTasks, alpha.TotalAgents, alpha.EffectivePct)
		}
		if alpha.TotalTokens < 18400 {
			t.Fatalf("expected alpha total_tokens >= 18400, got %d", alpha.TotalTokens)
		}
		if alpha.DominantModel == "" || alpha.ElementKey != "pro-next" {
			t.Fatalf("expected alpha dominant model & element_key pro-next, got model=%q el=%q", alpha.DominantModel, alpha.ElementKey)
		}
		beta := swarmByID[betaSnap.SwarmID]
		if beta.ElementKey != "3p" {
			t.Fatalf("expected beta element_key 3p, got %q (model=%q)", beta.ElementKey, beta.DominantModel)
		}
		child := swarmByID[childSnap.SwarmID]
		if child.ParentSwarmID != alphaSnap.SwarmID {
			t.Fatalf("expected child parent_swarm_id=%q, got %q", alphaSnap.SwarmID, child.ParentSwarmID)
		}

		// Verify nested task nodes + topological waves + edges in Alpha.
		nodeByName := map[string]WorkspaceGraphNode{}
		for _, n := range alpha.Nodes {
			nodeByName[n.Name] = n
		}
		if len(alpha.Nodes) < 3 {
			t.Fatalf("expected >=3 task nodes in Alpha, got %d: %+v", len(alpha.Nodes), alpha.Nodes)
		}
		if n1, ok := nodeByName["t1_design"]; !ok || n1.Wave != 0 || n1.Status != string(swarm.TaskStatusAccepted) {
			t.Fatalf("unexpected t1_design node: %+v (ok=%v)", n1, ok)
		}
		if n2, ok := nodeByName["t2_impl"]; !ok || n2.Wave != 1 {
			t.Fatalf("unexpected t2_impl wave/node: %+v (ok=%v)", n2, ok)
		}
		if n3, ok := nodeByName["t3_verify"]; !ok || n3.Wave != 2 {
			t.Fatalf("unexpected t3_verify wave/node: %+v (ok=%v)", n3, ok)
		}
		edgeSet := map[string]bool{}
		for _, e := range alpha.Edges {
			edgeSet[e.From+"->"+e.To] = true
		}
		if !edgeSet["t1_design->t2_impl"] || !edgeSet["t2_impl->t3_verify"] {
			t.Fatalf("expected topological edges t1_design->t2_impl and t2_impl->t3_verify, got %+v", alpha.Edges)
		}

		// Verify solo sessions & remote peer.
		if len(got.Solos) != 1 || got.Solos[0].ConvID != "conv-solo-1" || got.Solos[0].Label != "solo-fixer" {
			t.Fatalf("expected solo session conv-solo-1, got %+v", got.Solos)
		}
		soloSessionID := got.Solos[0].SessionID
		if soloSessionID == "" {
			t.Fatalf("expected non-empty solo session_id, got %+v", got.Solos[0])
		}
		if len(got.Remotes) != 1 || got.Remotes[0].HostLabel != "edge-build-02" || got.Remotes[0].Title != "Remote Verifier Mesh" {
			t.Fatalf("expected 1 remote session edge-build-02, got %+v", got.Remotes)
		}

		// Verify links: bus handoff (alpha->beta), lineage (alpha->child), overlap (overlap_notice + multi-owner leases + dirty files).
		var hasBusHandoff, hasLineage bool
		hasOverlapPair := func(a, b, wantPath string) bool {
			wantFrom, wantTo := a, b
			if wantFrom > wantTo {
				wantFrom, wantTo = wantTo, wantFrom
			}
			for _, lk := range got.Links {
				if lk.Kind == wsGraphLinkOverlap && lk.From == wantFrom && lk.To == wantTo && slices.Contains(lk.Paths, wantPath) {
					return true
				}
			}
			return false
		}
		overlapLinkCount := 0
		for _, lk := range got.Links {
			switch lk.Kind {
			case wsGraphLinkBus:
				if lk.From == alphaSnap.SwarmID && lk.To == betaSnap.SwarmID && lk.Intent == "handoff" {
					hasBusHandoff = true
				}
			case wsGraphLinkLineage:
				if lk.From == alphaSnap.SwarmID && lk.To == childSnap.SwarmID {
					hasLineage = true
				}
			case wsGraphLinkOverlap:
				overlapLinkCount++
			}
		}
		if !hasBusHandoff {
			t.Fatalf("expected bus handoff link %s -> %s, links=%+v", alphaSnap.SwarmID, betaSnap.SwarmID, got.Links)
		}
		if !hasLineage {
			t.Fatalf("expected lineage link %s -> %s, links=%+v", alphaSnap.SwarmID, childSnap.SwarmID, got.Links)
		}
		if overlapLinkCount < 3 {
			t.Fatalf("expected >=3 overlap links, got %d: %+v", overlapLinkCount, got.Links)
		}
		if !hasOverlapPair(alphaSnap.SwarmID, soloSessionID, "pkg/core/impl.go") {
			t.Fatalf("expected overlap link pair (%s, %s) on pkg/core/impl.go, links=%+v", alphaSnap.SwarmID, soloSessionID, got.Links)
		}
		if !hasOverlapPair(alphaSnap.SwarmID, betaSnap.SwarmID, "pkg/shared/contract.go") {
			t.Fatalf("expected overlap link pair (%s, %s) on pkg/shared/contract.go, links=%+v", alphaSnap.SwarmID, betaSnap.SwarmID, got.Links)
		}
		if !hasOverlapPair(betaSnap.SwarmID, soloSessionID, "pkg/dirty/shared_dirty.go") {
			t.Fatalf("expected overlap link pair (%s, %s) on pkg/dirty/shared_dirty.go, links=%+v", betaSnap.SwarmID, soloSessionID, got.Links)
		}

		overlapByPath := map[string]WorkspaceGraphOverlap{}
		for _, ov := range got.Overlaps {
			overlapByPath[ov.Path] = ov
		}
		// (a) From RecordFileEdit overlap_notice between conv:conv-solo-1 and alpha on pkg/core/impl.go
		if _, ok := overlapByPath["pkg/core/impl.go"]; !ok {
			t.Fatalf("expected overlap entry from overlap_notice on pkg/core/impl.go, overlaps=%+v", got.Overlaps)
		}
		// (b) From multi-owner leases (alpha ReadPaths + beta ReadPaths) on pkg/shared/contract.go
		if ov, ok := overlapByPath["pkg/shared/contract.go"]; !ok || len(ov.Owners) < 2 {
			t.Fatalf("expected multi-owner lease overlap on pkg/shared/contract.go, overlaps=%+v", got.Overlaps)
		}
		// (c) From dirty file attributed to multiple owners (solo claim + beta lease) on pkg/dirty/shared_dirty.go
		if ov, ok := overlapByPath["pkg/dirty/shared_dirty.go"]; !ok || len(ov.Owners) < 2 {
			t.Fatalf("expected multi-owner dirty-file overlap on pkg/dirty/shared_dirty.go, overlaps=%+v", got.Overlaps)
		}

		// Verify ?swarm_id= resolves the workspace cleanly without ?ws=.
		var bySwarmHint WorkspaceGraphResponse
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/workspaces/graph?swarm_id="+alphaSnap.SwarmID, nil, &bySwarmHint)
		if bySwarmHint.WSKey != got.WSKey || len(bySwarmHint.Swarms) != len(got.Swarms) {
			t.Fatalf("?swarm_id=%s without ?ws= returned ws_key=%q swarms=%d, want ws_key=%q swarms=%d",
				alphaSnap.SwarmID, bySwarmHint.WSKey, len(bySwarmHint.Swarms), got.WSKey, len(got.Swarms))
		}
	})

	t.Run("swarm_id_workspace_resolution_without_ws", func(t *testing.T) {
		repoA := initTestGitRepoForWorktrees(t)
		repoB := initTestGitRepoForWorktrees(t)
		wsKeyA := activeconv.NormalizeWorkspaceKey(repoA)
		wsKeyB := activeconv.NormalizeWorkspaceKey(repoB)
		if wsKeyA == "" {
			wsKeyA = repoA
		}
		if wsKeyB == "" {
			wsKeyB = repoB
		}

		h := newServerTestHarness(t, true, func(c *Config) {
			c.Token = "ws-graph-swarm-hint-tok"
		})
		ts := mustLiveServer(t, h.Handler)
		ctx := t.Context()
		autoDispatch := false

		// Give repoA 2 swarms so default scoring prefers repoA over repoB (1 swarm).
		swA1, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "RepoA One", GoalPurpose: "Primary A1", WorkspaceURIs: []string{"file://" + repoA},
			CoordinatorConvID: "conv-a1", CoordinatorModel: "Gemini 2.5 Pro", AutoDispatch: &autoDispatch,
		})
		if err != nil {
			t.Fatalf("InitSwarm A1: %v", err)
		}
		if _, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "RepoA Two", GoalPurpose: "Primary A2", WorkspaceURIs: []string{"file://" + repoA},
			CoordinatorConvID: "conv-a2", CoordinatorModel: "Gemini 2.5 Flash", AutoDispatch: &autoDispatch,
		}); err != nil {
			t.Fatalf("InitSwarm A2: %v", err)
		}
		swB1, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "RepoB One", GoalPurpose: "Secondary B1", WorkspaceURIs: []string{"file://" + repoB},
			CoordinatorConvID: "conv-b1", CoordinatorModel: "Claude Sonnet 4.6", AutoDispatch: &autoDispatch,
		})
		if err != nil {
			t.Fatalf("InitSwarm B1: %v", err)
		}

		var defaultResp WorkspaceGraphResponse
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/workspaces/graph", nil, &defaultResp)
		if defaultResp.WSKey != wsKeyA {
			t.Fatalf("default workspace got %q, want highest-activity %q", defaultResp.WSKey, wsKeyA)
		}

		var resolvedB WorkspaceGraphResponse
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/workspaces/graph?swarm_id="+swB1.SwarmID, nil, &resolvedB)
		if resolvedB.WSKey != wsKeyB || len(resolvedB.Swarms) != 1 || resolvedB.Swarms[0].SwarmID != swB1.SwarmID {
			t.Fatalf("?swarm_id=%s without ?ws= resolved to ws_key=%q swarms=%+v, want ws_key=%q swarm=%s",
				swB1.SwarmID, resolvedB.WSKey, resolvedB.Swarms, wsKeyB, swB1.SwarmID)
		}

		var resolvedA WorkspaceGraphResponse
		mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/workspaces/graph?swarm="+swA1.SwarmID, nil, &resolvedA)
		if resolvedA.WSKey != wsKeyA || len(resolvedA.Swarms) != 2 {
			t.Fatalf("?swarm=%s without ?ws= resolved to ws_key=%q swarms=%d, want ws_key=%q swarms=2",
				swA1.SwarmID, resolvedA.WSKey, len(resolvedA.Swarms), wsKeyA)
		}
	})

	t.Run("snapshot_builder_edge_cases", func(t *testing.T) {
		report := &swarm.WorkspaceStatusReport{
			WSKey:        "/workspace/demo-repo",
			GitCommonDir: "/workspace/demo-repo/.git",
			Branch:       "main",
			Version:      2,
			Swarms: []swarm.WorkspaceSwarmPeer{
				{SwarmID: "swm-1", Title: "Cycle & Prefix", WSKey: "/workspace/demo-repo"},
				{SwarmID: "swm-2", Title: "Overlap Peer", WSKey: "/workspace/demo-repo"},
			},
			Leases: []swarm.ActivePathLease{
				{SwarmID: "swm-1", Path: "internal/core", TaskName: "t1", Mode: "write"},
				{SwarmID: "swm-2", Path: "internal/core/worker.go", TaskName: "t2", Mode: "write"},
			},
			DirtyFiles: []swarm.WorkspaceDirtyFile{
				{Path: "README.md", Owners: []string{"swm-1", "swm-2"}},
			},
		}
		snap1 := &swarm.SwarmSnapshot{
			SwarmID: "swm-1",
			Title:   "Cycle & Prefix",
			Status:  swarm.SwarmStatusActive,
			Tasks: map[string]*swarm.TaskRecord{
				"a": {Name: "a", Status: swarm.TaskStatusActive, PendingDeps: []swarm.PendingTaskDep{{TaskName: "b"}, {TaskName: "b"}}},
				"b": {Name: "b", Status: swarm.TaskStatusWaitingDeps, PendingDeps: []swarm.PendingTaskDep{{TaskName: "a"}}},
			},
		}
		resp := buildWorkspaceGraphSnapshot(report, nil, map[string]*swarm.SwarmSnapshot{"swm-1": snap1})
		if resp.RepoName != "demo-repo" {
			t.Fatalf("RepoName = %q, want demo-repo", resp.RepoName)
		}
		if len(resp.Swarms) == 0 || len(resp.Swarms[0].Nodes) != 2 {
			t.Fatalf("expected 2 cyclic nodes, got %+v", resp.Swarms)
		}
		for _, n := range resp.Swarms[0].Nodes {
			if n.Name == "a" && len(n.DependsOn) != 1 {
				t.Fatalf("expected deduped DependsOn on node a, got %+v", n.DependsOn)
			}
			if n.Wave < 0 {
				t.Fatalf("expected cycle-safe wave >= 0, got %d on %s", n.Wave, n.Name)
			}
		}
		foundPrefix, foundDirty := false, false
		for _, ov := range resp.Overlaps {
			if ov.Path == "internal/core/worker.go" {
				foundPrefix = true
			}
			if ov.Path == "README.md" && len(ov.Owners) == 2 {
				foundDirty = true
			}
		}
		if !foundPrefix || !foundDirty {
			t.Fatalf("expected prefix and dirty overlaps, got %+v", resp.Overlaps)
		}
		var marshaled []byte
		marshaled, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("json.Marshal WorkspaceGraphResponse: %v", err)
		}
		if !strings.Contains(string(marshaled), `"solos":[]`) {
			t.Fatalf("expected non-null empty JSON arrays in marshaled response: %s", string(marshaled))
		}
	})
}

func TestWorkspaceGraph_EmbeddedContracts(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "ws-graph-contracts-tok"
	})
	ts := mustLiveServer(t, h.Handler)

	indexHTML := fetchLiveText(t, ts.URL, "/")
	appJS := fetchLiveText(t, ts.URL, "/app.js")
	stylesCSS := fetchLiveText(t, ts.URL, "/styles.css")

	// 1) All new Workspace Graph DOM IDs, buttons, and attributes present in index.html.
	assertContainsAll(t, "index.html", indexHTML,
		`id="sw-ov-orient-pill"`,
		`id="btn-ov-orient-td"`,
		`data-ov-orient="TD"`,
		`id="btn-ov-orient-lr"`,
		`data-ov-orient="LR"`,
		`id="sw-ov-ws-layout-pill"`,
		`id="btn-ws-layout-portals"`,
		`data-ws-layout="portals"`,
		`id="btn-ws-layout-metro"`,
		`data-ws-layout="metro"`,
		`id="sw-ov-scope-pill"`,
		`id="btn-graph-scope-swarm"`,
		`data-graph-scope="swarm"`,
		`id="btn-graph-scope-workspace"`,
		`data-graph-scope="workspace"`,
		`id="ws-scope-count"`,
		`id="sw-ov-right-pill"`,
		`id="btn-ws-clear-focus"`,
		`id="btn-sw-contextual"`,
		`id="swarm-graph-box"`,
		`id="swarm-svg"`,
		`id="swarm-graph-empty"`,
		`id="workspace-graph-box"`,
	)

	// 2) Workspace graph modules bundled cleanly into /app.js.
	var wsGraphBuf strings.Builder
	for _, mod := range appJSFamilyModules("workspace_graph") {
		modBytes, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil {
			t.Fatalf("read %s: %v", mod, err)
		}
		modJS := string(modBytes)
		if !strings.Contains(appJS, modJS) {
			t.Errorf("/app.js bundle does not contain exact %s module contents", mod)
		}
		wsGraphBuf.WriteString(modJS)
		wsGraphBuf.WriteByte('\n')
	}
	wsGraphJS := wsGraphBuf.String()
	assertContainsAll(t, "/app.js", appJS,
		"getWorkspaceGraph",
		"N.wsGraph",
		"renderWorkspaceGraph",
		"buildPortalsScene",
		"buildMetroScene",
		"bindViewportInteractions",
		"data-ws-portal-swarm",
		"data-ws-dive-swarm",
		"data-ws-hud-action",
		"ws-graph-hud",
		"switcher-ws-graph-btn",
		"btn-peers-open-ws-graph",
		"peers-ov-metro-btn",
	)

	// 3) Zero duplicate function declarations inside 06_workspace_graph.js.
	fnCounts := map[string]int{}
	for _, m := range regexp.MustCompile(`(?m)^[ \t]*(?:async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(`).FindAllStringSubmatch(wsGraphJS, -1) {
		fnCounts[m[1]]++
		if fnCounts[m[1]] > 1 {
			t.Errorf("06_workspace_graph.js has duplicate function declaration %q", m[1])
		}
	}

	// 4) CSS custom property completeness across styles.css AND /app.js.
	definedVars := map[string]bool{}
	for _, m := range regexp.MustCompile(`(--[a-zA-Z0-9_-]+)\s*:`).FindAllStringSubmatch(stylesCSS, -1) {
		definedVars[m[1]] = true
	}
	allowedHostTokens := map[string]bool{}
	for _, tok := range strings.Fields("--background --content --card --card-border --secondary --muted --foreground --secondary-foreground --muted-foreground --placeholder --primary --primary-foreground --accent --accent-foreground --border --destructive --destructive-foreground") {
		allowedHostTokens[tok] = true
	}
	varRe := regexp.MustCompile(`var\(\s*(--[a-zA-Z0-9_-]+)`)
	for _, asset := range []struct {
		name string
		src  string
	}{
		{"/styles.css", stylesCSS},
		{"/app.js", appJS},
	} {
		for _, m := range varRe.FindAllStringSubmatch(asset.src, -1) {
			if !definedVars[m[1]] && !allowedHostTokens[m[1]] {
				t.Errorf("%s references undefined CSS custom property %q", asset.name, m[1])
			}
		}
	}

	// 5) >=12px font-size floor across styles.css AND /app.js (CSS, inline styles, JS/SVG attributes, including quoted 'font-size': 12).
	fontReList := []*regexp.Regexp{
		regexp.MustCompile(`(?i)["']?font-size["']?\s*[:=]\s*["']?([0-9]+(?:\.[0-9]+)?)(?:px)?`),
		regexp.MustCompile(`(?i)["']?fontSize["']?\s*[:=]\s*["']?([0-9]+(?:\.[0-9]+)?)`),
	}
	wsGraphFontCount := 0
	for _, asset := range []struct {
		name string
		src  string
	}{
		{"/styles.css", stylesCSS},
		{"/app.js", appJS},
		{"06_workspace_graph.js", wsGraphJS},
	} {
		for _, re := range fontReList {
			for _, m := range re.FindAllStringSubmatch(asset.src, -1) {
				if asset.name == "06_workspace_graph.js" {
					wsGraphFontCount++
				}
				if sz, err := strconv.ParseFloat(m[1], 64); err == nil && sz < 12.0 {
					t.Errorf("%s has sub-12px font size: %q", asset.name, m[0])
				}
			}
		}
	}
	if wsGraphFontCount == 0 {
		t.Errorf("expected quoted 'font-size' matches in 06_workspace_graph.js, got 0")
	}

	// 6) Zero --vscode-*, zero alert/confirm/prompt, zero forbidden internal strings.
	for _, asset := range []struct {
		name string
		src  string
	}{
		{"/styles.css", stylesCSS},
		{"/app.js", appJS},
		{"06_workspace_graph.js", wsGraphJS},
	} {
		if strings.Contains(asset.src, "--vscode-") {
			t.Errorf("%s must not contain legacy --vscode-* tokens", asset.name)
		}
	}
	modalCallRe := regexp.MustCompile(`\b(?:alert|confirm|prompt)\s*\(`)
	if m := modalCallRe.FindString(wsGraphJS); m != "" {
		t.Errorf("06_workspace_graph.js must not call blocking browser modal %q", m)
	}
	if m := modalCallRe.FindString(appJS); m != "" {
		t.Errorf("/app.js must not call blocking browser modal %q", m)
	}

	// Build forbidden substrings dynamically so this test file itself triggers zero hygiene findings.
	forbiddenStrings := []string{
		"corp." + "google.com",
		"google" + "plex",
		"/google/" + "src/",
		"/usr/local/" + "google/home",
		"sso:" + "//",
		"jet" + "ski",
		"team" + "food",
		"glu" + "on",
		"fa" + "ble",
	}
	for _, asset := range []struct {
		name string
		src  string
	}{
		{"/styles.css", stylesCSS},
		{"/app.js", appJS},
		{"06_workspace_graph.js", wsGraphJS},
		{"index.html", indexHTML},
	} {
		lower := strings.ToLower(asset.src)
		for _, bad := range forbiddenStrings {
			if strings.Contains(lower, bad) {
				t.Errorf("%s contains forbidden internal string %q", asset.name, bad)
			}
		}
	}
	// Workspace graph implementation files specifically must also avoid model codename words.
	wsOnlyBanned := []string{"hydro" + "gen", "ne" + "on", "elec" + "tron"}
	for _, asset := range []struct {
		name string
		src  string
	}{
		{"/styles.css", stylesCSS},
		{"06_workspace_graph.js", wsGraphJS},
	} {
		lower := strings.ToLower(asset.src)
		for _, bad := range wsOnlyBanned {
			if strings.Contains(lower, bad) {
				t.Errorf("%s contains forbidden codename %q", asset.name, bad)
			}
		}
	}
}

func TestWorkspaceGraph_StoreAndJSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
const domIds = {};
const toKebab = (k) => String(k || '').replace(/[A-Z]/g, (m) => '-' + m.toLowerCase());
const toCamel = (k) => String(k || '').replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
const voidTags = new Set(['area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta', 'param', 'source', 'track', 'wbr']);

function escHTML(s) {
  return String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function makeRichEl(id, cls, tagName = 'div') {
  const base = makeEl(id, cls);
  let rawHtml = '';
  const attrs = {};
  if (id) attrs.id = id;
  if (cls) attrs.class = cls;
  base.tagName = String(tagName || 'div').toUpperCase();
  base.nodeType = 1;
  base.parentNode = null;
  base.children = [];
  base.firstChild = null;
  base.firstElementChild = null;
  base.tabIndex = 0;

  const syncClassAttr = () => {
    const c = base.className;
    if (c) attrs.class = c;
    else delete attrs.class;
  };

  base.setAttribute = (name, val) => {
    const k = String(name);
    const v = String(val);
    attrs[k] = v;
    if (k === 'id') {
      base.id = v;
      if (v) domIds[v] = base;
    } else if (k === 'class') {
      base.className = v;
    } else if (k.startsWith('data-')) {
      base.dataset[toCamel(k.slice(5))] = v;
    }
  };
  base.getAttribute = (name) => {
    const k = String(name);
    if (k === 'class') return base.className || null;
    if (k === 'id') return base.id || null;
    if (k.startsWith('data-')) {
      const ck = toCamel(k.slice(5));
      if (Object.prototype.hasOwnProperty.call(base.dataset, ck)) return String(base.dataset[ck]);
    }
    return Object.prototype.hasOwnProperty.call(attrs, k) ? String(attrs[k]) : null;
  };
  base.removeAttribute = (name) => {
    const k = String(name);
    delete attrs[k];
    if (k === 'class') base.className = '';
    if (k.startsWith('data-')) delete base.dataset[toCamel(k.slice(5))];
  };
  base.hasAttribute = (name) => base.getAttribute(name) !== null;

  base.removeChild = (c) => {
    const i = base.children.indexOf(c);
    if (i >= 0) base.children.splice(i, 1);
    if (c && c.parentNode === base) c.parentNode = null;
    base.firstChild = base.firstElementChild = base.children[0] || null;
    return c;
  };
  base.appendChild = (c) => {
    if (!c) return c;
    if (c.parentNode && c.parentNode !== base && c.parentNode.removeChild) c.parentNode.removeChild(c);
    c.parentNode = base;
    if (c.id) domIds[c.id] = c;
    if (!base.children.includes(c)) base.children.push(c);
    base.firstChild = base.firstElementChild = base.children[0] || null;
    return c;
  };
  base.insertBefore = (c, ref) => {
    if (ref !== null && ref !== undefined && ref.parentNode !== base) {
      throw new Error('insertBefore ref not a child');
    }
    if (c.parentNode && c.parentNode !== base && c.parentNode.removeChild) c.parentNode.removeChild(c);
    c.parentNode = base;
    if (c.id) domIds[c.id] = c;
    const oldIdx = base.children.indexOf(c);
    if (oldIdx >= 0) base.children.splice(oldIdx, 1);
    const idx = ref ? base.children.indexOf(ref) : -1;
    if (idx >= 0) base.children.splice(idx, 0, c);
    else base.children.push(c);
    base.firstChild = base.firstElementChild = base.children[0] || null;
    return c;
  };
  base.replaceChildren = (...nodes) => {
    for (const c of base.children.slice()) base.removeChild(c);
    rawHtml = '';
    for (const n of nodes) base.appendChild(n);
  };
  base.getBoundingClientRect = () => ({ left: 0, top: 0, width: 1120, height: 640, right: 1120, bottom: 640 });
  base.getBBox = () => ({ x: 0, y: 0, width: Math.max(24, String(base.textContent || '').length * 7), height: 14 });
  base.focus = () => { if (globalThis.document) globalThis.document.activeElement = base; };

  const matchesSimple = (el, part) => {
    let p = part.trim();
    if (!p) return false;
    let notCls = '';
    const notM = p.match(/:not\(\.([^)]+)\)/);
    if (notM) {
      notCls = notM[1];
      p = p.replace(notM[0], '').trim();
    }
    if (notCls && el.classList.contains(notCls)) return false;

    const attrMatches = [];
    p = p.replace(/\[([^\]]+)\]/g, (_, inner) => {
      const eq = inner.indexOf('=');
      if (eq < 0) attrMatches.push([inner.trim(), null]);
      else attrMatches.push([inner.slice(0, eq).trim(), inner.slice(eq + 1).trim().replace(/^["']|["']$/g, '')]);
      return '';
    });
    const clsMatches = [];
    p = p.replace(/\.([a-zA-Z0-9_-]+)/g, (_, c) => { clsMatches.push(c); return ''; });
    let idMatch = '';
    p = p.replace(/#([a-zA-Z0-9_-]+)/g, (_, i) => { idMatch = i; return ''; });
    const tagMatch = p.trim();

    if (tagMatch && tagMatch !== '*' && el.tagName.toLowerCase() !== tagMatch.toLowerCase()) return false;
    if (idMatch && el.id !== idMatch) return false;
    for (const c of clsMatches) if (!el.classList.contains(c)) return false;
    for (const [k, v] of attrMatches) {
      const actual = el.getAttribute(k);
      if (actual === null) return false;
      if (v !== null && actual !== v) return false;
    }
    return true;
  };

  const matchesSelector = (el, sel) => {
    return String(sel || '').split(',').some((branch) => {
      const tokens = branch.trim().split(/\s+/).filter(Boolean);
      if (!tokens.length) return false;
      if (!matchesSimple(el, tokens[tokens.length - 1])) return false;
      let cur = el.parentNode;
      for (let i = tokens.length - 2; i >= 0; i--) {
        while (cur && !matchesSimple(cur, tokens[i])) cur = cur.parentNode;
        if (!cur) return false;
        cur = cur.parentNode;
      }
      return true;
    });
  };

  base.matches = (sel) => matchesSelector(base, sel);
  base.closest = (sel) => {
    let cur = base;
    while (cur) {
      if (matchesSelector(cur, sel)) return cur;
      cur = cur.parentNode;
    }
    return null;
  };
  base.querySelectorAll = (sel) => {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children || []) {
        if (matchesSelector(ch, sel)) out.push(ch);
        walk(ch);
      }
    };
    walk(base);
    return out;
  };
  base.querySelector = (sel) => base.querySelectorAll(sel)[0] || null;

  base.removeEventListener = (type, fn) => {
    const arr = base.listeners && base.listeners[type];
    if (!arr) return;
    const idx = arr.indexOf(fn);
    if (idx >= 0) arr.splice(idx, 1);
  };
  base.dispatchEvent = (ev) => {
    const eventObj = ev && typeof ev === 'object' ? ev : { type: 'click' };
    if (!eventObj.target) eventObj.target = base;
    let stopped = false;
    eventObj.preventDefault = eventObj.preventDefault || (() => {});
    eventObj.stopPropagation = () => { stopped = true; };
    let cur = base;
    while (cur && !stopped) {
      eventObj.currentTarget = cur;
      const list = (cur.listeners && cur.listeners[eventObj.type]) || [];
      for (const fn of list) {
        fn.call(cur, eventObj);
        if (stopped) break;
      }
      const onHandler = cur['on' + eventObj.type];
      if (typeof onHandler === 'function') onHandler.call(cur, eventObj);
      cur = cur.parentNode;
    }
    return true;
  };
  base.dispatchClick = () => base.dispatchEvent({ type: 'click', button: 0 });
  base.click = () => base.dispatchClick();

  const serializeNode = (node) => {
    syncClassAttr();
    if (!node.children.length && rawHtml && node === base) {
      return rawHtml;
    }
    const tag = node.tagName.toLowerCase();
    const parts = ['<' + tag];
    for (const [k, v] of Object.entries(attrs)) {
      parts.push(' ' + k + '="' + escHTML(v) + '"');
    }
    for (const [dk, dv] of Object.entries(node.dataset || {})) {
      const aname = 'data-' + toKebab(dk);
      if (!Object.prototype.hasOwnProperty.call(attrs, aname)) {
        parts.push(' ' + aname + '="' + escHTML(dv) + '"');
      }
    }
    parts.push('>');
    if (node.children.length) {
      for (const ch of node.children) parts.push(ch._serialize ? ch._serialize() : '');
    } else if (node.textContent) {
      parts.push(escHTML(node.textContent));
    }
    if (!voidTags.has(tag)) parts.push('</' + tag + '>');
    return parts.join('');
  };
  base._serialize = () => serializeNode(base);

  const parseIntoChildren = (htmlStr) => {
    for (const c of base.children.slice()) base.removeChild(c);
    const s = String(htmlStr || '');
    const stack = [base];
    const tagRe = /<!--[\s\S]*?-->|<\/([a-zA-Z0-9_-]+)>|<([a-zA-Z0-9_-]+)([^>]*)>|([^<]+)/g;
    let m;
    while ((m = tagRe.exec(s))) {
      if (m[1]) {
        const closeTag = m[1].toUpperCase();
        while (stack.length > 1 && stack[stack.length - 1].tagName !== closeTag) stack.pop();
        if (stack.length > 1) stack.pop();
      } else if (m[2]) {
        const t = m[2];
        const rawAttrs = m[3] || '';
        const selfClose = rawAttrs.trim().endsWith('/') || voidTags.has(t.toLowerCase());
        const node = makeRichEl('', '', t);
        const attrRe = /([a-zA-Z0-9_:-]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+)))?/g;
        let am;
        while ((am = attrRe.exec(rawAttrs))) {
          const ak = am[1];
          if (!ak || ak === '/') continue;
          const av = am[2] ?? am[3] ?? am[4] ?? '';
          node.setAttribute(ak, av.replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"'));
        }
        stack[stack.length - 1].appendChild(node);
        if (!selfClose) stack.push(node);
      } else if (m[4]) {
        const parent = stack[stack.length - 1];
        if (parent && m[4]) {
          parent.textContent = (parent.textContent || '') + m[4];
        }
      }
    }
  };

  Object.defineProperty(base, 'innerHTML', {
    get() {
      if (base.children.length) return base.children.map((ch) => (ch._serialize ? ch._serialize() : '')).join('');
      return rawHtml;
    },
    set(v) {
      rawHtml = String(v ?? '');
      parseIntoChildren(rawHtml);
    },
  });

  if (id) domIds[id] = base;
  return base;
}

const rootEl = makeRichEl('__root__', '', 'body');
for (const [id, cls, tag] of [
  ['tab-swarm', 'tab-panel active', 'div'],
  ['subtab-overview', 'subtab-panel active', 'div'],
  ['app-topbar', 'topbar', 'header'],
  ['freshness-anchor', 'popover-anchor', 'div'],
  ['swarm-hero-header', '', 'div'],
  ['swarm-hero-actions', 'header-actions', 'div'],
  ['btn-swarm-peek-coord', 'btn-ghost btn-sm', 'button'],
  ['sw-summary-peers', 'summary-stat hidden', 'span'],
  ['sw-hero-title', '', 'h2'],
  ['sw-hero-sub', '', 'div'],
  ['sw-detail-empty', 'hidden', 'div'],
  ['sw-detail-main', '', 'div'],
  ['swarm-switcher-bar', 'switcher-triage-bar', 'div'],
  ['swarm-switcher-list', 'runs-list', 'div'],
  ['swarm-switcher-popover', 'popover runs-popover hidden', 'div'],
  ['btn-swarm-switcher', 'title-switcher', 'button'],
  ['swarm-switcher-text', 'topic-title', 'span'],
  ['swarm-title', 'topic-title', 'h1'],
  ['swarm-status-glyph', 'glyph-slot', 'span'],
  ['swarm-workspace', 'board-surface', 'div'],
  ['switcher-empty', 'hidden', 'div'],
  ['sw-switcher-search', '', 'input'],
  ['switcher-triage-bar', '', 'div'],
  ['sw-ov-orient-pill', 'ov-orient-toggle', 'div'],
  ['btn-ov-orient-td', 'seg-btn active', 'button'],
  ['btn-ov-orient-lr', 'seg-btn', 'button'],
  ['sw-ov-ws-layout-pill', 'ov-orient-toggle hidden', 'div'],
  ['btn-ws-layout-portals', 'seg-btn active', 'button'],
  ['btn-ws-layout-metro', 'seg-btn', 'button'],
  ['sw-ov-scope-pill', 'ov-orient-toggle ov-scope-toggle', 'div'],
  ['btn-graph-scope-swarm', 'seg-btn active', 'button'],
  ['btn-graph-scope-workspace', 'seg-btn', 'button'],
  ['ws-scope-count', 'ws-scope-badge tnum', 'span'],
  ['sw-ov-right-pill', 'ov-right-actions', 'div'],
  ['btn-ws-clear-focus', 'btn-ghost btn-xs hidden', 'button'],
  ['btn-sw-contextual', 'btn-ghost btn-xs', 'button'],
  ['swarm-graph-box', 'swarm-graph-box', 'div'],
  ['swarm-svg', '', 'svg'],
  ['swarm-graph-empty', 'empty-state hidden', 'div'],
  ['workspace-graph-box', 'ws-graph-viewport hidden', 'div'],
  ['peers-drawer-dot', 'status-dot ok', 'span'],
  ['peers-drawer-repo', 'peers-hub-repo', 'span'],
  ['peers-drawer-meta', 'muted-text mono peers-drawer-meta', 'span'],
  ['peers-drawer-status', 'pill pill-ok', 'span'],
  ['peers-tab-peers', 'peers-tab-btn active', 'button'],
  ['peers-tab-bus', 'peers-tab-btn', 'button'],
  ['peers-tab-send', 'peers-tab-btn', 'button'],
  ['peers-overlap-banner', 'peers-ov-banner hidden', 'div'],
  ['peers-drawer-body', 'peers-drawer-body', 'div'],
  ['peers-composer-form', 'peers-composer hidden', 'form'],
  ['peers-msg-to', 'peers-select', 'select'],
  ['peers-msg-intent', 'peers-select', 'select'],
  ['peers-msg-paths', 'peers-input', 'input'],
  ['peers-msg-text', 'peers-input', 'input'],
  ['btn-peers-msg-send', 'btn-primary btn-sm', 'button'],
  ['btn-refresh-swarm-peers', 'btn-ghost btn-icon', 'button'],
  ['btn-close-swarm-peers', 'btn-ghost btn-icon', 'button'],
]) rootEl.appendChild(makeRichEl(id, cls, tag));

domIds['app-topbar'].appendChild(domIds['freshness-anchor']);
domIds['swarm-hero-actions'].appendChild(domIds['btn-swarm-peek-coord']);
domIds['btn-ov-orient-td'].dataset.ovOrient = 'TD';
domIds['btn-ov-orient-lr'].dataset.ovOrient = 'LR';
domIds['btn-ws-layout-portals'].dataset.wsLayout = 'portals';
domIds['btn-ws-layout-metro'].dataset.wsLayout = 'metro';
domIds['btn-graph-scope-swarm'].dataset.graphScope = 'swarm';
domIds['btn-graph-scope-workspace'].dataset.graphScope = 'workspace';
domIds['peers-tab-peers'].dataset.peersTab = 'peers';
domIds['peers-tab-bus'].dataset.peersTab = 'bus';
domIds['peers-tab-send'].dataset.peersTab = 'send';

globalThis.document = {
  hidden: false,
  hasFocus: () => true,
  activeElement: null,
  body: rootEl,
  getElementById: (id) => domIds[id] || null,
  querySelector: (sel) => {
    if (sel === '#swarm-hero-header .header-actions') return domIds['swarm-hero-actions'];
    return rootEl.querySelector(sel);
  },
  querySelectorAll: (sel) => rootEl.querySelectorAll(sel),
  addEventListener: () => {},
  createElement: (tag) => makeRichEl('', '', tag),
  createElementNS: (_ns, tag) => makeRichEl('', '', tag),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
globalThis.requestAnimationFrame = (fn) => { if (typeof fn === 'function') fn(0); return 1; };
globalThis.ResizeObserver = class { observe() {} disconnect() {} };

let nextGraphPayload = null;
let graphFetchCount = 0;
let detailFetchCount = 0;
let lastFetchedDetailId = '';
const fetchedSwarmPaths = [];
let forceGraphError = '';

globalThis.fetch = (url) => {
  const u = String(url || '');
  if (u.startsWith('/api/workspaces/graph')) {
    graphFetchCount += 1;
    if (forceGraphError) {
      return Promise.resolve({
        ok: false, status: 500, statusText: 'Internal Server Error',
        headers: { get: () => 'application/json' },
        json: () => Promise.resolve({ error: forceGraphError }),
        text: () => Promise.resolve(forceGraphError),
      });
    }
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve(nextGraphPayload),
    });
  }
  if (u.startsWith('/api/workspaces/events')) {
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve({
        events: [
          { seq: 41, kind: 'message', intent: 'handoff', from_label: 'Alpha', body: 'Ready for Beta' },
          { seq: 42, kind: 'overlap_notice', from_label: 'solo-fixer', body: 'Shared edit', paths: ['internal/server/assets/styles.css'] },
        ],
        head_seq: 42,
      }),
    });
  }
  if (u.startsWith('/api/workspaces')) {
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve({
        workspaces: [{
          ws_key: '/workspace/repos/nectere',
          branch: 'feat/workspace-graph',
          version: 2,
          bus_seq: 42,
          dirty_unmerged: true,
          swarms: [
            { swarm_id: 'swm-alpha', title: 'Alpha Core Graph', status: 'active', branch: 'feat/workspace-graph', active_tasks: 1, active_members: 2 },
            { swarm_id: 'swm-beta', title: 'Beta Docs & Bus', status: 'active', branch: 'main', active_tasks: 1, active_members: 1 },
          ],
          solos: [{ session_id: 'conv:solo-1', conv_id: 'solo-1', label: 'solo-fixer', branch: 'feat/workspace-graph', joined_explicit: true, soft_claims: { 'internal/server/assets/styles.css': { path: 'internal/server/assets/styles.css' } } }],
          remotes: [{ session_id: 'rem-01', host_label: 'comlink-hub', title: 'Remote Build Lane', branch: 'feat/workspace-graph', kind: 'swarm' }],
        }],
      }),
    });
  }
  if (u === '/api/swarms' || u.startsWith('/api/swarms?')) {
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve({
        swarms: [
          { swarm_id: 'swm-alpha', title: 'Alpha Core Graph', status: 'active', workspace_dir: '/workspace/repos/nectere', board_seq: 10 },
          { swarm_id: 'swm-beta', title: 'Beta Docs & Bus', status: 'active', workspace_dir: '/workspace/repos/nectere', board_seq: 6 },
        ],
      }),
    });
  }
  if (u.startsWith('/api/swarms/')) {
    const rest = decodeURIComponent(u.slice('/api/swarms/'.length).split('?')[0]);
    fetchedSwarmPaths.push(rest);
    if (rest.includes('/')) {
      return Promise.resolve({
        ok: true, status: 200,
        headers: { get: () => 'application/json' },
        json: () => Promise.resolve({ entries: [], events: [], head_seq: 0, tree: null }),
      });
    }
    detailFetchCount += 1;
    const swId = rest;
    lastFetchedDetailId = swId;
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve({
        swarm: {
          swarm_id: swId, title: 'Swarm ' + swId, status: 'active', board_seq: 7,
          workspace_dir: '/workspace/repos/nectere',
          tasks: { b1: { name: 'b1', status: 'active', assignee: 'worker-b' } },
          members: { coordinator: { name: 'coordinator', state: 'working', model: 'Claude Sonnet 4.6' } },
          accords: {}, attention: [],
        },
        board: [],
      }),
    });
  }
  return Promise.resolve({ ok: true, status: 200, headers: { get: () => 'application/json' }, json: () => Promise.resolve({}) });
};
`

	body := `
const N = window.__nectere;
const store = N.store;
const A = N.actions;

N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};

const wsKey = '/workspace/repos/nectere';
nextGraphPayload = {
  ws_key: wsKey,
  repo_name: 'nectere',
  branch: 'feat/workspace-graph',
  head_sha: 'abc1234',
  version: 2,
  bus_seq: 42,
  dirty_unmerged: true,
  swarms: [
    {
      swarm_id: 'swm-alpha',
      title: 'Alpha Core Graph',
      goal: 'Ship workspace graph',
      status: 'active',
      branch: 'feat/workspace-graph',
      isolated_worktree: true,
      active_agents: 2,
      total_agents: 3,
      effective_pct: 66,
      done_tasks: 1,
      total_tasks: 3,
      total_tokens: 48200,
      dominant_model: 'Gemini 2.5 Pro',
      element_key: 'pro-next',
      nodes: [
        { name: 't1_backend', label: 'Backend API', status: 'accepted', assignee: 'w1', host: 'hub', wave: 0, depends_on: [], owned_paths: ['internal/server/workspace_graph.go'] },
        { name: 't2_render', label: 'SVG Portals & Metro', status: 'active', assignee: 'w2', host: 'hub', wave: 1, depends_on: ['t1_backend'], owned_paths: ['internal/server/assets/js/06_workspace_graph.js'] },
        { name: 't3_tests', label: 'Integration Verify', status: 'waiting_deps', wave: 2, depends_on: ['t2_render'], owned_paths: ['internal/server/workspace_graph_test.go'] },
      ],
      edges: [
        { from: 't1_backend', to: 't2_render' },
        { from: 't2_render', to: 't3_tests' },
      ],
    },
    {
      swarm_id: 'swm-beta',
      title: 'Beta Docs & Bus',
      goal: 'Align bus contracts',
      status: 'active',
      branch: 'main',
      active_agents: 1,
      total_agents: 2,
      effective_pct: 50,
      done_tasks: 1,
      total_tasks: 2,
      total_tokens: 15900,
      dominant_model: 'Claude Sonnet 4.6',
      element_key: '3p',
      nodes: [
        { name: 'b1_schema', label: 'Contract Doc', status: 'accepted', assignee: 'wb1', wave: 0, depends_on: [] },
        { name: 'b2_wire', label: 'Wire Consumer', status: 'active', assignee: 'wb2', wave: 1, depends_on: ['b1_schema'] },
      ],
      edges: [{ from: 'b1_schema', to: 'b2_wire' }],
    },
    {
      swarm_id: 'swm-child',
      parent_swarm_id: 'swm-alpha',
      title: 'Child Telemetry',
      goal: 'Trace perf',
      status: 'completed',
      active_agents: 0,
      total_agents: 1,
      effective_pct: 100,
      done_tasks: 1,
      total_tasks: 1,
      total_tokens: 4100,
      dominant_model: 'Gemini 2.5 Flash',
      element_key: 'flash-next',
      nodes: [
        { name: 'c1_bench', label: 'Bench Render', status: 'accepted', wave: 0, depends_on: [] },
      ],
      edges: [],
    },
  ],
  solos: [
    { session_id: 'conv:solo-1', conv_id: 'solo-1', label: 'solo-fixer', branch: 'feat/workspace-graph', goal: 'Fix CSS var', claimed_paths: ['internal/server/assets/styles.css'] },
  ],
  remotes: [
    { session_id: 'rem-01', full_session_id: 'rem-01-full', peer_prefix: 'peer1234', host_label: 'comlink-hub', title: 'Remote Build Lane', branch: 'feat/workspace-graph', kind: 'swarm' },
  ],
  links: [
    { from: 'swm-alpha', to: 'swm-beta', kind: 'bus', intent: 'handoff', label: 'handoff', paths: ['internal/server/workspace_graph.go'], seq: 41, body: 'Schema locked' },
    { from: 'swm-alpha', to: 'swm-child', kind: 'lineage', label: 'parent -> child' },
    { from: 'swm-beta', to: 'conv:solo-1', kind: 'overlap', label: 'shared edit', paths: ['internal/server/assets/styles.css'], seq: 42 },
  ],
  overlaps: [
    { path: 'internal/server/assets/styles.css', owners: ['swm-beta', 'conv:solo-1'], seq: 42, body: 'Concurrent CSS edit' },
  ],
};

// Wire real store subscriptions & DOM event handlers.
N.ui.bindStoreSubscriptions?.();
N.swarm.bindEvents?.();
N.swarm.bindStoreSubscriptions?.();

// 1) Redux Store unit verification for Workspace Graph actions, selectors, and legacy facade.
assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'initial graphScope is swarm');
assert(N.selectors.selectWsGraphLayout(store.getState()) === 'portals', 'initial wsGraphLayout is portals');
assert(N.selectors.selectWsGraphFocus(store.getState()) === '', 'initial wsGraphFocus is empty');

store.dispatch(A.workspaceGraphLoading(wsKey, true));
assert(N.state.wsGraphLoading === true && N.state.wsGraphWsKey === wsKey, 'loading state & legacy facade updated');
store.dispatch(A.workspaceGraphFailed(wsKey, 'temporary glitch'));
assert(N.state.wsGraphLoading === false && N.state.wsGraphError === 'temporary glitch', 'failed state clears loading');

store.dispatch(A.workspaceGraphLoaded(wsKey, nextGraphPayload));
assert(N.selectors.selectWorkspaceGraph(store.getState()) === nextGraphPayload, 'selectWorkspaceGraph returns payload');
assert(N.state.wsGraph === nextGraphPayload && N.state.wsGraphError === '', 'loaded updates N.state.wsGraph and clears error');

store.dispatch(A.graphScopeSet('invalid-scope'));
assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'invalid scope ignored');
store.dispatch(A.wsGraphLayoutSet('metro', { persist: false }));
assert(N.selectors.selectWsGraphLayout(store.getState()) === 'metro' && N.state.wsGraphLayout === 'metro', 'layout switches to metro');
store.dispatch(A.wsGraphLayoutSet('portals', { persist: false }));

store.dispatch(A.wsGraphFocusSet('swm-beta'));
assert(N.selectors.selectWsGraphFocus(store.getState()) === 'swm-beta' && N.state.wsGraphFocus === 'swm-beta', 'focus set updates store and facade');
store.dispatch(A.wsGraphFocusSet(''));
assert(N.selectors.selectWsGraphFocus(store.getState()) === '', 'focus clears cleanly');

// Seed active swarm list & detail + P1 workspace hub data.
const swarmList = [
  { swarm_id: 'swm-alpha', title: 'Alpha Core Graph', status: 'active', workspace_dir: wsKey, board_seq: 10 },
  { swarm_id: 'swm-beta', title: 'Beta Docs & Bus', status: 'active', workspace_dir: wsKey, board_seq: 6 },
];
store.dispatch(A.swarmsLoaded(swarmList));
store.dispatch(A.swarmDetailLoaded({
  swarm_id: 'swm-alpha', title: 'Alpha Core Graph', status: 'active', board_seq: 10, workspace_dir: wsKey,
  tasks: { t1_backend: { name: 't1_backend', status: 'accepted' }, t2_render: { name: 't2_render', status: 'active' } },
  members: { coordinator: { name: 'coordinator', state: 'working', model: 'Gemini 2.5 Pro' } },
  accords: {}, attention: [],
}, [], { activate: true }));
store.dispatch(A.workspacesLoaded([{
  ws_key: wsKey, branch: 'feat/workspace-graph', version: 2, bus_seq: 42, dirty_unmerged: true,
  swarms: [
    { swarm_id: 'swm-alpha', title: 'Alpha Core Graph', status: 'active', branch: 'feat/workspace-graph', active_tasks: 1, active_members: 2 },
    { swarm_id: 'swm-beta', title: 'Beta Docs & Bus', status: 'active', branch: 'main', active_tasks: 1, active_members: 1 },
  ],
  solos: [{ session_id: 'conv:solo-1', conv_id: 'solo-1', label: 'solo-fixer', branch: 'feat/workspace-graph', joined_explicit: true, soft_claims: { 'internal/server/assets/styles.css': { path: 'internal/server/assets/styles.css' } } }],
  remotes: [{ session_id: 'rem-01', host_label: 'comlink-hub', title: 'Remote Build Lane', branch: 'feat/workspace-graph', kind: 'swarm' }],
}], { fetchedAt: Date.now() }));
store.dispatch(A.workspaceEventsLoaded(wsKey, [
  { seq: 41, kind: 'message', intent: 'handoff', from_label: 'Alpha', body: 'Ready for Beta' },
  { seq: 42, kind: 'overlap_notice', from_label: 'solo-fixer', body: 'Shared edit', paths: ['internal/server/assets/styles.css'] },
], 42, { replace: true }));

runPromise((async () => {
  const checkSvgSanity = (label) => {
    const html = domIds['workspace-graph-box'].innerHTML;
    assert(html.includes('<svg'), label + ': rendered SVG element present');
    for (const bad of ['undefined', 'NaN', '[object']) {
      assert(!html.includes(bad), label + ': SVG must not contain ' + bad + ' (snippet: ' + html.slice(0, 240) + ')');
    }
    return html;
  };

  // (a) Canvas Pill Swarm <-> Workspace toggle and [TD|LR] <-> [Portals|Metro] pill swap.
  assert(!domIds['sw-ov-orient-pill'].classList.contains('hidden'), 'TD/LR pill visible in swarm scope');
  assert(domIds['sw-ov-ws-layout-pill'].classList.contains('hidden'), 'Portals/Metro pill hidden in swarm scope');
  assert(!domIds['swarm-graph-box'].classList.contains('hidden'), 'swarm graph visible initially');
  assert(domIds['workspace-graph-box'].classList.contains('hidden'), 'workspace graph hidden initially');

  domIds['btn-graph-scope-workspace'].dispatchClick();
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'workspace', 'Canvas Pill toggles scope to workspace');
  assert(domIds['sw-ov-orient-pill'].classList.contains('hidden'), '[TD|LR] pill hides in workspace scope');
  assert(!domIds['sw-ov-ws-layout-pill'].classList.contains('hidden'), '[Portals|Metro] pill shows in workspace scope');
  assert(domIds['swarm-graph-box'].classList.contains('hidden'), 'swarm graph hides in workspace scope');
  assert(!domIds['workspace-graph-box'].classList.contains('hidden'), 'workspace graph shows in workspace scope');
  assert(!domIds['ws-scope-count'].classList.contains('hidden') && domIds['ws-scope-count'].textContent === '2', 'scope badge shows active swarm count');

  // (b) 01 Portals SVG rendering & zero undefined/NaN/[object.
  const portalsHtml = checkSvgSanity('Portals');
  assert(portalsHtml.includes('Alpha Core Graph') && portalsHtml.includes('Beta Docs &amp; Bus'), 'Portals SVG contains swarm titles');
  assert(portalsHtml.includes('data-ws-portal-swarm="swm-alpha"') && portalsHtml.includes('data-ws-dive-swarm="swm-beta"'), 'Portals SVG contains portal cards and Open ↗ dive buttons');
  assert(portalsHtml.includes('W0') && portalsHtml.includes('W1') && portalsHtml.includes('ws-intra-edge'), 'Portals SVG contains nested wave labels and intra-swarm edges');
  assert(portalsHtml.includes('ws-link-arc is-bus') && portalsHtml.includes('ws-link-arc is-lineage') && portalsHtml.includes('ws-link-arc is-overlap'), 'Portals SVG renders bus, lineage, and overlap inter-entity arcs');
  assert(portalsHtml.includes('solo-fixer') && portalsHtml.includes('comlink-hub'), 'Portals SVG dock shows solo and remote entities');

  // Swap to 03 Metro via [Portals|Metro] pill.
  domIds['btn-ws-layout-metro'].dispatchClick();
  assert(N.selectors.selectWsGraphLayout(store.getState()) === 'metro', 'Metro pill sets layout to metro');
  assert(domIds['btn-ws-layout-metro'].classList.contains('active') && !domIds['btn-ws-layout-portals'].classList.contains('active'), 'Metro button active');
  const metroHtml = checkSvgSanity('Metro');
  assert(metroHtml.includes('ws-metro-rail') && metroHtml.includes('WAVE 0') && metroHtml.includes('WAVE 1'), 'Metro SVG renders horizontal rail lanes and wave columns');
  assert(metroHtml.includes('Alpha Core Graph') && metroHtml.includes('styles.css'), 'Metro SVG includes swarm titles and overlap rail');

  // (c) Spotlight click + Clear spotlight (both header #btn-ws-clear-focus and HUD button).
  const betaCard = domIds['workspace-graph-box'].querySelector('[data-ws-portal-swarm="swm-beta"]');
  assert(betaCard, 'rendered portal card for swm-beta queryable in DOM');
  betaCard.dispatchClick();
  assert(N.selectors.selectWsGraphFocus(store.getState()) === 'swm-beta', 'clicking portal/rail focuses swm-beta');
  assert(!domIds['btn-ws-clear-focus'].classList.contains('hidden'), 'Clear spotlight button visible while focused');
  assert(domIds['workspace-graph-box'].innerHTML.includes('is-focused') && domIds['workspace-graph-box'].innerHTML.includes('is-dimmed'), 'spotlight focus and dim classes applied');

  domIds['btn-ws-clear-focus'].dispatchClick();
  assert(N.selectors.selectWsGraphFocus(store.getState()) === '', 'header Clear spotlight resets wsGraphFocus');
  assert(domIds['btn-ws-clear-focus'].classList.contains('hidden'), 'header Clear spotlight button hides after clear');

  // Re-focus another portal card (swm-alpha) and clear via HUD action button.
  const alphaFocusCard = domIds['workspace-graph-box'].querySelector('[data-ws-portal-swarm="swm-alpha"]');
  assert(alphaFocusCard, 'alpha card queryable for spotlight');
  alphaFocusCard.dispatchClick();
  assert(N.selectors.selectWsGraphFocus(store.getState()) === 'swm-alpha', 'clicking alpha card focuses swm-alpha');
  const hudClear = domIds['workspace-graph-box'].querySelector('[data-ws-hud-action="clear-focus"]');
  assert(hudClear, 'HUD Clear spotlight button present while focused');
  hudClear.dispatchClick();
  assert(N.selectors.selectWsGraphFocus(store.getState()) === '', 'HUD clear-focus resets spotlight cleanly');

  // Verify clicking solo chip invokes N.api.openConversation without throwing.
  let openedConv = '';
  N.api.openConversation = (cid) => { openedConv = String(cid || ''); };
  const soloChip = domIds['workspace-graph-box'].querySelector('[data-ws-solo-id="conv:solo-1"]');
  assert(soloChip, 'solo chip present in Metro SVG');
  soloChip.dispatchClick();
  assert(openedConv === 'solo-1', 'clicking solo chip opens solo-1 conversation');

  // Toggle back to Swarm via Canvas Pill and verify pill restoration.
  domIds['btn-graph-scope-swarm'].dispatchClick();
  assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'Canvas Pill switches back to swarm');
  assert(!domIds['sw-ov-orient-pill'].classList.contains('hidden') && domIds['sw-ov-ws-layout-pill'].classList.contains('hidden'), 'pill bar swaps back to [TD|LR]');

  // Re-enter Workspace via Portals and test (d) Open ↗ + dblclick dive-in.
  domIds['btn-ws-layout-portals'].dispatchClick();
  domIds['btn-graph-scope-workspace'].dispatchClick();
  await new Promise((r) => setTimeout(r, 15));
  const detailBefore = detailFetchCount;
  const openBtn = domIds['workspace-graph-box'].querySelector('[data-ws-dive-swarm="swm-beta"]');
  assert(openBtn, 'Open ↗ dive button present for swm-beta');
  openBtn.dispatchClick();
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'Open ↗ switches back to swarm scope');
  assert(N.selectors.selectActiveSwarmId(store.getState()) === 'swm-beta', 'Open ↗ selects target swarm swm-beta');
  assert(detailFetchCount > detailBefore && lastFetchedDetailId === 'swm-beta', 'Open ↗ fetches detail for target swarm');

  // Test dblclick dive-in on swm-alpha card.
  domIds['btn-graph-scope-workspace'].dispatchClick();
  await new Promise((r) => setTimeout(r, 15));
  const alphaCard = domIds['workspace-graph-box'].querySelector('[data-ws-portal-swarm="swm-alpha"]');
  assert(alphaCard, 'alpha card queryable for dblclick');
  alphaCard.dispatchEvent({ type: 'dblclick', button: 0 });
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'dblclick switches back to swarm scope');
  assert(N.selectors.selectActiveSwarmId(store.getState()) === 'swm-alpha', 'dblclick selects target swarm swm-alpha');

  // (e) Switcher Active · N ⬡ Graph ↗ shortcut.
  domIds['swarm-switcher-popover'].classList.remove('hidden');
  N.swarm.renderSwitcherList();
  const switcherHtml = domIds['swarm-switcher-list'].innerHTML;
  assert(switcherHtml.includes('Active · 2') && switcherHtml.includes('switcher-ws-graph-btn'), 'switcher renders Active · 2 header and Graph ↗ shortcut');
  const switcherGraphBtn = domIds['swarm-switcher-list'].querySelector('.switcher-ws-graph-btn[data-open-ws-graph="portals"]');
  assert(switcherGraphBtn, 'switcher ⬡ Graph ↗ button queryable');
  switcherGraphBtn.dispatchClick();
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'workspace' && N.selectors.selectWsGraphLayout(store.getState()) === 'portals', 'switcher shortcut opens Workspace Graph in Portals layout');

  // Reset to swarm scope before testing P1 Peers entry points.
  domIds['btn-graph-scope-swarm'].dispatchClick();
  assert(N.selectors.selectGraphScope(store.getState()) === 'swarm', 'reset to swarm scope before P1 tests');

  // (f) P1 Peers ⬡ Graph ↗ + Overlap Inspect in Metro ↗ shortcuts.
  const peersBtn = domIds['btn-swarm-peers'];
  assert(peersBtn, 'P1 #btn-swarm-peers mounted');
  peersBtn.dispatchClick();
  const drawer = domIds['swarm-peers-drawer'];
  assert(drawer && !drawer.classList.contains('hidden'), 'P1 Peers drawer opened');

  const peersGraphBtn = domIds['btn-peers-open-ws-graph'];
  assert(peersGraphBtn && peersGraphBtn.getAttribute('data-open-ws-graph') === 'portals', 'P1 header ⬡ Graph ↗ button present');
  peersGraphBtn.dispatchClick();
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'workspace' && N.selectors.selectWsGraphLayout(store.getState()) === 'portals', 'P1 ⬡ Graph ↗ opens Workspace Graph in Portals layout');
  assert(drawer.classList.contains('hidden'), 'P1 drawer closes cleanly when jumping to Workspace Graph');

  // Open P1 again and click Overlap "Inspect in Metro ↗".
  domIds['btn-graph-scope-swarm'].dispatchClick();
  peersBtn.dispatchClick();
  assert(!domIds['peers-overlap-banner'].classList.contains('hidden'), 'P1 overlap banner shown');
  const metroInspectBtn = domIds['peers-overlap-banner'].querySelector('.peers-ov-metro-btn[data-open-ws-graph="metro"]');
  assert(metroInspectBtn && domIds['peers-overlap-banner'].innerHTML.includes('Inspect in Metro'), 'P1 overlap banner includes Inspect in Metro ↗ button');
  metroInspectBtn.dispatchClick();
  await new Promise((r) => setTimeout(r, 20));
  assert(N.selectors.selectGraphScope(store.getState()) === 'workspace' && N.selectors.selectWsGraphLayout(store.getState()) === 'metro', 'Overlap Inspect in Metro ↗ opens Workspace Graph in Metro layout');
  assert(drawer.classList.contains('hidden'), 'P1 drawer closes when jumping to Metro');
  checkSvgSanity('Metro after Inspect');

  // Verify error keeps stale scene gracefully + empty graph renders empty card without undefined/NaN.
  forceGraphError = 'backend timeout';
  await N.swarm.refreshWorkspaceGraph(true);
  assert(N.state.wsGraphError.includes('backend timeout'), 'error recorded on store facade without throwing');
  forceGraphError = '';
  nextGraphPayload = { ws_key: wsKey, repo_name: 'nectere', branch: 'main', swarms: [], solos: [], remotes: [], links: [], overlaps: [] };
  await N.swarm.refreshWorkspaceGraph(true);
  const emptyHtml = domIds['workspace-graph-box'].innerHTML;
  assert(emptyHtml.includes('No workspace graph activity') && emptyHtml.includes('No active swarms or peers found'), 'empty workspace state renders clean empty card');
  assert(!emptyHtml.includes('undefined') && !emptyHtml.includes('NaN'), 'empty state contains no undefined or NaN');
  assert(graphFetchCount >= 2, 'refreshWorkspaceGraph hit backend /api/workspaces/graph');
})());
`

	runJSHarness(
		t,
		"workspace_graph_store_runtime_test",
		appJSFamilyModules("store", "format", "api", "ui", "swarm", "workspace_graph"),
		true,
		prelude,
		body,
	)
}

func TestWorkspaceGraph_ScaleCapsAndCanvas_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.devicePixelRatio = 1;
let allowCanvas2D = false;
function makeMock2D() {
  return {
    globalAlpha: 1, fillStyle: '', strokeStyle: '', lineWidth: 1, lineCap: 'butt', lineJoin: 'miter',
    font: '', textBaseline: 'alphabetic',
    setTransform() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    bezierCurveTo() {}, setLineDash() {}, arcTo() {}, roundRect() {}, closePath() {},
    fill() {}, stroke() {}, save() {}, restore() {}, fillText() {},
  };
}
function makeWsEl(tag = 'div', w = 1120, h = 640) {
  const attrs = {};
  const ls = {};
  const children = [];
  const cls = new Set();
  const el = {
    nodeType: 1,
    tagName: String(tag || 'div').toUpperCase(),
    children,
    parentNode: null,
    parentElement: null,
    style: {},
    width: 0,
    height: 0,
    clientWidth: w,
    clientHeight: h,
    get firstChild() { return children[0] || null; },
    classList: {
      add: (...a) => a.forEach((c) => cls.add(c)),
      remove: (...a) => a.forEach((c) => cls.delete(c)),
      toggle: (c, f) => (f === undefined ? (cls.has(c) ? (cls.delete(c), false) : (cls.add(c), true)) : (f ? cls.add(c) : cls.delete(c), Boolean(f))),
      contains: (c) => cls.has(c),
    },
    setAttribute(k, v) { attrs[k] = String(v); if (k === 'class') { cls.clear(); String(v).split(/\s+/).filter(Boolean).forEach((c) => cls.add(c)); } },
    getAttribute: (k) => (Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null),
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) { const a = ls[ev]; if (!a) return; const i = a.indexOf(fn); if (i >= 0) a.splice(i, 1); },
    dispatch(ev) { (ls[ev.type] || []).slice().forEach((fn) => fn(ev)); },
    appendChild(c) { children.push(c); c.parentNode = c.parentElement = el; return c; },
    insertBefore(c, ref) { const i = ref ? children.indexOf(ref) : -1; if (i >= 0) children.splice(i, 0, c); else children.push(c); c.parentNode = c.parentElement = el; return c; },
    removeChild(c) { const i = children.indexOf(c); if (i >= 0) children.splice(i, 1); c.parentNode = c.parentElement = null; return c; },
    remove() { if (el.parentNode) el.parentNode.removeChild(el); },
    closest() { return null; },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: el.clientWidth, height: el.clientHeight, right: el.clientWidth, bottom: el.clientHeight }),
    getContext: (kind) => (kind === '2d' && allowCanvas2D ? makeMock2D() : null),
    queryAll(pred) {
      const out = [];
      const walk = (n) => { for (const c of n.children || []) { if (pred(c)) out.push(c); walk(c); } };
      walk(el);
      return out;
    },
    _text: '',
  };
  Object.defineProperty(el, 'className', { get: () => Array.from(cls).join(' '), set: (v) => el.setAttribute('class', v) });
  Object.defineProperty(el, 'textContent', { get: () => el._text, set: (v) => { el._text = String(v ?? ''); } });
  return el;
}
globalThis.document = {
  documentElement: makeWsEl('html'),
  createElement: (tag) => makeWsEl(tag),
  createElementNS: (_ns, tag) => makeWsEl(tag),
  getElementById: () => null,
};
`
	body := `
const N = window.__nectere;
const box = makeWsEl('div', 1120, 640);

// 1) Sparse huge wave (wave: 5000) renders 1 distinct column, not 5001.
allowCanvas2D = false;
const sparseData = {
  ws_key: 'ws-sparse', repo_name: 'demo',
  swarms: [{ swarm_id: 's1', title: 'Sparse', status: 'active', nodes: [{ name: 't5000', wave: 5000, status: 'running' }], edges: [] }],
  links: [], solos: [], remotes: [], overlaps: [],
};
N.wsGraph.render(box, sparseData, { layout: 'metro' });
const sparseCols = box.queryAll((n) => n.classList.contains('ws-metro-col-title') && n.textContent.startsWith('WAVE '));
assert(sparseCols.length === 1 && sparseCols[0].textContent === 'WAVE 5000', 'sparse wave 5000 must emit 1 column, got ' + sparseCols.length);

// 2) 60 distinct waves capped at 32 WAVE columns + 1 overflow column (+28 waves) + lane overflow pill.
const nodes60 = [];
for (let i = 0; i < 60; i++) nodes60.push({ name: 't' + i, wave: i, status: 'running' });
N.wsGraph.render(box, {
  ws_key: 'ws-waves', repo_name: 'demo',
  swarms: [{ swarm_id: 's1', title: 'Many Waves', status: 'active', nodes: nodes60, edges: [] }],
  links: [], solos: [], remotes: [], overlaps: [],
}, { layout: 'metro' });
const wave60Cols = box.queryAll((n) => n.classList.contains('ws-metro-col-title') && n.textContent.startsWith('WAVE '));
const waveOv = box.queryAll((n) => n.getAttribute('data-ws-metro-overflow') === '28');
const laneOv = box.queryAll((n) => n.getAttribute('data-ws-lane-overflow') === '28');
assert(wave60Cols.length === 32, 'Metro must cap wave columns at 32, got ' + wave60Cols.length);
assert(waveOv.length === 1 && laneOv.length === 1, 'Metro must render +28 waves overflow column and lane overflow summary');

// 3) fitViewToContainer skipped when rect.width <= 40 or rect.height <= 40.
const tiny = makeWsEl('div', 0, 0);
const mt = N.wsGraph.render(tiny, sparseData, { layout: 'portals' });
assert(mt.view.scale === 1 && mt.view.tx === 20 && mt.view.ty === 20, 'fitViewToContainer must skip when rect.width<=40');
tiny.clientWidth = 32; tiny.clientHeight = 500;
N.wsGraph.resetView(tiny);
assert(mt.view.scale === 1 && mt.view.tx === 20 && mt.view.ty === 20, 'resetView skips fit when rect.width<=40');
N.wsGraph.clear(tiny);

// 4) SVG windowing when Canvas2D is unavailable: 20 swarms -> 12 + overflow, 30 solos -> 24 + overflow, 60 links -> 48.
const swarms20 = [];
for (let i = 0; i < 20; i++) swarms20.push({ swarm_id: 'sw-' + i, title: 'Swarm ' + i, status: 'active', nodes: [{ name: 'n', wave: 0, status: 'ok' }], edges: [] });
const solos30 = [];
for (let i = 0; i < 30; i++) solos30.push({ session_id: 'solo-' + i, label: 'Solo ' + i });
const links60 = [];
for (let i = 0; i < 60; i++) links60.push({ from: 'sw-' + (i % 12), to: 'sw-' + ((i + 1 + (i % 5)) % 12), kind: 'bus', intent: 'fyi' });
N.wsGraph.render(box, {
  ws_key: 'ws-win', repo_name: 'demo', swarms: swarms20, links: links60, solos: solos30, remotes: [], overlaps: [],
}, { layout: 'portals' });
assert(box.getAttribute('data-ws-renderer') === 'svg', 'falls back to SVG without Canvas2D');
assert(box.queryAll((n) => n.classList.contains('ws-portal-card')).length === 12, 'SVG windows swarms to 12');
assert(box.queryAll((n) => n.getAttribute('data-ws-swarm-overflow') === '8').length === 1, 'SVG renders +8 more swarms overflow banner');
assert(box.queryAll((n) => n.classList.contains('ws-dock-chip') && n.classList.contains('is-solo')).length === 24, 'Peer dock caps solo chips at 24');
assert(box.queryAll((n) => n.getAttribute('data-ws-dock-overflow') === '6').length === 1, 'Peer dock renders +6 more peers overflow chip');
assert(box.queryAll((n) => n.classList.contains('ws-link-arc')).length === 48, 'SVG caps cross-link arcs at 48');
N.wsGraph.clear(box);

// 5) Canvas2D delegation for dense scenes (>24 nodes or >12 swarms) when Canvas2D is available; <=12/<=24 stays SVG.
allowCanvas2D = true;
N.wsGraph.render(box, sparseData, { layout: 'portals' });
assert(box.getAttribute('data-ws-renderer') === 'svg', 'small workspace graph stays SVG even with Canvas2D');
let focused = '';
let dived = '';
const mc = N.wsGraph.render(box, {
  ws_key: 'ws-canvas', repo_name: 'demo', swarms: swarms20, links: links60, solos: [], remotes: [], overlaps: [],
}, { layout: 'portals', onFocusChange: (id) => { focused = id; }, onDiveSwarm: (id) => { dived = id; } });
assert(box.getAttribute('data-ws-renderer') === 'canvas' && mc.svgEl === null && mc.canvasScene && mc.canvasScene.isSupported, 'dense workspace graph delegates to Canvas2D scene');
assert(mc.canvasScene.getStats().active === true && mc.canvasScene.getStats().nodeCount === 20, 'Canvas2D scene holds all 20 swarms');
// First card sits at world (28, 28, 320, 104).
const sx = mc.view.tx + (28 + 160) * mc.view.scale;
const sy = mc.view.ty + (28 + 52) * mc.view.scale;
box.dispatch({ type: 'click', clientX: sx, clientY: sy, target: box });
assert(focused === 'sw-0', 'canvas click hitTest focuses sw-0, got ' + focused);
box.dispatch({ type: 'dblclick', clientX: sx, clientY: sy, target: box, stopPropagation() {} });
assert(dived === 'sw-0', 'canvas dblclick hitTest dives into sw-0, got ' + dived);
const cvRef = mc.canvasScene;
// 6) SSE metric-only update reuses Canvas2D scene & <canvas> and SVG nodes when topology is unchanged.
const swarms20Updated = swarms20.map((sw, idx) => ({
  ...sw,
  effective_pct: idx === 0 ? 75 : 50,
  done_tasks: idx === 0 ? 1 : 0,
  total_tokens: 12345 + idx,
  active_agents: 2,
}));
const prevCanvasEl = cvRef.canvas;
const mc2 = N.wsGraph.render(box, {
  ws_key: 'ws-canvas', repo_name: 'demo', dirty_unmerged: true, head_sha: 'deadbeef2',
  swarms: swarms20Updated, links: links60, solos: [], remotes: [], overlaps: [],
}, { layout: 'portals' });
assert(mc2.canvasScene === cvRef && mc2.canvasScene.canvas === prevCanvasEl,
  'SSE metric update must reuse Canvas2D scene and <canvas> element');
assert(mc2.hudStatsEl && mc2.hudStatsEl.children.some((c) => c.textContent === 'Dirty unmerged'),
  'reused Canvas2D HUD must patch Dirty unmerged chip in place');
N.wsGraph.clear(box);
assert(cvRef.getStats().backingW === 0 && cvRef.getStats().active === false, 'clear() destroys Canvas2D scene');

allowCanvas2D = false;
const mSvg1 = N.wsGraph.render(box, sparseData, { layout: 'portals' });
const svgRef = mSvg1.svgEl;
const updatedSparse = {
  ...sparseData,
  dirty_unmerged: true,
  swarms: sparseData.swarms.map((sw, idx) => idx === 0 ? {
    ...sw,
    effective_pct: 90,
    done_tasks: 2,
    total_tokens: 9800,
    nodes: (sw.nodes || []).map((n) => ({ ...n, status: 'completed' })),
  } : sw),
};
const mSvg2 = N.wsGraph.render(box, updatedSparse, { layout: 'portals' });
assert(mSvg2.svgEl === svgRef, 'SSE metric update must reuse SVG root element when topology is unchanged');
const metaTexts = svgRef.queryAll((n) => n.classList.contains('ws-portal-meta')).map((n) => n.textContent);
assert(metaTexts.some((t) => t.includes('90%')), 'in-place SVG portal meta must update percentage, got ' + JSON.stringify(metaTexts));
N.wsGraph.clear(box);
`
	assets := append(appJSFamilyModules("format"), "assets/js/04_graph_canvas.js")
	assets = append(assets, appJSFamilyModules("workspace_graph")...)
	runJSHarness(t, "workspace_graph_scale_canvas_test", assets, false, prelude, body)
}
