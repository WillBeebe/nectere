package server

import (
	"context"
	"net/http"
	"testing"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3Server_StatsVerifyEndpointsAndUIAssets(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-v3-server-test-32bytes!!"
		c.Manager = tryV(engine.NewManager(c.LS, c.DataDir))(t, "engine.NewManager")
		c.MCP = &mcp.Executor{LS: c.LS, Token: c.Token}
	})
	ts := mustLiveServer(t, h.Handler)

	// 1. Initialize and drive a v3 swarm with sharded store, streaming report, graded review, and BFT consensus.
	coordConv := "conv-v3srv-coord"
	sid := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "V3 Server UI Swarm", GoalPurpose: "Verify HTTP stats/verify endpoints and embedded UI markers for v3",
		CoordinatorConvID: coordConv, GoalStoreMode: swarm.GoalStoreSharded, ShardCount: 8,
		ProtocolVersion: swarm.ProtocolVersionV3, ConsensusMode: "bft",
	}).SwarmID
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID: sid, CallerConvID: coordConv,
		Members: []swarm.SpawnMemberRequest{
			{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "W1", StartParked: true},
			{Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "V1", StartParked: true},
		},
	}))(t, "SpawnMembersMixed")
	cur, _ := h.Swarms.GetSwarm(sid)
	w1Conv, v1Conv := cur.Members["w1"].ConversationID, cur.Members["v1"].ConversationID

	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_srv", Purpose: "Server v3 test task", Witnesses: []string{"v1"}, DissentPolicy: "block",
	}))(t, "CreateTask")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_srv", Assignee: "w1", Witnesses: []string{"v1"},
	}))(t, "ClaimTask")
	tryV(h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_srv", Content: "Server payload",
		ProtocolVersion: swarm.ProtocolVersionV3, StreamingSealSigned: true,
	}))(t, "ReportWork")
	tryV(h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_srv", Dissent: false,
		Assessment: "Looks good", ProtocolVersion: swarm.ProtocolVersionV3,
		ReviewSeverity: nex.SeverityAdvisory, ReviewScore: 0.9,
	}))(t, "WitnessReview")
	tryV(h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_srv", Outcome: "accept", Reason: "Accepted",
	}))(t, "ResolveTask")

	var statsPayload struct {
		StoreStats swarm.SwarmStoreStats `json:"store_stats"`
	}
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/swarms/"+sid+"/stats", nil, &statsPayload); code != http.StatusOK ||
		statsPayload.StoreStats.GoalStoreMode != swarm.GoalStoreSharded ||
		statsPayload.StoreStats.ShardCount != 8 || statsPayload.StoreStats.ConsensusMode != swarm.ConsensusModeBFT {
		t.Fatalf("unexpected /stats v3 code=%d store_stats=%+v", code, statsPayload.StoreStats)
	}

	var proofRep swarm.SwarmProofReport
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]any{"raw": false}, &proofRep); code != http.StatusOK ||
		!proofRep.AllVerified || !proofRep.CausalSoDVerified || !proofRep.EpochChainVerified ||
		proofRep.ProtocolVersion != swarm.ProtocolVersionV3 || proofRep.GoalStoreMode != swarm.GoalStoreSharded {
		t.Fatalf("unexpected /verify SwarmProofReport v3 code=%d payload=%+v", code, proofRep)
	}

	// 4. Verify embedded HTML/JS assets surface v3 landmarks cleanly.
	assertContainsAll(t, "index.html", fetchLiveText(t, ts.URL, "/"), `id="swarm-v3-badges"`, `id="proofs-v3-strip"`)
	assertContainsAll(t, "app.js", fetchLiveText(t, ts.URL, "/app.js"),
		"renderSwarmHeaderV3Badges", "isSealedAccordPrivacy", "two_phase_threshold_accord",
		"streaming_work_report", "causal_sod", "epoch_chain", "threshold_paillier",
	)
}
