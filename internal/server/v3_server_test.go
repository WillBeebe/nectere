package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3Server_StatsVerifyEndpointsAndUIAssets(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	token := "tok-v3-server-test-32bytes!!"

	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatalf("engine.NewManager: %v", err)
	}
	swarmMgr, err := swarm.NewManager(nil, dataDir, pluginRoot, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer swarmMgr.Close()

	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      token,
		LS:         stubLS{},
		Manager:    mgr,
		Swarms:     swarmMgr,
		MCP:        &mcp.Executor{Swarms: swarmMgr, LS: stubLS{}, Token: token},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Initialize and drive a v3 swarm with sharded store, streaming report, graded review, and BFT consensus.
	coordConv := "conv-v3srv-coord"
	initSnap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "V3 Server UI Swarm",
		GoalPurpose:       "Verify HTTP stats/verify endpoints and embedded UI markers for v3",
		CoordinatorConvID: coordConv,
		GoalStoreMode:     swarm.GoalStoreSharded,
		ShardCount:        8,
		ProtocolVersion:   swarm.ProtocolVersionV3,
		ConsensusMode:     "bft",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := initSnap.SwarmID
	if _, err := swarmMgr.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []swarm.SpawnMemberRequest{
			{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "W1", StartParked: true},
			{Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "V1", StartParked: true},
		},
	}); err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	cur, _ := swarmMgr.GetSwarm(sid)
	w1Conv := cur.Members["w1"].ConversationID
	v1Conv := cur.Members["v1"].ConversationID

	if _, err := swarmMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_srv", Purpose: "Server v3 test task", Witnesses: []string{"v1"}, DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := swarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_srv", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := swarmMgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_srv", Content: "Server payload",
		ProtocolVersion: swarm.ProtocolVersionV3, StreamingSealSigned: true,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := swarmMgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_srv", Dissent: false,
		Assessment: "Looks good", ProtocolVersion: swarm.ProtocolVersionV3,
		ReviewSeverity: nex.SeverityAdvisory, ReviewScore: 0.9,
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := swarmMgr.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_srv", Outcome: "accept", Reason: "Accepted",
	}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}

	doJSON := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	// 2. GET /api/swarms/{id}/stats returns v3 sharded + consensus telemetry.
	code, statsBody := doJSON("GET", "/api/swarms/"+sid+"/stats", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /stats status=%d body=%s", code, statsBody)
	}
	var statsPayload struct {
		SwarmID    string                `json:"swarm_id"`
		StoreStats swarm.SwarmStoreStats `json:"store_stats"`
	}
	if err := json.Unmarshal(statsBody, &statsPayload); err != nil {
		t.Fatal(err)
	}
	if statsPayload.StoreStats.GoalStoreMode != swarm.GoalStoreSharded ||
		statsPayload.StoreStats.ShardCount != 8 ||
		statsPayload.StoreStats.ConsensusMode != swarm.ConsensusModeBFT {
		t.Fatalf("unexpected /stats v3 store_stats: %+v", statsPayload.StoreStats)
	}

	// 3. POST /api/swarms/{id}/verify invokes VerifySwarmWithV3 and surfaces v3 proof fields & items.
	code, verifyBody := doJSON("POST", "/api/swarms/"+sid+"/verify", map[string]any{"raw": false})
	if code != http.StatusOK {
		t.Fatalf("POST /verify status=%d body=%s", code, verifyBody)
	}
	var proofRep swarm.SwarmProofReport
	if err := json.Unmarshal(verifyBody, &proofRep); err != nil {
		t.Fatal(err)
	}
	if !proofRep.AllVerified || !proofRep.CausalSoDVerified || !proofRep.EpochChainVerified ||
		proofRep.ProtocolVersion != swarm.ProtocolVersionV3 || proofRep.GoalStoreMode != swarm.GoalStoreSharded {
		t.Fatalf("unexpected /verify SwarmProofReport v3 payload: %+v", proofRep)
	}

	// 4. Verify embedded HTML/JS assets surface v3 landmarks cleanly.
	fetch := func(path string) string {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	idx := fetch("/")
	js := fetch("/app.js")
	for _, want := range []string{`id="swarm-v3-badges"`, `id="proofs-v3-strip"`} {
		if !strings.Contains(idx, want) {
			t.Errorf("index.html missing %q", want)
		}
	}
	for _, want := range []string{
		"renderSwarmHeaderV3Badges",
		"isSealedAccordPrivacy",
		"two_phase_threshold_accord",
		"streaming_work_report",
		"causal_sod",
		"epoch_chain",
		"threshold_paillier",
	} {
		if !strings.Contains(js, want) {
			t.Errorf("app.js missing %q", want)
		}
	}
}
