package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

type cmFedMock struct {
	mu           sync.Mutex
	peers        []swarm.FederationPeerInfo
	lastQuery    swarm.FederationPeerQuery
	regCalls     int
	remoteBridge swarm.RemoteControlBridge
}

func (f *cmFedMock) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	f.mu.Lock()
	f.regCalls++
	f.mu.Unlock()
	return "call-cm-1", nil
}

func (f *cmFedMock) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}

func (f *cmFedMock) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}

func (f *cmFedMock) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}

func (f *cmFedMock) CancelRemoteTask(context.Context, swarmruntime.RemoteTaskCancelRequest) error {
	return nil
}

func (f *cmFedMock) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	f.mu.Lock()
	f.lastQuery = req
	out := append([]swarm.FederationPeerInfo(nil), f.peers...)
	f.mu.Unlock()
	return out, nil
}

func (f *cmFedMock) ListRemoteSwarms(ctx context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	return f.remoteBridge.ListRemoteSwarms(ctx, peer, req)
}

func (f *cmFedMock) InitRemoteSwarm(ctx context.Context, peer string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	return f.remoteBridge.InitRemoteSwarm(ctx, peer, req)
}

func (f *cmFedMock) JoinRemoteSwarm(ctx context.Context, peer string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	return f.remoteBridge.JoinRemoteSwarm(ctx, peer, req)
}

func (f *cmFedMock) CallRemoteSwarmRPC(ctx context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	return f.remoteBridge.CallRemoteSwarmRPC(ctx, peer, req)
}

func (f *cmFedMock) WakeRemoteMember(ctx context.Context, peer string, wake swarm.MemberWakeNotification) error {
	return f.remoteBridge.WakeRemoteMember(ctx, peer, wake)
}

type cmRemoteControlMock struct {
	mu         sync.Mutex
	listReqs   []swarm.RemoteSwarmListRequest
	initReqs   []swarm.RemoteSwarmInitRequest
	joinReqs   []swarm.JoinExternalMemberRequest
	rpcReqs    []swarm.RemoteSwarmRPCRequest
	wakes      []swarm.MemberWakeNotification
	listSwarms []swarm.SwarmSummary
	rpcHandler func(peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error)
}

func (b *cmRemoteControlMock) ListRemoteSwarms(_ context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	b.mu.Lock()
	b.listReqs = append(b.listReqs, req)
	sw := append([]swarm.SwarmSummary(nil), b.listSwarms...)
	b.mu.Unlock()
	if sw == nil {
		sw = []swarm.SwarmSummary{{SwarmID: "swm-remote-1", Title: "Remote Mesh", Status: swarm.SwarmStatusActive}}
	}
	return swarm.RemoteSwarmListResult{
		Swarms:   sw,
		HostKind: "cursor",
		Peer:     peer,
		ListedAt: time.Now().UTC(),
	}, nil
}

func (b *cmRemoteControlMock) InitRemoteSwarm(_ context.Context, peer string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	b.mu.Lock()
	b.initReqs = append(b.initReqs, req)
	idSeq := len(b.initReqs)
	b.mu.Unlock()
	sid := fmt.Sprintf("swm-rem-init-%d", idSeq)
	return swarm.RemoteSwarmInitResult{
		SwarmID:       sid,
		CoordinatorID: "conv-rem-coord-" + sid,
		SessionToken:  "nst1.rem-init-token." + sid,
		HostKind:      "codex",
		Summary: &swarm.SwarmSummary{
			SwarmID: sid,
			Title:   req.InitRequest.Title,
			Status:  swarm.SwarmStatusActive,
		},
	}, nil
}

func (b *cmRemoteControlMock) JoinRemoteSwarm(_ context.Context, peer string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	b.mu.Lock()
	b.joinReqs = append(b.joinReqs, req)
	n := len(b.joinReqs)
	b.mu.Unlock()
	convID := req.RemoteConvID
	if convID == "" {
		convID = fmt.Sprintf("comlink-ext:%s:%s:%s-%d", peer, req.SwarmID, req.MemberName, n)
	}
	return swarm.JoinExternalMemberResult{
		SwarmID:      req.SwarmID,
		PublicID:     fmt.Sprintf("pub-ext-%d", n),
		ConvID:       convID,
		SessionToken: "nst1.rem-join-token." + req.MemberName,
		HostKind:     req.HostKind,
		JoinedAt:     time.Now().UTC(),
		Member: &swarm.MemberRecord{
			Name:     req.MemberName,
			Role:     req.Role,
			HostKind: req.HostKind,
		},
	}, nil
}

func (b *cmRemoteControlMock) CallRemoteSwarmRPC(_ context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	b.mu.Lock()
	b.rpcReqs = append(b.rpcReqs, req)
	fn := b.rpcHandler
	b.mu.Unlock()
	if fn != nil {
		return fn(peer, req)
	}
	payload, _ := json.Marshal(map[string]any{
		"proxied":     true,
		"peer":        peer,
		"swarm_id":    req.SwarmID,
		"method":      req.Method,
		"member_name": req.MemberName,
	})
	return swarm.RemoteSwarmRPCResult{
		SwarmID: req.SwarmID,
		Method:  req.Method,
		OK:      true,
		Result:  payload,
	}, nil
}

func (b *cmRemoteControlMock) WakeRemoteMember(_ context.Context, _ string, wake swarm.MemberWakeNotification) error {
	b.mu.Lock()
	b.wakes = append(b.wakes, wake)
	b.mu.Unlock()
	return nil
}

type cmRemoteDecisionMock struct {
	mu    sync.Mutex
	calls []decisions.PromptSpec
	peers []string
	fn    func(peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error)
}

func (d *cmRemoteDecisionMock) EvaluateRemoteDecision(_ context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
	d.mu.Lock()
	d.calls = append(d.calls, spec)
	d.peers = append(d.peers, peer)
	fn := d.fn
	d.mu.Unlock()
	if fn != nil {
		return fn(peer, spec, meta)
	}
	return decisions.SyncDecisionResult{
		DecisionID: "dec-remote-1",
		UsedModel:  decisions.DefaultModel,
		Observation: decisions.Observation{
			Hook:           spec.Hook,
			PredictedLabel: "complex",
			Confidence:     0.91,
		},
		Response: decisions.CreateDecisionResponse{
			Answers: map[string]decisions.Answer{
				spec.PrimaryQuestionID: {
					Confidence:    0.91,
					Applicability: 1.0,
					Choice: &decisions.ChoiceAnswer{
						Choice:        "complex",
						Probabilities: map[string]float64{"complex": 0.91},
					},
				},
			},
		},
	}, peer, nil
}

func cmEnumValues(t *testing.T, prop map[string]any) []string {
	t.Helper()
	raw, ok := prop["enum"]
	if !ok {
		t.Fatalf("missing enum in property %+v", prop)
	}
	switch v := raw.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, len(v))
		for i, x := range v {
			out[i], _ = x.(string)
		}
		return out
	default:
		t.Fatalf("unexpected enum type %T", raw)
		return nil
	}
}

func cmInitLocalSwarm(t *testing.T, h *mcpExtHarness, convID, title string) string {
	t.Helper()
	res := h.mustCall(t, convID, "nex_swarm_init", map[string]any{
		"title":        title,
		"goal_purpose": "Composable mesh MCP integration test",
	})
	snap, ok := res.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("expected *swarm.SwarmSnapshot, got %T", res.StructuredContent)
	}
	return snap.SwarmID
}

func TestComposableMeshMCP_ToolSchemas31AndArgs(t *testing.T) {
	t.Parallel()
	defs := mcp.ToolDefinitions()
	if len(defs) != 38 {
		t.Fatalf("ToolDefinitions() count = %d, want 38", len(defs))
	}

	assertExtToolProps(t, "nex_swarm_init", "host_peer")
	spawnDef := assertExtToolProps(t, "nex_worker_spawn", "host_kind", "preferred_host_kind", "required_host_kind", "provider_family", "members", "pools")
	spawnProps := spawnDef.InputSchema["properties"].(map[string]any)
	for _, container := range []string{"members", "pools"} {
		cMap := spawnProps[container].(map[string]any)
		items := mcp.ResolveSchemaNode(spawnDef.InputSchema, cMap["items"].(map[string]any))
		iProps := items["properties"].(map[string]any)
		for _, field := range []string{"host_kind", "preferred_host_kind", "provider_family"} {
			if _, ok := iProps[field]; !ok {
				t.Fatalf("nex_worker_spawn.%s[].%s missing", container, field)
			}
		}
	}

	joinDef := assertExtToolProps(t, "nex_swarm_join", "action", "peer", "swarm_id", "role", "name", "model", "host_kind", "provider_family")
	joinActionProp := joinDef.InputSchema["properties"].(map[string]any)["action"].(map[string]any)
	wantActions := []string{"list", "join", "leave"}
	gotActions := cmEnumValues(t, joinActionProp)
	if len(gotActions) != len(wantActions) {
		t.Fatalf("nex_swarm_join.action enum = %v, want %v", gotActions, wantActions)
	}
	for i := range wantActions {
		if gotActions[i] != wantActions[i] {
			t.Fatalf("nex_swarm_join.action[%d] = %q, want %q", i, gotActions[i], wantActions[i])
		}
	}

	assertExtToolProps(t, "nex_decision_eval", "hook", "swarm_id", "task_name", "prompt", "context", "peer", "local_only")
	assertExtToolProps(t, "nex_compute", "action", "peer", "profile", "request_id", "fence", "job", "out_dir", "max_wait_sec")
}

func TestComposableMeshMCP_WorkerSpawnHostKindAndProviderFamily(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	fed := &cmFedMock{
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:  "peer-cursor-01",
				PeerShortID: "peer-cursor",
				HostLabel:   "workstation-cursor",
				State:       "active",
				Online:      true,
				Eligible:    true,
				FreeSlots:   4,
				HostKinds:   []string{"cursor"},
			},
			{
				PeerNumber:  "peer-codex-02",
				PeerShortID: "peer-codex",
				HostLabel:   "workstation-codex",
				State:       "active",
				Online:      true,
				Eligible:    true,
				FreeSlots:   4,
				HostKinds:   []string{"codex"},
			},
		},
	}
	h.Mgr.SetFederationDispatcher(fed)

	const coordConv = "conv-cm-spawn-coord"
	sid := cmInitLocalSwarm(t, h, coordConv, "Worker Spawn HostKind")

	// Conflicting host_kind vs required_host_kind must fail closed.
	h.assertErr(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":           sid,
		"name":               "w-conflict",
		"brief":              "conflict test",
		"host_kind":          "cursor",
		"required_host_kind": "codex",
		"start_parked":       true,
	}, "conflicting host_kind")

	// Single spawn forwards host_kind, preferred_host_kind, provider_family.
	singleRes := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":            sid,
		"name":                "w-single-hk",
		"brief":               "cursor worker",
		"host_kind":           "  Cursor ",
		"preferred_host_kind": "  Claude ",
		"provider_family":     "  Anthropic ",
		"start_parked":        true,
	})
	singleMem := singleRes.StructuredContent.(*swarm.MemberRecord)
	if singleMem.HostKind != "cursor" || singleMem.PreferredHostKind != "claude" || singleMem.ProviderFamily != "anthropic" {
		t.Fatalf("single member routing fields = (host_kind=%q pref=%q fam=%q), want (cursor, claude, anthropic)",
			singleMem.HostKind, singleMem.PreferredHostKind, singleMem.ProviderFamily)
	}
	if singleMem.ComlinkPeer != "peer-cursor-01" {
		t.Fatalf("single member peer = %q, want peer-cursor-01", singleMem.ComlinkPeer)
	}

	// members[] heterogeneous spawn forwards host_kind, preferred_host_kind, provider_family.
	memRes := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{
				"name":                "m-codex",
				"brief":               "codex worker",
				"host_kind":           "codex",
				"preferred_host_kind": "cursor",
				"provider_family":     "openai",
				"start_parked":        true,
			},
		},
	})
	memSC := memRes.StructuredContent.(map[string]any)
	mems := memSC["members"].([]*swarm.MemberRecord)
	if len(mems) != 1 || mems[0].HostKind != "codex" || mems[0].PreferredHostKind != "cursor" || mems[0].ProviderFamily != "openai" {
		t.Fatalf("members[] routing fields mismatch: %+v", mems)
	}

	// pools[] spawn forwards host_kind, preferred_host_kind, provider_family.
	poolRes := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"pools": []map[string]any{
			{
				"name":                "pool-cur",
				"n":                   1,
				"brief":               "cursor pool",
				"host_kind":           "cursor",
				"preferred_host_kind": "codex",
				"provider_family":     "google",
				"start_parked":        true,
			},
		},
	})
	poolSC := poolRes.StructuredContent.(map[string]any)
	poolMems := poolSC["members"].([]*swarm.MemberRecord)
	if len(poolMems) != 1 || poolMems[0].HostKind != "cursor" || poolMems[0].PreferredHostKind != "codex" || poolMems[0].ProviderFamily != "google" {
		t.Fatalf("pools[] routing fields mismatch: %+v", poolMems)
	}

	// Homogeneous batch (n: 2) forwards HostKind/PreferredHostKind/ProviderFamily through SpawnMemberBatch.
	batchRes := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":            sid,
		"name":                "b-codex",
		"n":                   2,
		"brief":               "batch codex",
		"host_kind":           "codex",
		"preferred_host_kind": "cursor",
		"provider_family":     "openai",
		"start_parked":        true,
	})
	batchMems := batchRes.StructuredContent.(map[string]any)["members"].([]*swarm.MemberRecord)
	if len(batchMems) != 2 {
		t.Fatalf("batch len = %d, want 2", len(batchMems))
	}
	for _, bm := range batchMems {
		if bm.HostKind != "codex" || bm.PreferredHostKind != "cursor" || bm.ProviderFamily != "openai" {
			t.Fatalf("batch member %s routing fields = (%q, %q, %q), want (codex, cursor, openai)",
				bm.Name, bm.HostKind, bm.PreferredHostKind, bm.ProviderFamily)
		}
	}
}

func TestComposableMeshMCP_SwarmInitHostPeerJoinAndTransparentProxy(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	rc := &cmRemoteControlMock{}
	h.Mgr.SetRemoteControlBridge(rc)

	// 1. nex_swarm_init(host_peer=...) initializes remotely and persists attachment without leaking SessionToken.
	const initCoordConv = "conv-remote-init-coord"
	initRes := h.mustCall(t, initCoordConv, "nex_swarm_init", map[string]any{
		"host_peer":    "peer-codex-host",
		"title":        "Remote Hosted Swarm",
		"goal_purpose": "Run coordinator remotely via host_peer",
	})
	initSC := initRes.StructuredContent.(map[string]any)
	remoteInitSID, _ := initSC["swarm_id"].(string)
	if remoteInitSID == "" {
		t.Fatalf("expected non-empty remote swarm_id from host_peer init: %+v", initSC)
	}
	if _, leakedTok := initSC["session_token"]; leakedTok {
		t.Fatal("nex_swarm_init response must not leak session_token")
	}
	store, err := h.Mgr.RemoteAttachmentStore()
	if err != nil {
		t.Fatalf("RemoteAttachmentStore: %v", err)
	}
	attInit, ok := store.Get(initCoordConv, remoteInitSID)
	if !ok || attInit.Peer != "peer-codex-host" || attInit.Role != swarm.RoleCoordinator || attInit.SessionToken == "" {
		t.Fatalf("unexpected persisted host_peer attachment: ok=%t att=%+v", ok, attInit)
	}

	// 2. nex_swarm_join(action=list) lists swarms on peer.
	const joinerConv = "conv-remote-joiner"
	listRes := h.mustCall(t, joinerConv, "nex_swarm_join", map[string]any{
		"action":      "list",
		"peer":        "peer-mesh-host",
		"active_only": true,
	})
	if !strings.Contains(firstText(listRes), "swm-remote-1") {
		t.Fatalf("expected swm-remote-1 in list text: %s", firstText(listRes))
	}

	// 3. nex_swarm_join(action=join) enrolls remotely & persists local attachment.
	joinRes := h.mustCall(t, joinerConv, "nex_swarm_join", map[string]any{
		"action":          "join",
		"peer":            "peer-mesh-host",
		"swarm_id":        "swm-ext-42",
		"role":            "worker",
		"name":            "mesh-w1",
		"model":           "auto",
		"host_kind":       "cursor",
		"provider_family": "anthropic",
	})
	joinSC := joinRes.StructuredContent.(map[string]any)
	if joinSC["swarm_id"] != "swm-ext-42" || joinSC["member_name"] != "mesh-w1" || joinSC["host_kind"] != "cursor" {
		t.Fatalf("unexpected join output: %+v", joinSC)
	}
	attJoin, ok := store.Get(joinerConv, "swm-ext-42")
	if !ok || attJoin.MemberName != "mesh-w1" || attJoin.SessionToken == "" {
		t.Fatalf("unexpected persisted join attachment: ok=%t att=%+v", ok, attJoin)
	}
	rc.mu.Lock()
	if len(rc.joinReqs) != 1 || len(rc.joinReqs[0].CapabilityTags) == 0 || rc.joinReqs[0].CapabilityTags[0] != "provider_family:anthropic" {
		rc.mu.Unlock()
		t.Fatalf("expected provider_family tag forwarded in JoinRemoteSwarm: %+v", rc.joinReqs)
	}
	rc.mu.Unlock()

	// 4. Attached remote-swarm MCP calls transparently proxy through RemoteControlBridge.CallRemoteSwarmRPC.
	proxyRes := h.mustCall(t, joinerConv, "nex_board_post", map[string]any{
		"swarm_id": "swm-ext-42",
		"text":     "Posting via transparent OpSwarmRPC proxy",
	})
	proxySC := proxyRes.StructuredContent.(map[string]any)
	if proxySC["proxied"] != true || proxySC["method"] != "nex_board_post" || proxySC["swarm_id"] != "swm-ext-42" {
		t.Fatalf("unexpected proxied response: %+v", proxySC)
	}
	// Single-attachment conversation omitting swarm_id also proxies automatically.
	implicitProxyRes := h.mustCall(t, joinerConv, "nex_swarm_status", map[string]any{})
	impSC := implicitProxyRes.StructuredContent.(map[string]any)
	if impSC["proxied"] != true || impSC["method"] != "nex_swarm_status" || impSC["swarm_id"] != "swm-ext-42" {
		t.Fatalf("unexpected implicit proxied status response: %+v", impSC)
	}

	rc.mu.Lock()
	if len(rc.rpcReqs) != 2 {
		rc.mu.Unlock()
		t.Fatalf("expected 2 CallRemoteSwarmRPC calls, got %d", len(rc.rpcReqs))
	}
	for _, rr := range rc.rpcReqs {
		if strings.Contains(string(rr.Params), mcp.CallerSigField) || strings.Contains(string(rr.Params), activeconv.CallerExecTokenField) {
			rc.mu.Unlock()
			t.Fatalf("proxied RPC leaked _caller_* auth field: %s", rr.Params)
		}
		if rr.SessionToken != attJoin.SessionToken {
			rc.mu.Unlock()
			t.Fatalf("proxied RPC SessionToken = %q, want %q", rr.SessionToken, attJoin.SessionToken)
		}
	}
	rc.mu.Unlock()

	// Local swarm call stays local and does NOT invoke CallRemoteSwarmRPC.
	localSID := cmInitLocalSwarm(t, h, "conv-local-coord", "Local Swarm")
	localStatus := h.mustCall(t, "conv-local-coord", "nex_swarm_status", map[string]any{"swarm_id": localSID})
	localSC, ok := localStatus.StructuredContent.(map[string]any)
	if localStatus.IsError || !ok {
		t.Fatalf("expected local swarm status locally, got err=%t type=%T", localStatus.IsError, localStatus.StructuredContent)
	}
	if proxied, _ := localSC["proxied"].(bool); proxied {
		t.Fatalf("local swarm status unexpectedly marked proxied: %+v", localSC)
	}
	rc.mu.Lock()
	if len(rc.rpcReqs) != 2 {
		rc.mu.Unlock()
		t.Fatalf("local swarm call unexpectedly hit CallRemoteSwarmRPC (count=%d)", len(rc.rpcReqs))
	}
	rc.mu.Unlock()

	// 5. nex_swarm_join(action=leave) removes attachment; subsequent calls stop proxying.
	h.mustCall(t, joinerConv, "nex_swarm_join", map[string]any{
		"action":   "leave",
		"swarm_id": "swm-ext-42",
	})
	if _, stillAttached := store.Get(joinerConv, "swm-ext-42"); stillAttached {
		t.Fatal("expected attachment removed after leave")
	}
	h.assertErr(t, joinerConv, "nex_swarm_status", map[string]any{"swarm_id": "swm-ext-42"}, "not found")
}

func TestComposableMeshMCP_DecisionEvalAndSwarmTrackHooks(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	h := newMCPExtHarness(t, true, nil)
	// Ensure dynamic start-routing taper is off so synchronous cost_router runs
	// even when NECTERE_TAPER_START_ROUTING_ENABLED is set in the host env.
	offPol := swarm.DefaultDynamicModelPolicy()
	offPol.Mode = swarm.TaperModeOff
	h.Mgr.SetDynamicModelPolicy(&offPol)
	deval := &cmRemoteDecisionMock{}
	h.Mgr.SetRemoteDecisionEvaluator(deval)

	const coordConv = "conv-cm-decisions"
	sid := cmInitLocalSwarm(t, h, coordConv, "Decisions Bridge MCP")

	// 1. nex_decision_eval synthesizes cost_router prompt when questions/spec omitted.
	evalRes := h.mustCall(t, coordConv, "nex_decision_eval", map[string]any{
		"hook":      "cost_router",
		"swarm_id":  sid,
		"task_name": "t_eval",
		"prompt":    "Audit multi-file mutex lock ordering",
		"context":   "owned_paths=internal/swarm/wake.go,internal/swarm/engine.go",
		"peer":      "peer-dec-1",
	})
	decOut := evalRes.StructuredContent.(swarm.DecisionEvalResult)
	if !decOut.OK || decOut.PredictedLabel != "complex" || decOut.Peer != "peer-dec-1" || decOut.Hook != "cost_router" {
		t.Fatalf("unexpected nex_decision_eval result: %+v", decOut)
	}

	// 2. nex_decision_eval synthesizes default Noul question for custom prompt+context.
	customEval := h.mustCall(t, coordConv, "nex_decision_eval", map[string]any{
		"hook":    "custom",
		"prompt":  "Should we proceed with merge?",
		"context": "all checks green",
		"peer":    "peer-dec-2",
	})
	customOut := customEval.StructuredContent.(swarm.DecisionEvalResult)
	if !customOut.OK || customOut.Peer != "peer-dec-2" {
		t.Fatalf("unexpected custom nex_decision_eval result: %+v", customOut)
	}

	// 3. local_only=true with explicit peer fails open gracefully with OK=false and no tool error.
	loRes := h.mustCall(t, coordConv, "nex_decision_eval", map[string]any{
		"hook":       "cost_router",
		"prompt":     "local conflict check",
		"peer":       "peer-dec-1",
		"local_only": true,
	})
	loOut := loRes.StructuredContent.(swarm.DecisionEvalResult)
	if loOut.OK || loOut.Source != "fail_open" {
		t.Fatalf("expected fail_open with local_only+peer, got %+v", loOut)
	}

	// 4. Track 4 task_declaration.go wiring: EvaluateCostTier sets task cost_tier cleanly.
	createRes := h.mustCall(t, coordConv, "nex_task_create", map[string]any{
		"swarm_id": sid,
		"name":     "t_routed",
		"purpose":  "Wire remote decisions classifier cleanly",
	})
	tRec := createRes.StructuredContent.(*swarm.TaskRecord)
	if tRec.CostTier != swarm.CostTierComplex {
		t.Fatalf("expected EvaluateCostTier to classify t_routed as complex, got %q", tRec.CostTier)
	}

	// 5. Track 4 task_review.go + Track 2 wake.go/comlink_hooks.go wiring under blocking dissent & external wake.
	rc := &cmRemoteControlMock{}
	fed := &cmFedMock{remoteBridge: rc}
	h.Mgr.SetFederationDispatcher(fed)

	deval.mu.Lock()
	deval.fn = func(peer string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
		choice := "reject_or_abort"
		if spec.Hook == decisions.HookDAGReflex {
			choice = "rewire"
		}
		return decisions.SyncDecisionResult{
			DecisionID: "dec-rev-" + spec.Hook,
			UsedModel:  decisions.DefaultModel,
			Observation: decisions.Observation{
				Hook:           spec.Hook,
				PredictedLabel: choice,
				Confidence:     0.92,
			},
			Response: decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					spec.PrimaryQuestionID: {
						Confidence:    0.92,
						Applicability: 1.0,
						Choice: &decisions.ChoiceAnswer{
							Choice:        choice,
							Probabilities: map[string]float64{choice: 0.92},
						},
					},
				},
			},
		}, peer, nil
	}
	deval.mu.Unlock()

	extJoin, jErr := h.Mgr.JoinExternalMember(context.Background(), swarm.JoinExternalMemberRequest{
		SwarmID:      sid,
		MemberName:   "ext-w1",
		Role:         swarm.RoleWorker,
		Peer:         "peer-ext-worker",
		HostKind:     "codex",
		RemoteConvID: "codex-ext-conv-1",
	})
	if jErr != nil {
		t.Fatalf("JoinExternalMember: %v", jErr)
	}
	v1 := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "ver-a",
		"role":         "verifier",
		"brief":        "independent reviewer",
		"start_parked": true,
	}).StructuredContent.(*swarm.MemberRecord)
	h.mustCall(t, extJoin.ConvID, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_routed",
	})
	h.mustCall(t, extJoin.ConvID, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_routed",
		"content":   "Reported work with missing prerequisite",
		"summary":   "reported",
	})
	h.mustCall(t, v1.ConversationID, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  "t_routed",
		"dissent":    true,
		"assessment": "Blocking defect requires DAG rewire and triage",
	})

	// Wait briefly for async TriggerDissentTriageAsync / TriggerDAGReflexAsync & OpMemberWake delivery.
	deadline := time.Now().Add(3 * time.Second)
	var sawDissentTriage, sawDAGReflex, sawExtWake bool
	for time.Now().Before(deadline) {
		deval.mu.Lock()
		for _, c := range deval.calls {
			if c.Hook == decisions.HookDissentTriage {
				sawDissentTriage = true
			}
			if c.Hook == decisions.HookDAGReflex {
				sawDAGReflex = true
			}
		}
		deval.mu.Unlock()
		rc.mu.Lock()
		if len(rc.wakes) > 0 {
			sawExtWake = true
		}
		rc.mu.Unlock()
		if sawDissentTriage && sawDAGReflex {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !sawDissentTriage || !sawDAGReflex {
		t.Fatalf("expected both DissentTriage (%t) and DAGReflex (%t) async calls from WitnessReview", sawDissentTriage, sawDAGReflex)
	}

	// Verify explicit board @mention to external member routes OpMemberWake via RemoteControlBridge.WakeRemoteMember.
	h.mustCall(t, coordConv, "nex_board_post", map[string]any{
		"swarm_id": sid,
		"text":     "@ext-w1 please inspect blocking dissent on t_routed",
	})
	deadline = time.Now().Add(3 * time.Second)
	for !sawExtWake && time.Now().Before(deadline) {
		rc.mu.Lock()
		for _, wk := range rc.wakes {
			if wk.MemberName == "ext-w1" && wk.Peer == "peer-ext-worker" {
				sawExtWake = true
				break
			}
		}
		rc.mu.Unlock()
		if !sawExtWake {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !sawExtWake {
		t.Fatal("expected external member wake routed via RemoteControlBridge.WakeRemoteMember (OpMemberWake)")
	}
}

func TestComposableMeshMCP_HTTPExcludesSwarmJoinDefaultInjection(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	rc := &cmRemoteControlMock{
		listSwarms: []swarm.SwarmSummary{{SwarmID: "swm-peer-7", Title: "Remote Peer Swarm", Status: swarm.SwarmStatusActive}},
	}
	h.Mgr.SetRemoteControlBridge(rc)

	srv := server.New(server.Config{
		DataDir: h.Dir,
		Token:   h.Token,
		HMACKey: h.HMACKey,
		Swarms:  h.Mgr,
		MCP:     h.Exec,
	})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})

	const coordConv = "conv-http-mesh-coord"
	localSID := cmInitLocalSwarm(t, h, coordConv, "HTTP Join Exclusion")
	w1 := h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id":     localSID,
		"name":         "w1",
		"role":         "worker",
		"brief":        "member header caller",
		"start_parked": true,
	}).StructuredContent.(*swarm.MemberRecord)

	memberSig := mcp.SignCaller(h.HMACKey, localSID+":"+w1.Name, 0, "mcp_member_header")
	postMCP := func(sessID string, body map[string]any) (*http.Response, []byte) {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Sidecar-Token", h.Token)
		req.Header.Set("X-Nectere-Swarm-ID", localSID)
		req.Header.Set("X-Nectere-Member", w1.Name)
		req.Header.Set("X-Nectere-Member-Sig", memberSig)
		if sessID != "" {
			req.Header.Set("Mcp-Session-Id", sessID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		return resp, buf.Bytes()
	}

	initResp, initRaw := postMCP("", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP initialize failed (%d): %s", initResp.StatusCode, initRaw)
	}
	sessID := initResp.Header.Get("Mcp-Session-Id")
	if sessID == "" {
		t.Fatal("missing Mcp-Session-Id")
	}

	// Call nex_swarm_join WITHOUT swarm_id under member header auth -> server must NOT inject localSID!
	joinResp, joinRaw := postMCP(sessID, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_swarm_join",
			"arguments": map[string]any{
				"action": "list",
				"peer":   "peer-remote-list",
			},
		},
	})
	if joinResp.StatusCode != http.StatusOK || strings.Contains(string(joinRaw), `"isError":true`) {
		t.Fatalf("HTTP nex_swarm_join failed (%d): %s", joinResp.StatusCode, joinRaw)
	}
	rc.mu.Lock()
	if len(rc.listReqs) != 1 || rc.listReqs[0].ParentSwarmID != "" {
		rc.mu.Unlock()
		t.Fatalf("expected empty ParentSwarmID when swarm_id omitted on nex_swarm_join, got %+v", rc.listReqs)
	}
	rc.mu.Unlock()

	// Sanity: regular tool (nex_swarm_status) WITHOUT swarm_id still receives default localSID injection.
	stResp, stRaw := postMCP(sessID, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "nex_swarm_status",
			"arguments": map[string]any{},
		},
	})
	if stResp.StatusCode != http.StatusOK || !strings.Contains(string(stRaw), localSID) {
		t.Fatalf("expected default swarm_id injection on nex_swarm_status, got (%d): %s", stResp.StatusCode, stRaw)
	}
}

type mcpLocalDecisionTransport struct{}

func (mcpLocalDecisionTransport) Name() string { return "mcp_local_test_decisions" }

func (mcpLocalDecisionTransport) CreateDecision(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return decisions.CreateDecisionResponse{
		Answers: map[string]decisions.Answer{
			"cost_tier": {
				Choice:     &decisions.ChoiceAnswer{Choice: "standard"},
				Confidence: 0.94,
			},
		},
	}, nil
}

func TestComposableMeshMCP_AttachedRemoteDecisionEvalBypassesOpSwarmRPC(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	rc := &cmRemoteControlMock{}
	deval := &cmRemoteDecisionMock{}
	h.Mgr.SetRemoteControlBridge(rc)
	h.Mgr.SetRemoteDecisionEvaluator(deval)

	cfg := decisions.DefaultConfig("")
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = ""
	cfg.Transport = mcpLocalDecisionTransport{}
	cfg.ABSampleRate = 0
	cfg.MaxQPS = 1000
	cfg.FallbackModel = cfg.Model
	localRunner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	t.Cleanup(func() { _ = localRunner.Close() })
	h.Mgr.SetDecisionsRunner(localRunner)

	const attachedConv = "conv-attached-dec-bypass"
	const remSID = "swm-remote-attached-dec"
	joinRes := h.mustCall(t, attachedConv, "nex_swarm_join", map[string]any{
		"action":          "join",
		"peer":            "peer-hub-1",
		"swarm_id":        remSID,
		"role":            "worker",
		"name":            "att-worker-1",
		"host_kind":       "codex",
		"provider_family": "openai",
	})
	joinOut, ok := joinRes.StructuredContent.(map[string]any)
	if !ok || joinOut["attached"] != true || joinOut["swarm_id"] != remSID {
		t.Fatalf("unexpected join StructuredContent: %#v", joinRes.StructuredContent)
	}
	if _, hasTok := joinOut["session_token"]; hasTok {
		t.Fatalf("session_token must not leak in join StructuredContent: %#v", joinOut)
	}

	// 1. local_only=true while attached routes through Manager.EvaluateDecision locally and never triggers OpSwarmRPC.
	localRes := h.mustCall(t, attachedConv, "nex_decision_eval", map[string]any{
		"hook":       "cost_router",
		"swarm_id":   remSID,
		"prompt":     "Local classification while attached to remote swarm",
		"local_only": true,
	})
	localOut, ok := localRes.StructuredContent.(swarm.DecisionEvalResult)
	if !ok || !localOut.OK || localOut.PredictedLabel != "standard" {
		t.Fatalf("expected local Manager.EvaluateDecision standard classification while attached, got %#v", localRes.StructuredContent)
	}

	// 2. local_only=true with explicit peer while attached fails open via Manager.EvaluateDecision and never hits OpSwarmRPC or remote evaluator.
	loPeerRes := h.mustCall(t, attachedConv, "nex_decision_eval", map[string]any{
		"hook":       "cost_router",
		"swarm_id":   remSID,
		"prompt":     "Conflicting local_only and peer while attached",
		"peer":       "peer-dec-bypass",
		"local_only": true,
	})
	loPeerOut, ok := loPeerRes.StructuredContent.(swarm.DecisionEvalResult)
	if !ok || loPeerOut.OK || loPeerOut.Source != "fail_open" {
		t.Fatalf("expected fail_open with local_only+peer while attached, got %#v", loPeerRes.StructuredContent)
	}

	// 3. Explicit peer while attached routes via Manager.EvaluateDecision -> RemoteDecisionEvaluator (OpDecisionEval), NOT OpSwarmRPC.
	remRes := h.mustCall(t, attachedConv, "nex_decision_eval", map[string]any{
		"hook":     "cost_router",
		"swarm_id": remSID,
		"prompt":   "Remote peer decision while attached",
		"peer":     "peer-dec-bypass",
	})
	remOut, ok := remRes.StructuredContent.(swarm.DecisionEvalResult)
	if !ok || !remOut.OK || remOut.Peer != "peer-dec-bypass" || remOut.PredictedLabel != "complex" {
		t.Fatalf("expected RemoteDecisionEvaluator result while attached, got %#v", remRes.StructuredContent)
	}

	rc.mu.Lock()
	rpcCount := len(rc.rpcReqs)
	rc.mu.Unlock()
	if rpcCount != 0 {
		t.Fatalf("expected 0 OpSwarmRPC calls for nex_decision_eval while attached, got %d", rpcCount)
	}
	deval.mu.Lock()
	devalCount := len(deval.calls)
	deval.mu.Unlock()
	if devalCount != 1 {
		t.Fatalf("expected exactly 1 RemoteDecisionEvaluator call, got %d", devalCount)
	}
}

func TestComposableMeshMCP_ConcurrentProxyJoinDecisionRace(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	rc := &cmRemoteControlMock{}
	deval := &cmRemoteDecisionMock{}
	h.Mgr.SetRemoteControlBridge(rc)
	h.Mgr.SetRemoteDecisionEvaluator(deval)

	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers*6)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conv := fmt.Sprintf("conv-race-%d", idx)
			remSID := fmt.Sprintf("swm-race-rem-%d", idx)

			listRes := h.call(conv, "nex_swarm_join", map[string]any{
				"action": "list",
				"peer":   "peer-race",
			})
			if listRes.IsError {
				errs <- fmt.Errorf("worker %d list: %s", idx, firstText(listRes))
				return
			}
			listOut, ok := listRes.StructuredContent.(swarm.RemoteSwarmListResult)
			if !ok || listOut.Peer != "peer-race" || len(listOut.Swarms) == 0 {
				errs <- fmt.Errorf("worker %d unexpected list StructuredContent: %#v", idx, listRes.StructuredContent)
				return
			}

			joinRes := h.call(conv, "nex_swarm_join", map[string]any{
				"action":          "join",
				"peer":            "peer-race",
				"swarm_id":        remSID,
				"role":            "worker",
				"name":            fmt.Sprintf("rw-%d", idx),
				"host_kind":       "codex",
				"provider_family": "openai",
			})
			if joinRes.IsError {
				errs <- fmt.Errorf("worker %d join: %s", idx, firstText(joinRes))
				return
			}
			joinOut, ok := joinRes.StructuredContent.(map[string]any)
			if !ok || joinOut["swarm_id"] != remSID || joinOut["attached"] != true || joinOut["peer"] != "peer-race" {
				errs <- fmt.Errorf("worker %d unexpected join StructuredContent: %#v", idx, joinRes.StructuredContent)
				return
			}
			if _, hasTok := joinOut["session_token"]; hasTok {
				errs <- fmt.Errorf("worker %d session_token leaked in join StructuredContent: %#v", idx, joinOut)
				return
			}
			joinJSON, _ := json.Marshal(joinOut)
			if strings.Contains(string(joinJSON), "session_token") || strings.Contains(string(joinJSON), "nst1.") || strings.Contains(firstText(joinRes), "nst1.") {
				errs <- fmt.Errorf("worker %d raw session token leaked in join response", idx)
				return
			}

			postRes := h.call(conv, "nex_board_post", map[string]any{
				"swarm_id": remSID,
				"text":     "concurrent proxied post",
			})
			if postRes.IsError {
				errs <- fmt.Errorf("worker %d proxy: %s", idx, firstText(postRes))
				return
			}
			postOut, ok := postRes.StructuredContent.(map[string]any)
			if !ok || postOut["proxied"] != true || postOut["method"] != "nex_board_post" || postOut["swarm_id"] != remSID {
				errs <- fmt.Errorf("worker %d unexpected board_post StructuredContent: %#v", idx, postRes.StructuredContent)
				return
			}

			decRes := h.call(conv, "nex_decision_eval", map[string]any{
				"hook":     "cost_router",
				"swarm_id": remSID,
				"prompt":   "concurrent eval",
				"peer":     "peer-dec-race",
			})
			if decRes.IsError {
				errs <- fmt.Errorf("worker %d decision_eval: %s", idx, firstText(decRes))
				return
			}
			decOut, ok := decRes.StructuredContent.(swarm.DecisionEvalResult)
			if !ok || !decOut.OK || decOut.Peer != "peer-dec-race" || decOut.Hook != "cost_router" || decOut.PredictedLabel != "complex" {
				errs <- fmt.Errorf("worker %d unexpected decision_eval StructuredContent: %#v", idx, decRes.StructuredContent)
				return
			}

			loRes := h.call(conv, "nex_decision_eval", map[string]any{
				"hook":       "cost_router",
				"swarm_id":   remSID,
				"prompt":     "concurrent local_only+peer",
				"peer":       "peer-dec-race",
				"local_only": true,
			})
			if loRes.IsError {
				errs <- fmt.Errorf("worker %d local_only decision_eval: %s", idx, firstText(loRes))
				return
			}
			loOut, ok := loRes.StructuredContent.(swarm.DecisionEvalResult)
			if !ok || loOut.OK || loOut.Source != "fail_open" {
				errs <- fmt.Errorf("worker %d expected fail_open on local_only+peer, got %#v", idx, loRes.StructuredContent)
				return
			}

			leaveRes := h.call(conv, "nex_swarm_join", map[string]any{
				"action":   "leave",
				"swarm_id": remSID,
			})
			if leaveRes.IsError {
				errs <- fmt.Errorf("worker %d leave: %s", idx, firstText(leaveRes))
				return
			}
			leaveOut, ok := leaveRes.StructuredContent.(map[string]any)
			if !ok || leaveOut["detached"] != true || leaveOut["swarm_id"] != remSID || leaveOut["local_conv_id"] != conv {
				errs <- fmt.Errorf("worker %d unexpected leave StructuredContent: %#v", idx, leaveRes.StructuredContent)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	rc.mu.Lock()
	rpcReqs := append([]swarm.RemoteSwarmRPCRequest(nil), rc.rpcReqs...)
	rc.mu.Unlock()
	if len(rpcReqs) != workers {
		t.Fatalf("expected %d proxied OpSwarmRPC calls (nex_board_post only), got %d: %+v", workers, len(rpcReqs), rpcReqs)
	}
	for _, r := range rpcReqs {
		if r.Method == "nex_decision_eval" || r.Method != "nex_board_post" {
			t.Fatalf("unexpected RPC method leaked through proxy: %+v", r)
		}
	}
	deval.mu.Lock()
	devalCalls := len(deval.calls)
	deval.mu.Unlock()
	if devalCalls != workers {
		t.Fatalf("expected %d RemoteDecisionEvaluator calls, got %d", workers, devalCalls)
	}
}
