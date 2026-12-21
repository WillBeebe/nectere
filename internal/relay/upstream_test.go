package relay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type recordedRemoteCall struct {
	Kind      string
	Peer      string
	ListReq   swarm.RemoteSwarmListRequest
	InitReq   swarm.RemoteSwarmInitRequest
	JoinReq   swarm.JoinExternalMemberRequest
	RPCReq    swarm.RemoteSwarmRPCRequest
	OpReadReq comlinkbridge.OperatorReadRequest
	RawParams map[string]any
}

type fakeRemoteControlOperator struct {
	mu          sync.Mutex
	hostKind    string
	wakeHandler comlinkbridge.RemoteControlWakeHandler
	calls       []recordedRemoteCall

	listFn   func(context.Context, string, swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error)
	initFn   func(context.Context, string, swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error)
	joinFn   func(context.Context, string, swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error)
	rpcFn    func(context.Context, string, swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error)
	opReadFn func(context.Context, string, comlinkbridge.OperatorReadRequest) (comlinkbridge.OperatorReadResult, error)
}

func (f *fakeRemoteControlOperator) ListRemoteSwarms(ctx context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedRemoteCall{Kind: "list", Peer: peer, ListReq: req})
	fn := f.listFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, peer, req)
	}
	return swarm.RemoteSwarmListResult{
		Peer:     peer,
		HostKind: ComlinkHostKind,
		Swarms:   []swarm.SwarmSummary{{SwarmID: "swm-listed", GoalPurpose: "demo goal"}},
	}, nil
}

func (f *fakeRemoteControlOperator) InitRemoteSwarm(ctx context.Context, peer string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedRemoteCall{Kind: "init", Peer: peer, InitReq: req})
	fn := f.initFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, peer, req)
	}
	return swarm.RemoteSwarmInitResult{
		SwarmID:       "swm-init-1",
		CoordinatorID: "coord-alpha",
		SessionToken:  "sess-tok-init",
		HostKind:      req.HostKind,
	}, nil
}

func (f *fakeRemoteControlOperator) JoinRemoteSwarm(ctx context.Context, peer string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedRemoteCall{Kind: "join", Peer: peer, JoinReq: req})
	fn := f.joinFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, peer, req)
	}
	return swarm.JoinExternalMemberResult{
		SwarmID:      req.SwarmID,
		ConvID:       req.RemoteConvID,
		SessionToken: "sess-tok-join",
		HostKind:     req.HostKind,
		Member: &swarm.MemberRecord{
			Name: req.MemberName,
			Role: req.Role,
		},
	}, nil
}

func (f *fakeRemoteControlOperator) CallRemoteSwarmRPC(ctx context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	var parsed map[string]any
	_ = json.Unmarshal(req.Params, &parsed)
	f.mu.Lock()
	f.calls = append(f.calls, recordedRemoteCall{Kind: "rpc", Peer: peer, RPCReq: req, RawParams: parsed})
	fn := f.rpcFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, peer, req)
	}
	payload, _ := json.Marshal(mcp.CallResult{
		Content: []mcp.ContentBlock{{Type: "text", Text: "rpc ok"}},
		StructuredContent: map[string]any{
			"swarm_id": req.SwarmID,
			"ok":       true,
		},
		Meta: map[string]any{
			"ui": map[string]any{
				"resourceUri": mcp.MCPAppSwarmCardURI,
			},
		},
	})
	return swarm.RemoteSwarmRPCResult{
		SwarmID: req.SwarmID,
		Method:  req.Method,
		OK:      true,
		Result:  payload,
	}, nil
}

func (f *fakeRemoteControlOperator) CallRemoteOperatorRead(ctx context.Context, peer string, req comlinkbridge.OperatorReadRequest) (comlinkbridge.OperatorReadResult, error) {
	var parsed map[string]any
	_ = json.Unmarshal(req.Params, &parsed)
	f.mu.Lock()
	f.calls = append(f.calls, recordedRemoteCall{Kind: "op_read", Peer: peer, OpReadReq: req, RawParams: parsed})
	fn := f.opReadFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, peer, req)
	}
	return comlinkbridge.OperatorReadResult{
		SwarmID: req.SwarmID,
		Method:  req.Method,
		OK:      true,
		Result:  json.RawMessage(`{"entries":[{"seq":1}]}`),
	}, nil
}

func (f *fakeRemoteControlOperator) SetRemoteControlWakeHandler(fn comlinkbridge.RemoteControlWakeHandler) {
	f.mu.Lock()
	f.wakeHandler = fn
	f.mu.Unlock()
}

func (f *fakeRemoteControlOperator) SetRemoteControlHostKind(kind string) {
	f.mu.Lock()
	f.hostKind = kind
	f.mu.Unlock()
}

func (f *fakeRemoteControlOperator) emitWake(ctx context.Context, peerNumber string, wake swarm.MemberWakeNotification) error {
	f.mu.Lock()
	fn := f.wakeHandler
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, comlinkbridge.InboundMessageContext{PeerNumber: peerNumber}, wake)
}

func (f *fakeRemoteControlOperator) recorded() []recordedRemoteCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedRemoteCall, len(f.calls))
	copy(out, f.calls)
	return out
}

func TestRelayConvIDAndStripCallerFields(t *testing.T) {
	convA := RelayConvID("alice@example.com", "sess-123")
	convB := RelayConvID("alice@example.com", "sess-123")
	convC := RelayConvID("alice@example.com", "sess-456")
	convD := RelayConvID("bob@example.com", "sess-123")

	if convA != convB {
		t.Fatalf("RelayConvID must be deterministic: %q != %q", convA, convB)
	}
	if !strings.HasPrefix(convA, "relay:alice@example.com:") || !activeconv.IsSyntheticConvID(convA) {
		t.Fatalf("unexpected RelayConvID %q", convA)
	}
	if convA == convC || convA == convD {
		t.Fatalf("RelayConvID collided across inputs: %q %q %q", convA, convC, convD)
	}

	orig := map[string]any{
		"swarm_id":           "swm-1",
		"_caller_conv_id":    "spoof",
		"_caller_sig":        "spoof-sig",
		"_caller_step_idx":   99,
		"_caller_exec_token": "spoof-tok",
		"_caller_custom":     "extra",
	}
	cleaned := StripCallerFields(orig)
	for k := range cleaned {
		if strings.HasPrefix(k, "_caller_") {
			t.Fatalf("expected %s to be stripped", k)
		}
	}
	if cleaned["swarm_id"] != "swm-1" {
		t.Fatalf("expected non-caller key preserved, got %v", cleaned)
	}
	if orig["_caller_conv_id"] != "spoof" {
		t.Fatalf("StripCallerFields must not mutate original map")
	}
}

func openRelayTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := OpenStore(filepath.Join(t.TempDir(), "relay.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestPrivateToolListingRequiresLocalCoordination(t *testing.T) {
	local := &DirectHTTPUpstream{isLoopback: true}
	for _, tc := range []struct {
		upstream Upstream
		scope    string
		peer     string
		want     bool
	}{
		{local, ScopeCoord, "", true},
		{local, ScopeRead, "", false},
		{local, ScopeCoord, "remote", false},
		{&DirectHTTPUpstream{}, ScopeCoord, "", false},
		{&ComlinkUpstream{}, ScopeCoord, "", false},
	} {
		h := &MCPHandler{upstream: tc.upstream}
		result, rpcErr, reject := h.dispatchSingleRequest(t.Context(), jsonRPCRequest{Method: "tools/list"}, nil, new(string), nil, AuthContext{Scopes: []string{tc.scope}}, "", "", tc.peer, "")
		if rpcErr != nil || reject != nil {
			t.Fatalf("tools/list: %v, %v", rpcErr, reject)
		}
		found := make(map[string]bool)
		for _, def := range result.(map[string]any)["tools"].([]mcp.ToolDef) {
			found[def.Name] = true
		}
		if !found["nex_workspace"] || found["nex_fari"] != tc.want || found["nex_codex"] != tc.want {
			t.Fatalf("%T, scope=%q, peer=%q: unexpected tools %v", tc.upstream, tc.scope, tc.peer, found)
		}
	}
}

func TestPrivateToolsRejectRemoteUpstreams(t *testing.T) {
	op := &fakeRemoteControlOperator{}
	for _, upstream := range []Upstream{
		NewComlinkUpstream(op, nil, []string{"alpha=012345"}, nil),
		&DirectHTTPUpstream{isLoopback: false},
	} {
		for _, tc := range []struct {
			tool string
			args map[string]any
		}{
			{"mcp_nectere_nex_fari", map[string]any{"action": "inbox"}},
			{"mcp_nectere_nex_codex", map[string]any{"action": "put", "value": "private record"}},
			{"nex_workspace", map[string]any{"Action": " SCRIPTUM_OPEN ", "backend": "codex"}},
			{"nex_workspace", map[string]any{"action": "scriptum_read"}},
		} {
			res, err := upstream.CallTool(t.Context(), CallContext{}, tc.tool, tc.args)
			if err != nil || !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "local-only") {
				t.Fatalf("%T must reject remote %s calls: %v", upstream, tc.tool, err)
			}
		}
	}
	if len(op.recorded()) != 0 {
		t.Fatal("private call reached a remote peer")
	}
}

func TestComlinkUpstreamPeerEnforcement(t *testing.T) {
	ctx := context.Background()
	store := openRelayTestStore(t)
	op := &fakeRemoteControlOperator{}

	deniedByEmpty := NewComlinkUpstream(op, store, nil, nil)
	if _, err := deniedByEmpty.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", Peer: "alpha"}, "nex_swarm_status", nil); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("expected ErrPeerDenied for empty AllowedPeers, got %v", err)
	}

	u := NewComlinkUpstream(op, store, []string{"alpha=012345"}, nil)
	if op.hostKind != ComlinkHostKind {
		t.Fatalf("expected HostKind %q, got %q", ComlinkHostKind, op.hostKind)
	}

	if _, err := u.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", Peer: "beta"}, "nex_swarm_status", nil); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("expected ErrPeerDenied for unlisted peer, got %v", err)
	}
	if _, err := u.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", Peer: "alpha", AllowedPeers: []string{"beta"}}, "nex_swarm_status", nil); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("expected ErrPeerDenied when caller AllowedPeers excludes target peer, got %v", err)
	}
	if _, err := u.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", Peer: "alpha"}, "nex_swarm_status", map[string]any{"peer": "beta"}); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("expected ErrPeerDenied when argument peer disagrees with route peer, got %v", err)
	}
	if _, err := u.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", EnforceAllowedPeers: true}, "nex_swarm_status", map[string]any{"peer": "alpha"}); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("expected ErrPeerDenied when EnforceAllowedPeers=true with empty AllowedPeers, got %v", err)
	}
	if res, err := u.CallTool(ctx, CallContext{UserID: "alice", SessionID: "s1", AllowedPeers: []string{"*"}, EnforceAllowedPeers: true}, "nex_swarm_status", map[string]any{"peer": "alpha"}); err != nil || res.IsError {
		t.Fatalf("expected wildcard AllowedPeers to permit configured peer alpha, got res=%+v err=%v", res, err)
	}
}

func TestComlinkUpstreamRejectsGuidedReviewBeforeRemoteInit(t *testing.T) {
	op := &fakeRemoteControlOperator{}
	u := NewComlinkUpstream(op, openRelayTestStore(t), []string{"alpha"}, nil)
	for _, tc := range []struct {
		peer, env string
		requested bool
	}{
		{"alpha", "", true}, // explicit route, no host_peer
		{"", "", true},      // sole allowed peer
		{"", "1", false},    // daemon policy cannot be weakened by the request
	} {
		t.Setenv(swarm.EnvGuidedReview, tc.env)
		call := CallContext{UserID: "alice", SessionID: "s1", Peer: tc.peer}
		res, err := u.CallTool(context.Background(), call, "nex_swarm_init", map[string]any{
			"goal_purpose": "verify locally", "guided_review": tc.requested,
		})
		if err != nil || !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "guided_review") {
			t.Fatalf("expected guided review refusal for %+v, got %+v, %v", tc, res, err)
		}
	}
	if calls := op.recorded(); len(calls) != 0 {
		t.Fatalf("unexpected remote calls: %+v", calls)
	}
}

func TestComlinkUpstreamRoutingAndAttachments(t *testing.T) {
	ctx := context.Background()
	store := openRelayTestStore(t)
	op := &fakeRemoteControlOperator{}
	u := NewComlinkUpstream(op, store, []string{"alpha"}, nil)
	call := CallContext{UserID: "alice", SessionID: "sess-1", Peer: "alpha"}
	expectedConv := RelayConvID("alice", "sess-1")

	// 1. nex_swarm_status with empty swarm_id -> ListRemoteSwarms
	res, err := u.CallTool(ctx, call, "nex_swarm_status", map[string]any{"active_only": true})
	if err != nil {
		t.Fatalf("nex_swarm_status empty swarm_id: %v", err)
	}
	if res.IsError {
		t.Fatalf("expected non-error status result: %+v", res)
	}

	// 2. Unjoined IsAllowedOperatorRead -> CallRemoteOperatorRead
	res, err = u.CallTool(ctx, call, "nex_board_read", map[string]any{
		"swarm_id":        "swm-external",
		"_caller_conv_id": "evil-spoof",
	})
	if err != nil {
		t.Fatalf("CallRemoteOperatorRead failed: %v", err)
	}
	if res.IsError || res.StructuredContent == nil {
		t.Fatalf("expected operator read result, got %+v", res)
	}

	// 3. Unjoined mutating swarm tool -> actionable isError:true prompt to join
	res, err = u.CallTool(ctx, call, "nex_work_report", map[string]any{
		"swarm_id":  "swm-external",
		"task_name": "t1",
		"content":   "done",
	})
	if err != nil {
		t.Fatalf("unexpected error on unjoined work_report: %v", err)
	}
	if !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "nex_swarm_join") {
		t.Fatalf("expected actionable isError prompting nex_swarm_join, got %+v", res)
	}

	// 4. nex_swarm_init -> BuildInitSwarmRequest + InitRemoteSwarm (claude-web) + stored SessionToken
	res, err = u.CallTool(ctx, call, "nex_swarm_init", map[string]any{
		"goal":  "Ship relay",
		"title": "Relay Swarm",
	})
	if err != nil {
		t.Fatalf("nex_swarm_init failed: %v", err)
	}
	if res.IsError {
		t.Fatalf("unexpected nex_swarm_init isError: %+v", res)
	}
	if len(res.Content) == 0 || strings.Contains(res.Content[0].Text, "sess-tok-init") || strings.Contains(strings.ToLower(res.Content[0].Text), "session_token") {
		t.Fatalf("nex_swarm_init must not expose SessionToken in MCP result: %+v", res)
	}
	attInit, ok, err := store.GetSwarmAttachment(ctx, "alice", "alpha", "swm-init-1")
	if err != nil || !ok {
		t.Fatalf("expected stored attachment after init, ok=%v err=%v", ok, err)
	}
	if attInit.SessionToken != "sess-tok-init" || attInit.ConvID != expectedConv || attInit.MemberName != swarm.RoleCoordinator {
		t.Fatalf("unexpected stored init attachment: %+v", attInit)
	}

	// 5. nex_swarm_join -> JoinRemoteSwarm (claude-web) using canonical schema arg "name" + stored SessionToken (not exposed)
	res, err = u.CallTool(ctx, call, "nex_swarm_join", map[string]any{
		"action":          "join",
		"swarm_id":        "swm-joined",
		"name":            "alice-web",
		"role":            "worker",
		"provider_family": "anthropic",
		"_caller_conv_id": "evil-spoof",
	})
	if err != nil {
		t.Fatalf("nex_swarm_join failed: %v", err)
	}
	if len(res.Content) == 0 || strings.Contains(res.Content[0].Text, "sess-tok-join") || strings.Contains(strings.ToLower(res.Content[0].Text), "session_token") {
		t.Fatalf("nex_swarm_join must not expose SessionToken in MCP result: %+v", res)
	}
	attJoin, ok, err := store.GetSwarmAttachment(ctx, "alice", "alpha", "swm-joined")
	if err != nil || !ok {
		t.Fatalf("expected stored attachment after join, ok=%v err=%v", ok, err)
	}
	if attJoin.SessionToken != "sess-tok-join" || attJoin.MemberName != "alice-web" {
		t.Fatalf("unexpected join attachment: %+v", attJoin)
	}

	// 6. Joined swarm tool -> CallRemoteSwarmRPC using stored attachment, unpacking _meta.ui & StructuredContent
	res, err = u.CallTool(ctx, call, "nex_task_claim", map[string]any{
		"swarm_id":        "swm-joined",
		"task_name":       "t1",
		"_caller_conv_id": "evil-spoof",
	})
	if err != nil {
		t.Fatalf("joined CallRemoteSwarmRPC failed: %v", err)
	}
	if res.Meta == nil || res.Meta["ui"] == nil || res.StructuredContent == nil {
		t.Fatalf("expected _meta.ui and StructuredContent preserved, got %+v", res)
	}

	// 7. nex_swarm_join action=list (redacting SessionToken), unknown action error, & action=leave
	res, err = u.CallTool(ctx, call, "nex_swarm_join", map[string]any{"action": "list"})
	if err != nil || res.IsError {
		t.Fatalf("list attachments failed: %+v err=%v", res, err)
	}
	if len(res.Content) == 0 || strings.Contains(res.Content[0].Text, "sess-tok-join") || strings.Contains(res.Content[0].Text, "sess-tok-init") || strings.Contains(strings.ToLower(res.Content[0].Text), "sessiontoken") {
		t.Fatalf("nex_swarm_join action=list leaked SessionToken: %+v", res)
	}
	badActRes, badActErr := u.CallTool(ctx, call, "nex_swarm_join", map[string]any{"action": "bogus", "swarm_id": "swm-joined"})
	if badActErr != nil || !badActRes.IsError {
		t.Fatalf("expected isError for unsupported nex_swarm_join action, got res=%+v err=%v", badActRes, badActErr)
	}
	res, err = u.CallTool(ctx, call, "nex_swarm_join", map[string]any{"action": "leave", "swarm_id": "swm-joined"})
	if err != nil || res.IsError {
		t.Fatalf("leave attachment failed: %+v err=%v", res, err)
	}
	if _, stillExists, _ := store.GetSwarmAttachment(ctx, "alice", "alpha", "swm-joined"); stillExists {
		t.Fatalf("expected swm-joined attachment to be deleted after leave")
	}

	// Verify recorded fake calls & stripped _caller_* fields.
	calls := op.recorded()
	if len(calls) != 5 {
		t.Fatalf("expected 5 remote operator calls (list, op_read, init, join, rpc), got %d", len(calls))
	}
	if calls[0].Kind != "list" || !calls[0].ListReq.ActiveOnly {
		t.Fatalf("unexpected call[0]: %+v", calls[0])
	}
	if calls[1].Kind != "op_read" || calls[1].OpReadReq.Method != "nex_board_read" {
		t.Fatalf("unexpected call[1]: %+v", calls[1])
	}
	if _, hasCaller := calls[1].RawParams["_caller_conv_id"]; hasCaller {
		t.Fatalf("expected _caller_* stripped before op_read: %+v", calls[1].RawParams)
	}
	if calls[2].Kind != "init" || calls[2].InitReq.HostKind != ComlinkHostKind || calls[2].InitReq.LocalConvID != expectedConv {
		t.Fatalf("unexpected call[2]: %+v", calls[2])
	}
	if calls[3].Kind != "join" || calls[3].JoinReq.HostKind != ComlinkHostKind || calls[3].JoinReq.RemoteConvID != expectedConv || calls[3].JoinReq.MemberName != "alice-web" {
		t.Fatalf("unexpected call[3]: %+v", calls[3])
	}
	if len(calls[3].JoinReq.CapabilityTags) != 1 || calls[3].JoinReq.CapabilityTags[0] != "provider_family:anthropic" {
		t.Fatalf("unexpected join capability tags: %+v", calls[3].JoinReq.CapabilityTags)
	}
	if calls[4].Kind != "rpc" || calls[4].RPCReq.SessionToken != "sess-tok-join" || calls[4].RPCReq.MemberName != "alice-web" {
		t.Fatalf("unexpected call[4]: %+v", calls[4])
	}
	if _, hasCaller := calls[4].RawParams["_caller_conv_id"]; hasCaller {
		t.Fatalf("expected _caller_* stripped before swarm RPC: %+v", calls[4].RawParams)
	}

	// The Scriptum restriction leaves ordinary workspace requests routable.
	res, err = u.CallTool(ctx, call, "nex_workspace", map[string]any{"swarm_id": "swm-init-1", "action": "status"})
	if got := op.recorded(); err != nil || res.IsError || len(got) != len(calls)+1 || got[len(calls)].RPCReq.Method != "nex_workspace" {
		t.Fatal("ordinary workspace status did not reach the attached swarm")
	}

	// Verify formatWorkerAllowlist keeps valid 128-char peers while dropping non-128-char aliases.
	valid128 := strings.Repeat("a", 128)
	spec := formatWorkerAllowlist([]string{"alias-peer", valid128})
	if spec != valid128 {
		t.Fatalf("formatWorkerAllowlist = %q, want %q", spec, valid128)
	}
}

func TestComlinkUpstreamWakeTenantIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openRelayTestStore(t)
	op := &fakeRemoteControlOperator{}
	u := NewComlinkUpstream(op, store, []string{"alpha"}, nil)
	defer u.Close()

	aliceCall := CallContext{UserID: "alice", SessionID: "s-alice", Peer: "alpha"}
	bobCall := CallContext{UserID: "bob", SessionID: "s-bob", Peer: "alpha"}

	aliceCh, aliceUnsub, err := u.SubscribeWakes(ctx, aliceCall)
	if err != nil {
		t.Fatalf("alice SubscribeWakes: %v", err)
	}
	defer aliceUnsub()
	bobCh, bobUnsub, err := u.SubscribeWakes(ctx, bobCall)
	if err != nil {
		t.Fatalf("bob SubscribeWakes: %v", err)
	}
	defer bobUnsub()

	// Emit wake targeted at alice's ConvID.
	if err := op.emitWake(ctx, "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-1",
		MemberName:   "alice",
		ConvID:       RelayConvID("alice", "s-alice"),
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          7,
		Reason:       "task_assigned",
		ActionPrompt: "claim task t1",
		Urgent:       true,
	}); err != nil {
		t.Fatalf("emitWake: %v", err)
	}

	select {
	case ev := <-aliceCh:
		if ev.SwarmID != "swm-1" || ev.Seq != 7 || !ev.Urgent || ev.ActionPrompt != "claim task t1" {
			t.Fatalf("unexpected wake event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for alice wake")
	}

	select {
	case ev := <-bobCh:
		t.Fatalf("bob received alice's private wake: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	// Wake with empty ConvID must only deliver to subscribers holding an attachment for that swarm.
	if err := store.UpsertSwarmAttachment(ctx, SwarmAttachment{
		UserID:       "alice",
		Peer:         "alpha",
		SwarmID:      "swm-alice-only",
		MemberName:   "alice",
		Role:         swarm.RoleWorker,
		ConvID:       RelayConvID("alice", "s-alice"),
		SessionToken: "tok-a",
	}); err != nil {
		t.Fatalf("UpsertSwarmAttachment: %v", err)
	}
	if err := op.emitWake(ctx, "alpha", swarm.MemberWakeNotification{
		SwarmID:    "swm-alice-only",
		MemberName: "alice",
		Peer:       "alpha",
		Seq:        8,
		Reason:     "board_mention",
	}); err != nil {
		t.Fatalf("emitWake empty ConvID: %v", err)
	}
	select {
	case ev := <-aliceCh:
		if ev.SwarmID != "swm-alice-only" || ev.Seq != 8 {
			t.Fatalf("unexpected empty-conv wake for alice: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for alice attachment-scoped wake")
	}
	select {
	case ev := <-bobCh:
		t.Fatalf("bob received wake for unjoined swarm with empty ConvID: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestDirectHTTPUpstreamHardening(t *testing.T) {
	// Refuse non-loopback plain http://
	if _, err := NewDirectHTTPUpstream(DirectHTTPConfig{
		UpstreamURL: "http://remote.example.com:8787",
		Token:       "tok",
	}); err == nil {
		t.Fatalf("expected error for non-loopback http:// upstream")
	}

	// Refuse redirects with ErrUseLastResponse.
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://evil.example/steal", http.StatusFound)
	}))
	defer redirSrv.Close()

	// Even if HTTP_PROXY is set in the environment, loopback transport Proxy must be nil.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:9999")
	tmpDir := t.TempDir()
	tokPath := filepath.Join(tmpDir, "sidecar.token")
	hmacPath := filepath.Join(tmpDir, "hmac.key")
	if err := os.WriteFile(tokPath, []byte("file-tok-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hmacPath, []byte("file-hmac-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	u, err := NewDirectHTTPUpstream(DirectHTTPConfig{
		UpstreamURL: redirSrv.URL,
		TokenFile:   tokPath,
		HMACKeyFile: hmacPath,
	})
	if err != nil {
		t.Fatalf("NewDirectHTTPUpstream loopback: %v", err)
	}
	defer u.Close()

	tr, ok := u.client.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatalf("expected loopback transport with nil Proxy, got %#v", tr)
	}

	_, err = u.CallTool(context.Background(), CallContext{UserID: "alice", SessionID: "s1"}, "nex_swarm_list", nil)
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("expected redirect refusal error, got %v", err)
	}

	// Test NECTERE_RUNTIME_FILE discovery.
	rtDir := t.TempDir()
	rtFile := filepath.Join(rtDir, "runtime.json")
	rtJSON, _ := json.Marshal(activeconv.RuntimeInfo{
		Port:    8080,
		Token:   "rt-sidecar-tok",
		HMACKey: "rt-hmac-key",
	})
	if err := os.WriteFile(rtFile, rtJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NECTERE_RUNTIME_FILE", rtFile)
	uRT, err := NewDirectHTTPUpstream(DirectHTTPConfig{UpstreamURL: "https://remote.example.com"})
	if err != nil {
		t.Fatalf("NewDirectHTTPUpstream https with runtime: %v", err)
	}
	defer uRT.Close()
	gotTok, gotSign := uRT.currentCredentials()
	if gotTok != "rt-sidecar-tok" || gotSign != "rt-hmac-key" {
		t.Fatalf("unexpected runtime credentials: tok=%q sign=%q", gotTok, gotSign)
	}
}

func TestDirectHTTPUpstreamAgainstRealServer(t *testing.T) {
	dataDir := t.TempDir()
	swarms, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer swarms.Close()

	const (
		sidecarToken = "sidecar-secret-token"
		hmacKey      = "sidecar-hmac-secret"
	)
	exec := &mcp.Executor{
		Swarms:  swarms,
		DataDir: dataDir,
		Token:   sidecarToken,
		HMACKey: hmacKey,
	}
	realSrv := server.New(server.Config{
		PluginRoot: dataDir,
		DataDir:    dataDir,
		Token:      sidecarToken,
		HMACKey:    hmacKey,
		Swarms:     swarms,
		MCP:        exec,
	})
	ts := httptest.NewServer(realSrv.Handler())
	defer ts.Close()

	tmpDir := t.TempDir()
	tokFile := filepath.Join(tmpDir, "sidecar.token")
	hmacFile := filepath.Join(tmpDir, "hmac.key")
	if err := os.WriteFile(tokFile, []byte(sidecarToken), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hmacFile, []byte(hmacKey), 0o600); err != nil {
		t.Fatal(err)
	}

	u, err := NewDirectHTTPUpstream(DirectHTTPConfig{
		UpstreamURL: ts.URL,
		TokenFile:   tokFile,
		HMACKeyFile: hmacFile,
	})
	if err != nil {
		t.Fatalf("NewDirectHTTPUpstream: %v", err)
	}
	defer u.Close()

	call := CallContext{UserID: "alice", SessionID: "web-sess-1"}
	// Pass spoofed _caller_* fields to prove DirectHTTPUpstream strips them
	// before real server's bindConvHeaderToMCPArgs rejects mismatched _caller_conv_id.
	initRes, err := u.CallTool(context.Background(), call, "nex_swarm_init", map[string]any{
		"goal":             "Direct HTTP relay integration",
		"title":            "Direct HTTP Swarm",
		"_caller_conv_id":  "spoofed-conv-id",
		"_caller_exec_tok": "spoofed-tok",
	})
	if err != nil {
		t.Fatalf("CallTool nex_swarm_init against real internal/server failed: %v", err)
	}
	if initRes.IsError {
		t.Fatalf("unexpected isError from real internal/server on nex_swarm_init: %+v", initRes)
	}

	statusAfter, err := u.CallTool(context.Background(), call, "nex_swarm_status", map[string]any{
		"_caller_conv_id":  "spoofed-conv-id",
		"_caller_step_idx": 42,
	})
	if err != nil || statusAfter.IsError || len(statusAfter.Content) == 0 || !strings.Contains(statusAfter.Content[0].Text, "Direct HTTP relay integration") {
		t.Fatalf("expected active swarm in nex_swarm_status after init, got res=%+v err=%v", statusAfter, err)
	}
}

func TestComlinkUpstreamRejectsBareWildcardPeers(t *testing.T) {
	dir := t.TempDir()
	for _, peers := range [][]string{{"*"}, {"*", "alpha"}} {
		if _, err := StartComlinkUpstream(context.Background(), ComlinkUpstreamConfig{
			HandsetBinary: filepath.Join(dir, "missing-handset"),
			StateDir:      dir,
			DataDir:       dir,
			AllowedPeers:  peers,
		}); err == nil || !strings.Contains(err.Error(), `wildcard peers: ["*"]`) {
			t.Fatalf("StartComlinkUpstream(%v) err = %v, want wildcard rejection before spawning", peers, err)
		}
	}

	op := &fakeRemoteControlOperator{}
	u := NewComlinkUpstream(op, openRelayTestStore(t), []string{"alpha"}, nil)
	for _, peers := range [][]string{{"*"}, {"*", "beta"}} {
		if err := u.SetAllowedPeers(peers); err == nil || !strings.Contains(err.Error(), `wildcard peers: ["*"]`) {
			t.Fatalf("SetAllowedPeers(%v) err = %v, want wildcard rejection", peers, err)
		}
	}
	if got := u.effectiveAllowedPeers(nil, false); !slices.Equal(got, []string{"alpha"}) {
		t.Fatalf("rejected SetAllowedPeers must preserve prior peers, got %v", got)
	}

	valid128 := strings.Repeat("b", 128)
	if norm := normalizeAllowedPeers([]string{"*", valid128}); len(norm) != 1 {
		t.Fatalf("normalizeAllowedPeers must exclude literal '*': %+v", norm)
	} else if _, ok := norm[valid128]; !ok {
		t.Fatalf("normalizeAllowedPeers missing %s: %+v", valid128, norm)
	}
	if err := u.SetAllowedPeers([]string{"*", valid128}); err != nil {
		t.Fatalf("SetAllowedPeers with concrete bridge peer failed: %v", err)
	}
	if got := u.effectiveAllowedPeers(nil, false); !slices.Equal(got, []string{valid128}) {
		t.Fatalf("effectiveAllowedPeers = %v, want [%s]", got, valid128)
	}
}
