package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestRemoteControlFariAcrossAttachedHosts(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory handset")
	}
	isolateComlinkEnv(t)
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("fariclient", "1"), testPeerNum("farihost", "2")
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)
	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)
	epA, epB := startDuplexPair(t, peerA, peerB, "fari-client", "fari-host")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerA, DaemonIdentity: &idA, AllowedParentsRaw: peerB + "=" + pubB.ID(),
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerB, DaemonIdentity: &idB, AllowedParentsRaw: peerA + "=" + pubA.ID(),
	})
	must(t, brA.Federation.SetAllowedOperators(peerB+"="+pubB.ID()))
	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	var genericCalls atomic.Int32
	brB.SetSwarmRPCHandler(func(context.Context, InboundMessageContext, swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		genericCalls.Add(1)
		return swarm.RemoteSwarmRPCResult{}, errors.New("unexpected generic RPC")
	})
	wakes := make(chan swarm.MemberWakeNotification, 16)
	brA.Federation.SetRemoteControlWakeHandler(func(_ context.Context, _ InboundMessageContext, wake swarm.MemberWakeNotification) error {
		if wake.Fari {
			wakes <- wake
		}
		return nil
	})
	snap, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{CoordinatorConvID: "home", GoalPurpose: "Private signed turns"})
	must(t, err)
	sid := snap.SwarmID
	a := &mcp.Executor{Swarms: mgrA, Token: "remote-test-token-32-bytes-minimum!", Host: "codex"}
	b := &mcp.Executor{Swarms: mgrB, Token: "local-test-token-32-bytes-minimum!", Host: "codex"}
	step := 0
	execute := func(e *mcp.Executor, conv, tool string, args map[string]any) mcp.CallResult {
		t.Helper()
		step++
		args["swarm_id"] = sid
		args[mcp.CallerConvField] = conv
		args[mcp.CallerStepField] = step
		args[mcp.CallerSigField] = mcp.SignCaller(e.Token, conv, step, tool)
		return e.Execute(ctx, tool, args)
	}
	call := func(e *mcp.Executor, conv string, args map[string]any) *swarm.FariResponse {
		t.Helper()
		r := execute(e, conv, "nex_fari", args)
		if r.IsError {
			t.Fatalf("nex_fari %v: %v", args["action"], r.Content)
		}
		return r.StructuredContent.(*swarm.FariResponse)
	}
	for _, name := range []string{"alex", "bryn"} {
		r := execute(a, name+"-conv", "nex_swarm_join", map[string]any{"action": "join", "name": name, "peer": peerB, "role": "worker"})
		if r.IsError {
			t.Fatalf("join %s: %v", name, r.Content)
		}
	}
	store, err := mgrA.RemoteAttachmentStore()
	must(t, err)
	att, ok := store.Get("alex-conv", sid)
	if !ok || att.SessionToken == "" {
		t.Fatal("missing scoped attachment")
	}
	if _, ok := brB.Federation.FariSession(sid, "alex"); !ok {
		t.Fatal("missing authenticated session after negotiated join")
	}
	inbox := func() map[string]any { return map[string]any{"action": "inbox"} }
	a.AllowUnverified = true
	unsigned := a.Execute(ctx, "nex_fari", map[string]any{"swarm_id": sid, "caller_conv_id": "alex-conv", "action": "inbox"})
	a.AllowUnverified = false
	if !unsigned.IsError || !execute(a, "unknown", "nex_fari", inbox()).IsError || !execute(b, "alex-conv", "nex_fari", inbox()).IsError {
		t.Fatal("unknown, unsigned or locally impersonated caller reached the private session")
	}
	const question = "   Should we split Δ?   "
	first := call(a, "alex-conv", map[string]any{"action": "send", "kind": "say", "peer": "coordinator", "text": question}).Frames[0]
	snap, _ = mgrB.GetSwarm(sid)
	if first.Sender != snap.Members["alex"].PublicID || first.Text != question {
		t.Fatal("remote caller was not the signer")
	}
	if got := call(b, "home", inbox()); len(got.Threads) != 1 || got.Threads[0].Root != first.Root {
		t.Fatal("host did not discover remote conversation")
	}
	if got := call(b, "home", map[string]any{"action": "read", "peer": "alex"}); len(got.Frames) != 1 || got.Frames[0].ID != first.ID {
		t.Fatal("host read lost signed frame")
	}
	which := call(b, "home", map[string]any{"action": "send", "peer": "alex", "kind": "which", "reply_to": first.ID}).Frames[0]
	wake := mustRecv(t, wakes, 4*time.Second, "scoped Fari wake")
	if wake.MemberName != "alex" || wake.ConvID != "alex-conv" || wake.SessionToken != att.SessionToken || strings.Contains(wake.ActionPrompt+wake.Reason, question) {
		t.Fatal("wake routing or privacy mismatch")
	}
	if got := call(a, "alex-conv", inbox()); len(got.Threads) != 1 || got.Threads[0].Peer != "coordinator" {
		t.Fatal("remote inbox did not expose the host's reply")
	}
	page := call(a, "alex-conv", map[string]any{"action": "read", "peer": "coordinator", "limit": 1})
	if page.NextAfterSeq != 1 || len(page.Frames) != 1 || page.Frames[0].ID != first.ID {
		t.Fatal("remote page ordering failed")
	}
	next := call(a, "alex-conv", map[string]any{"action": "read", "peer": "coordinator", "after_seq": page.NextAfterSeq})
	if len(next.Frames) != 1 || next.Frames[0].ID != which.ID || next.Frames[0].ReplyTo != first.ID {
		t.Fatal("remote reply citation lost")
	}
	clarify := call(a, "alex-conv", map[string]any{"action": "send", "peer": "coordinator", "kind": "clarify", "tokens": []int{0, 65535}, "reply_to": which.ID})
	if !slices.Equal(clarify.Frames[0].Tokens, []uint16{0, 65535}) {
		t.Fatal("remote token payload changed")
	}
	if got := call(a, "bryn-conv", inbox()); len(got.Threads) != 0 {
		t.Fatal("third party discovered a private thread")
	}
	if got := call(a, "bryn-conv", map[string]any{"action": "read", "peer": "alex"}); len(got.Frames) != 0 {
		t.Fatal("third party read another pair's thread")
	}

	// Three full frames exceed the generic RPC spill threshold. These are
	// private, inline responses, and no packet mesh is configured.
	for range 3 {
		call(b, "home", map[string]any{"action": "send", "kind": "say", "peer": "alex", "text": strings.Repeat("z", 4096)})
	}
	large := call(a, "alex-conv", map[string]any{"action": "read", "peer": "coordinator", "after_seq": 3})
	if len(large.Frames) != 3 || len(large.Frames[2].Text) != 4096 {
		t.Fatal("large private response lost data")
	}

	request := swarm.RemoteSwarmRPCRequest{SwarmID: sid, Method: attachedFariMethod, MemberName: "alex", ConvID: "alex-conv", SessionToken: att.SessionToken, Params: json.RawMessage(`{"action":"inbox"}`)}
	for _, mutate := range []func(*swarm.RemoteSwarmRPCRequest){
		func(r *swarm.RemoteSwarmRPCRequest) { r.ConvID = "bryn-conv" },
		func(r *swarm.RemoteSwarmRPCRequest) { r.MemberName = "bryn" },
		func(r *swarm.RemoteSwarmRPCRequest) { r.SwarmID = "other" },
		func(r *swarm.RemoteSwarmRPCRequest) { r.SessionToken += "x" },
		func(r *swarm.RemoteSwarmRPCRequest) {
			r.Params = json.RawMessage(`{"action":"inbox","_caller_conv_id":"home"}`)
		},
		func(r *swarm.RemoteSwarmRPCRequest) {
			r.Params = json.RawMessage(`{"action":"send","kind":"say","peer":"coordinator","tokens":[null]}`)
		},
	} {
		r := request
		mutate(&r)
		if _, err := brA.Federation.CallRemoteSwarmRPC(ctx, peerB, r); err == nil {
			t.Fatal("accepted mismatched session or private payload")
		}
	}
	if _, err := mgrB.Fari(ctx, sid, "alex-conv", swarm.FariRequest{Action: "inbox"}); err == nil {
		t.Fatal("local API signed for remote enrollment")
	}
	if r := execute(a, "alex-conv", "nex_swarm_join", map[string]any{"action": "leave"}); r.IsError {
		t.Fatal(r.Content)
	}
	if _, ok := brB.Federation.FariSession(sid, "alex"); ok {
		t.Fatal("detached session remains live")
	}
	if _, err := brA.Federation.CallRemoteSwarmRPC(ctx, peerB, request); err == nil {
		t.Fatal("retired session revived through RPC")
	}
	if got := call(b, "home", inbox()); len(got.Threads) != 0 {
		t.Fatal("detached thread still visible")
	}
	if !execute(b, "home", "nex_fari", map[string]any{"action": "send", "peer": "alex", "kind": "say", "text": "late"}).IsError {
		t.Fatal("sent through detached session")
	}
	// Expiration removes both inbound and outbound authority even if the
	// token is otherwise valid and the underlying circuit stays connected.
	st := getPeerRemoteControlState(brB.Federation.PeerSessions, false)
	st.mu.Lock()
	k := fariAttachmentKey{sid, "bryn"}
	expired := st.fariAttachments[k]
	expired.expiresAt = time.Now().Unix() - 1
	st.fariAttachments[k] = expired
	st.mu.Unlock()
	if !execute(a, "bryn-conv", "nex_fari", inbox()).IsError || !execute(b, "home", "nex_fari", map[string]any{"action": "read", "peer": "bryn"}).IsError {
		t.Fatal("expired grant retained Fari authority")
	}

	// A coordinator attached by swarm_init uses the original caller on A
	// even when the host enrollment on B uses another conversation ID.
	init, err := brA.Federation.InitRemoteSwarm(ctx, peerB, swarm.RemoteSwarmInitRequest{
		LocalConvID: "remote-coordinator", HostKind: "codex",
		InitRequest: swarm.InitSwarmRequest{CoordinatorConvID: "host-coordinator", GoalPurpose: "Private coordinator turns"},
	})
	must(t, err)
	sid = init.SwarmID
	must(t, store.Set(swarm.RemoteAttachment{
		SwarmID: sid, RemoteSwarmID: sid, Peer: peerB, MemberName: swarm.RoleCoordinator, Role: swarm.RoleCoordinator,
		LocalConvID: "remote-coordinator", SessionToken: init.SessionToken,
	}))
	if !execute(b, "host-coordinator", "nex_fari", inbox()).IsError {
		t.Fatal("host conversation ID impersonated an attached coordinator")
	}
	if r := execute(a, "external-conv", "nex_swarm_join", map[string]any{"action": "join", "peer": peerB, "name": "external", "role": "worker"}); r.IsError {
		t.Fatal(r.Content)
	}
	sent := call(a, "remote-coordinator", map[string]any{"action": "send", "peer": "external", "kind": "say", "text": "check status"})
	got := call(a, "external-conv", map[string]any{"action": "read", "peer": "coordinator"})
	if len(got.Frames) != 1 || got.Root != sent.Root {
		t.Fatal("attached coordinator and external worker diverged")
	}
	// Reusing a local coordinator conversation in swarm_init cannot
	// mint a remote token for its pre-existing identity.
	if _, err := brA.Federation.InitRemoteSwarm(ctx, peerB, swarm.RemoteSwarmInitRequest{
		LocalConvID: "remote-coordinator", HostKind: "codex",
		InitRequest: swarm.InitSwarmRequest{CoordinatorConvID: "home", GoalPurpose: "Existing local swarm"},
	}); err == nil {
		t.Fatal("remote init acquired a local coordinator")
	}
	if _, err := mgrB.KillMember(ctx, sid, "host-coordinator", "external", false); err != nil {
		t.Fatal(err)
	}
	if !execute(a, "external-conv", "nex_fari", inbox()).IsError || !execute(a, "remote-coordinator", "nex_fari", map[string]any{"action": "read", "peer": "external"}).IsError {
		t.Fatal("killed external member retained Fari authority")
	}

	if genericCalls.Load() != 0 {
		t.Fatal("Fari request reached the general-purpose RPC callback")
	}
}

func TestRemoteControlFariRejectsLegacyCircuit(t *testing.T) {
	isolateComlinkEnv(t)
	peer := testPeerNum("legacy", "4")
	_, pub := mustRCIdentity(t)
	f := newTestFedBridge(t, nil, nil, FederationOptions{})
	seedCircuit(f, peer, "legacy-call", ComlinkProtoV2, true, HostCapacity{})
	f.mu.Lock()
	c := f.circuits[peer]
	c.peerPub = &pub
	c.peerPubID = pub.ID()
	f.mu.Unlock()
	must(t, f.SetAllowedOperators(peer+"="+pub.ID()))
	meta := InboundMessageContext{PeerNumber: peer, CallID: "legacy-call", PeerPubID: pub.ID()}
	member := &swarm.MemberRecord{Name: "alex", ComlinkPeer: peer, PublicID: pub.ID(), ConversationID: "conv"}
	must(t, f.bindFariAttachment(meta, member, "sid", "legacy-token"))
	if _, ok := f.fariAttachment("sid", "alex"); ok {
		t.Fatal("legacy enrollment retained a pending Fari grant")
	}
	p := SwarmRPCOpPayload{
		RequestID: "private", SwarmID: "sid", MemberName: "alex", ConvID: "conv", Method: attachedFariMethod,
		SessionToken: "dummy", Params: json.RawMessage(`{"action":"inbox"}`),
	}
	op, err := encodeRemoteControlOp(OpSwarmRPC, p.RequestID, p.RequestID, p.SwarmID, p.MemberName, p.ConvID, p)
	must(t, err)
	if err := f.HandleRemoteControlOp(t.Context(), peer, "legacy-call", 128, op); !errors.Is(err, errFariInactive) {
		t.Fatalf("legacy inbound RPC: %v", err)
	}
	if _, err := f.CallRemoteSwarmRPC(t.Context(), peer, swarm.RemoteSwarmRPCRequest{
		SwarmID: p.SwarmID, MemberName: p.MemberName, ConvID: p.ConvID, Method: p.Method, SessionToken: p.SessionToken, Params: p.Params,
	}); !errors.Is(err, errFariInactive) {
		t.Fatalf("legacy outbound RPC: %v", err)
	}
}
