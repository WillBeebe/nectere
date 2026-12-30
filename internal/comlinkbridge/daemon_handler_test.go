package comlinkbridge

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Process-shared call ID counter so multiple duplexBridgeEndpoint instances
// never collide on call IDs (e.g. under NECTERE_COMLINK_DUAL_LANE=true).
var nextDuplexCallID atomic.Uint64

type duplexBridgeEndpoint struct {
	t          *testing.T
	selfNumber string
	contacts   []Contact
	client     *Client
	w          io.Writer
	mu         sync.Mutex
	seq        uint64
	nextCall   int
	calls      map[string]string
	peerCalls  map[string]string
	onSay      func(fromPeer, callID, text string)
	onRing     func(fromPeer, toPeer, callID string)
	onAnswer   func(fromPeer, callID string)
	onHangup   func(fromPeer, callID string)
}

func startDuplexEndpoint(t *testing.T, selfNumber string, contacts []Contact) *duplexBridgeEndpoint {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	ep := &duplexBridgeEndpoint{t: t, selfNumber: selfNumber, contacts: contacts, w: s2cW, calls: map[string]string{}, peerCalls: map[string]string{}}
	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		ep.mu.Lock()
		_, _ = ep.w.Write(append(b, '\n'))
		ep.mu.Unlock()
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{"experimental": map[string]any{EventCapability: map[string]int{"version": EventVersion}}},
				}})
			case "tools/call":
				var tc struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				reply := func(payload any) {
					b, _ := json.Marshal(payload)
					writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{
						"structuredContent": json.RawMessage(b),
						"content":           []map[string]string{{"type": "text", "text": string(b)}},
					}})
				}
				str := func(k string) string { v, _ := tc.Arguments[k].(string); return v }
				switch tc.Name {
				case "register":
					mc := DefaultMaxCalls
					if v, ok := tc.Arguments["max_calls"].(float64); ok && v > 0 {
						mc = int(v)
					}
					reply(map[string]any{"number": ep.selfNumber, "max_calls": mc})
				case "contacts_list":
					reply(map[string]any{"contacts": ep.contacts})
				case "whois":
					reply(map[string]any{"online": true})
				case "dial":
					to, cid := str("to"), fmt.Sprintf("%064x", nextDuplexCallID.Add(1))
					ep.mu.Lock()
					ep.calls[cid], ep.peerCalls[to] = to, cid
					onRing := ep.onRing
					ep.mu.Unlock()
					reply(map[string]any{"call": cid})
					if onRing != nil {
						onRing(ep.selfNumber, to, cid)
					}
				case "answer":
					cid := str("call")
					ep.mu.Lock()
					onAns := ep.onAnswer
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onAns != nil {
						onAns(ep.selfNumber, cid)
					}
				case "say":
					cid, txt := str("call"), str("text")
					ep.mu.Lock()
					onSay := ep.onSay
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onSay != nil {
						onSay(ep.selfNumber, cid, txt)
					}
				case "hangup", "reject":
					cid := str("call")
					ep.mu.Lock()
					onHu := ep.onHangup
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onHu != nil {
						onHu(ep.selfNumber, cid)
					}
				case "agreement_open":
					reply(map[string]any{"agreement": map[string]any{"agreement_id": "agr-" + generateRandomHex(6)}})
				default:
					reply(map[string]any{"ok": true})
				}
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	must(t, err)
	mustReg(t, cl, 32)
	ep.client = cl
	t.Cleanup(func() { cl.Close() })
	return ep
}

func (ep *duplexBridgeEndpoint) emit(ev Event) {
	ev.Version = EventVersion
	ep.mu.Lock()
	ep.seq++
	ev.Seq = ep.seq
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": EventNotification, "params": ev})
	_, _ = ep.w.Write(append(b, '\n'))
	ep.mu.Unlock()
}

func wireDuplexEndpoints(a, b *duplexBridgeEndpoint) {
	wire := func(src, dst *duplexBridgeEndpoint) {
		src.onRing = func(fromPeer, toPeer, callID string) {
			if toPeer == dst.selfNumber {
				dst.mu.Lock()
				dst.calls[callID], dst.peerCalls[fromPeer] = fromPeer, callID
				dst.mu.Unlock()
				dst.emit(Event{Type: "ring", Call: callID, From: fromPeer})
			}
		}
		src.onAnswer = func(fromPeer, callID string) { dst.emit(Event{Type: "answer", Call: callID, From: fromPeer}) }
		src.onSay = func(fromPeer, callID, text string) {
			dst.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
		}
		src.onHangup = func(fromPeer, callID string) { dst.emit(Event{Type: "hangup", Call: callID, From: fromPeer}) }
	}
	wire(a, b)
	wire(b, a)
}

type daemonTestMockLS struct {
	mu      sync.Mutex
	prefix  string
	nextSeq int
	usage   map[string]*lsclient.TokenUsage
}

func newDaemonTestMockLS(prefix string) *daemonTestMockLS {
	return &daemonTestMockLS{prefix: prefix, usage: make(map[string]*lsclient.TokenUsage)}
}
func (m *daemonTestMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (m *daemonTestMockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: q, Label: q}, nil
}
func (m *daemonTestMockLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	m.nextSeq++
	id := fmt.Sprintf("conv-%s-%d", m.prefix, m.nextSeq)
	m.mu.Unlock()
	return id, nil
}
func (m *daemonTestMockLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (m *daemonTestMockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (m *daemonTestMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *daemonTestMockLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (m *daemonTestMockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *daemonTestMockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *daemonTestMockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (m *daemonTestMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if u := m.usage[cid]; u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	waitCondition(t, timeout, desc, cond)
}

func makeSignedGrant(signer nex.Identity, parentSwarm, parentGoal, parentTask, childSwarm, delegatePubID string, gen uint64, quota int, pathEnv []string, exp time.Time) swarm.DelegationGrant {
	pub, _ := signer.Public()
	g := swarm.DelegationGrant{
		Version: 1, Nonce: generateRandomHex(16), RootSwarmID: parentSwarm, ParentSwarmID: parentSwarm,
		ParentGoalID: parentGoal, ParentTaskID: parentTask, ParentGeneration: gen,
		ParentAuthority: pub.ID(), ParentAuthorityPub: pub, DelegatePubID: delegatePubID,
		ChildSwarmID: childSwarm, Depth: 1, RemoteMemberQuota: quota, PathEnvelope: pathEnv,
		Policy:      swarm.RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, MaxActiveSwarms: 20, MaxTreeMembers: 50, MaxConcurrentActive: 50, IdleTTLSeconds: 900},
		IssuedAtUTC: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if !exp.IsZero() {
		g.ExpiresAtUTC = exp.Format(time.RFC3339Nano)
	}
	pre := g
	pre.SignatureHex = ""
	g.SignatureHex = hex.EncodeToString(nex.Sign(signer, swarm.DelegationGrantDomain, pre))
	return g
}

func marshalGrantPayload(g swarm.DelegationGrant, rootPub *nex.Public, purpose string, extra ...func(*RemoteChildDispatchPayload)) []byte {
	p := RemoteChildDispatchPayload{Grant: &g, GrantChain: []swarm.DelegationGrant{g}, RootAuthorityPub: rootPub, GoalPurpose: purpose}
	for _, fn := range extra {
		fn(&p)
	}
	b, _ := json.Marshal(p)
	return b
}

func newDaemonMgr(t *testing.T, prefix string) (string, *swarm.Manager) {
	t.Helper()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(newDaemonTestMockLS(prefix), dir, dir, nil)
	must(t, err)
	t.Cleanup(mgr.Close)
	return dir, mgr
}

func TestInboundDaemonAllowlistAndRemoteProofArchive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	parentNum, childNum, rogueNum := testPeerNum("mother00", "p"), testPeerNum("mother00", "c"), testPeerNum("mother00", "r")

	// 1. Empty NECTERE_COMLINK_ALLOWED_PARENTS fails closed on ring + direct handler calls.
	t.Setenv(EnvAllowedParents, "")
	unauthDir, unauthMgr := newDaemonMgr(t, "unauth")
	unauthClient, unauthEvents, unauthSrv := startFakeHandset(t, childNum, nil)
	mustReg(t, unauthClient, 32)
	unauthBridge := startTestBridge(t, unauthClient, unauthEvents, "", unauthMgr, FederationOptions{DataDir: unauthDir, SelfNumber: childNum})
	unauthHandler, err := AttachInboundDaemonHandler(unauthBridge, unauthMgr, InboundDaemonOptions{DataDir: unauthDir, CompletionPollInterval: -1})
	must(t, err)

	unauthRingCall := fmt.Sprintf("%064x", 701)
	unauthSrv.emitEvent(Event{Type: "ring", Call: unauthRingCall, From: rogueNum})
	check(t, mustRecv(t, unauthSrv.rejectCh, 2*time.Second, "reject") == unauthRingCall, "expected reject on %s", unauthRingCall)
	check(t, errors.Is(unauthHandler.HandleTaskDispatch(ctx, InboundMessageContext{PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "m-1"}, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-x", TaskName: "t-x"}), ErrPeerNotAllowed), "expected ErrPeerNotAllowed on task_dispatch")
	check(t, errors.Is(unauthHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "m-2"}, "sw-x", "t-x", "sw-c-x", json.RawMessage(`{}`), nil, nil), ErrPeerNotAllowed), "expected ErrPeerNotAllowed on child_swarm_dispatch")
	check(t, len(unauthMgr.ListSwarms()) == 0, "expected 0 swarms under empty allowlist")

	// 2. Dual-daemon E2EE wiring with Ed25519 key pin, git_bundle, and SQLite WAL.
	parentRepoDir, childRepoDir := t.TempDir(), t.TempDir()
	runTestGit(t, parentRepoDir, "init", "-b", "main")
	gitCommitFile(t, parentRepoDir, "README.md", "base\n", "initial base")
	baseSHA := runTestGit(t, parentRepoDir, "rev-parse", "HEAD")
	runTestGit(t, filepath.Dir(childRepoDir), "clone", parentRepoDir, childRepoDir)
	gitCommitFile(t, parentRepoDir, "parent_ctx.txt", "parent-dispatch-state\n", "parent context")

	parentDataDir, parentMgr := newDaemonMgr(t, "parent")
	childDataDir, childMgr := newDaemonMgr(t, "child")
	parentEP := startDuplexEndpoint(t, parentNum, peerContacts("child-host", childNum))
	childEP := startDuplexEndpoint(t, childNum, peerContacts("parent-host", parentNum))
	wireDuplexEndpoints(parentEP, childEP)

	parentDaemonID, parentDaemonPub := mustID(t)
	childDaemonID, _ := mustID(t)
	parentBridge := startTestBridge(t, parentEP.client, nil, "", parentMgr, FederationOptions{DataDir: parentDataDir, SelfNumber: parentNum, DaemonIdentity: &parentDaemonID})
	childBridge := startTestBridge(t, childEP.client, nil, "", childMgr, FederationOptions{DataDir: childDataDir, SelfNumber: childNum, DaemonIdentity: &childDaemonID, AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentDaemonPub.ID())})

	const rootCoord = "conv-p-coord"
	s0, err := parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Comlink Parent Root", GoalPurpose: "Verify end-to-end Comlink remote child daemon wiring", CoordinatorConvID: rootCoord, Budget: &swarm.TreeBudget{MaxTokens: 1_000_000}})
	must(t, err)
	va, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-opus", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v1"})
	must(t, err)
	vg, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-google", Role: swarm.RoleVerifier, Model: "flash-next", StartParked: true, Brief: "v2"})
	must(t, err)
	wRem, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-rem", Role: swarm.RoleWorker, Model: "flash-next", Brief: "remote worker delegate"})
	must(t, err)
	_, err = parentMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_rem", Purpose: "Execute on child daemon", OwnedPaths: []string{"rem/**"}, Witnesses: []string{va.Name, vg.Name}})
	must(t, err)
	tClaimed, err := parentMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Assignee: wRem.Name, Witnesses: []string{va.Name, vg.Name}})
	must(t, err)

	for _, bb := range []swarm.PutBlackboardRequest{
		{SwarmID: s0.SwarmID, CallerConvID: rootCoord, ID: "bb-parent-contract", Kind: swarm.BlackboardKindContract, Domain: "comlink", Title: "Parent API contract", Body: "Return deterministic SHA-256 verified proof archive"},
		{SwarmID: s0.SwarmID, CallerConvID: rootCoord, ID: "bb-parent-hazard", Kind: swarm.BlackboardKindHazard, Domain: "comlink", Title: "Do not exceed 255 chars", Body: "Keep notes clean"},
	} {
		_, err = parentMgr.PutBlackboardEntry(ctx, bb)
		must(t, err)
	}

	vKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(parentDataDir, "vault.key"))
	must(t, err)
	pVault, err := swarm.OpenKeyVault(filepath.Join(parentDataDir, "swarms", s0.SwarmID, "vault.enc"), s0.SwarmID, vKey)
	must(t, err)
	_, wRemPub, ok, err := pVault.Identity(wRem.Name)
	check(t, err == nil && ok, "load w-rem identity: ok=%v err=%v", ok, err)
	coordID, coordPub, ok, err := pVault.Identity(swarm.RoleCoordinator)
	check(t, err == nil && ok, "missing parent coordinator identity")

	var grantMu sync.Mutex
	coordIdentities := map[string]*nex.Identity{wRemPub.ID(): &coordID}
	// DelegatePubID matches wRemPub.ID(); fetch wRemID for child coordinator identity.
	wRemID, _, _, _ := pVault.Identity(wRem.Name)
	coordIdentities[wRemPub.ID()] = &wRemID

	parentHandler, err := AttachInboundDaemonHandler(parentBridge, parentMgr, InboundDaemonOptions{DataDir: parentDataDir, DefaultGitDir: parentRepoDir, CompletionPollInterval: -1})
	must(t, err)
	childHandler, err := AttachInboundDaemonHandler(childBridge, childMgr, InboundDaemonOptions{
		DataDir: childDataDir, DefaultGitDir: childRepoDir, CompletionPollInterval: 50 * time.Millisecond,
		ChildCoordinatorIdentityFn: func(g swarm.DelegationGrant) *nex.Identity {
			grantMu.Lock()
			defer grantMu.Unlock()
			return coordIdentities[g.DelegatePubID]
		},
	})
	must(t, err)

	mustRegMember(t, parentBridge.Federation, s0.SwarmID, "rem-exec", swarm.RoleWorker, "child-host")
	waitUntil(t, 3*time.Second, "parent->child v2 circuit online", func() bool {
		info, okP := parentBridge.Federation.CircuitInfo(childNum)
		cInfo, okC := childBridge.Federation.CircuitInfo(parentNum)
		return okP && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV2 &&
			okC && cInfo.State == CircuitOnline && cInfo.ProtoVersion == ComlinkProtoV2 && cInfo.HelloVerified
	})

	// 3. Tampered & expired DelegationGrants must fail closed.
	const childSwarmID = "swm-remote-child-e2e"
	now := time.Now().UTC()
	parentMeta := InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}
	validGrant := makeSignedGrant(coordID, s0.SwarmID, s0.NexumGoalID, tClaimed.TaskID, childSwarmID, wRemPub.ID(), tClaimed.Generation, 8, []string{"rem/**"}, now.Add(time.Hour))
	tamperedGrant := validGrant
	tamperedGrant.RemoteMemberQuota = 999
	check(t, childHandler.HandleChildSwarmDispatch(ctx, parentMeta, s0.SwarmID, "t_rem", childSwarmID, marshalGrantPayload(tamperedGrant, &coordPub, "tampered"), nil, nil) != nil, "tampered grant must fail")
	expiredGrant := makeSignedGrant(coordID, s0.SwarmID, s0.NexumGoalID, tClaimed.TaskID, "swm-remote-expired", wRemPub.ID(), tClaimed.Generation, 8, []string{"rem/**"}, now.Add(-5*time.Minute))
	check(t, childHandler.HandleChildSwarmDispatch(ctx, parentMeta, s0.SwarmID, "t_rem", "swm-remote-expired", marshalGrantPayload(expiredGrant, &coordPub, "expired"), nil, nil) != nil, "expired grant must fail")

	// 4. Valid child swarm dispatch over E2EE v2 circuit with blackboard seed + git_bundle + replay check.
	dispatchPayload := RemoteChildDispatchPayload{
		Grant: &validGrant, GrantChain: []swarm.DelegationGrant{validGrant}, RootAuthorityPub: &coordPub,
		Title: "Remote E2E Child", GoalPurpose: "Execute remote sub-task and return verified proof archive",
		AutoSettle: true, AncestorWitnessIDs: []string{va.ConversationID, va.PublicID, vg.ConversationID, vg.PublicID}, RepoDir: childRepoDir,
	}
	validPayloadRaw, _ := json.Marshal(dispatchPayload)
	seedEntries, err := parentMgr.SnapshotBlackboardForRemoteChild(s0.SwarmID)
	check(t, err == nil && len(seedEntries) == 2, "SnapshotBlackboardForRemoteChild: len=%d err=%v", len(seedEntries), err)
	seedRaw, _ := json.Marshal(seedEntries)
	prepSync, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepoDir, SwarmID: childSwarmID, TaskName: "t_rem",
		Generation: int(tClaimed.Generation), Direction: CodeSyncDirectionIn, PeerTips: []string{baseSHA},
	})
	must(t, err)
	must(t, parentHandler.DispatchRemoteChildSwarm(ctx, childNum, s0.SwarmID, "t_rem", childSwarmID, dispatchPayload, prepSync))

	var childSnap *swarm.SwarmSnapshot
	waitUntil(t, 4*time.Second, "child swarm initialized and persisted on childMgr", func() bool {
		var okS bool
		childSnap, okS = childMgr.GetSwarm(childSwarmID)
		_, recOK := childBridge.Federation.GetRemoteChild(childSwarmID)
		return okS && childSnap != nil && recOK
	})
	check(t, childSnap.Recursion.MaxTreeMembers == 8, "expected RemoteMemberQuota=8, got %d", childSnap.Recursion.MaxTreeMembers)
	err = childHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}, s0.SwarmID, "t_rem", childSwarmID, validPayloadRaw, seedRaw, nil)
	check(t, err != nil && strings.Contains(err.Error(), "replay"), "expected replay rejection, got %v", err)

	fedDBPath := filepath.Join(childDataDir, FederationDBFilename)
	var fedSnap persistedFederationState
	waitUntil(t, 2*time.Second, "comlink_federation.db persists remote_children & seen_grant_nonces", func() bool {
		reader, openErr := newSQLFederationStore(fedDBPath, "")
		if openErr != nil {
			return false
		}
		defer func() { _ = reader.Close() }()
		snap, loadErr := reader.LoadAll()
		if loadErr != nil {
			return false
		}
		fedSnap = snap
		return len(snap.RemoteChildren) > 0 && len(snap.SeenGrantNonces) > 0
	})
	check(t, fedSnap.RemoteChildren[0].ChildSwarmID == childSwarmID, "expected persisted remote child %q, got %+v", childSwarmID, fedSnap.RemoteChildren)
	must(t, exec.Command("git", "-C", childRepoDir, "cat-file", "-e", prepSync.Spec.CommitSHA+"^{commit}").Run())

	// 5. Child blackboard seeded offline + promote_to_parent over v2 + v1 ErrRemoteParentUnsupported.
	childSeeded, err := childMgr.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: childSwarmID})
	check(t, err == nil && len(childSeeded) == 2, "expected 2 seeded entries, got %d (err=%v)", len(childSeeded), err)
	_, err = childMgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: childSwarmID, CallerConvID: childSnap.CoordinatorConvID, ID: "bb-child-finding",
		Kind: swarm.BlackboardKindFinding, Domain: "comlink", Title: "Remote child finding", Body: "Verified promoted finding from remote child", PromoteToParent: true,
	})
	must(t, err)
	waitUntil(t, 3*time.Second, "parent blackboard received promoted entry", func() bool {
		entries, qErr := parentMgr.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: s0.SwarmID, Kind: swarm.BlackboardKindFinding})
		return qErr == nil && len(entries) == 1 && entries[0].Title == "Remote child finding"
	})

	v1Num := testPeerNum("mother00", "1")
	v1Client, v1Events, v1Srv := startFakeHandset(t, parentNum, peerContacts("v1-peer", v1Num))
	mustReg(t, v1Client, 32)
	v1Bridge := startTestBridge(t, v1Client, v1Events, "", parentMgr, FederationOptions{SelfNumber: parentNum, HelloTimeout: 40 * time.Millisecond})
	_, v1Mgr := newDaemonMgr(t, "v1")
	v1Mgr.SetFederationDispatcher(v1Bridge.Federation)
	cidV1 := mustRegMember(t, v1Bridge.Federation, "sw-v1", "w-v1", swarm.RoleWorker, "v1-peer")
	v1Srv.emitEvent(Event{Type: "answer", Call: cidV1, From: v1Num})
	waitCircuitOnline(t, v1Bridge.Federation, v1Num, ComlinkProtoV1, false)
	check(t, errors.Is(v1Mgr.PromoteBlackboardToRemoteParent(ctx, v1Num, "sw-parent-v1", swarm.BlackboardEntry{ID: "bb-v1", Kind: swarm.BlackboardKindFinding, Title: "v1 test"}), swarm.ErrRemoteParentUnsupported), "expected ErrRemoteParentUnsupported on v1 peer")
	parentMgr.SetFederationDispatcher(parentBridge.Federation)

	// 6. HostCapacity.TokenUsage forwarding from host_heartbeat and work_report.
	pCtrlInfo, pCtrlOK := parentBridge.Federation.CircuitInfo(childNum)
	check(t, pCtrlOK && pCtrlInfo.CallID != "", "missing parent->child control callID")
	childEP.onSay(childNum, pCtrlInfo.CallID, mustMarshalOp(remoteOpMessage{
		NectereOp: OpHostHeartbeat, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SentAtUnixMs: time.Now().UnixMilli(),
		Capacity: &HostCapacity{MaxLocalWorkers: 64, FreeSlots: 60, TokenUsage: map[string]uint64{"google": 12345}},
	}))
	must(t, childBridge.Federation.sendV2RawOp(ctx, parentNum, remoteOpMessage{
		NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: s0.SwarmID, MemberName: "rem-exec",
		TaskName: "nonexistent_task_only_for_token_forward", Content: "done", Capacity: &HostCapacity{TokenUsage: map[string]uint64{"anthropic": 54321}},
	}, true))
	waitUntil(t, 2*time.Second, "parent TreeBudget records remote TokenUsage", func() bool {
		tree, tErr := parentMgr.BuildSwarmTreeSummary(s0.SwarmID)
		return tErr == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 12345+54321
	})

	// 7. Execute >60KB task on childMgr + reverse git_bundle + offline VerifySwarmTree.
	cCoord := childSnap.CoordinatorConvID
	cVer, err := childMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c-ver", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "child ver"})
	must(t, err)
	cW, err := childMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c-w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "child worker"})
	must(t, err)
	_, err = childMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c_task", Purpose: "produce remote artifact", OwnedPaths: []string{"rem/out.go"}, Witnesses: []string{cVer.Name}})
	must(t, err)
	_, err = childMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: childSwarmID, CallerConvID: cCoord, TaskName: "c_task", Assignee: cW.Name, Witness: cVer.Name})
	must(t, err)
	_, err = childMgr.ReportWork(swarm.ReportWorkRequest{SwarmID: childSwarmID, CallerConvID: cW.ConversationID, TaskName: "c_task", Content: strings.Repeat("remote-verified-deliverable-line\n", 2200), Summary: "done"})
	must(t, err)
	revRec, err := childMgr.WitnessReview(swarm.WitnessReviewRequest{SwarmID: childSwarmID, CallerConvID: cVer.ConversationID, TaskName: "c_task", Assessment: "verified"})
	must(t, err)
	if revRec.Status != swarm.TaskStatusAccepted {
		_, err = childMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: childSwarmID, CallerConvID: cCoord, TaskName: "c_task", Outcome: "accept", Reason: "ok"})
		must(t, err)
	}
	gitCommitFile(t, childRepoDir, "child_out.txt", "child-result-commit\n", "child work commit")
	childHeadSHA := runTestGit(t, childRepoDir, "rev-parse", "HEAD")

	must(t, childHandler.CompleteAndReturnRemoteChild(ctx, childSwarmID, swarm.SwarmStatusCompleted, &PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: childRepoDir, SwarmID: childSwarmID, TaskName: "t_rem",
		Generation: int(tClaimed.Generation), Direction: CodeSyncDirectionOut, PeerTips: []string{baseSHA}, MaxBundleBytes: DefaultMaxTransferMB << 20,
	}))
	waitUntil(t, 4*time.Second, "parent attached remote child rollup & archive", func() bool {
		snap, okS := parentMgr.GetSwarm(s0.SwarmID)
		if !okS || snap == nil || snap.Tasks["t_rem"] == nil {
			return false
		}
		_, hasRollup := snap.Tasks["t_rem"].Artifacts["child_rollup:"+childSwarmID]
		_, hasArch := snap.Tasks["t_rem"].Artifacts["remote_proof_archive:"+childSwarmID]
		return hasRollup && hasArch
	})
	must(t, exec.Command("git", "-C", parentRepoDir, "cat-file", "-e", childHeadSHA+"^{commit}").Run())

	childHandler.Close()
	childBridge.Close()
	childMgr.Close()

	_, err = parentMgr.ReportWork(swarm.ReportWorkRequest{SwarmID: s0.SwarmID, CallerConvID: wRem.ConversationID, TaskName: "t_rem", Content: "Remote child completed", Summary: "done"})
	must(t, err)
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		_, err = parentMgr.WitnessReview(swarm.WitnessReviewRequest{SwarmID: s0.SwarmID, CallerConvID: wConv, TaskName: "t_rem", Assessment: "verified"})
		must(t, err)
	}
	_, err = parentMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Outcome: "accept", Reason: "ok"})
	must(t, err)
	report, err := parentMgr.VerifySwarmTree(s0.SwarmID, false)
	check(t, err == nil && report.AllVerified && report.DelegationVerified && report.CrossTreeIndependent && len(report.Children) == 1 && report.Children[0].AllVerified, "offline VerifySwarmTree failed: %+v err=%v", report, err)

	// 8. child_swarm_prune + DaemonPublic binding + persistent nonce across reload.
	pruneDataDir, pruneMgr := newDaemonMgr(t, "prune")
	allowedPin := fmt.Sprintf("%s=%s", parentNum, parentDaemonPub.ID())
	pruneFed := newTestFedBridge(t, nil, pruneMgr, FederationOptions{DataDir: pruneDataDir, SelfNumber: childNum, AllowedParentsRaw: allowedPin})
	pruneHandler, err := NewInboundDaemonHandler(pruneMgr, pruneFed, InboundDaemonOptions{DataDir: pruneDataDir, CompletionPollInterval: -1})
	must(t, err)
	defer pruneHandler.Close()

	const autoChildID = "swm-remote-prune-001"
	autoGrant := makeSignedGrant(coordID, s0.SwarmID, s0.NexumGoalID, tClaimed.TaskID, autoChildID, pruneFed.DaemonPublic().ID(), tClaimed.Generation, 5, nil, now.Add(time.Hour))
	autoPayload := marshalGrantPayload(autoGrant, &coordPub, "Prune test")
	must(t, pruneHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}, s0.SwarmID, "t_rem", autoChildID, autoPayload, nil, nil))
	must(t, pruneHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}, s0.SwarmID, autoChildID, "parent_aborted"))
	pSnap, ok := pruneMgr.GetSwarm(autoChildID)
	check(t, ok && pSnap.Status == swarm.SwarmStatusPruned && pSnap.PruneReason == "parent_aborted", "expected pruned child, got %+v", pSnap)

	reloadedFed := newTestFedBridge(t, nil, pruneMgr, FederationOptions{DataDir: pruneDataDir, SelfNumber: childNum, AllowedParentsRaw: allowedPin})
	reloadedHandler, err := NewInboundDaemonHandler(pruneMgr, reloadedFed, InboundDaemonOptions{DataDir: pruneDataDir, CompletionPollInterval: -1})
	must(t, err)
	defer reloadedHandler.Close()
	err = reloadedHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}, s0.SwarmID, "t_rem", autoChildID, autoPayload, nil, nil)
	check(t, err != nil && strings.Contains(err.Error(), "replay"), "expected replay rejection after reload, got %v", err)

	sum := sha256.Sum256([]byte("test"))
	check(t, len(hex.EncodeToString(sum[:])) == 64, "sha256 sanity")
}

func TestInboundDaemonOwnershipFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	parentANum, parentBNum := testPeerNum("mother00", "a"), testPeerNum("mother00", "b")
	hostNum, childNum, otherPeerNum, v1Num := testPeerNum("mother00", "c"), testPeerNum("mother00", "d"), testPeerNum("mother00", "e"), testPeerNum("mother00", "1")
	parentAID, parentAPub := mustID(t)
	_, parentBPub := mustID(t)
	hostID, hostPub := mustID(t)
	childID, childPub := mustID(t)

	hostDir, hostMgr := newDaemonMgr(t, "own-host")
	childDir, childMgr := newDaemonMgr(t, "own-child")
	hostEP := startDuplexEndpoint(t, hostNum, peerContacts("child-v2", childNum))
	childEP := startDuplexEndpoint(t, childNum, peerContacts("host-v2", hostNum))
	wireDuplexEndpoints(hostEP, childEP)

	hostBridge := startTestBridge(t, hostEP.client, nil, "", hostMgr, FederationOptions{DataDir: hostDir, SelfNumber: hostNum, DaemonIdentity: &hostID, AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s", parentANum, parentAPub.ID(), parentBNum, parentBPub.ID())})
	_ = startTestBridge(t, childEP.client, nil, "", childMgr, FederationOptions{DataDir: childDir, SelfNumber: childNum, DaemonIdentity: &childID, AllowedParentsRaw: fmt.Sprintf("%s=%s", hostNum, hostPub.ID())})
	hostHandler, err := AttachInboundDaemonHandler(hostBridge, hostMgr, InboundDaemonOptions{DataDir: hostDir, CompletionPollInterval: -1})
	must(t, err)
	defer hostHandler.Close()

	const rootCoord = "conv-own-root"
	s0, err := hostMgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Ownership Root", GoalPurpose: "Verify fail-closed prune, promote, rollup, and outbound record registration", CoordinatorConvID: rootCoord, Budget: &swarm.TreeBudget{MaxTokens: 500_000}})
	must(t, err)
	ver, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-1", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v"})
	must(t, err)
	wLocal, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-local", Role: swarm.RoleWorker, Model: "flash-next", Brief: "local sprout worker"})
	must(t, err)
	wRaw, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-raw", Role: swarm.RoleWorker, Model: "flash-next", Brief: "raw remote worker"})
	must(t, err)
	for _, tn := range []string{"t_local", "t_raw"} {
		_, err = hostMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: tn, Purpose: tn, OwnedPaths: []string{tn + "/**"}, Witnesses: []string{ver.Name}})
		must(t, err)
	}
	_, err = hostMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_local", Assignee: wLocal.Name, Witnesses: []string{ver.Name}})
	must(t, err)
	tRawClaim, err := hostMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_raw", Assignee: wRaw.Name, Witnesses: []string{ver.Name}})
	must(t, err)

	localChild, err := hostMgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Local Nested Child", GoalPurpose: "Must never be pruned or spoofed by remote Comlink peers", CoordinatorConvID: wLocal.ConversationID, ParentSwarmID: s0.SwarmID, ParentTaskName: "t_local"})
	must(t, err)
	check(t, localChild.Lineage != nil && localChild.Lineage.DelegationGrant != nil && localChild.Lineage.RemoteParentPeer == "", "unexpected localChild lineage: %+v", localChild.Lineage)

	now := time.Now().UTC()
	metaParentA := InboundMessageContext{PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}
	metaParentB := InboundMessageContext{PeerNumber: parentBNum, PeerPubID: parentBPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}

	// 1-2. Local child prune + cross-parent prune + v1/v0 protocol checks.
	check(t, hostHandler.HandleChildSwarmPrune(ctx, metaParentA, s0.SwarmID, localChild.SwarmID, "spoofed_prune") != nil, "spoofed prune on local child must fail")
	snap, ok := hostMgr.GetSwarm(localChild.SwarmID)
	check(t, ok && snap.Status == swarm.SwarmStatusActive, "local child must stay active")

	const inboundParentSwarm, inboundChildID = "swm-remote-parent-a", "swm-inbound-owned-by-a"
	inGrant := makeSignedGrant(parentAID, inboundParentSwarm, s0.NexumGoalID, "task-a", inboundChildID, hostBridge.Federation.DaemonPublic().ID(), 1, 4, nil, now.Add(time.Hour))
	must(t, hostHandler.HandleChildSwarmDispatch(ctx, metaParentA, inboundParentSwarm, "task-a", inboundChildID, marshalGrantPayload(inGrant, &parentAPub, "owned by parentA"), nil, nil))
	check(t, hostHandler.HandleChildSwarmPrune(ctx, metaParentB, inboundParentSwarm, inboundChildID, "cross_parent_prune") != nil, "cross-parent prune must fail")
	snap, ok = hostMgr.GetSwarm(inboundChildID)
	check(t, ok && snap.Status == swarm.SwarmStatusActive, "inbound child must stay active")
	check(t, errors.Is(hostHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: ComlinkProtoV1, MsgID: newMsgID()}, inboundParentSwarm, inboundChildID, "v1"), swarm.ErrRemoteParentUnsupported), "v1 prune must return ErrRemoteParentUnsupported")
	check(t, hostHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: 0, MsgID: newMsgID()}, inboundParentSwarm, inboundChildID, "v0") != nil, "v0 prune must fail")

	// 3. Live v2 outbound DispatchRemoteChildSwarm + collision protection.
	mustRegMember(t, hostBridge.Federation, s0.SwarmID, "rem-w", swarm.RoleWorker, "child-v2")
	waitCircuitOnline(t, hostBridge.Federation, childNum, ComlinkProtoV2, false)

	const rawChildID = "swm-outbound-via-mgr"
	rawGrant := makeSignedGrant(hostID, s0.SwarmID, s0.NexumGoalID, tRawClaim.TaskID, rawChildID, childPub.ID(), 1, 4, nil, now.Add(time.Hour))
	must(t, hostMgr.DispatchRemoteChildSwarm(ctx, childNum, s0.SwarmID, "t_raw", rawChildID, rawGrant, nil))
	outRec, ok := hostBridge.Federation.GetRemoteChild(rawChildID)
	check(t, ok && outRec.Direction == "outbound" && outRec.ChildPeerNumber == childNum && outRec.ParentSwarmID == s0.SwarmID && outRec.ParentTaskName == "t_raw", "bad outbound record: %+v", outRec)

	collideGrant := makeSignedGrant(parentAID, inboundParentSwarm, s0.NexumGoalID, "task-collide", rawChildID, hostBridge.Federation.DaemonPublic().ID(), 1, 4, nil, now.Add(time.Hour))
	check(t, hostHandler.HandleChildSwarmDispatch(ctx, metaParentA, inboundParentSwarm, "task-collide", rawChildID, marshalGrantPayload(collideGrant, &parentAPub, "collide"), nil, nil) != nil, "colliding inbound dispatch must fail")
	_, err = hostBridge.Federation.recordOutboundChildForDispatch(otherPeerNum, s0.SwarmID, "t_raw", rawChildID, nil, nil)
	check(t, err != nil, "conflicting outbound peer must fail")
	checkRec, ok := hostBridge.Federation.GetRemoteChild(rawChildID)
	check(t, ok && checkRec.Direction == "outbound" && checkRec.ChildPeerNumber == childNum, "outbound record clobbered: %+v", checkRec)

	// 4. HandleBlackboardPromote fail-closed checks + protoVersion=0 wire drop.
	spoofLocalEntry, _ := json.Marshal(swarm.BlackboardEntry{ID: localChild.SwarmID + ":spoof", Author: "coord@" + localChild.SwarmID, Kind: swarm.BlackboardKindFinding, Title: "spoofed local", Body: "bad"})
	spoofWrongPeerEntry, _ := json.Marshal(swarm.BlackboardEntry{ID: rawChildID + ":spoof", Author: "coord@" + rawChildID, Kind: swarm.BlackboardKindFinding, Title: "spoofed peer", Body: "bad"})
	for _, tc := range []struct {
		meta  InboundMessageContext
		entry []byte
		isV1  bool
	}{
		{InboundMessageContext{PeerNumber: childNum, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}, spoofLocalEntry, false},
		{InboundMessageContext{PeerNumber: otherPeerNum, ProtoVersion: ComlinkProtoV2, ChildSwarmID: rawChildID, MsgID: newMsgID()}, spoofWrongPeerEntry, false},
		{InboundMessageContext{PeerNumber: childNum, ProtoVersion: ComlinkProtoV1, ChildSwarmID: rawChildID, MsgID: newMsgID()}, spoofWrongPeerEntry, true},
		{InboundMessageContext{PeerNumber: childNum, ProtoVersion: 0, ChildSwarmID: rawChildID, MsgID: newMsgID()}, spoofWrongPeerEntry, false},
	} {
		err := hostHandler.HandleBlackboardPromote(ctx, tc.meta, s0.SwarmID, tc.entry)
		check(t, err != nil && (!tc.isV1 || errors.Is(err, swarm.ErrRemoteParentUnsupported)), "HandleBlackboardPromote fail-closed failed: %v", err)
	}
	unnegPeer := testPeerNum("mother00", "9")
	hostBridge.Federation.mu.Lock()
	hostBridge.Federation.circuits[unnegPeer] = &hostCircuit{peerNumber: unnegPeer, protoVersion: 0}
	promoteCalled := false
	origHooks := hostBridge.Federation.hooks
	hostBridge.Federation.hooks.OnBlackboardPromote = func(context.Context, InboundMessageContext, string, json.RawMessage) error {
		promoteCalled = true
		return nil
	}
	hostBridge.Federation.mu.Unlock()
	hostBridge.Federation.handleBlackboardPromote(ctx, unnegPeer, "call-0", remoteOpMessage{NectereOp: OpBlackboardPromote, SwarmID: s0.SwarmID, ChildSwarmID: rawChildID, MsgID: newMsgID(), BlackboardEntryRaw: spoofWrongPeerEntry})
	hostBridge.Federation.mu.Lock()
	hostBridge.Federation.hooks = origHooks
	hostBridge.Federation.mu.Unlock()
	check(t, !promoteCalled, "protoVersion=0 blackboard_promote must be dropped")
	findings, qErr := hostMgr.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: s0.SwarmID, Kind: swarm.BlackboardKindFinding})
	check(t, qErr == nil && len(findings) == 0, "expected 0 spoofed findings, got %d", len(findings))

	// 5. HandleChildRollupReturn fail-closed checks.
	fakeArchive := []byte("not-empty-archive-bytes")
	for _, tc := range []struct {
		peer, task, child string
		proto             int
		isV1              bool
	}{
		{childNum, "t_local", localChild.SwarmID, ComlinkProtoV2, false},
		{otherPeerNum, "t_raw", rawChildID, ComlinkProtoV2, false},
		{childNum, "t_local", rawChildID, ComlinkProtoV2, false},
		{childNum, "t_raw", rawChildID, ComlinkProtoV1, true},
		{childNum, "t_raw", rawChildID, 0, false},
	} {
		err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{PeerNumber: tc.peer, ProtoVersion: tc.proto, MsgID: newMsgID()}, s0.SwarmID, tc.task, tc.child, json.RawMessage(`{}`), fakeArchive, nil)
		check(t, err != nil && (!tc.isV1 || errors.Is(err, swarm.ErrRemoteParentUnsupported)), "HandleChildRollupReturn fail-closed failed: %v", err)
	}
	snapS0, ok := hostMgr.GetSwarm(s0.SwarmID)
	check(t, ok && len(snapS0.Tasks["t_local"].Artifacts) == 0 && len(snapS0.Tasks["t_raw"].Artifacts) == 0, "expected zero spoofed artifacts")

	// 6. DispatchRemoteChildSwarm to v1 peer rolls back RemoteChildRecord and DelegatedChildSwarmID.
	v1Dir, v1Mgr := newDaemonMgr(t, "own-v1")
	v1Client, v1Events, v1Srv := startFakeHandset(t, hostNum, peerContacts("v1-peer", v1Num))
	mustReg(t, v1Client, 32)
	v1Bridge := startTestBridge(t, v1Client, v1Events, "", v1Mgr, FederationOptions{DataDir: v1Dir, SelfNumber: hostNum, HelloTimeout: 40 * time.Millisecond})
	v1Mgr.SetFederationDispatcher(v1Bridge.Federation)
	v1Swarm, err := v1Mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "V1 Parent", GoalPurpose: "verify v1 rollback", CoordinatorConvID: "conv-v1-coord"})
	must(t, err)
	v1Ver, err := v1Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "v1-ver", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v"})
	must(t, err)
	v1W, err := v1Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "v1-w", Role: swarm.RoleWorker, Model: "flash-next", Brief: "w"})
	must(t, err)
	_, err = v1Mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "t_v1", Purpose: "v1", Witnesses: []string{v1Ver.Name}})
	must(t, err)
	_, err = v1Mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", TaskName: "t_v1", Assignee: v1W.Name, Witnesses: []string{v1Ver.Name}})
	must(t, err)
	cidV1 := mustRegMember(t, v1Bridge.Federation, v1Swarm.SwarmID, "rem-v1", swarm.RoleWorker, "v1-peer")
	v1Srv.emitEvent(Event{Type: "answer", Call: cidV1, From: v1Num})
	waitCircuitOnline(t, v1Bridge.Federation, v1Num, ComlinkProtoV1, false)
	const v1ChildID = "swm-v1-rejected"
	check(t, errors.Is(v1Mgr.DispatchRemoteChildSwarm(ctx, v1Num, v1Swarm.SwarmID, "t_v1", v1ChildID, rawGrant, nil), swarm.ErrRemoteParentUnsupported), "expected ErrRemoteParentUnsupported")
	_, exists := v1Bridge.Federation.GetRemoteChild(v1ChildID)
	v1Cur, ok := v1Mgr.GetSwarm(v1Swarm.SwarmID)
	check(t, !exists && ok && v1Cur.Tasks["t_v1"].DelegatedChildSwarmID == "" && len(v1Cur.Tasks["t_v1"].ChildSwarmIDs) == 0, "expected v1 rollback, exists=%v task=%+v", exists, v1Cur.Tasks["t_v1"])

	// 7. AllowedRootAuthorityPubs pin rejects validly signed grant from unpinned root authority.
	pinnedDir, pinnedMgr := newDaemonMgr(t, "own-pin")
	pinnedFed := newTestFedBridge(t, nil, pinnedMgr, FederationOptions{DataDir: pinnedDir, SelfNumber: hostNum, AllowedParentsRaw: fmt.Sprintf("%s=%s", parentANum, parentAPub.ID())})
	pinnedHandler, err := NewInboundDaemonHandler(pinnedMgr, pinnedFed, InboundDaemonOptions{DataDir: pinnedDir, CompletionPollInterval: -1, AllowedRootAuthorityPubs: map[string]string{parentANum: parentBPub.ID()}})
	must(t, err)
	defer pinnedHandler.Close()
	pinGrant := makeSignedGrant(parentAID, "swm-pin-parent", s0.NexumGoalID, "task-pin", "swm-pin-child", pinnedFed.DaemonPublic().ID(), 1, 4, nil, now.Add(time.Hour))
	err = pinnedHandler.HandleChildSwarmDispatch(ctx, metaParentA, "swm-pin-parent", "task-pin", "swm-pin-child", marshalGrantPayload(pinGrant, &parentAPub, "wrong root pin"), nil, nil)
	check(t, err != nil && strings.Contains(err.Error(), "allowed root pin"), "expected allowed root pin mismatch, got %v", err)

	// 8. High-water monotonic TokenUsage["total"] forwarding does not double-count cumulative heartbeats.
	for _, total := range []uint64{50000, 50000, 40000, 50001} {
		hostHandler.HandleHostCapacity(ctx, childNum, HostCapacity{TokenUsage: map[string]uint64{"total": total}})
	}
	var gotUsed uint64
	waitUntil(t, 2*time.Second, "parent TreeBudget syncs high-water remote TokenUsage", func() bool {
		tree, tErr := hostMgr.BuildSwarmTreeSummary(s0.SwarmID)
		if tErr != nil || tree == nil || tree.Budget == nil || tree.Budget.UsedTokens == 0 {
			return false
		}
		gotUsed = tree.Budget.UsedTokens
		return true
	})
	check(t, gotUsed == 50001, "expected monotonic high-water UsedTokens=50001, got %d", gotUsed)
}

type blockingExecTestLS struct {
	*daemonTestMockLS
	mu            sync.Mutex
	workerStarted chan string
	reviewStarted chan string
	workerRelease chan struct{}
	reviewRelease chan struct{}
}

func (m *blockingExecTestLS) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	id, err := m.daemonTestMockLS.StartCascade(ctx, p)
	if err != nil {
		return "", err
	}
	if strings.Contains(p.AgentName, "verifier") {
		m.reviewStarted <- p.Title
		select {
		case <-m.reviewRelease:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	} else {
		m.workerStarted <- p.Title
		select {
		case <-m.workerRelease:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return id, nil
}

func TestInboundDaemon_VerifierFarmDedicatedSlotPartitioning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Setenv(swarm.EnvMaxLocalActive, "4")
	parentNum := testPeerNum("vfarm000", "p")
	childNum := testPeerNum("vfarm000", "c")
	parentID, parentPub := mustID(t)
	_ = parentID

	// 1. Default non-verifier_farm node leaves workerExecSem nil and reserves 0 slots.
	t.Setenv(EnvHostRoleHint, "worker")
	dirWorker, mgrWorker := newDaemonMgr(t, "vf-std")
	fedWorker := newTestFedBridge(t, nil, mgrWorker, FederationOptions{DataDir: dirWorker, SelfNumber: childNum})
	dhWorker, err := NewInboundDaemonHandler(mgrWorker, fedWorker, InboundDaemonOptions{DataDir: dirWorker, CompletionPollInterval: -1})
	must(t, err)
	defer dhWorker.Close()
	check(t, dhWorker.VerifierReservedSlots() == 0 && dhWorker.workerExecSem == nil && cap(dhWorker.execSem) == 4,
		"non-verifier_farm should not reserve verifier slots: reserved=%d cap=%d", dhWorker.VerifierReservedSlots(), cap(dhWorker.execSem))

	// 2. verifier_farm node with maxActive=4 partitions 2 dedicated verifier slots + 2 worker slots.
	t.Setenv(EnvHostRoleHint, "")
	ls := &blockingExecTestLS{
		daemonTestMockLS: newDaemonTestMockLS("vfarm"),
		workerStarted:    make(chan string, 8),
		reviewStarted:    make(chan string, 8),
		workerRelease:    make(chan struct{}),
		reviewRelease:    make(chan struct{}),
	}
	dir := t.TempDir()
	mgr, err := swarm.NewManager(ls, dir, dir, nil)
	must(t, err)
	t.Cleanup(mgr.Close)

	fed := newTestFedBridge(t, nil, mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        childNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
	})
	dh, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
		DataDir:                dir,
		LS:                     ls,
		RoleHint:               "verifier_farm",
		CompletionPollInterval: -1,
		WaitPollInterval:       5 * time.Millisecond,
	})
	must(t, err)
	defer dh.Close()

	check(t, dh.VerifierReservedSlots() == 2 && cap(dh.execSem) == 4 && cap(dh.workerExecSem) == 2,
		"verifier_farm maxActive=4 should reserve 2 verifier slots (workerCap=2), got reserved=%d execCap=%d workerCap=%d",
		dh.VerifierReservedSlots(), cap(dh.execSem), cap(dh.workerExecSem))
	check(t, dh.LocalCapacity().RoleHint == "verifier_farm", "LocalCapacity().RoleHint = %q", dh.LocalCapacity().RoleHint)

	seedAutoRoutingCircuit(fed, parentNum, strings.Repeat("f", 64), HostCapacity{UpdatedAt: time.Now().UTC()})
	fed.mu.Lock()
	fed.circuits[parentNum].peerPubID = parentPub.ID()
	fed.mu.Unlock()

	// Saturate worker capacity with 3 distinct workers; only 2 may enter execSem while the 3rd blocks on workerExecSem.
	for i := 1; i <= 3; i++ {
		must(t, dh.HandleTaskDispatch(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: fmt.Sprintf("m-w-%d", i)}, withTestDispatchGuide(remoteOpMessage{
			NectereOp:  OpTaskDispatch,
			SwarmID:    "swm-vf-part",
			MemberName: fmt.Sprintf("w-%d", i),
			TaskName:   fmt.Sprintf("t-w-%d", i),
			Generation: 1,
			ReadOnly:   true,
			Agent:      "nexum-worker",
		}, false)))
	}
	for i := 0; i < 2; i++ {
		_ = mustRecv(t, ls.workerStarted, 2*time.Second, fmt.Sprintf("worker %d started", i+1))
	}
	select {
	case extra := <-ls.workerStarted:
		t.Fatalf("3rd worker %q stole a reserved verifier slot while 2 workers were active", extra)
	case <-time.After(120 * time.Millisecond):
	}

	// Dispatch 2 verifiers while all worker slots are saturated and worker #3 is queued:
	// both verifiers must enter immediately via their 2 reserved execSem slots without starvation.
	for i := 1; i <= 2; i++ {
		must(t, dh.HandleReviewRequest(ctx, InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: fmt.Sprintf("m-v-%d", i)}, withTestDispatchGuide(remoteOpMessage{
			NectereOp:  OpReviewRequest,
			SwarmID:    "swm-vf-part",
			MemberName: fmt.Sprintf("v-%d", i),
			TaskName:   fmt.Sprintf("t-v-%d", i),
			Generation: 1,
			ReadOnly:   true,
			Agent:      "nexum-verifier",
		}, true)))
	}
	for i := 0; i < 2; i++ {
		_ = mustRecv(t, ls.reviewStarted, 2*time.Second, fmt.Sprintf("verifier %d started without starvation", i+1))
	}

	// Cancel a queued worker waiting behind workerExecSem; must not leak any slot.
	cancelCtx, cancelWait := context.WithCancel(ctx)
	cancelWait()
	if rel, ok := dh.acquireExecSlot(cancelCtx, false); ok {
		rel()
		t.Fatal("pre-canceled worker acquireExecSlot should return ok=false")
	}

	// Release all blocked workers and verifiers; wait until execSem and workerExecSem drain completely.
	close(ls.reviewRelease)
	close(ls.workerRelease)
	_ = mustRecv(t, ls.workerStarted, 2*time.Second, "queued 3rd worker runs after earlier workers release")
	waitUntil(t, 3*time.Second, "all execSem and workerExecSem slots drained", func() bool {
		return len(dh.execSem) == 0 && len(dh.workerExecSem) == 0
	})

	// 3. Interruption safety: when verifiers burst-fill all 4 execSem slots, a worker acquires
	// workerExecSem then blocks on execSem; canceling it MUST roll back workerExecSem cleanly.
	var verReleases []func()
	for i := 0; i < 4; i++ {
		rel, ok := dh.acquireExecSlot(ctx, true)
		check(t, ok, "verifier burst acquire %d failed", i)
		verReleases = append(verReleases, rel)
	}
	check(t, len(dh.execSem) == 4 && len(dh.workerExecSem) == 0,
		"expected 4 verifiers occupying execSem with 0 workerExecSem, got exec=%d worker=%d", len(dh.execSem), len(dh.workerExecSem))

	wCtx, wCancel := context.WithCancel(ctx)
	doneCh := make(chan bool, 1)
	go func() {
		rel, ok := dh.acquireExecSlot(wCtx, false)
		if ok {
			rel()
		}
		doneCh <- ok
	}()
	waitUntil(t, 2*time.Second, "worker holds workerExecSem while blocked on execSem", func() bool {
		return len(dh.workerExecSem) == 1
	})
	wCancel()
	check(t, !mustRecv(t, doneCh, 2*time.Second, "canceled worker returned"), "canceled worker must fail acquireExecSlot")
	check(t, len(dh.workerExecSem) == 0 && len(dh.execSem) == 4,
		"worker cancellation mid-acquire must roll back workerExecSem (got worker=%d exec=%d)", len(dh.workerExecSem), len(dh.execSem))
	for _, rel := range verReleases {
		rel()
	}
	check(t, len(dh.execSem) == 0 && len(dh.workerExecSem) == 0,
		"expected all slots released, got exec=%d worker=%d", len(dh.execSem), len(dh.workerExecSem))
}
