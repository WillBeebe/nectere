package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

type meshHostPair struct {
	mgrA, mgrB       *swarm.Manager
	epA, epB         *duplexBridgeEndpoint
	bridgeA, bridgeB *Bridge
	handlerA         *InboundDaemonHandler
	handlerB         *InboundDaemonHandler
}

func startMeshHostPair(t *testing.T, ctx context.Context, prefixA, prefixB, lsA, lsB, labelA, labelB string, extraB InboundDaemonOptions) (pair *meshHostPair, peerA, peerB string, idA, idB nex.Identity, pubA, pubB nex.Public) {
	t.Helper()
	idA, pubA = mustID(t)
	idB, pubB = mustID(t)
	peerA, peerB = testPeerNum(prefixA, "a"), testPeerNum(prefixB, "b")
	mgrA, mgrB := newTestSwarmMgr(t, newDaemonTestMockLS(lsA)), newTestSwarmMgr(t, newDaemonTestMockLS(lsB))
	epA, epB := startDuplexPair(t, peerA, peerB, labelA, labelB)

	startHost := func(mgr *swarm.Manager, ep *duplexBridgeEndpoint, self, peer, peerPubID, label string, id *nex.Identity, opt InboundDaemonOptions) (*Bridge, *InboundDaemonHandler) {
		dir := t.TempDir()
		br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{DataDir: dir, SelfNumber: self, DaemonIdentity: id, WorkspacePeersRaw: peer + "=" + peerPubID, HostLabel: label, RedialBaseDelay: 15 * time.Millisecond, RedialMaxDelay: 50 * time.Millisecond})
		opt.DataDir, opt.CompletionPollInterval = dir, -1
		h, err := AttachInboundDaemonHandler(br, mgr, opt)
		must(t, err)
		return br, h
	}
	brA, hA := startHost(mgrA, epA, peerA, peerB, pubB.ID(), labelA, &idA, InboundDaemonOptions{})
	brB, hB := startHost(mgrB, epB, peerB, peerA, pubA.ID(), labelB, &idB, extraB)
	return &meshHostPair{mgrA, mgrB, epA, epB, brA, brB, hA, hB}, peerA, peerB, idA, idB, pubA, pubB
}

func hookGlareRingSync(t *testing.T, pair *meshHostPair, peerA, peerB string) {
	t.Helper()
	var mu sync.Mutex
	var released bool
	var pending [2]func()
	for idx, ep := range []*duplexBridgeEndpoint{pair.epA, pair.epB} {
		ep.mu.Lock()
		orig := ep.onRing
		ep.onRing = func(fromPeer, toPeer, callID string) {
			mu.Lock()
			if released || pending[idx] != nil {
				mu.Unlock()
				orig(fromPeer, toPeer, callID)
				return
			}
			pending[idx] = func() { orig(fromPeer, toPeer, callID) }
			both := pending[0] != nil && pending[1] != nil
			mu.Unlock()
			if !both {
				return
			}
			go func() {
				waitCondition(t, 3*time.Second, "both dialing", func() bool {
					sa, okA := pair.bridgeA.Federation.CircuitInfo(peerB)
					sb, okB := pair.bridgeB.Federation.CircuitInfo(peerA)
					return okA && okB && sa.State == CircuitDialing && sb.State == CircuitDialing && sa.CallID != "" && sb.CallID != ""
				})
				mu.Lock()
				released = true
				r0, r1 := pending[0], pending[1]
				pending = [2]func(){}
				mu.Unlock()
				r0()
				r1()
			}()
		}
		ep.mu.Unlock()
	}
}

func TestWorkspaceMeshSymmetricExchangeAndPrivilegeBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, repoA, repoB, repoUnrelated := setupClonedTestRepos(t, "origin", true, 0)
	var unexpectedParentOp atomic.Int32
	pair, peerA, peerB, _, _, pubA, _ := startMeshHostPair(t, ctx, "aaaa0001", "bbbb0002", "hostA", "hostB", "host-a", "host-b", InboundDaemonOptions{
		OnInboundTaskDispatch: func(_ context.Context, _ InboundMessageContext, _ remoteOpMessage) error {
			unexpectedParentOp.Add(1)
			return nil
		},
	})

	swA, workerA := initClaimTask(t, ctx, pair.mgrA, "Host A Refactor", "Refactor pkg/a.go", "conv-a-coord", repoA, "worker-a", "t_a1", "pkg/a.go")
	swUnrel, err := pair.mgrA.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Host A Unrelated", GoalPurpose: "Secret", CoordinatorConvID: "conv-a-unrel", WorkspaceURIs: []string{repoUnrelated}})
	must(t, err)
	swB, _ := initClaimTask(t, ctx, pair.mgrB, "Host B Feature", "Build pkg/b.go", "conv-b-coord", repoB, "worker-b", "t_b1", "pkg/b.go")

	hookGlareRingSync(t, pair, peerA, peerB)
	pair.bridgeA.Federation.TriggerRedialAll()
	pair.bridgeB.Federation.TriggerRedialAll()

	waitCondition(t, 5*time.Second, "both circuits online v2", func() bool {
		sa, okA := pair.bridgeA.Federation.CircuitInfo(peerB)
		sb, okB := pair.bridgeB.Federation.CircuitInfo(peerA)
		return okA && okB && sa.State == CircuitOnline && sa.ProtoVersion == ComlinkProtoV2 && sa.HelloVerified &&
			sb.State == CircuitOnline && sb.ProtoVersion == ComlinkProtoV2 && sb.HelloVerified && sa.CallID == sb.CallID
	})
	snapA, _ := pair.bridgeA.Federation.CircuitInfo(peerB)
	snapB, _ := pair.bridgeB.Federation.CircuitInfo(peerA)
	check(t, !snapA.Inbound && snapB.Inbound, "glare tie-break failed: %v / %v", snapA.Inbound, snapB.Inbound)

	waitRemote := func(mgr *swarm.Manager, ws, sessionID, hostLabel, wantPath string) {
		waitCondition(t, 5*time.Second, ws+" sees "+sessionID+" "+wantPath, func() bool {
			rep, err := mgr.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: ws})
			return err == nil && slices.ContainsFunc(rep.Remotes, func(rs swarm.RemoteWorkspaceSession) bool {
				return rs.SessionID == sessionID && (hostLabel == "" || rs.HostLabel == hostLabel) && slices.Contains(rs.WritePaths, wantPath)
			})
		})
	}
	waitRemote(pair.mgrB, repoB, swA.SwarmID, "host-a", "pkg/a.go")
	repB, err := pair.mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
	must(t, err)
	check(t, !slices.ContainsFunc(repB.Remotes, func(rs swarm.RemoteWorkspaceSession) bool {
		return rs.SessionID == swUnrel.SwarmID || strings.Contains(rs.Title, repoA) || strings.Contains(rs.Goal, repoA)
	}), "isolation leak into repoB")
	waitRemote(pair.mgrA, repoA, swB.SwarmID, "host-b", "pkg/b.go")

	_, err = pair.mgrA.CreateTask(swarm.CreateTaskRequest{SwarmID: swA.SwarmID, CallerConvID: "conv-a-coord", Name: "t_a2", Purpose: "Edit pkg/a2.go", AcceptanceCriteria: "tests pass", OwnedPaths: []string{"pkg/a2.go"}})
	must(t, err)
	// Exercise a live write-set expansion while worker-a still owns t_a1.
	_, err = pair.mgrA.ClaimTask(swarm.ClaimTaskRequest{SwarmID: swA.SwarmID, CallerConvID: workerA.ConversationID, TaskName: "t_a2", AllowMultiLease: true})
	must(t, err)
	waitRemote(pair.mgrB, repoB, swA.SwarmID, "", "pkg/a2.go")

	headA, headBBefore := runTestGit(t, repoA, "rev-parse", "HEAD"), runTestGit(t, repoB, "rev-parse", "HEAD")
	_, err = pair.mgrA.WorkspaceMessage(swarm.WorkspaceMessageRequest{WSKey: repoA, CallerConvID: "conv-a-coord", SwarmID: swA.SwarmID, To: "peer:" + peerB[:12] + ":" + swB.SwarmID, Intent: "handoff", Paths: []string{"pkg/a.go"}, Text: "API refactor ready for cross-host pickup", Branch: "main", CommitSHA: headA})
	must(t, err)
	waitCondition(t, 5*time.Second, "Host B receives signed handoff message", func() bool {
		res, err := pair.mgrB.WorkspaceRead(swarm.WorkspaceReadRequest{WSKey: repoB})
		return err == nil && slices.ContainsFunc(res.Events, func(ev swarm.WorkspaceEvent) bool {
			return ev.Intent == "handoff" && strings.Contains(ev.Body, "API refactor ready") && strings.Contains(ev.Body, headA) && strings.Contains(ev.Body, "opt-in") && ev.OriginPubID == pubA.ID()
		})
	})
	check(t, runTestGit(t, repoB, "rev-parse", "HEAD") == headBBefore, "handoff mutated Host B HEAD")

	_, err = pair.mgrA.WorkspaceNote(swarm.WorkspaceNoteRequest{WSKey: repoA, CallerConvID: "conv-a-coord", SwarmID: swA.SwarmID, Kind: "contract", Title: "Cross-Host Schema v2", Body: "Use sha256 root-commit repo_fingerprint", Paths: []string{"pkg/a.go"}})
	must(t, err)
	waitCondition(t, 5*time.Second, "Host B receives signed blackboard note", func() bool {
		rep, err := pair.mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		return err == nil && slices.ContainsFunc(rep.Notes, func(n swarm.WorkspaceEvent) bool {
			return n.Title == "Cross-Host Schema v2" && n.OriginPubID == pubA.ID()
		})
	})

	check(t, !pair.bridgeB.Federation.IsAllowedParent(peerA, pubA.ID()) && pair.bridgeB.Federation.IsWorkspacePeer(peerA, pubA.ID()), "privilege boundary mismatch")
	metaA := InboundMessageContext{PeerNumber: peerA, PeerPub: &pubA, PeerPubID: pubA.ID(), CallID: snapA.CallID, ProtoVersion: ComlinkProtoV2, MsgID: "priv-test-1"}
	check(t, errors.Is(pair.handlerB.HandleTaskDispatch(ctx, metaA, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-rogue", TaskName: "t_rogue"}), ErrPeerNotAllowed), "HandleTaskDispatch")
	check(t, errors.Is(pair.handlerB.HandleChildSwarmDispatch(ctx, metaA, "sw-rogue", "t_rogue", "sw-child-rogue", json.RawMessage(`{}`), nil, nil), ErrPeerNotAllowed), "HandleChildSwarmDispatch")
	for _, op := range []remoteOpMessage{
		{NectereOp: OpTaskDispatch, MsgID: newMsgID(), SwarmID: "sw-rogue-wire", TaskName: "t_wire"},
		{NectereOp: OpChildSwarmDispatch, MsgID: newMsgID(), SwarmID: "sw-rogue-wire", ParentTaskName: "t_wire", ChildSwarmID: "sw-child-wire", DelegationGrantRaw: json.RawMessage(`{}`)},
	} {
		must(t, pair.bridgeA.Federation.SendRawOp(ctx, peerB, op))
	}
	time.Sleep(150 * time.Millisecond)
	_, exists := pair.mgrB.GetSwarm("sw-child-wire")
	check(t, unexpectedParentOp.Load() == 0 && !exists, "SECURITY FAILURE: wire parent op executed (%d, child=%v)", unexpectedParentOp.Load(), exists)
}

func TestWorkspaceMeshSecurityFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	selfID, _ := mustID(t)
	peerID, peerPub := mustID(t)
	wrongID, wrongPub := mustID(t)
	selfNum, peerNum, peerAlt, parentOnly := testPeerNum("self0001", "s"), testPeerNum("peer0002", "p"), testPeerNum("peer0003", "q"), testPeerNum("prnt0004", "r")

	var msgCount, bbCount atomic.Int32
	mkFed := func(opts FederationOptions) (*FederationBridge, *fakeHandsetServer) {
		cl, _, srv := startFakeHandset(t, selfNum, nil)
		opts.SelfNumber, opts.DaemonIdentity = selfNum, &selfID
		return newTestFedBridge(t, cl, nil, opts), srv
	}
	fedConf, _ := mkFed(FederationOptions{AllowedParentsRaw: peerNum + "=" + peerPub.ID(), WorkspacePeersRaw: peerNum + "=" + wrongPub.ID()})
	check(t, !fedConf.IsAllowedParent(peerNum, peerPub.ID()) && !fedConf.IsWorkspacePeer(peerNum, wrongPub.ID()), "conflicting pin must be stripped")
	must(t, fedConf.SetAllowedParents(peerNum+"="+peerPub.ID()))
	check(t, errors.Is(fedConf.SetWorkspacePeers(peerNum+"="+wrongPub.ID()), ErrPeerKeyPinMismatch), "expected ErrPeerKeyPinMismatch")

	fedPin, srvPin := mkFed(FederationOptions{WorkspacePeersRaw: peerNum + "=" + peerPub.ID()})
	ringCall := fmt.Sprintf("%064x", 901)
	fedPin.HandleEvent(ctx, Event{Type: "ring", Call: ringCall, From: peerNum})
	fedPin.HandleEvent(ctx, Event{Type: "say", Call: ringCall, From: peerNum, Text: buildPeerSignedHello(t, wrongID, peerNum, selfNum, generateRandomHex(32), "", nil)})
	check(t, mustRecv(t, srvPin.hangupCh, 2*time.Second, "wrong key hangup") == ringCall, "wrong key hangup")
	_, ok := fedPin.CircuitInfo(peerNum)
	check(t, !ok, "mismatched key circuit should be removed")

	fedV1, srvV1 := mkFed(FederationOptions{WorkspacePeersRaw: peerNum, HelloTimeout: 40 * time.Millisecond})
	v1Call := fmt.Sprintf("%064x", 902)
	fedV1.HandleEvent(ctx, Event{Type: "ring", Call: v1Call, From: peerNum})
	check(t, mustRecv(t, srvV1.hangupCh, 2*time.Second, "v1 fallback hangup") == v1Call, "v1 hangup")

	fedSec, _ := mkFed(FederationOptions{
		AllowedParentsRaw: parentOnly, WorkspacePeersRaw: peerNum + "=" + peerPub.ID() + "," + peerAlt,
		Hooks: FederationHooks{
			OnWorkspaceMessage: func(_ context.Context, _ InboundMessageContext, _ swarm.WorkspaceEvent) error {
				msgCount.Add(1)
				return nil
			},
			OnWorkspaceBlackboard: func(_ context.Context, _ InboundMessageContext, _ swarm.WorkspaceEvent) error {
				bbCount.Add(1)
				return nil
			},
		},
	})
	callV2, callV1 := fmt.Sprintf("%064x", 903), fmt.Sprintf("%064x", 904)
	seedCircuit(fedSec, peerNum, callV2, ComlinkProtoV2, true, HostCapacity{})
	fedSec.mu.Lock()
	fedSec.circuits[peerNum].peerPub, fedSec.circuits[peerNum].peerPubID = &peerPub, peerPub.ID()
	fedSec.mu.Unlock()
	seedCircuit(fedSec, peerAlt, callV1, ComlinkProtoV1, false, HostCapacity{})

	makeSigned := func(signer nex.Identity, originPubID, originMsgID, kind, body string) json.RawMessage {
		ev := swarm.WorkspaceEvent{OriginMsgID: originMsgID, OriginPubID: originPubID, RepoFingerprint: "fp-test-1", Kind: kind, FromSession: "swm-peer", Body: body, Timestamp: time.Now().UTC()}
		ev.OriginSig = nex.Sign(signer, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(ev))
		b, _ := json.Marshal(ev)
		return b
	}

	tampered := json.RawMessage(strings.ReplaceAll(string(makeSigned(peerID, peerPub.ID(), "orig-forged-1", swarm.WorkspaceEventMessage, "legit body")), "legit body", "TAMPERED body"))
	handleSayJSON(fedSec, callV2, peerNum, remoteOpMessage{NectereOp: OpWorkspaceMessage, ProtoVersion: ComlinkProtoV2, MsgID: "msg-forged-1", WorkspaceEventRaw: tampered})
	handleSayJSON(fedSec, callV2, peerNum, remoteOpMessage{NectereOp: OpWorkspaceBlackboard, ProtoVersion: ComlinkProtoV2, MsgID: "msg-wrong-key", WorkspaceEventRaw: makeSigned(wrongID, peerPub.ID(), "orig-wrong-key", swarm.WorkspaceEventNote, "spoofed")})
	check(t, msgCount.Load() == 0 && bbCount.Load() == 0, "forged/wrong-signer accepted: %d/%d", msgCount.Load(), bbCount.Load())

	validRaw := makeSigned(peerID, peerPub.ID(), "orig-valid-1", swarm.WorkspaceEventMessage, "authentic message")
	sameIDRaw := makeSigned(peerID, peerPub.ID(), "msg-same-origin-1", swarm.WorkspaceEventMessage, "same-id message")
	for _, m := range []struct {
		call, peer, mid string
		proto           int
		raw             json.RawMessage
	}{
		{callV2, peerNum, "msg-dup-1", ComlinkProtoV2, validRaw}, {callV2, peerNum, "msg-dup-1", ComlinkProtoV2, validRaw}, {callV2, peerNum, "msg-dup-2-rewrapped", ComlinkProtoV2, validRaw},
		{callV2, peerNum, "msg-same-origin-1", ComlinkProtoV2, sameIDRaw}, {callV2, peerNum, "msg-same-origin-2-rewrapped", ComlinkProtoV2, sameIDRaw},
		{callV1, peerAlt, "msg-v1-1", ComlinkProtoV1, validRaw},
	} {
		handleSayJSON(fedSec, m.call, m.peer, remoteOpMessage{NectereOp: OpWorkspaceMessage, ProtoVersion: m.proto, MsgID: m.mid, WorkspaceEventRaw: m.raw})
	}
	fedSec.handleInboundWorkspaceOp(ctx, peerNum, callV2, MaxEventTextBytes+1, remoteOpMessage{NectereOp: OpWorkspaceMessage, ProtoVersion: ComlinkProtoV2, MsgID: "msg-oversized-1", WorkspaceEventRaw: validRaw})
	check(t, msgCount.Load() == 2, "unexpected delivery count=%d", msgCount.Load())

	for _, stc := range []struct {
		target string
		want   error
		sub    string
	}{{peerAlt[:12], ErrRemoteParentUnsupported, ""}, {parentOnly[:12], ErrWorkspacePeerNotAllowed, ""}, {"peer000", nil, "ambiguous"}} {
		err := fedSec.SendWorkspaceMessage(ctx, stc.target, swarm.WorkspaceEvent{RepoFingerprint: "fp-test-1", Kind: swarm.WorkspaceEventMessage, Body: "x"})
		check(t, (stc.want == nil && err != nil && strings.Contains(err.Error(), stc.sub)) || (stc.want != nil && errors.Is(err, stc.want)), "SendWorkspaceMessage(%q) = %v", stc.target, err)
	}
}

func TestWorkspaceMeshReconnectReannounceAndOversizedFit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, tc := range []struct {
		op   string
		want bool
	}{{"workspace_announce", true}, {"workspace_lease_delta", true}, {"workspace_message", false}, {"workspace_blackboard", false}} {
		check(t, isTelemetryEvent(Event{Type: "say", Text: fmt.Sprintf(`{"nectere_op":%q,"nectere_proto":2}`, tc.op)}) == tc.want, "isTelemetryEvent(%s)", tc.op)
	}

	huge := swarm.RemoteWorkspaceAnnounce{HostLabel: "huge-host", RepoFingerprint: "fp-huge", Branch: "main", Timestamp: time.Now().UTC()}
	for i := range 60 {
		paths := make([]string, 80)
		for j := range 80 {
			paths[j] = fmt.Sprintf("internal/module_%02d/subdir_%02d/file_long_name_%03d.go", i, j, j)
		}
		huge.Sessions = append(huge.Sessions, swarm.RemoteWorkspaceSession{SessionID: fmt.Sprintf("swm-huge-%03d", i), Kind: "swarm", Title: fmt.Sprintf("Swarm %d", i), Goal: strings.Repeat("goal-detail-", 20), WritePaths: paths})
	}
	fittedRaw, err := fitWorkspaceAnnounceFrame(huge, FrameChunkTriggerBytes)
	var opCheck remoteOpMessage
	var annCheck swarm.RemoteWorkspaceAnnounce
	check(t, err == nil && len(fittedRaw) <= FrameChunkTriggerBytes && json.Unmarshal(fittedRaw, &opCheck) == nil && json.Unmarshal(opCheck.WorkspaceAnnounceRaw, &annCheck) == nil && annCheck.Truncated, "fitWorkspaceAnnounceFrame: len=%d err=%v truncated=%v", len(fittedRaw), err, annCheck.Truncated)

	_, repoA, repoB, _ := setupClonedTestRepos(t, "origin", true, 0)
	pair, peerA, peerB, _, _, _, _ := startMeshHostPair(t, ctx, "reca0001", "recb0002", "recA", "recB", "rec-a", "rec-b", InboundDaemonOptions{})
	swA, err := pair.mgrA.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Reconnect Swarm A", GoalPurpose: "Verify reconnect", CoordinatorConvID: "conv-rec-a", WorkspaceURIs: []string{repoA}})
	must(t, err)
	_, err = pair.mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Reconnect Swarm B", GoalPurpose: "Observe A", CoordinatorConvID: "conv-rec-b", WorkspaceURIs: []string{repoB}})
	must(t, err)

	pair.bridgeA.Federation.TriggerRedialAll()
	hasSwA := func() bool {
		rep, err := pair.mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		return err == nil && slices.ContainsFunc(rep.Remotes, func(rs swarm.RemoteWorkspaceSession) bool { return rs.SessionID == swA.SwarmID })
	}
	waitCondition(t, 5*time.Second, "initial announce arrives on B", hasSwA)

	snapBefore, _ := pair.bridgeA.Federation.CircuitInfo(peerB)
	oldCall := snapBefore.CallID
	pair.epA.emit(Event{Type: "hangup", Call: oldCall, From: peerB})
	pair.epB.emit(Event{Type: "hangup", Call: oldCall, From: peerA})
	waitCondition(t, 5*time.Second, "new call online + re-announce", func() bool {
		sa, okA := pair.bridgeA.Federation.CircuitInfo(peerB)
		sb, okB := pair.bridgeB.Federation.CircuitInfo(peerA)
		return okA && okB && sa.CallID != "" && sa.CallID != oldCall && sa.State == CircuitOnline && sb.State == CircuitOnline && hasSwA()
	})

	fpA, err := ComputeRepoFingerprint(ctx, repoA)
	must(t, err)
	var fullSyncRequested atomic.Bool
	pair.bridgeA.Federation.mu.Lock()
	origHook := pair.bridgeA.Federation.hooks.OnWorkspacePeerOnline
	pair.bridgeA.Federation.hooks.OnWorkspacePeerOnline = func(hCtx context.Context, pNum, pPub string) {
		fullSyncRequested.Store(true)
		if origHook != nil {
			origHook(hCtx, pNum, pPub)
		}
	}
	pair.bridgeA.Federation.mu.Unlock()
	must(t, pair.bridgeA.Federation.BroadcastWorkspaceLeaseDelta(ctx, swarm.RemoteWorkspaceLeaseDelta{HostLabel: "rec-a", RepoFingerprint: fpA, SessionID: swA.SwarmID, Kind: "swarm", LeaseSeq: 99, WritePaths: []string{"pkg/a.go"}, Timestamp: time.Now().UTC()}))
	waitCondition(t, 5*time.Second, "Host A receives RequestFullSync after LeaseSeq gap", fullSyncRequested.Load)
}

func TestPrepareCodeSyncScopedPaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, repoA, repoB, _ := setupClonedTestRepos(t, "origin", true, 0)
	_, _, _, _, wtFP, err := worktree.RepoIdentity(ctx, repoA)
	must(t, err)
	csFP, err := ComputeRepoFingerprint(ctx, repoA)
	check(t, err == nil && csFP == wtFP, "ComputeRepoFingerprint %s != %s (err=%v)", csFP, wtFP, err)

	for _, name := range []string{"peer/modified.txt", "clean_dir/keep.txt"} {
		p := filepath.Join(repoA, name)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		must(t, os.WriteFile(p, []byte("v1\n"), 0o644))
		runTestGit(t, repoA, "add", name)
	}
	_ = os.MkdirAll(filepath.Join(repoA, "mine"), 0o755)
	runTestGit(t, repoA, "commit", "-m", "add base peer and clean files")
	runTestGit(t, repoA, "push", "origin", "HEAD:refs/heads/main")
	runTestGit(t, repoB, "pull", "--ff-only", "origin", "main")
	_, tipsB, err := RepoTips(ctx, repoB, 16)
	must(t, err)
	origHead := runTestGit(t, repoA, "rev-parse", "HEAD")

	for _, f := range []struct{ p, c string }{
		{"peer/staged.txt", "peer staged\n"}, {"peer/modified.txt", "peer unstaged edit\n"},
		{"peer/untracked.txt", "peer untracked\n"}, {"mine/work.go", "package mine\n// scoped snapshot\n"},
	} {
		must(t, os.WriteFile(filepath.Join(repoA, f.p), []byte(f.c), 0o644))
	}
	runTestGit(t, repoA, "add", "peer/staged.txt")

	req := PrepareCodeSyncRequest{Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-scoped", Generation: 1, PeerTips: tipsB, ScopedPaths: []string{"../escape"}}
	_, err = PrepareCodeSync(ctx, req)
	check(t, errors.Is(err, ErrInvalidGitSpec), "expected ErrInvalidGitSpec, got %v", err)
	req.TaskName, req.ScopedPaths = "t_clean", []string{"clean_dir/"}
	cleanRes, err := PrepareCodeSync(ctx, req)
	check(t, err == nil && cleanRes.Spec.CommitSHA == origHead && len(cleanRes.BundleBytes) == 0 && cleanRes.Spec.TransferID == "", "clean ScopedPaths: %+v err=%v", cleanRes.Spec, err)
	req.TaskName, req.ScopedPaths = "t_mine", []string{"mine/"}
	_, err = PrepareCodeSync(ctx, req)
	check(t, errors.Is(err, ErrDirtyWorktree) && strings.Contains(err.Error(), "mine/work.go") && !strings.Contains(err.Error(), "peer/"), "scoped ErrDirtyWorktree: %v", err)

	getCalls := recordGitArgCalls(t)
	req.AutoCheckpoint = true
	scopedRes, err := PrepareCodeSync(ctx, req)
	check(t, err == nil && scopedRes.Spec.CommitSHA != origHead && len(scopedRes.BundleBytes) > 0, "scoped AutoCheckpoint: err=%v", err)
	check(t, runTestGit(t, repoA, "rev-parse", "HEAD") == origHead && runTestGit(t, repoA, "diff", "--cached", "--name-only") == "peer/staged.txt", "HEAD or .git/index mutated")
	for _, wf := range []struct{ p, want string }{{"peer/modified.txt", "peer unstaged edit\n"}, {"peer/untracked.txt", "peer untracked\n"}} {
		raw, _ := os.ReadFile(filepath.Join(repoA, wf.p))
		check(t, string(raw) == wf.want, "%s altered: %q", wf.p, string(raw))
	}

	must(t, ApplyCodeSync(ctx, ApplyCodeSyncRequest{RepoDir: repoB, SwarmID: "swm-scoped", TaskName: "t_mine", Generation: 1, Spec: scopedRes.Spec, BundleBytes: scopedRes.BundleBytes, TargetBranch: "nectere-scoped-in"}))
	rawMine, err := os.ReadFile(filepath.Join(repoB, "mine", "work.go"))
	rawPeer, errPeer := os.ReadFile(filepath.Join(repoB, "peer", "modified.txt"))
	check(t, err == nil && strings.Contains(string(rawMine), "scoped snapshot") && errPeer == nil && string(rawPeer) == "v1\n", "repoB scoped files: mineErr=%v peer=%q peerErr=%v", err, string(rawPeer), errPeer)
	for _, absent := range []string{"staged.txt", "untracked.txt"} {
		_, err := os.Stat(filepath.Join(repoB, "peer", absent))
		check(t, errors.Is(err, os.ErrNotExist), "unrelated peer/%s leaked", absent)
	}
	calls := getCalls()
	check(t, len(calls) > 0 && !slices.ContainsFunc(calls, func(argv []string) bool {
		return len(argv) < len(worktree.UntrustedGitFlags) || !slices.Equal(argv[:len(worktree.UntrustedGitFlags)], worktree.UntrustedGitFlags)
	}), "observed hardened git calls missing UntrustedGitFlags: %v", calls)
}

func TestWorkspaceMeshGlareTOCTOUAndPickHostForTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	lowNum, highNum := testPeerNum("aaaa1001", "a"), testPeerNum("bbbb2002", "b")
	idLow, _ := mustID(t)
	idHigh, _ := mustID(t)

	for _, tc := range []struct {
		name               string
		selfNum, peerNum   string
		selfID             nex.Identity
		inCall, outCall    uint64
		wantHangupOutbound bool
		wantInbound        bool
		wantState          CircuitState
	}{
		{"PostAnswerTOCTOUKeepsOutboundForLowerNumber", lowNum, highNum, idLow, 0x1001, 0x2002, false, false, CircuitDialing},
		{"PostAnswerTOCTOUYieldsForHigherNumber", highNum, lowNum, idHigh, 0x3003, 0x4004, true, true, CircuitHandshaking},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answerEntered, releaseAnswer := make(chan struct{}), make(chan struct{})
			cl, hangupCh, _ := startControllableAnswerHandset(t, tc.selfNum, func(_ string) { close(answerEntered); <-releaseAnswer })
			fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: tc.selfNum, DaemonIdentity: &tc.selfID, WorkspacePeersRaw: tc.peerNum})
			seedCircuitState(fed, tc.peerNum, "", CircuitReconnecting, 0, false, HostCapacity{})

			inCall, outCall := fmt.Sprintf("%064x", tc.inCall), fmt.Sprintf("%064x", tc.outCall)
			ringDone := make(chan bool, 1)
			go func() { ringDone <- fed.HandleEvent(ctx, Event{Type: "ring", Call: inCall, From: tc.peerNum}) }()
			mustRecv(t, answerEntered, 3*time.Second, "handleRing to enter Answer")

			fed.mu.Lock()
			c := fed.circuits[tc.peerNum]
			c.inbound, c.callID, c.state = false, outCall, CircuitDialing
			fed.callToPeer[outCall] = tc.peerNum
			fed.mu.Unlock()
			close(releaseAnswer)

			wantHu, wantCall := inCall, outCall
			if tc.wantHangupOutbound {
				wantHu, wantCall = outCall, inCall
			}
			check(t, mustRecv(t, ringDone, 3*time.Second, "handleRing finish") && mustRecv(t, hangupCh, 3*time.Second, "Hangup RPC") == wantHu, "handleRing / hangup mismatch")
			info, ok := fed.CircuitInfo(tc.peerNum)
			check(t, ok && info.Inbound == tc.wantInbound && info.CallID == wantCall && info.State == tc.wantState, "circuit mismatch: ok=%v info=%+v", ok, info)
			if !tc.wantHangupOutbound {
				fed.mu.Lock()
				_, inboundMapped := fed.callToPeer[inCall]
				mappedPeer := fed.callToPeer[outCall]
				fed.mu.Unlock()
				check(t, !inboundMapped && mappedPeer == tc.peerNum, "callToPeer corrupted")
			}
		})
	}

	t.Run("PickHostForTaskExcludesWorkspaceOnlyOutbound", func(t *testing.T) {
		cl, _, _ := startFakeHandset(t, lowNum, nil)
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: lowNum, DaemonIdentity: &idLow, WorkspacePeersRaw: highNum})
		seedCircuit(fed, highNum, fmt.Sprintf("%064x", 0x5005), ComlinkProtoV2, true, HostCapacity{MaxLocalWorkers: 64, FreeSlots: 64, FamilyQuotaPct: map[string]int{"google": 100}})
		_, _, ok0 := fed.PickHostForTask("google")
		must(t, fed.SetAllowedParents(highNum))
		p1, _, ok1 := fed.PickHostForTask("google")
		must(t, fed.SetAllowedParents(""))
		_, _, ok2 := fed.PickHostForTask("google")
		check(t, !ok0 && ok1 && p1 == highNum && !ok2, "PickHostForTask allowedParents: ok0=%v p1=%q/%v ok2=%v", ok0, p1, ok1, ok2)
		fed.mu.Lock()
		fed.circuits[highNum].streams[streamKey{SwarmID: "sw-1", MemberName: "w1"}] = &virtualStream{SwarmID: "sw-1", MemberName: "w1", Role: swarm.RoleWorker}
		fed.mu.Unlock()
		p3, _, ok3 := fed.PickHostForTask("google")
		check(t, ok3 && p3 == highNum, "active stream: (%q, %v)", p3, ok3)
	})

	t.Run("EarlyAnswerBeforeRedialDialReturnDoesNotHangup", func(t *testing.T) {
		adoptedCall := fmt.Sprintf("%064x", 0x9901)
		dialEntered, releaseDial := make(chan struct{}), make(chan struct{})
		var dialOnce sync.Once
		cl, hangupCh, _, _ := startControllableGlareHandset(t, lowNum, nil, func(_ string, _ func(Event)) string {
			dialOnce.Do(func() { close(dialEntered) })
			<-releaseDial
			return adoptedCall
		})
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: lowNum, DaemonIdentity: &idLow, WorkspacePeersRaw: highNum, HelloTimeout: 5 * time.Second, RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 20 * time.Millisecond})
		seedCircuitState(fed, highNum, "", CircuitReconnecting, 0, false, HostCapacity{})

		fed.TriggerRedialAll()
		mustRecv(t, dialEntered, 2*time.Second, "startRedialLocked Dial")
		fed.HandleEvent(ctx, Event{Type: "answer", Call: adoptedCall, From: highNum})
		isAdopted := func() bool {
			info, ok := fed.CircuitInfo(highNum)
			return ok && info.CallID == adoptedCall && info.State == CircuitHandshaking
		}
		waitCondition(t, 2*time.Second, "early answer adopts callID", isAdopted)
		close(releaseDial)
		assertNoRecv(t, hangupCh, 150*time.Millisecond, "Hangup on adopted redial call")
		check(t, isAdopted(), "adopted circuit corrupted")
	})
}

func TestWorkspaceWakeMetadataSignedAndOptional(t *testing.T) {
	id, pub := mustID(t)
	ev := swarm.WorkspaceEvent{OriginMsgID: "event", Kind: swarm.WorkspaceEventMessage, Intent: "fyi", Body: "progress"}
	legacy := canonicalWorkspaceEventPayload(ev)
	wire, err := json.Marshal(legacy)
	must(t, err)
	if strings.Contains(string(wire), `"wake"`) {
		t.Fatal("legacy signature payload changed")
	}
	wake := false
	ev.Wake = &wake
	payload := canonicalWorkspaceEventPayload(ev)
	sig := nex.Sign(id, workspaceMsgSignDomain, payload)
	wire, err = json.Marshal(payload)
	must(t, err)
	if !strings.Contains(string(wire), `"wake":false`) {
		t.Fatal("omitted declared no-wake intent")
	}
	if nex.Verify(pub, workspaceMsgSignDomain, legacy, sig) == nil {
		t.Fatal("removed explicit intent without changing signed payload")
	}
	wake = true
	if nex.Verify(pub, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(ev), sig) == nil {
		t.Fatal("changed explicit intent without changing signed payload")
	}
}
