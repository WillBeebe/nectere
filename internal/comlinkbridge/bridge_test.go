package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestClientRegisterAndEscalationBidirectionalHITL(t *testing.T) {
	selfNum, ownerNum, spoofNum := testPeerNum("mother00", "a"), testPeerNum("mother00", "b"), testPeerNum("mother00", "z")
	client, srv := startFakeHandsetWithOpts(t, selfNum, peerContacts("will-iphone", ownerNum), ClientOptions{})
	num, mc := mustReg(t, client, 32)
	check(t, num == selfNum && mc == 32, "Register(32): num=%q mc=%d", num, mc)

	mockSwarms := &mockAttentionSwarms{doneCh: make(chan struct{}, 8)}
	esc := NewEscalationBridge(client, mockSwarms, "will-iphone")
	startEscalationLoop(t, client, esc)

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-1", EventID: "info-1", Kind: "wake", Summary: "routine wake"})
	assertNoRecv(t, srv.sayCh, 60*time.Millisecond, "say for routine event")

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-1", EventID: "perm-42", Kind: "pending_permission", MemberName: "coder-1", Summary: "Allow rm -rf build/cache?"})
	escCall := waitForDialCall(t, srv, ownerNum)
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	prompt := mustRecv(t, srv.sayCh, 2*time.Second, "blocker prompt")
	check(t, strings.Contains(prompt.Text, "perm-42") && strings.Contains(prompt.Text, "approve perm-42"), "unexpected prompt: %s", prompt.Text)

	srv.emitEvent(Event{Type: "say", Call: escCall, From: spoofNum, Text: "approve perm-42"})
	assertNoRecv(t, mockSwarms.doneCh, 80*time.Millisecond, "spoofed peer resolution")
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "approve perm-42 looks safe"})
	mustRecv(t, mockSwarms.doneCh, 2*time.Second, "ResolvePendingAttention")
	mockSwarms.mu.Lock()
	r := mockSwarms.resolved
	check(t, len(r) == 1 && r[0].EventID == "perm-42" && r[0].Allow, "resolved: %+v", r)
	mockSwarms.mu.Unlock()

	srv.emitEvent(Event{Type: "hangup", Call: escCall, From: ownerNum})
	waitCondition(t, 2*time.Second, "hangup wipes escalation state", func() bool { esc.mu.Lock(); defer esc.mu.Unlock(); return esc.activeCall == "" && !esc.answered })
}

func TestFederationRemoteWorkerAndVerifierEndToEnd(t *testing.T) {
	selfNum, workerNum, verNum := testPeerNum("mother00", "c"), testPeerNum("mother00", "w"), testPeerNum("mother00", "v")
	client, events, srv := startFakeHandset(t, selfNum, peerContacts("remote-worker", workerNum, "remote-verifier", verNum))
	mustReg(t, client, 32)
	mgr := newTestSwarmMgr(t, nil)
	br := StartWithClient(context.Background(), client, events, "", mgr)
	t.Cleanup(br.Close)

	coordConv, yes := "conv-coord-fed", true
	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{CoordinatorConvID: coordConv, Title: "Federated Comlink Swarm", GoalPurpose: "Verify transport=comlink", AutoSettle: true, AutoEscalate: &yes})
	must(t, err)
	spawn := func(name, role, peer, model, brief string) *swarm.MemberRecord {
		m, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: name, Role: role, Transport: swarm.TransportComlink, ComlinkPeer: peer, Model: model, Brief: brief})
		check(t, err == nil && m.Transport == swarm.TransportComlink && m.ComlinkCallID != "", "SpawnMember %s: %+v err=%v", name, m, err)
		return m
	}
	rw := spawn("rem-w1", swarm.RoleWorker, "remote-worker", "flash-next", "Execute task")
	rv := spawn("rem-v1", swarm.RoleVerifier, "remote-verifier", "opus-high", "Verify task")
	workerID, _ := mustID(t)
	verifierID, _ := mustID(t)
	for _, x := range []struct {
		call, from string
		id         nex.Identity
	}{{rw.ComlinkCallID, workerNum, workerID}, {rv.ComlinkCallID, verNum, verifierID}} {
		completeV2Hello(t, srv, nil, "answer", x.call, x.id, x.from, selfNum, nil)
		waitCircuitOnline(t, br.Federation, x.from, ComlinkProtoV2, true)
	}

	_, err = mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "fed_task", Purpose: "Compute digest", AcceptanceCriteria: "SHA-256", Witnesses: []string{"rem-v1"}, DissentPolicy: "block_fast"})
	must(t, err)
	_, err = mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "fed_task", Assignee: "rem-w1", Witnesses: []string{"rem-v1"}})
	must(t, err)
	check(t, waitForSayOp(t, srv, rw.ComlinkCallID, OpTaskDispatch, 5*time.Second).TaskName == "fed_task", "unexpected task dispatch")
	_, nOpen := srv.counts()
	check(t, nOpen == 0, "expected no decorative agreement_open for federated task, got %d", nOpen)

	emitSayJSON(srv, rw.ComlinkCallID, workerNum, map[string]any{"nectere_op": "work_report", "task_name": "fed_task", "content": "federated verified deliverable bytes", "summary": "Computed cleanly", "outcome": nex.WorkCompleted, "attestation": nex.ExecutionAttestation{ProviderFamily: "google", ModelID: "flash-next", CostTier: "standard"}})
	check(t, waitForSayOp(t, srv, rv.ComlinkCallID, OpReviewRequest, 2*time.Second).TaskName == "fed_task", "unexpected review request")
	emitSayJSON(srv, rv.ComlinkCallID, verNum, map[string]any{"nectere_op": "witness_review", "task_name": "fed_task", "dissent": false, "assessment": "Verified SHA-256", "attestation": nex.ExecutionAttestation{ProviderFamily: "anthropic", ModelID: "opus-high", CostTier: "complex"}})

	waitCondition(t, 3*time.Second, "federated task auto-settled", func() bool {
		cur, ok := mgr.GetSwarm(snap.SwarmID)
		return ok && cur.Tasks["fed_task"] != nil && cur.Tasks["fed_task"].Status == swarm.TaskStatusAccepted
	})
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	check(t, err == nil && proofs.AllVerified && proofs.TotalChecked >= 1 && len(proofs.Items) >= 1, "VerifySwarmProofs: %+v err=%v", proofs, err)
	atts := proofs.Items[0].Attestations
	check(t, atts["worker"] != nil && atts["worker"].ModelID == "flash-next" && atts["witness:"+rv.PublicID] != nil && atts["witness:"+rv.PublicID].ProviderFamily == "anthropic", "attestations: %+v", atts)
}

func TestHostMultiplexedFederation(t *testing.T) {
	selfNum, hostBNum, hostCNum, parentNum, unauthNum := testPeerNum("hosta000", "a"), testPeerNum("hostb000", "b"), testPeerNum("hostc000", "c"), testPeerNum("parent00", "p"), testPeerNum("unauth00", "u")
	hostBID, hostBPub := mustID(t)
	hostCID, _ := mustID(t)
	parentID, parentPub := mustID(t)
	rogueID, _ := mustID(t)

	client, srv := startRegisteredHandset(t, selfNum, peerContacts("host-b", hostBNum, "host-c", hostCNum), ClientOptions{}, 32)
	mockSwarms := &mockFedSwarms{reportCh: make(chan struct{}, 8), reviewCh: make(chan struct{}, 8)}

	var (
		gotUsage                          atomic.Uint64
		gotVotes                          atomic.Int32
		gotDispatch, gotBB                atomic.Bool
		gotPrune                          atomic.Value
		rollupCh                          = make(chan []byte, 2)
		overlapStart, overlapGate         = make(chan struct{}, 2), make(chan struct{})
		concurrentInFlight, maxConcurrent atomic.Int32
		voteDoneCh                        = make(chan struct{}, 4)
	)

	bridge := startTestBridge(t, client, nil, "", nil, FederationOptions{
		SelfNumber: selfNum, AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
		Hooks: FederationHooks{
			OnHostCapacity: func(_ context.Context, peer string, cap HostCapacity) {
				if peer == hostBNum && cap.TokenUsage["google"] > 0 {
					gotUsage.Store(cap.TokenUsage["google"])
				}
			},
			OnAccordVoteSubmit: func(_ context.Context, _ InboundMessageContext, _, _, _, _, _ string, _ json.RawMessage) error {
				gotVotes.Add(1)
				trySend(voteDoneCh, struct{}{})
				return nil
			},
			OnChildSwarmDispatch: func(_ context.Context, _ InboundMessageContext, _, _, childID string, grantRaw, seedRaw json.RawMessage, _ *CodeSyncSpec) error {
				gotDispatch.Store(gotDispatch.Load() || (childID == "sw-child-1" && len(grantRaw) > 0 && len(seedRaw) > 0))
				return nil
			},
			OnBlackboardPromote: func(_ context.Context, _ InboundMessageContext, _ string, entryRaw json.RawMessage) error {
				gotBB.Store(len(entryRaw) > 0)
				return nil
			},
			OnChildSwarmPrune: func(_ context.Context, _ InboundMessageContext, _, childID, _ string) error {
				gotPrune.Store(childID)
				return nil
			},
			OnChildRollupReturn: func(_ context.Context, _ InboundMessageContext, _, _, _ string, rollupRaw json.RawMessage, archive []byte, _ *CodeSyncSpec) error {
				if len(rollupRaw) > 0 {
					trySend(rollupCh, bytes.Clone(archive))
				}
				return nil
			},
			OnBoardDelta: func(_ context.Context, _ InboundMessageContext, _ string, _ json.RawMessage) error {
				n := concurrentInFlight.Add(1)
				for prev := maxConcurrent.Load(); n > prev && !maxConcurrent.CompareAndSwap(prev, n); prev = maxConcurrent.Load() {
				}
				trySend(overlapStart, struct{}{})
				<-overlapGate
				concurrentInFlight.Add(-1)
				return nil
			},
		},
	})
	fed := bridge.Federation

	cid1 := bringOnlineV2(t, fed, srv, "sw-1", "w1", "host-b", hostBNum, selfNum, hostBID, &HostCapacity{MaxLocalWorkers: 64, ActiveWorkers: 4, FreeSlots: 60, FamilyQuotaPct: map[string]int{"google": 92, "anthropic": 85}, Models: []string{"pro-max", "opus-high"}, TokenUsage: map[string]uint64{"google": 42000}, SupportsGitRefRemote: true})
	waitCondition(t, 2*time.Second, "host-b capacity", func() bool { return gotUsage.Load() == 42000 })
	infoB, okB := fed.CircuitInfo(hostBNum)
	check(t, okB && infoB.PeerPubID == hostBPub.ID(), "unexpected host-b info: %+v", infoB)

	cid2, err2 := fed.RegisterRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{Name: "v1", Role: swarm.RoleVerifier, ComlinkPeer: "host-b"})
	cid3, err3 := fed.RegisterRemoteMember(context.Background(), "sw-2", &swarm.MemberRecord{Name: "w2", Role: swarm.RoleWorker, ComlinkPeer: "host-b"})
	dials, _ := srv.counts()
	check(t, err2 == nil && err3 == nil && cid2 == cid1 && cid3 == cid1 && dials == 1, "multiplex mismatch: dials=%d %v/%v", dials, err2, err3)

	cidC := bringOnlineV2(t, fed, srv, "sw-1", "wc", "host-c", hostCNum, selfNum, hostCID, &HostCapacity{MaxLocalWorkers: 128, ActiveWorkers: 8, FreeSlots: 120, FamilyQuotaPct: map[string]int{"google": 95, "anthropic": 5}})
	for _, want := range []struct{ fam, peer string }{{"google", hostCNum}, {"anthropic", hostBNum}} {
		p, _, ok := fed.PickHostForTask(want.fam)
		check(t, ok && p == want.peer, "PickHostForTask(%s) = %q (%v), want %q", want.fam, p, ok, want.peer)
	}

	fed.SendHeartbeats(context.Background())
	hb := waitForSayOp(t, srv, "", OpHostHeartbeat, 2*time.Second)
	check(t, hb.Capacity != nil && len(hb.RepoTips) == 0, "unexpected heartbeat: %+v", hb)

	fed.mu.Lock()
	fed.operations.swarms = mockSwarms
	fed.mu.Unlock()
	sendBatch := func(call, from string, ops ...remoteOpMessage) {
		for _, op := range ops {
			emitSayJSON(srv, call, from, op)
		}
	}
	sendBatch(cid1, hostBNum,
		remoteOpMessage{NectereOp: OpWorkReport, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-spoof", TaskName: "t1", Content: "pwn"},
		remoteOpMessage{NectereOp: OpWitnessReview, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-ver", TaskName: "t1", Assessment: "pwn"},
		remoteOpMessage{NectereOp: OpAccordVoteSubmit, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-voter", GateID: "g1", OptionID: "opt1"},
	)
	time.Sleep(100 * time.Millisecond)
	unauthRep, unauthRev := mockSwarms.counts()
	check(t, unauthRep == 0 && unauthRev == 0 && gotVotes.Load() == 0, "unauthorized accepted: %d/%d/%d", unauthRep, unauthRev, gotVotes.Load())

	sendBatch(cid1, hostBNum,
		remoteOpMessage{NectereOp: OpWorkReport, MsgID: newMsgID(), SwarmID: "sw-2", MemberName: "w2", TaskName: "t2", Content: "ok", Outcome: nex.WorkCompleted},
		remoteOpMessage{NectereOp: OpWitnessReview, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "v1", TaskName: "t1", Assessment: "lgtm"},
		remoteOpMessage{NectereOp: OpAccordVoteSubmit, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "w1", GateID: "g1", OptionID: "a"},
	)
	<-mockSwarms.reportCh
	<-mockSwarms.reviewCh
	<-voteDoneCh

	unauthCall, badPinCall, parentCall := fmt.Sprintf("%064x", 9001), fmt.Sprintf("%064x", 9002), fmt.Sprintf("%064x", 9003)
	srv.emitEvent(Event{Type: "ring", Call: unauthCall, From: unauthNum})
	check(t, mustRecv(t, srv.rejectCh, 2*time.Second, "unauth reject") == unauthCall, "reject mismatch")
	completeV2Hello(t, srv, nil, "ring", badPinCall, rogueID, parentNum, selfNum, nil)
	check(t, mustRecv(t, srv.hangupCh, 2*time.Second, "bad pin hangup") == badPinCall, "bad pin hangup")
	completeV2Hello(t, srv, nil, "ring", parentCall, parentID, parentNum, selfNum, nil)
	waitCircuitOnline(t, fed, parentNum, ComlinkProtoV2, true)

	sendBatch(parentCall, parentNum,
		remoteOpMessage{NectereOp: OpChildSwarmDispatch, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-root", ParentTaskName: "t_sub", ChildSwarmID: "sw-child-1", DelegationGrantRaw: json.RawMessage(`{"grant_id":"g1"}`), BlackboardSeedRaw: json.RawMessage(`[{"kind":"contract"}]`)},
		remoteOpMessage{NectereOp: OpBlackboardPromote, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-root", BlackboardEntryRaw: json.RawMessage(`{"id":"bb-1","kind":"hazard"}`)},
		remoteOpMessage{NectereOp: OpChildSwarmPrune, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-root", ChildSwarmID: "sw-child-1", Reason: "pruned_by_parent"},
	)
	archiveBytes := bytes.Repeat([]byte("proof-archive-payload-"), 2500)
	chunks, archiveSHA, err := SplitIntoChunks("arch-1", ChunkKindProofArchive, archiveBytes, 0)
	must(t, err)
	for i := range chunks {
		cCopy := chunks[i]
		emitSayJSON(srv, cid1, hostBNum, remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), Chunk: &cCopy})
	}
	emitSayJSON(srv, cid1, hostBNum, remoteOpMessage{NectereOp: OpChildRollupReturn, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-root", ParentTaskName: "t_sub", ChildSwarmID: "sw-child-1", RollupRaw: json.RawMessage(`{"rollup_verified":true}`), ProofArchiveTransferID: "arch-1", ProofArchiveSHA256: archiveSHA})
	gotArch := mustRecv(t, rollupCh, 2*time.Second, "rollup return")
	waitCondition(t, 2*time.Second, "raw hooks delivered", func() bool {
		prune, _ := gotPrune.Load().(string)
		return gotDispatch.Load() && gotBB.Load() && prune == "sw-child-1" && bytes.Equal(gotArch, archiveBytes)
	})

	_ = fed.SetAllowedParents(fmt.Sprintf("%s=%s,%s,%s", parentNum, parentPub.ID(), hostBNum, hostCNum))
	callA, peerA, callB, peerB := parentCall, parentNum, cid1, hostBNum
	if shardForCall(callA, DefaultDispatchWorkers) == shardForCall(callB, DefaultDispatchWorkers) {
		callB, peerB = cidC, hostCNum
	}
	emitSayJSON(srv, callA, peerA, remoteOpMessage{NectereOp: OpBoardDelta, MsgID: newMsgID(), SwarmID: "sw-1", BoardDelta: json.RawMessage(`{"seq":1}`)})
	emitSayJSON(srv, callB, peerB, remoteOpMessage{NectereOp: OpBoardDelta, MsgID: newMsgID(), SwarmID: "sw-1", BoardDelta: json.RawMessage(`{"seq":2}`)})
	closeGate := sync.OnceFunc(func() { close(overlapGate) })
	defer closeGate()
	for range 2 {
		mustRecv(t, overlapStart, 2*time.Second, "concurrent execution across distinct ev.Call shards")
	}
	closeGate()
	check(t, maxConcurrent.Load() >= 2, "expected >=2 concurrent call handlers, got %d", maxConcurrent.Load())

	_ = fed.CloseRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{Name: "w1"})
	_ = fed.CloseRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{Name: "v1"})
	infoB, okB = fed.CircuitInfo(hostBNum)
	check(t, okB && infoB.StreamCount == 1, "expected 1 remaining stream, got %+v", infoB)
	_ = fed.CloseRemoteMember(context.Background(), "sw-2", &swarm.MemberRecord{Name: "w2"})
	check(t, mustRecv(t, srv.hangupCh, 2*time.Second, "last stream hangup") == cid1, "last stream hangup mismatch")

	t.Run("TwoRealBridgesKeyPinnedPreAnswerDispatch", func(t *testing.T) {
		numA, numB := testPeerNum("realpa00", "a"), testPeerNum("realpb00", "b")
		epA, epB := startDuplexPair(t, numA, numB, "daemon-a", "daemon-b")
		mustReg(t, epA.client, 32)
		mustReg(t, epB.client, 32)
		idA, pubA := mustID(t)
		idB, _ := mustID(t)
		gotTaskCh := make(chan remoteOpMessage, 4)
		brA := startTestBridge(t, epA.client, nil, "", nil, FederationOptions{SelfNumber: numA, DaemonIdentity: &idA})
		_ = startTestBridge(t, epB.client, nil, "", nil, FederationOptions{
			SelfNumber: numB, DaemonIdentity: &idB, AllowedParentsRaw: fmt.Sprintf("%s=%s", numA, pubA.ID()),
			Hooks: FederationHooks{OnTaskDispatch: func(_ context.Context, meta InboundMessageContext, op remoteOpMessage) error {
				check(t, meta.PeerPubID == pubA.ID(), "unexpected peer pubID %q", meta.PeerPubID)
				trySend(gotTaskCh, op)
				return nil
			}},
		})
		mustRegMember(t, brA.Federation, "sw-pin", "w-pin", swarm.RoleWorker, "daemon-b")
		must(t, brA.Federation.DispatchRemoteTask(context.Background(), "sw-pin", &swarm.MemberRecord{Name: "w-pin"}, &swarm.TaskRecord{Name: "t_pinned_handshake", TaskID: "tid-pin-1", Generation: 1, Purpose: "pre-answer"}, nil))
		op := mustRecv(t, gotTaskCh, 3*time.Second, "pre-answer task_dispatch")
		check(t, op.TaskName == "t_pinned_handshake" && op.SwarmID == "sw-pin", "unexpected task_dispatch: %+v", op)
	})
}

func TestSayFrameRejectsOversizeAnd40KiBChunker(t *testing.T) {
	selfNum, peerNum, callID := testPeerNum("chunk000", "a"), testPeerNum("chunk000", "b"), fmt.Sprintf("%064x", 77)
	client, srv := startRegisteredHandset(t, selfNum, peerContacts("peer", peerNum), ClientOptions{}, 32)

	exactMax, overMax := strings.Repeat("x", MaxEventTextBytes), strings.Repeat("x", MaxEventTextBytes+1)
	must(t, client.SayFrame(context.Background(), callID, exactMax))
	check(t, len((<-srv.sayCh).Text) == MaxEventTextBytes, "SayFrame exact length mismatch")
	check(t, errors.Is(client.SayFrame(context.Background(), callID, overMax), ErrFrameTooLarge), "SayFrame(65537) should fail with ErrFrameTooLarge")
	assertNoRecv(t, srv.sayCh, 40*time.Millisecond, "oversize frame")
	must(t, client.Say(context.Background(), callID, overMax))
	escRec := <-srv.sayCh
	check(t, strings.HasSuffix(escRec.Text, "...[truncated]") && len(escRec.Text) <= 60100, "Say truncation mismatch: len=%d", len(escRec.Text))
	check(t, !ShouldChunkFrame(make([]byte, FrameChunkTriggerBytes)) && ShouldChunkFrame(make([]byte, FrameChunkTriggerBytes+1)), "ShouldChunkFrame boundary")

	payload := make([]byte, 130*1024+777)
	for i := range payload {
		payload[i] = byte((i*31 + (i>>8)*7 + (i>>16)*13 + 17) & 0xff)
	}
	frames, totalSHA, err := SplitIntoChunks("xfer-test-1", ChunkKindArtifact, payload, 0)
	check(t, err == nil && len(frames) == 4, "SplitIntoChunks: len=%d err=%v", len(frames), err)
	for i, fr := range frames {
		wireRaw, _ := json.Marshal(remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-long-name", MemberName: "worker-1", TaskName: "task-1", Chunk: &fr})
		check(t, len(fr.DataB64) <= 54616 && len(wireRaw) <= FrameChunkTriggerBytes, "chunk %d limit exceeded (%d/%d)", i, len(fr.DataB64), len(wireRaw))
	}

	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	re, err := NewChunkReassembler(t.TempDir(), 256*1024, DefaultTransferTTL)
	must(t, err)
	t.Cleanup(re.Close)
	re.SetNowFunc(func() time.Time { return now })

	checkRecv := func(fr ChunkFrame, wantDone bool, wantUpTo, wantMissLen int) []byte {
		t.Helper()
		ack, data, done, err := re.Receive(fr)
		check(t, err == nil && done == wantDone && ack.ReceivedUpTo == wantUpTo && (wantMissLen < 0 || len(ack.Missing) == wantMissLen), "Receive(%d): ack=%+v done=%v err=%v", fr.Index, ack, done, err)
		return data
	}
	for _, tc := range [][4]int{{0, 0, 1, 3}, {2, 0, 1, 2}, {3, 0, 1, 1}, {0, 0, 1, -1}} {
		checkRecv(frames[tc[0]], tc[1] == 1, tc[2], tc[3])
	}
	data := checkRecv(frames[1], true, 4, 0)
	sum := sha256.Sum256(data)
	check(t, bytes.Equal(data, payload) && hex.EncodeToString(sum[:]) == totalSHA, "reassembled payload or SHA256 mismatch")

	for i := range 4 {
		fr := frames[i]
		fr.TransferID = "xfer-bad"
		if i == 2 {
			fr.DataB64 = frames[0].DataB64
		}
		if _, _, _, errBad := re.Receive(fr); i == 3 {
			check(t, errors.Is(errBad, ErrTransferChecksumMismatch), "expected ErrTransferChecksumMismatch, got %v", errBad)
		}
	}
	_, _, errBig := SplitIntoChunks("too-big", ChunkKindArtifact, make([]byte, 300*1024), 256*1024)
	check(t, errors.Is(errBig, ErrTransferTooLarge), "expected ErrTransferTooLarge, got %v", errBig)

	ttlFrame := frames[0]
	ttlFrame.TransferID = "xfer-ttl"
	_, _, _, err = re.Receive(ttlFrame)
	check(t, err == nil && re.ActiveCount() == 1, "ttl Receive: active=%d err=%v", re.ActiveCount(), err)
	now = now.Add(DefaultTransferTTL + time.Second)
	check(t, re.EvictExpired() == 1 && re.ActiveCount() == 0, "TTL eviction mismatch")

	peerA, peerB := testPeerNum("scopea00", "a"), testPeerNum("scopeb00", "b")
	framesA, _, _ := SplitIntoChunks("same-xfer-id", ChunkKindArtifact, bytes.Repeat([]byte("A"), 50000), 0)
	framesB, _, _ := SplitIntoChunks("same-xfer-id", ChunkKindArtifact, bytes.Repeat([]byte("B"), 50000), 0)
	scopes := [2]struct {
		p, ch string
		f     []ChunkFrame
	}{{peerA, "A", framesA}, {peerB, "B", framesB}}
	for _, tc := range scopes {
		_, _, _, err = re.ReceiveScoped(tc.p, tc.f[0])
		must(t, err)
	}
	for i := 1; i >= 0; i-- {
		tc := scopes[i]
		_, d, done, err := re.ReceiveScoped(tc.p, tc.f[1])
		check(t, err == nil && done && bytes.Equal(d, bytes.Repeat([]byte(tc.ch), 50000)), "ReceiveScoped %s: done=%v err=%v", tc.ch, done, err)
	}

	stateDir := t.TempDir()
	mockSw := &mockFedSwarms{reportCh: make(chan struct{}, 4)}
	peerID, _ := mustID(t)
	fed := newTestFedBridge(t, client, mockSw, FederationOptions{SelfNumber: selfNum, DataDir: stateDir})
	cID := mustRegMember(t, fed, "sw-r", "ver1", swarm.RoleVerifier, "peer")
	_, _, err = fed.SendTransfer(context.Background(), peerNum, "sw-r", "ver1", "t_pre", ChunkKindArtifact, bytes.Repeat([]byte("Q"), 90000))
	must(t, err)
	fedReader, err := newSQLFederationStore(filepath.Join(stateDir, FederationDBFilename), "")
	must(t, err)
	snap, lErr := fedReader.LoadAll()
	_ = fedReader.Close()
	must(t, lErr)
	check(t, !slices.ContainsFunc(snap.Circuits, func(pc persistedCircuit) bool {
		return slices.ContainsFunc(pc.QueuedOutbound, func(q queuedOutbound) bool { return q.Op == OpArtifactChunk })
	}), "ephemeral artifact_chunk persisted to %s", FederationDBFilename)

	completeV2Hello(t, srv, fed, "answer", cID, peerID, peerNum, selfNum, nil)
	drainChan(srv.sayCh, 4, 100*time.Millisecond)

	must(t, fed.DispatchRemoteReview(context.Background(), "sw-r", &swarm.MemberRecord{Name: "ver1"}, &swarm.TaskRecord{Name: "t45k"}, "dig45", []byte(strings.Repeat("Z", 45000))))
	rev45 := waitForSayOp(t, srv, cID, OpReviewRequest, 2*time.Second)
	check(t, len(rev45.ArtifactPreview) == 45000 && rev45.ArtifactTransferID == "", "unexpected 45k review: %+v", rev45)

	must(t, fed.DispatchRemoteReview(context.Background(), "sw-r", &swarm.MemberRecord{Name: "ver1"}, &swarm.TaskRecord{Name: "t95k"}, "dig95", bytes.Repeat([]byte("A\"B\n"), 23750)))
	var gotChunks []ChunkFrame
	var gotRev95 remoteOpMessage
	for gotRev95.NectereOp == "" {
		s := mustRecv(t, srv.sayCh, 2*time.Second, "chunked 95k review")
		check(t, len(s.Text) <= MaxEventTextBytes, "frame %d > MaxEventTextBytes", len(s.Text))
		if op := (remoteOpMessage{}); json.Unmarshal([]byte(s.Text), &op) == nil {
			if op.NectereOp == OpArtifactChunk && op.Chunk != nil {
				gotChunks = append(gotChunks, *op.Chunk)
			} else if op.NectereOp == OpReviewRequest && op.TaskName == "t95k" {
				gotRev95 = op
			}
		}
	}
	check(t, len(gotChunks) == 3 && gotRev95.ArtifactTransferID != "" && gotRev95.ArtifactPreview == "", "chunks=%d rev=%+v", len(gotChunks), gotRev95)

	handleSayJSON(fed, cID, peerNum, remoteOpMessage{NectereOp: OpArtifactAck, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), Ack: &ChunkAck{TransferID: gotRev95.ArtifactTransferID, ReceivedUpTo: 1, Missing: []int{1}}})
	retx := waitForSayOp(t, srv, cID, OpArtifactChunk, 2*time.Second)
	check(t, retx.Chunk != nil && retx.Chunk.Index == 1 && retx.Chunk.TransferID == gotRev95.ArtifactTransferID, "retransmit: %+v", retx.Chunk)

	badWrFrames, _, _ := SplitIntoChunks("wr-bad-sha", ChunkKindArtifact, []byte("legit-bytes"), 0)
	handleSayJSON(fed, cID, peerNum, remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), Chunk: &badWrFrames[0]})
	handleSayJSON(fed, cID, peerNum, remoteOpMessage{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "sw-r", MemberName: "ver1", TaskName: "t_mismatch", ArtifactTransferID: "wr-bad-sha", ArtifactSHA256: strings.Repeat("0", 64), Outcome: nex.WorkCompleted})
	nReports, _ := mockSw.counts()
	check(t, nReports == 0, "mismatched ArtifactSHA256 accepted: %d reports", nReports)
}

func TestHybridCodeSyncDisjointRefsEmptyBundleAndHardening(t *testing.T) {
	isolateComlinkEnv(t)
	ctx := context.Background()

	fns := map[string]func(string) error{"sha": ValidateGitSHA, "ref": ValidateGitRefName, "rem": ValidateGitRemoteName}
	for _, tc := range []struct {
		kind, val string
		wantErr   bool
	}{
		{"sha", strings.Repeat("a", 40), false}, {"sha", strings.Repeat("b", 64), false}, {"sha", "", true}, {"sha", "ABCDEF" + strings.Repeat("0", 34), true}, {"sha", "--upload-pack=x", true}, {"sha", strings.Repeat("a", 39), true},
		{"ref", "refs/nectere/swm-1/task_a/g1/in", false}, {"ref", "refs/nectere/swm-1/task_a/g2/out", false}, {"ref", "refs/heads/main", true}, {"ref", "refs/nectere/swm-1/task_a/g1", true}, {"ref", "refs/nectere/swm-1/task_a/g1/other", true}, {"ref", "refs/nectere/../evil/g1/in", true},
		{"rem", "", true}, {"rem", "https://github.com/x/y.git", true}, {"rem", "ext::sh -c evil", true}, {"rem", "--upload-pack=sh", true}, {"rem", "../rel", true}, {"rem", "a/b", true},
	} {
		check(t, (fns[tc.kind](tc.val) != nil) == tc.wantErr, "validate %s(%q) wantErr=%v", tc.kind, tc.val, tc.wantErr)
	}

	getCalls := recordGitArgCalls(t)
	_, repoA, repoB, repoUnrelated := setupClonedTestRepos(t, "staging", false, 20)
	runTestGit(t, repoA, "config", "--local", "user.name", "Test")
	runTestGit(t, repoA, "config", "--local", "user.email", "test@nectere.test")
	pwnSentinel := filepath.Join(filepath.Dir(repoB), "HOOK_PWNED")
	must(t, os.WriteFile(filepath.Join(repoB, ".git", "hooks", "post-checkout"), []byte("#!/bin/sh\ntouch "+pwnSentinel+"\n"), 0o755))

	noneRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{Mode: CodeSyncModeNone})
	check(t, err == nil && noneRes.Spec.Mode == CodeSyncModeNone && len(noneRes.BundleBytes) == 0, "mode=none failed: %+v err=%v", noneRes, err)
	fpA, tipsA, err := RepoTips(ctx, repoA, 32)
	must(t, err)
	fpB, tipsB, err := RepoTips(ctx, repoB, 16)
	check(t, err == nil && fpA == fpB && len(tipsA) == 16 && len(tipsB) == 16, "RepoTips: err=%v fp=%s/%s len=%d/%d", err, fpA, fpB, len(tipsA), len(tipsB))

	r := PrepareCodeSyncRequest{Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_zero", Generation: 1, PeerTips: tipsB}
	applyB := func(task string, gen int, branch string, spec CodeSyncSpec, bundle []byte, remote string) error {
		return ApplyCodeSync(ctx, ApplyCodeSyncRequest{RepoDir: repoB, SwarmID: "swm-1", TaskName: task, Generation: gen, Spec: spec, BundleBytes: bundle, TargetBranch: branch, LocalGitRemote: remote})
	}
	zeroRes, err := PrepareCodeSync(ctx, r)
	check(t, err == nil && zeroRes.Spec.TransferID == "" && len(zeroRes.BundleBytes) == 0 && zeroRes.Spec.BaseSHA == zeroRes.Spec.CommitSHA, "zero-commit failed: %+v err=%v", zeroRes, err)
	must(t, applyB("t_zero", 1, "nectere-zero", zeroRes.Spec, zeroRes.BundleBytes, ""))

	must(t, os.WriteFile(filepath.Join(repoA, "dirty.txt"), []byte("uncommitted\n"), 0o644))
	r.TaskName = "t_dirty"
	_, err = PrepareCodeSync(ctx, r)
	check(t, errors.Is(err, ErrDirtyWorktree), "expected ErrDirtyWorktree, got %v", err)
	r.AutoCheckpoint = true
	_, err = PrepareCodeSync(ctx, r)
	must(t, err)

	runTestGit(t, repoA, "checkout", "--detach", "HEAD")
	gitCommitFile(t, repoA, "feature.txt", "detached-head-delta-v1\n", "detached commit")
	detachedSHA := runTestGit(t, repoA, "rev-parse", "HEAD")
	r.TaskName, r.AutoCheckpoint = "t_bundle", false
	bundleRes, err := PrepareCodeSync(ctx, r)
	check(t, err == nil && bundleRes.Spec.Mode == CodeSyncModeGitBundle && bundleRes.Spec.CommitSHA == detachedSHA && len(bundleRes.BundleBytes) > 0, "detached bundle failed: %+v err=%v", bundleRes, err)
	_ = os.WriteFile(filepath.Join(repoB, ".git", "FETCH_HEAD"), []byte(strings.Repeat("0", 40)+"\t\t'bogus'\n"), 0o644)
	must(t, applyB("t_bundle", 1, "nectere-work-g1", bundleRes.Spec, bundleRes.BundleBytes, ""))
	check(t, runTestGit(t, repoB, "rev-parse", "HEAD") == detachedSHA, "repoB HEAD != detachedSHA")
	_, errHook := os.Stat(pwnSentinel)
	check(t, errHook != nil, "SECURITY FAILURE: post-checkout hook executed")

	tampered := bundleRes.Spec
	tampered.CommitSHA = tipsB[0]
	check(t, errors.Is(applyB("t_bundle", 2, "", tampered, bundleRes.BundleBytes, ""), ErrInvalidGitSpec), "expected ErrInvalidGitSpec")
	_, tipsUnrel, _ := RepoTips(ctx, repoUnrelated, 16)
	rBig, rUnrel := r, r
	rBig.TaskName, rBig.MaxBundleBytes, rBig.LocalGitRemote = "t_big", 16, "staging"
	rUnrel.TaskName, rUnrel.PeerTips, rUnrel.PeerSupportsGitRefRemote = "t_unrel", tipsUnrel, true
	for _, neg := range []struct {
		req  PrepareCodeSyncRequest
		want error
	}{{rBig, ErrBundleTooLarge}, {rUnrel, ErrNoCommonGitBase}} {
		_, err := PrepareCodeSync(ctx, neg.req)
		check(t, errors.Is(err, neg.want), "PrepareCodeSync(%s) = %v, want %v", neg.req.TaskName, err, neg.want)
	}

	r.TaskName, r.Direction, r.MaxBundleBytes, r.LocalGitRemote, r.PeerSupportsGitRefRemote = "t_ref", CodeSyncDirectionIn, 16, "staging", true
	refInRes, err := PrepareCodeSync(ctx, r)
	check(t, err == nil && refInRes.Spec.Mode == CodeSyncModeGitRef && refInRes.Spec.RefName == "refs/nectere/swm-1/t_ref/g1/in", "git_ref in failed: %+v err=%v", refInRes, err)
	must(t, applyB("t_ref", 1, "nectere-ref-g1", refInRes.Spec, refInRes.BundleBytes, "staging"))
	gitCommitFile(t, repoB, "return.txt", "worker-return-commit\n", "worker return")
	for _, tc := range []struct {
		repo, dir, wantRef string
		gen                int
		tips               []string
	}{{repoB, CodeSyncDirectionOut, "refs/nectere/swm-1/t_ref/g1/out", 1, tipsA}, {repoA, CodeSyncDirectionIn, "refs/nectere/swm-1/t_ref/g2/in", 2, tipsB}} {
		r.Mode, r.RepoDir, r.Generation, r.Direction, r.PeerTips, r.MaxBundleBytes = CodeSyncModeGitRef, tc.repo, tc.gen, tc.dir, tc.tips, 0
		res, err := PrepareCodeSync(ctx, r)
		check(t, err == nil && res.Spec.RefName == tc.wantRef, "git_ref %s g%d failed: %+v err=%v", tc.dir, tc.gen, res, err)
	}
	must(t, CleanupGitRef(ctx, repoA, "staging", refInRes.Spec.RefName))
	swept, err := SweepOrphanGitRefs(ctx, repoB, "staging", time.Minute, time.Now().Add(2*time.Hour))
	check(t, err == nil && len(swept) > 0, "SweepOrphanGitRefs: swept=%v err=%v", swept, err)

	calls := getCalls()
	check(t, len(calls) > 0, "expected observed hardened git commands")
	requiredPairs := []string{"core.hooksPath=/dev/null", "core.fsmonitor=false", "core.symlinks=false", "protocol.ext.allow=never", "submodule.recurse=false", "filter.lfs.smudge=", "filter.lfs.process="}
	for i, argv := range calls {
		joined := strings.Join(argv, " ")
		check(t, slices.Contains(argv, "--") && !slices.ContainsFunc(requiredPairs, func(flag string) bool { return !strings.Contains(joined, "-c "+flag) }), "git call #%d missing hardened flags: %v", i, argv)
	}
}

func TestTwoTierRingBackpressureNoReadLoopDeadlock(t *testing.T) {
	selfNum, peerNum, callID := testPeerNum("ring0000", "a"), testPeerNum("ring0000", "b"), fmt.Sprintf("%064x", 55)
	bpCh := make(chan BackpressureSignal, 32)
	client, srv := startRegisteredHandset(t, selfNum, peerContacts("peer", peerNum), ClientOptions{RingCap: 32, BackpressureDebounce: 25 * time.Millisecond, OnBackpressure: func(sig BackpressureSignal) { trySend(bpCh, sig) }}, 32)

	hbText, bdText, wrText := mustMarshalOp(remoteOpMessage{NectereOp: OpHostHeartbeat, MsgID: "hb"}), mustMarshalOp(remoteOpMessage{NectereOp: OpBoardDelta, MsgID: "bd"}), mustMarshalOp(remoteOpMessage{NectereOp: OpWorkReport, MsgID: "wr", TaskName: "t1"})
	for range 40 {
		srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: hbText})
		srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: bdText})
	}
	for i := range 20 {
		ev := Event{Type: "say", Call: callID, From: peerNum, Text: wrText}
		if i%4 == 0 {
			ev = Event{Type: "answer", Call: callID, From: peerNum}
		}
		srv.emitEvent(ev)
	}
	for mustRecv(t, bpCh, 2*time.Second, "BackpressureSignal").DroppedTelemetry == 0 {
	}
	check(t, waitForSayOp(t, srv, callID, OpBackpressure, 2*time.Second).QueueDepth >= 24, "expected QueueDepth >= 24")

	rpcCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	online, err := client.Whois(rpcCtx, peerNum)
	check(t, err == nil && online, "Whois while saturated: online=%v err=%v", online, err)
	must(t, client.SayFrame(rpcCtx, callID, `{"nectere_op":"host_capacity"}`))
	select {
	case <-client.Done():
		t.Fatal("client terminated under queue pressure")
	default:
	}
	waitCondition(t, 2*time.Second, "ring stats 20 ctrl + dropped telemetry", func() bool { cLen, _, dr := client.Ring().Stats(); return cLen == 20 && dr > 0 })
	for i := range 20 {
		ev, ok := client.Ring().TryPop()
		check(t, ok && !isTelemetryEvent(ev), "pop #%d expected control event, got ok=%v ev=%+v", i, ok, ev)
	}
	srv.emitEvent(Event{Type: "say", Call: callID, From: "not-128-chars!", Text: "hi"})
	mustRecv(t, client.Done(), 2*time.Second, "readLoop fail-closed on invalid ev.From")
}

func TestV1HelloTimeoutAndBoundedMsgIDDedup(t *testing.T) {
	check(t, DefaultHelloTimeout == 2*time.Second && DefaultMsgIDCacheMax == 65536 && DefaultMsgIDCacheTTL == 15*time.Minute && DefaultRemoteLeaseTimeout == 5*time.Minute, "unexpected defaults")
	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	cache := newMsgIDCache(3, 15*time.Minute)
	cache.SetNowFunc(func() time.Time { return now })
	check(t, !cache.CheckAndRecord("m1") && !cache.CheckAndRecord("m2") && !cache.CheckAndRecord("m3") &&
		cache.CheckAndRecord("m1") && !cache.CheckAndRecord("m4") && cache.Len() == 3 && !cache.CheckAndRecord("m2"), "MsgID LRU dedup")
	now = now.Add(16 * time.Minute)
	check(t, !cache.CheckAndRecord("m1") && !cache.CheckAndRecord("m4"), "expired TTL entries matched")

	selfNum, v1Peer, pinnedPeer := testPeerNum("v1host00", "a"), testPeerNum("v1peer00", "b"), testPeerNum("pinpeer0", "p")
	_, pinnedPub := mustID(t)
	client, srv := startRegisteredHandset(t, selfNum, peerContacts("legacy-v1", v1Peer), ClientOptions{}, 32)
	mockSwarms := &mockFedSwarms{reportCh: make(chan struct{}, 4)}
	expiredCh := make(chan RemoteDispatchRecord, 4)
	fed := newTestFedBridge(t, client, mockSwarms, FederationOptions{
		SelfNumber: selfNum, AllowedParentsRaw: fmt.Sprintf("%s=%s", pinnedPeer, pinnedPub.ID()), HelloTimeout: 80 * time.Millisecond,
		Hooks: FederationHooks{OnLeaseExpired: func(rec RemoteDispatchRecord) { trySend(expiredCh, rec) }},
	})

	cid := mustRegMember(t, fed, "sw-v1", "w1", swarm.RoleWorker, "legacy-v1")
	time.Sleep(5 * time.Millisecond)
	cidExtra := mustRegMember(t, fed, "sw-v1", "w2-evict", swarm.RoleWorker, "legacy-v1")
	check(t, cidExtra == cid, "w2-evict cid mismatch %q != %q", cidExtra, cid)
	for _, pair := range []struct{ m, t string }{{"w1", "t_survivor"}, {"w2-evict", "t_evicted"}} {
		must(t, fed.DispatchRemoteTask(context.Background(), "sw-v1", &swarm.MemberRecord{Name: pair.m}, &swarm.TaskRecord{Name: pair.t, TaskID: "tid-" + pair.t, Generation: 1}, nil))
	}

	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: cid, From: v1Peer})
	_ = waitForSayOp(t, srv, cid, OpHostHello, 2*time.Second)
	rec := mustRecv(t, expiredCh, 2*time.Second, "OnLeaseExpired")
	flushed := waitForSayOp(t, srv, cid, OpTaskDispatch, 2*time.Second)
	check(t, rec.MemberName == "w2-evict" && rec.TaskName == "t_evicted" && flushed.TaskName == "t_survivor" && flushed.MemberName == "w1", "evicted/flushed mismatch: %+v / %+v", rec, flushed)
	select {
	case extra := <-srv.sayCh:
		check(t, !strings.Contains(extra.Text, "t_evicted"), "evicted v1 task sent: %s", extra.Text)
	case <-time.After(60 * time.Millisecond):
	}
	info, ok := fed.CircuitInfo(v1Peer)
	check(t, ok && info.ProtoVersion == ComlinkProtoV1 && info.StreamCount == 1 && slices.Equal(info.ActiveStreams, []string{"sw-v1:w1"}), "v1 info: %+v", info)
	_, errV1M := fed.RegisterRemoteMember(context.Background(), "sw-v1", &swarm.MemberRecord{Name: "w3", Role: swarm.RoleWorker, ComlinkPeer: "legacy-v1"})
	check(t, errors.Is(errV1M, ErrV1MultiplexUnsupported), "expected ErrV1MultiplexUnsupported, got %v", errV1M)

	sayV1 := func(id, m, task, content string) {
		handleSayJSON(fed, cid, v1Peer, remoteOpMessage{NectereOp: OpWorkReport, MsgID: id, SwarmID: "sw-v1", MemberName: m, TaskName: task, Content: content, Outcome: nex.WorkCompleted})
	}
	const reusedMsgID = "msg-not-poisoned-1"
	sayV1(reusedMsgID, "w2-evict", "t_evicted", "spoof")
	sayV1(reusedMsgID, "w1", "t_survivor", "ok")
	<-mockSwarms.reportCh
	mockSwarms.mu.Lock()
	check(t, len(mockSwarms.reports) == 1 && mockSwarms.reports[0].Member == "w1", "expected w1 report, got %+v", mockSwarms.reports)
	mockSwarms.mu.Unlock()

	check(t, errors.Is(fed.PromoteBlackboardRaw(context.Background(), v1Peer, "sw-v1", json.RawMessage(`{"id":"b1"}`)), ErrRemoteParentUnsupported), "PromoteBlackboardRaw v1")
	check(t, errors.Is(fed.DispatchChildSwarmRaw(context.Background(), v1Peer, "sw-v1", "t1", "sw-c1", json.RawMessage(`{}`), nil), ErrRemoteParentUnsupported), "DispatchChildSwarmRaw v1")

	sayV1("msg-fixed-dedup-1", "", "t_dedup", "result")
	sayV1("msg-fixed-dedup-1", "", "t_dedup", "result")
	<-mockSwarms.reportCh
	time.Sleep(40 * time.Millisecond)
	nReports, _ := mockSwarms.counts()
	check(t, nReports == 2, "expected 2 reports after dedup, got %d", nReports)

	pinCall := fmt.Sprintf("%064x", 8801)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: pinCall, From: pinnedPeer})
	check(t, mustRecv(t, srv.hangupCh, 2*time.Second, "pinned v1 hangup") == pinCall, "pinned v1 hangup mismatch")
}

func TestPersistentCircuitRedial(t *testing.T) {
	selfNum, peerNum, dataDir := testPeerNum("redial00", "a"), testPeerNum("redial00", "b"), t.TempDir()
	peerID, _ := mustID(t)

	client1, _ := startRegisteredHandset(t, selfNum, peerContacts("worker-host", peerNum), ClientOptions{}, 32)
	var reapedCount atomic.Int32
	bridge := startTestBridge(t, client1, nil, "", nil, FederationOptions{
		DataDir: dataDir, SelfNumber: selfNum, RedialBaseDelay: 20 * time.Millisecond, RedialMaxDelay: 80 * time.Millisecond, RemoteLeaseTimeout: 60 * time.Millisecond,
		Hooks: FederationHooks{OnLeaseExpired: func(_ RemoteDispatchRecord) { reapedCount.Add(1) }},
	})
	// Restarted handset fixtures register later cleanups than startTestBridge.
	// Stop and join reconnect first so their LIFO cleanup cannot trigger another
	// restart while that replacement handset is itself being cleaned up.
	defer bridge.Close()
	cid1 := mustRegMember(t, bridge.Federation, "sw-p1", "w1", swarm.RoleWorker, "worker-host")
	must(t, bridge.Federation.DispatchRemoteTask(context.Background(), "sw-p1", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{Name: "t_persist", TaskID: "tid-1", Generation: 1, Purpose: "survive redial"}, nil))
	st, err := os.Stat(filepath.Join(dataDir, FederationDBFilename))
	check(t, cid1 != "" && err == nil && st.Mode().Perm() == 0o600, "cid=%q stat %s: err=%v st=%v", cid1, FederationDBFilename, err, st)

	restored := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dataDir})
	rInfo, okR := restored.CircuitInfo(peerNum)
	check(t, okR && rInfo.State == CircuitReconnecting && rInfo.StreamCount == 1 && rInfo.QueuedCount == 1, "restored: ok=%v info=%+v", okR, rInfo)

	srv2Ch := make(chan *fakeHandsetServer, 1)
	bridge.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		cl2, s2 := startRegisteredHandset(t, selfNum, peerContacts("worker-host", peerNum), ClientOptions{}, 32)
		trySend(srv2Ch, s2)
		return cl2, selfNum, 32, nil
	}, 20*time.Millisecond, 80*time.Millisecond)
	client1.Close()
	s2 := mustRecv(t, srv2Ch, 3*time.Second, "Bridge restart hook")

	d := mustRecv(t, s2.dialCh, 3*time.Second, "redial on handset #2")
	check(t, d.To == peerNum, "unexpected redial target %s", d.To)
	completeV2Hello(t, s2, nil, "answer", d.Call, peerID, peerNum, selfNum, &HostCapacity{MaxLocalWorkers: 32, FreeSlots: 32})
	replayed := waitForSayOp(t, s2, d.Call, OpTaskDispatch, 2*time.Second)
	check(t, replayed.TaskName == "t_persist" && replayed.MsgID != "", "replayed: %+v", replayed)

	s2.emitEvent(Event{Type: "hangup", Call: d.Call, From: peerNum})
	waitCondition(t, 2*time.Second, "circuit reconnecting", func() bool {
		info, ok := bridge.Federation.CircuitInfo(peerNum)
		return ok && info.State == CircuitReconnecting
	})
	expired := bridge.Federation.ReapExpiredRemoteLeases(time.Now().Add(10 * time.Minute))
	check(t, len(expired) == 1 && expired[0].TaskName == "t_persist" && reapedCount.Load() == 1, "reaped (%d): %+v", reapedCount.Load(), expired)

	for _, tc := range []struct {
		name         string
		v2           bool
		wantProto    int
		helloTimeout time.Duration
	}{{"RedialAfterCompletedV2Handshake", true, ComlinkProtoV2, 120 * time.Millisecond}, {"RedialAfterV1Timeout", false, ComlinkProtoV1, 80 * time.Millisecond}} {
		t.Run(tc.name, func(t *testing.T) {
			cl, srv := startRegisteredHandset(t, selfNum, peerContacts("peer", peerNum), ClientOptions{}, 32)
			br := startTestBridge(t, cl, nil, "", nil, FederationOptions{SelfNumber: selfNum, HelloTimeout: tc.helloTimeout, RedialBaseDelay: 20 * time.Millisecond, RedialMaxDelay: 60 * time.Millisecond})
			call1, err := br.Federation.RegisterRemoteMember(context.Background(), "sw-r", &swarm.MemberRecord{Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "peer"})
			must(t, err)
			<-srv.dialCh
			doHello := func(cid string) remoteOpMessage {
				if tc.v2 {
					return completeV2Hello(t, srv, nil, "answer", cid, peerID, peerNum, selfNum, nil)
				}
				srv.emitEvent(Event{Type: "answer", Call: cid, From: peerNum})
				return waitForSayOp(t, srv, cid, OpHostHello, 2*time.Second)
			}
			hello1 := doHello(call1)
			waitCircuitOnline(t, br.Federation, peerNum, tc.wantProto, tc.v2)

			srv.emitEvent(Event{Type: "hangup", Call: call1, From: peerNum})
			call2 := mustRecv(t, srv.dialCh, 2*time.Second, "redial call2").Call
			check(t, call2 != call1, "expected distinct redialed callID")
			must(t, br.Federation.DispatchRemoteTask(context.Background(), "sw-r", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{Name: "t_after_redial", TaskID: "tid-r", Generation: 1}, nil))
			hello2 := doHello(call2)
			check(t, hello2.HelloNonce != "" && hello2.HelloNonce != hello1.HelloNonce && waitForSayOp(t, srv, call2, OpTaskDispatch, 2*time.Second).TaskName == "t_after_redial", "redial flush/nonce failed")
			waitCircuitOnline(t, br.Federation, peerNum, tc.wantProto, tc.v2)
		})
	}
}

func TestDaemonIdentityPersistenceAndRestartReconnect(t *testing.T) {
	dataDir, selfNum, peerNum := t.TempDir(), testPeerNum("host", "1"), testPeerNum("peer", "2")
	fed1 := NewFederationBridgeWithOptions(nil, nil, FederationOptions{SelfNumber: selfNum, DataDir: dataDir})
	pub1 := fed1.DaemonPublic().ID()
	fed1.Close()
	st, err := os.Stat(filepath.Join(dataDir, FederationDaemonKeyFilename))
	check(t, pub1 != "" && err == nil && st.Mode().Perm() == 0o600, "persisted key: pub=%q err=%v st=%v", pub1, err, st)
	fed2 := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: selfNum, DataDir: dataDir})
	check(t, fed2.DaemonPublic().ID() == pub1, "persisted DaemonPublic mismatch")

	client, _, srv := startFakeHandset(t, selfNum, peerContacts("peer", peerNum))
	fed := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, DataDir: t.TempDir(), WorkspacePeersRaw: peerNum, RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 20 * time.Millisecond})
	peerID1, _ := mustID(t)
	peerID2, pub2 := mustID(t)
	peerID3, _ := mustID(t)
	call1, call2 := strings.Repeat("a", 64), strings.Repeat("b", 64)

	hello1 := completeV2Hello(t, srv, fed, "ring", call1, peerID1, peerNum, selfNum, nil)
	waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: call1, From: peerNum, Text: buildPeerSignedHello(t, peerID3, peerNum, selfNum, generateRandomHex(32), hello1.HelloNonce, nil)})
	check(t, mustRecv(t, srv.hangupCh, 2*time.Second, "mid-circuit key change hangup") == call1, "mid-circuit hangup mismatch")

	fed.HandleEvent(context.Background(), Event{Type: "hangup", Call: call1, From: peerNum})
	completeV2Hello(t, srv, fed, "ring", call2, peerID2, peerNum, selfNum, nil)
	waitCondition(t, 2*time.Second, "call2 online with peerID2", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitOnline && info.HelloVerified && info.PeerPubID == pub2.ID()
	})
}

func TestOutboundTransferCache_SuppressesAckStorm(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	cache := newOutboundTransferCache(5 * time.Minute)
	cache.nowFunc = func() time.Time { return now }
	frames := make([]ChunkFrame, 10)
	for i := range frames {
		frames[i] = ChunkFrame{TransferID: "xfer-storm", Index: i, Total: 10, Kind: ChunkKindGitBundle}
	}
	peer, allIdx := "corp0001peer", []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	cache.Put("xfer-storm", &outboundTransfer{peerNumber: peer, swarmID: "swm-1", memberName: "w1", taskName: "t1", kind: ChunkKindGitBundle, totalBytes: 400 * 1024, frames: frames})
	take := func(upTo int, miss ...int) []ChunkFrame {
		got, _, _, _, ok := cache.TakeRetransmitFrames("xfer-storm", peer, upTo, miss)
		check(t, ok, "TakeRetransmitFrames(%d) ok=false", upTo)
		return got
	}
	check(t, len(take(1, allIdx[1:]...)) == 0, "expected 0 before MarkSendDone")
	cache.MarkSendDone("xfer-storm")
	for recvUpTo := 1; recvUpTo < 10; recvUpTo++ {
		check(t, len(take(recvUpTo, allIdx[recvUpTo:]...)) == 0, "recvUpTo=%d expected 0 trailing retransmits", recvUpTo)
	}
	got := take(1, 1, 1, 3, 4, 5, 6, 7, 8, 9)
	check(t, len(got) == 1 && got[0].Index == 1, "expected interior gap chunk 1, got %+v", got)
	now = now.Add(2 * time.Second)
	check(t, len(take(1, 1, 3, 4, 5, 6, 7, 8, 9)) == 0, "expected cooldown suppress")
	now = now.Add(DefaultChunkRetransmitCooldown)
	got = take(9, 9)
	check(t, len(got) == 1 && got[0].Index == 9, "expected stalled chunk 9 after cooldown, got %+v", got)
	cache.MarkPeerResumed(peer)
	check(t, len(take(8, 8, 9)) == 2 && len(take(8, 8, 9)) == 0, "redial resume/bypass check failed")
}

func TestHandleArtifactChunk_EmitsOnlyTerminalAck(t *testing.T) {
	selfNum, peerNum, callID := testPeerNum("acktest0", "a"), testPeerNum("acktest0", "b"), strings.Repeat("c", 64)
	client, _, srv := startFakeHandset(t, selfNum, peerContacts("peer", peerNum))
	fed := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, DataDir: t.TempDir(), AllowedParentsRaw: peerNum, MaxTransferBytes: 4 << 20})
	peerID, _ := mustID(t)
	completeV2Hello(t, srv, fed, "ring", callID, peerID, peerNum, selfNum, nil)
	waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)
	_ = waitForSayOp(t, srv, callID, OpHostHello, 2*time.Second)
	frames, _, err := SplitIntoChunks("xfer-term-ack", ChunkKindGitBundle, bytes.Repeat([]byte("chunk-ack-storm-regression-"), 4000), 0)
	check(t, err == nil && len(frames) == 3, "SplitIntoChunks: len=%d err=%v", len(frames), err)
	for i := range 2 {
		handleSayJSON(fed, callID, peerNum, remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "swm-ack", MemberName: "w1", TaskName: "t1", Chunk: &frames[i]})
	}
	assertNoRecv(t, srv.sayCh, 120*time.Millisecond, "intermediate ACK")
	handleSayJSON(fed, callID, peerNum, remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "swm-ack", MemberName: "w1", TaskName: "t1", Chunk: &frames[2]})
	ackOp := waitForSayOp(t, srv, callID, OpArtifactAck, 2*time.Second)
	check(t, ackOp.Ack != nil && ackOp.Ack.Complete && ackOp.Ack.TransferID == "xfer-term-ack", "terminal ACK: %+v", ackOp.Ack)
}

func TestReapExpiredRemoteLeases_MeasuresDisconnectDurationNotTaskAge(t *testing.T) {
	selfNum, peerNum := testPeerNum("reapdur0", "a"), testPeerNum("reapdur0", "b")
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber:         selfNum,
		DataDir:            t.TempDir(),
		RemoteLeaseTimeout: 5 * time.Minute,
	})
	t0 := time.Now().UTC().Add(-8 * time.Minute)
	fed.mu.Lock()
	fed.circuits[peerNum] = &hostCircuit{
		peerNumber:   peerNum,
		peerSpec:     peerNum,
		state:        CircuitOnline,
		protoVersion: ComlinkProtoV2,
		streams:      make(map[streamKey]*virtualStream),
		lastActivity: time.Now().UTC(),
	}
	fed.operations.recordDispatch(RemoteDispatchRecord{
		SwarmID:      "swm-long",
		MemberName:   "w1",
		TaskName:     "t_long",
		Generation:   1,
		PeerNumber:   peerNum,
		DispatchedAt: t0,
	})
	fed.mu.Unlock()

	// Brief handset reconnect blip on an 8-minute-old healthy task MUST NOT reap immediately.
	fed.MarkAllReconnecting()
	fed.mu.Lock()
	firstDisc := fed.circuits[peerNum].disconnectedAt
	fed.mu.Unlock()
	check(t, !firstDisc.IsZero(), "expected MarkAllReconnecting to stamp disconnectedAt")

	expired := fed.ReapExpiredRemoteLeases(firstDisc.Add(15 * time.Second))
	check(t, len(expired) == 0, "brief 15s reconnect blip must not reap 8m-old task, got %+v", expired)

	// Repeated MarkAllReconnecting flaps while still offline MUST NOT reset disconnectedAt.
	time.Sleep(15 * time.Millisecond)
	fed.MarkAllReconnecting()
	fed.mu.Lock()
	secondDisc := fed.circuits[peerNum].disconnectedAt
	fed.mu.Unlock()
	check(t, secondDisc.Equal(firstDisc), "repeated MarkAllReconnecting reset disconnectedAt (%v -> %v)", firstDisc, secondDisc)

	// Once the circuit has genuinely stayed unrecovered past RemoteLeaseTimeout (5m), reap cleanly.
	expired = fed.ReapExpiredRemoteLeases(firstDisc.Add(5*time.Minute + 5*time.Second))
	check(t, len(expired) == 1 && expired[0].TaskName == "t_long", "expected sustained >5m outage to reap lease, got %+v", expired)
}
