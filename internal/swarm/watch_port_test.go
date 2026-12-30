package swarm

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

type watchTestEscNotifier struct {
	mu     sync.Mutex
	events []EscalationEvent
}

func (n *watchTestEscNotifier) NotifyEscalation(ev EscalationEvent) {
	n.mu.Lock()
	n.events = append(n.events, ev)
	n.mu.Unlock()
}

func (n *watchTestEscNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.events)
}

func TestWatchPort_FariCheckGeneratedAndDecisions(t *testing.T) {
	fariSrc, err := os.ReadFile("watch_port.fari")
	noErr(t, err, "read watch_port.fari")
	genSrc, err := os.ReadFile("watch_port_gen.go")
	noErr(t, err, "read watch_port_gen.go")
	noErr(t, faribuild.CheckGenerated("swarm", fariSrc, genSrc), "CheckGenerated(watch_port)")

	for _, rc := range []string{
		WatchEscalationDispatchUnmatchable,
		WatchEscalationDispatchPaused,
		WatchEscalationRemoteLeaseOrphaned,
		WatchEscalationHeldFrontierIdle,
		WatchEscalationLocalLeaseUnstarted,
		WatchEscalationReviewStalled,
		WatchEscalationBridgeUnavailable,
		WatchEscalationBridgeZeroOnlinePeers,
		WatchEscalationBridgeReconnectExhausted,
		WatchEscalationAccordVoterIncapable,
		WatchEscalationAccordQuorumStalled,
		WatchEscalationUnresolvedAttentionStall,
		WatchEscalationDeadLetterStall,
		WatchEscalationCoordinatorZeroProgress,
		WatchEscalationDeadlineExceeded,
		WatchEscalationConfirmedTerminalLoss,
		WatchEscalationConfirmedExplicitRelease,
		WatchEscalationConfirmedAuthorizedRevoke,
		WatchEscalationOrphanLease,
		WatchEscalationSafetyHold,
		WatchEscalationDissentHeld,
		WatchEscalationIncidentOpened,
		WatchEscalationClockRegression,
		WatchEscalationProofInvalid,
		WatchEscalationProofMissing,
		WatchEscalationPreconditionRequired,
		WatchEscalationCapabilityMissing,
		WatchEscalationRejected,
		WatchEscalationDispatchUnknown,
		WatchEscalationSupervisorEscalated,
	} {
		res, err := WatchPortEscalationReason(WatchPortEscalationReasonInput{ReasonCode: rc})
		noErr(t, err, "WatchPortEscalationReason", rc)
		wantEq(t, res.Ruling, "grant", rc)
		wantEq(t, res.Value, "allow", rc)
	}
	resBad, err := WatchPortEscalationReason(WatchPortEscalationReasonInput{ReasonCode: "arbitrary_reason"})
	noErr(t, err, "WatchPortEscalationReason(bad)")
	wantEq(t, resBad.Ruling, "deny", "unsupported reason must deny")

	allowIn := WatchPortProbeFencingInput{
		SwarmActive:     true,
		GenerationMatch: true,
		EpochMatch:      true,
		SodOk:           true,
		HasAssignment:   true,
	}
	resAllow, err := WatchPortProbeFencing(allowIn)
	noErr(t, err, "WatchPortProbeFencing(allow)")
	wantEq(t, resAllow.Value, "allow", "valid assignment allows probe")

	staleIn := allowIn
	staleIn.EpochMatch = false
	resStale, err := WatchPortProbeFencing(staleIn)
	noErr(t, err, "WatchPortProbeFencing(stale)")
	wantEq(t, resStale.Value, "conflict_stale", "epoch mismatch fails fenced")

	sodIn := allowIn
	sodIn.SodOk = false
	resSod, err := WatchPortProbeFencing(sodIn)
	noErr(t, err, "WatchPortProbeFencing(sod)")
	wantEq(t, resSod.Value, "deny_sod", "SoD violation rejected")
}

func TestWatchSwarms_RedactedActiveIDsAndVerifiedLineageOnly(t *testing.T) {
	h := newFastHarness(t)
	root := h.initSwarm("coord-ws-root", "Secret Root Title", "Secret Root Goal")
	wParent := root.spawn("w-parent", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "secret worker brief"
	})
	root.task("t_parent_secret", "secret parent task")
	root.claim("t_parent_secret", wParent.Name)

	child := root.sprout(wParent.Name, "t_parent_secret", "Secret Child Title")

	// Also create a second root swarm and forge metadata-only ParentSwarmID/ChildSwarmIDs.
	forgedParent := h.initSwarm("coord-ws-forged-p", "Forged Parent Title", "Forged Goal")
	forgedChild := h.initSwarm("coord-ws-forged-c", "Forged Child Title", "Forged Child Goal")
	pTask := forgedParent.task("t_fake", "fake parent task")
	pLS := forgedParent.live()
	pLS.mu.Lock()
	if cur := pLS.aggregate.Task(pTask.Name); cur != nil {
		cur.ChildSwarmIDs = []string{forgedChild.id}
	}
	pLS.mu.Unlock()
	cLS := forgedChild.live()
	cLS.mu.Lock()
	cLS.aggregate.InstallChildLineage(&SwarmLineage{
		ParentSwarmID:  forgedParent.id,
		ParentTaskName: "t_fake",
		ParentTaskID:   pTask.TaskID,
		Depth:          1,
	})
	cLS.mu.Unlock()

	snap, err := h.mgr.WatchSwarms(h.ctx)
	noErr(t, err, "WatchSwarms")

	raw, err := json.Marshal(snap)
	noErr(t, err, "marshal WatchSwarms")
	body := string(raw)
	for _, secret := range []string{"Secret Root Title", "Secret Child Title", "Secret Root Goal", "t_parent_secret", "w-parent", "t_fake", "secret worker brief"} {
		if strings.Contains(body, secret) {
			t.Fatalf("WatchSwarms leaked confidential string %q in %s", secret, body)
		}
	}

	byID := make(map[string]WatchSwarmSummary, len(snap.Swarms))
	for _, s := range snap.Swarms {
		byID[s.SwarmID] = s
	}
	if byID[child.id].ParentSwarmID != root.id || byID[child.id].Lineage == nil || byID[child.id].Lineage.ParentSwarmID != root.id {
		t.Fatalf("expected cryptographically verified lineage on child %s -> root %s, got %+v", child.id, root.id, byID[child.id])
	}
	if !slices.Contains(byID[root.id].ChildSwarmIDs, child.id) {
		t.Fatalf("expected verified child %s in root.ChildSwarmIDs, got %+v", child.id, byID[root.id].ChildSwarmIDs)
	}
	if byID[forgedChild.id].ParentSwarmID != "" || byID[forgedChild.id].Lineage != nil {
		t.Fatalf("forged metadata-only parent lineage must be stripped, got %+v", byID[forgedChild.id])
	}
	if len(byID[forgedParent.id].ChildSwarmIDs) != 0 {
		t.Fatalf("forged child link must not appear on parent, got %+v", byID[forgedParent.id].ChildSwarmIDs)
	}
}

func TestWatchObligations_RedactionTagsRemoteLeasesAccordBridge(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-ob", "Canary Swarm Title", "Canary Goal Purpose")
	w1 := f.spawn("worker-canary-tag", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "canary brief"
		r.CapabilityTags = []string{"go"}
	})
	v1 := f.spawn("ver-canary-local", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.Brief = "canary verifier"
		r.StartParked = true
	})
	vRemote := f.spawn("ver-canary-remote", RoleVerifier, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "canary remote"
		r.StartParked = true
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-alpha"
		r.HostKind = TransportComlink
	})

	// Task with reported review awaiting v1 + task with unmatched capability tag + active remote lease.
	f.task("task_canary_review", "canary review prompt", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
		r.OwnedPaths = []string{"canary/path/file.go"}
	})
	f.claim("task_canary_review", w1.Name)
	f.report(w1.Name, "task_canary_review", "canary artifact payload text")

	// Unclaimed ready task whose required capability tag does not match any worker.
	f.task("task_canary_unmatchable", "canary accelerator task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
		r.CapabilityTags = []string{"fpga-matrix-only"}
	})

	// Active remote Comlink worker lease.
	wRemote := f.spawn("worker-remote-canary", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "remote worker"
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-alpha"
		r.HostKind = TransportComlink
	})
	f.task("task_remote_lease", "canary remote task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("task_remote_lease", wRemote.Name)

	// Mark remote reviewer MCP-detached to exercise Accord voter capability & remote lease checks.
	ls := f.live()
	ls.mu.Lock()
	members := ls.aggregate.Members()
	if mRem := members[vRemote.Name]; mRem != nil {
		mRem.State = MemberStateMCPDetached
		ls.aggregate.RestoreMembers(members)
	}
	ls.mu.Unlock()

	bridge := &FederationLifecycleStatus{
		Configured: true,
		State:      "reconnecting",
		Attempt:    3,
		LastError:  "canary-raw-tls-error-internal-url",
	}
	obSnap, err := h.mgr.WatchObligations(h.ctx, f.id, bridge)
	noErr(t, err, "WatchObligations")

	raw, err := json.Marshal(obSnap)
	noErr(t, err, "marshal WatchObligations")
	body := string(raw)

	for _, forbidden := range []string{
		"task_canary_review", "task_canary_unmatchable", "task_remote_lease",
		"worker-canary-tag", "ver-canary-local", "ver-canary-remote", "worker-remote-canary",
		"canary review prompt", "canary artifact payload text", "canary/path/file.go",
		"canary-raw-tls-error-internal-url", "fpga-matrix-only",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("WatchObligations leaked forbidden string %q in %s", forbidden, body)
		}
	}

	var sawReview, sawTagMismatch, sawRemoteLease, sawAccordIncapable, sawBridge bool
	for _, ob := range obSnap.Obligations {
		if !IsLowerHex64(ob.ObligationID) {
			t.Fatalf("obligation_id %q is not 64 lowercase hex", ob.ObligationID)
		}
		switch ob.Class {
		case WatchClassReviewSlot:
			sawReview = true
		case WatchClassReadyTask:
			if ob.TagMismatch && ob.ReasonCode == WatchEscalationDispatchUnmatchable && ob.RejectedReasonCounts["tag_mismatch"] > 0 && ob.EligibleWorkers == 0 {
				sawTagMismatch = true
			}
		case WatchClassRemoteLease:
			sawRemoteLease = true
		case WatchClassAccordVoter:
			if ob.AccordCapable != nil && !*ob.AccordCapable && ob.ReasonCode == WatchEscalationAccordVoterIncapable {
				sawAccordIncapable = true
			}
		case WatchClassBridge:
			if ob.ReasonCode == WatchEscalationBridgeUnavailable {
				sawBridge = true
			}
		}
	}
	if !sawReview || !sawTagMismatch || !sawRemoteLease || !sawAccordIncapable || !sawBridge {
		t.Fatalf("missing expected obligation classes: review=%v tagMismatch=%v remoteLease=%v accordIncapable=%v bridge=%v obs=%+v",
			sawReview, sawTagMismatch, sawRemoteLease, sawAccordIncapable, sawBridge, obSnap.Obligations)
	}
	var rawSnap struct {
		Obligations []map[string]any `json:"obligations"`
	}
	noErr(t, json.Unmarshal(raw, &rawSnap), "unmarshal raw WatchObligations")
	foundDispatchEligibleZero := false
	for _, obMap := range rawSnap.Obligations {
		if obMap["class"] == WatchClassReadyTask && obMap["tag_mismatch"] == true {
			val, hasKey := obMap["eligible_workers"]
			if !hasKey || val != float64(0) {
				t.Fatalf("dispatch tag_mismatch obligation must serialize eligible_workers=0, got %+v", obMap)
			}
			foundDispatchEligibleZero = true
		}
	}
	if !foundDispatchEligibleZero {
		t.Fatalf("missing serialized dispatch tag_mismatch obligation with eligible_workers=0 in %s", body)
	}
	if !obSnap.Bridge.HasError || obSnap.Bridge.State != "reconnecting" || obSnap.Bridge.Attempt != 3 {
		t.Fatalf("unexpected redacted bridge status: %+v", obSnap.Bridge)
	}
}

func TestProbeWatchObligation_FencedExistingAndOrphanLeaseNoSwaps(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-probe", "Watch Probe Test", "Verify fenced ProbeSilentReviewSlot execution")
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
	v2 := f.spawn("v2", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_probe", "probe test", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name, v2.Name}
	})
	f.claim("t_probe", w1.Name)
	f.report(w1.Name, "t_probe", "report content")

	obSnap, err := h.mgr.WatchObligations(h.ctx, f.id, nil)
	noErr(t, err, "WatchObligations")

	var targetOb WatchObligation
	for _, ob := range obSnap.Obligations {
		if ob.Class == WatchClassReviewSlot && ob.ProbeEligible {
			targetOb = ob
			break
		}
	}
	if targetOb.ObligationID == "" {
		t.Fatalf("expected at least one probe-eligible %s obligation: %+v", WatchClassReviewSlot, obSnap.Obligations)
	}

	// 1. Stale epoch returns ErrWatchConflict without probing.
	if _, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, targetOb.ObligationID, targetOb.Generation, targetOb.Epoch+99, "probe-stale"); !errors.Is(err, ErrWatchConflict) {
		t.Fatalf("stale epoch err = %v, want ErrWatchConflict", err)
	}

	// 2. Valid fenced probe triggers real ProbeSilentReviewSlot without swapping reviewers.
	ls := f.live()
	ls.mu.RLock()
	slot0 := ls.aggregate.Task("t_probe").ReviewSlotState.Slots[0]
	slot1 := ls.aggregate.Task("t_probe").ReviewSlotState.Slots[1]
	ls.mu.RUnlock()
	ob0 := WatchObligationID(WatchClassReviewSlot, f.id, "t_probe\x00"+slot0.SlotID)
	ob1 := WatchObligationID(WatchClassReviewSlot, f.id, "t_probe\x00"+slot1.SlotID)

	res, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, ob0, targetOb.Generation, slot0.CurrentEpoch, "probe-valid-1")
	noErr(t, err, "ProbeWatchObligation(valid)")
	if res.Action != "rewoken" || res.OrphanLease {
		t.Fatalf("unexpected probe result: %+v", res)
	}
	// Verify reviewer assignment remained unchanged (no swap).
	snap := f.state()
	if snap.Tasks["t_probe"].ReviewSlotState == nil || len(snap.Tasks["t_probe"].ReviewSlotState.Slots) != 2 {
		t.Fatalf("unexpected review slot state after probe: %+v", snap.Tasks["t_probe"].ReviewSlotState)
	}

	// 3. Verified orphan lease (MCP-detached / killed LS conversation): allowed under fence, zero swaps.
	ls.mu.Lock()
	members := ls.aggregate.Members()
	om := members[slot1.CurrentMember]
	slot1Conv := om.ConversationID
	om.State = MemberStateMCPDetached
	ls.aggregate.RestoreMembers(members)
	ls.mu.Unlock()
	h.ls.setKilled(slot1Conv, true)
	orphanRes, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, ob1, targetOb.Generation, slot1.CurrentEpoch, "probe-orphan-1")
	noErr(t, err, "ProbeWatchObligation(orphan)")
	if !orphanRes.OrphanLease || orphanRes.Action != "confirmed_loss" {
		t.Fatalf("expected orphan probe confirmation without swap, got %+v", orphanRes)
	}

	// 4. SoD violation (reviewer with worker SoD tag) rejected with ErrWatchForbidden.
	ls.mu.Lock()
	members2 := ls.aggregate.Members()
	if rm := members2[slot0.CurrentMember]; rm != nil {
		rm.CapabilityTags = append(rm.CapabilityTags, capabilityTagSoDPrefix+ActorClassWorker)
		ls.aggregate.RestoreMembers(members2)
	}
	ls.mu.Unlock()
	if _, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, ob0, targetOb.Generation, slot0.CurrentEpoch, "probe-sod-1"); !errors.Is(err, ErrWatchForbidden) {
		t.Fatalf("SoD violation err = %v, want ErrWatchForbidden", err)
	}
}

func TestEscalateWatchAttention_TypedCoordinatorOnlyAndForgedParent(t *testing.T) {
	escNotif := &watchTestEscNotifier{}
	h := newFastHarness(t)
	h.mgr.SetEscalationNotifier(escNotif)

	root := h.initSwarm("coord-esc-root", "Root Swarm", "Root Goal")
	wParent := root.spawn("w-p", RoleWorker, "pro")
	root.task("t_child_host", "host child")
	root.claim("t_child_host", wParent.Name)
	child := root.sprout(wParent.Name, "t_child_host", "Child Swarm")

	unlinked := h.initSwarm("coord-unlinked", "Unlinked Swarm", "Other Goal")
	// Forge parent metadata without cryptographic DelegationGrant/child_swarm_sprouted proof.
	uTask := unlinked.task("t_forged", "fake child host")
	uLS := unlinked.live()
	uLS.mu.Lock()
	if cur := uLS.aggregate.Task(uTask.Name); cur != nil {
		cur.ChildSwarmIDs = []string{child.id}
	}
	uLS.mu.Unlock()

	eff1 := strings.Repeat("a", 64)
	res, err := h.mgr.EscalateWatchAttention(h.ctx, child.id, WatchEscalationDispatchUnmatchable, root.id, eff1)
	noErr(t, err, "EscalateWatchAttention(verified parent)")
	if !res.CoordinatorWoken || !res.ParentNotified || res.VerifiedParentDepth != 1 {
		t.Fatalf("unexpected escalate result: %+v", res)
	}
	if escNotif.count() != 0 {
		t.Fatalf("coordinator-only escalation triggered %d human EscalationNotifier events, want 0", escNotif.count())
	}

	// Forged parent_swarm_id fails closed with ErrWatchForgedLineage.
	eff2 := strings.Repeat("b", 64)
	if _, err := h.mgr.EscalateWatchAttention(h.ctx, child.id, WatchEscalationReviewStalled, unlinked.id, eff2); !errors.Is(err, ErrWatchForgedLineage) {
		t.Fatalf("forged parent err = %v, want ErrWatchForgedLineage", err)
	}
}

func TestProbeWatchObligation_ErrorPropagatesSanitizedAndPreservesLSError(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-probe-err", "Watch Probe Err Test", "Verify ProbeWatchObligation propagates non-ls_error failures")
	w1 := f.spawn("w-secret-err", RoleWorker, "pro")
	v1 := f.spawn("v-secret-err", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_secret_probe_fail", "probe fail test", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_secret_probe_fail", w1.Name)
	f.report(w1.Name, "t_secret_probe_fail", "report content")

	ls := f.live()
	ls.mu.RLock()
	slot0 := ls.aggregate.Task("t_secret_probe_fail").ReviewSlotState.Slots[0]
	gen := ls.aggregate.Task("t_secret_probe_fail").Generation
	ls.mu.RUnlock()
	obID := WatchObligationID(WatchClassReviewSlot, f.id, "t_secret_probe_fail\x00"+slot0.SlotID)

	// 1. LS RPC error still returns ls_error cleanly without failing ProbeWatchObligation.
	h.ls.setTrajErr(errors.New("secret-ls-rpc-failure"))
	lsErrRes, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, obID, gen, slot0.CurrentEpoch, "probe-ls-err")
	noErr(t, err, "ProbeWatchObligation(ls_error)")
	wantEq(t, lsErrRes.Action, "ls_error", "ls_error action preserved")
	h.ls.setTrajErr(nil)

	// 2. When LS reports Killed and MarkReviewerConfirmedLoss fails to persist,
	// ProbeWatchObligation MUST return sanitized ErrWatchProbeUnavailable instead of swallowing pErr.
	h.ls.setKilled(v1.ConversationID, true)
	lossPath := h.mgr.reviewPort.confirmedLossPath
	_ = os.RemoveAll(lossPath)
	noErr(t, os.MkdirAll(filepath.Join(lossPath, "block"), 0o700), "block confirmed_loss.json")

	_, err = h.mgr.ProbeWatchObligation(h.ctx, f.id, obID, gen, slot0.CurrentEpoch, "probe-loss-fail")
	if !errors.Is(err, ErrWatchProbeUnavailable) {
		t.Fatalf("ProbeWatchObligation error = %v, want ErrWatchProbeUnavailable", err)
	}
	for _, secret := range []string{"v-secret-err", "t_secret_probe_fail", "confirmed_loss.json", "directory"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("ProbeWatchObligation error leaked %q: %v", secret, err)
		}
	}
}

func TestWatchPort_E1MetaAndE2HeldFrontierAndLocalLeaseProbe(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-e1e2", "E1 E2 Test", "Verify E1 metadata resolution and E2 held/local-lease obligations")
	wLocal := f.spawn("w-local", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)

	f.task("t_local_lease", "active local lease task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	_, claimErr := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_local_lease",
		Assignee:     wLocal.Name,
		SuppressWake: true,
	})
	noErr(t, claimErr, "ClaimTask(t_local_lease)")

	// Simulate an unstarted/waiting local member holding an active lease.
	ls := f.live()
	ls.mu.Lock()
	members := ls.aggregate.Members()
	if m := members[wLocal.Name]; m != nil {
		m.State = MemberStateWaiting
		ls.aggregate.RestoreMembers(members)
	}
	ls.mu.Unlock()

	f.task("t_held_ready", "ready held task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	_, err := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_ready"})
	noErr(t, err, "HoldTask(t_held_ready)")

	obSnap, err := h.mgr.WatchObligations(h.ctx, f.id, nil)
	noErr(t, err, "WatchObligations(E2)")
	wantEq(t, obSnap.HeldReadyCount, 1, "held_ready_count")

	var localOb, heldOb WatchObligation
	for _, ob := range obSnap.Obligations {
		if ob.LeaseActive {
			localOb = ob
		}
		if ob.HeldReady {
			heldOb = ob
		}
	}
	wantTrue(t, localOb.ObligationID != "" && !localOb.MemberWorking && localOb.ProbeEligible && localOb.ReasonCode == WatchEscalationLocalLeaseUnstarted, "local lease obligation: %+v", localOb)
	wantTrue(t, heldOb.ObligationID != "" && heldOb.State == "waiting_hold" && heldOb.ReasonCode == WatchEscalationHeldFrontierIdle, "held ready obligation: %+v", heldOb)

	// Probe active local task lease -> re-delivers deduplicated claim wake without swapping lease.
	beforeWakes := len(h.ls.sentFor(wLocal.ConversationID))
	pRes, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, localOb.ObligationID, localOb.Generation, localOb.Epoch, "probe-local-1")
	noErr(t, err, "ProbeWatchObligation(local lease)")
	wantEq(t, pRes.Action, "rewoken", "local lease probe action")
	wantEq(t, f.state().Tasks["t_local_lease"].Assignee, wLocal.Name, "lease assignee preserved")
	h.ls.waitSentContains(t, wLocal.ConversationID, "WATCH LEASE PROBE", 2*time.Second)
	wantTrue(t, len(h.ls.sentFor(wLocal.ConversationID)) > beforeWakes, "claim wake delivered")

	// When member is working or killed, local lease probe must conflict cleanly.
	ls.mu.Lock()
	members2 := ls.aggregate.Members()
	if m := members2[wLocal.Name]; m != nil {
		m.State = MemberStateWorking
		ls.aggregate.RestoreMembers(members2)
	}
	ls.mu.Unlock()
	if _, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, localOb.ObligationID, localOb.Generation, localOb.Epoch, "probe-local-working"); !errors.Is(err, ErrWatchConflict) {
		t.Fatalf("working local lease probe err = %v, want ErrWatchConflict", err)
	}
	ls.mu.Lock()
	members3 := ls.aggregate.Members()
	if m := members3[wLocal.Name]; m != nil {
		m.State = MemberStateKilled
		ls.aggregate.RestoreMembers(members3)
	}
	ls.mu.Unlock()
	if _, err := h.mgr.ProbeWatchObligation(h.ctx, f.id, localOb.ObligationID, localOb.Generation, localOb.Epoch, "probe-local-killed"); !errors.Is(err, ErrWatchConflict) {
		t.Fatalf("killed local lease probe err = %v, want ErrWatchConflict", err)
	}

	// E1 metadata validation + local obligation resolution into Detail and coordinator actionPrompt.
	if _, err := h.mgr.EscalateWatchAttentionWithMeta(h.ctx, f.id, WatchEscalationHeldFrontierIdle, "", strings.Repeat("a", 64), WatchEscalateMeta{ObligationID: "bad"}); !errors.Is(err, ErrWatchInvalidInput) {
		t.Fatalf("bad obligation_id err = %v, want ErrWatchInvalidInput", err)
	}
	if _, err := h.mgr.EscalateWatchAttentionWithMeta(h.ctx, f.id, WatchEscalationHeldFrontierIdle, "", strings.Repeat("a", 64), WatchEscalateMeta{Watcher: "bad"}); !errors.Is(err, ErrWatchInvalidInput) {
		t.Fatalf("bad watcher err = %v, want ErrWatchInvalidInput", err)
	}
	gen, epoch, attempt := uint64(1), uint64(1), uint64(2)
	eff := strings.Repeat("c", 64)
	beforeCoord := len(h.ls.sentFor(f.coordConv))
	_, err = h.mgr.EscalateWatchAttentionWithMeta(h.ctx, f.id, WatchEscalationHeldFrontierIdle, "", eff, WatchEscalateMeta{
		ObligationID: heldOb.ObligationID,
		Watcher:      "dispatchwatch",
		Generation:   &gen,
		Epoch:        &epoch,
		Attempt:      &attempt,
	})
	noErr(t, err, "EscalateWatchAttentionWithMeta")
	h.ls.waitSentContains(t, f.coordConv, "reason_code=held_frontier_idle", 2*time.Second)
	h.ls.waitSentContains(t, f.coordConv, "t_held_ready", 2*time.Second)
	wantTrue(t, len(h.ls.sentFor(f.coordConv)) > beforeCoord, "coordinator woken")
	st := f.state()
	var escEv AttentionEvent
	for _, a := range st.Attention {
		if a.ID == "watch-esc-"+eff[:24] {
			escEv = a
			break
		}
	}
	wantContains(t, escEv.Detail, "watcher=dispatchwatch", "detail includes watcher")
	wantContains(t, escEv.Detail, "task=t_held_ready", "detail resolves held task")
	wantContains(t, escEv.Detail, "attempt=2", "detail includes attempt")
}

func TestWatchSwarms_DoesNotHydrateColdTerminalSwarms(t *testing.T) {
	h := newTestHarness(t)
	done := h.initSwarm("coord-ws-cold", "Cold Watch Swarm", "Must not hydrate on WatchSwarms", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(done, "w1", RoleWorker, "auto")
	spawnParked(done, "v1", RoleVerifier, "auto")
	done.task("t1", "done work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	done.claim("t1", "w1")
	done.complete("t1", "w1", "v1", "ok")
	done.finish(SwarmStatusCompleted, true)

	live := h.initSwarm("coord-ws-live", "Live Watch Swarm", "Remains visible in WatchSwarms", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	live.task("t_live", "active", func(r *CreateTaskRequest) { r.ReadOnly = true })

	h.reopen()

	coldLS, err := h.mgr.getLiveRaw(done.id)
	noErr(t, err, "getLiveRaw(cold)")
	coldLS.mu.RLock()
	wantTrue(t, !coldLS.aggregate.Hydrated(), "cold swarm must start unhydrated")
	coldLS.mu.RUnlock()

	snap, err := h.mgr.WatchSwarms(h.ctx)
	noErr(t, err, "WatchSwarms")
	wantEq(t, len(snap.Swarms), 1, "WatchSwarms active count")
	wantEq(t, snap.Swarms[0].SwarmID, live.id, "WatchSwarms active ID")

	coldLS.mu.RLock()
	hydratedAfter := coldLS.aggregate.Hydrated()
	coldLS.mu.RUnlock()
	wantTrue(t, !hydratedAfter, "WatchSwarms must not hydrate cold historical swarm")

	h.mgr.histLRUMu.Lock()
	lruLen := len(h.mgr.histLRU)
	h.mgr.histLRUMu.Unlock()
	wantEq(t, lruLen, 0, "WatchSwarms must not populate historical LRU")
}
