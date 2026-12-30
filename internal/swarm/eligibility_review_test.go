package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func eligReviewTestModels() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
		mkInfo("Gemini 2.5 Pro", "gemini-2-5-pro", 100),
		mkInfo("Flash Lite", "flash-lite", 100),
		mkInfo("Review Specialist", "review-specialist", 100),
		mkInfo("Explorer Only", "explorer-only", 100),
	}
}

func newEligReviewHarness(t *testing.T, opts ...harnessOpt) *testHarness {
	t.Helper()
	all := append([]harnessOpt{withStoppedPromptSupervisor(), withStoppedWaker()}, opts...)
	h := newTestHarness(t, all...)
	if h.ls != nil {
		h.ls.setModels(eligReviewTestModels())
	}
	if h.mgr.bucketCtrl != nil {
		h.mgr.bucketCtrl.UpdateFromModels(eligReviewTestModels())
	}
	return h
}

func setMemberExplorerOnly(ls *liveSwarm, name string) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	editMemberFixtureLocked(ls, name, func(m *MemberRecord) {
		m.ModelEnum = "explorer-only"
		m.ModelLabel = "explorer-only"
		m.ModelRequested = "explorer-only"
		m.ModelFamily = "google"
		m.ProviderFamily = "google"
	})
}

func setMemberModelFixture(ls *liveSwarm, name, enum, label, req, family string) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	editMemberFixtureLocked(ls, name, func(m *MemberRecord) {
		m.ModelEnum = enum
		m.ModelLabel = label
		m.ModelRequested = req
		m.ModelFamily = family
		m.ProviderFamily = family
	})
}

func setMemberRemoteFixture(ls *liveSwarm, name, peer, enum, label, family string) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	editMemberFixtureLocked(ls, name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = peer
		m.ConversationID = "comlink:" + peer + ":" + name
		m.ModelEnum = enum
		m.ModelLabel = label
		m.ModelRequested = enum
		m.ModelFamily = family
		m.ProviderFamily = family
	})
}

func newEligReviewJournalFixture(t *testing.T, withReport, withReview bool) *swarmFixture {
	t.Helper()
	h := newEligReviewHarness(t)
	f := h.initSwarm("elig-journal-coord", "Eligibility Journal", "Verify recovery gating", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	f.spawn("worker", RoleWorker, "gpt-6-1-terra", parked)
	f.spawn("witness", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("task", "Journaled task", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.Witnesses = []string{"witness"}
	})
	f.claim("task", "worker", func(r *ClaimTaskRequest) { r.Witness = "witness" })
	if withReport {
		f.report("worker", "task", "completed deliverable")
	}
	if withReview {
		_, err := f.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: f.id, CallerConvID: f.conv("witness"), TaskName: "task", Assessment: "verified",
		})
		noErr(t, err, "witness review")
	}
	stopSurgeryFixtureBackground(t, h.mgr)
	return f
}

func TestEligibilityReview_CollabSupersedeDirectSendGated(t *testing.T) {
	h := newEligReviewHarness(t)
	f := h.initSwarm("conv-collab-coord", "Collab Gate", "Gate supersede direct sends", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gpt-6-3-astra", parked)
	vGood := f.spawn("v-good", RoleVerifier, "gpt-6-3-astra", parked)
	vDis := f.spawn("v-dis", RoleVerifier, "gemini-2-5-pro", parked)

	f.task("t1", "Primary task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/a.go"}
		r.Witnesses = []string{vBad.Name, vGood.Name, vDis.Name}
	})
	// Second reported task keeps memberHasOtherInFlightWork == true for vBad and vGood
	// so executeSiblingWitnessCancels takes the direct SendUserCascadeMessage branch.
	f.task("t2", "Secondary in-flight task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b.go"}
		r.Witnesses = []string{vBad.Name, vGood.Name}
	})
	f.claim("t1", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{vBad.Name, vGood.Name, vDis.Name} })
	f.report("w1", "t1", "done t1")
	f.claim("t2", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{vBad.Name, vGood.Name} })
	f.report("w1", "t2", "done t2")

	ls := f.live()
	setMemberExplorerOnly(ls, vBad.Name)

	badBefore := len(h.ls.sentFor(vBad.ConversationID))
	goodBefore := len(h.ls.sentFor(vGood.ConversationID))

	// 1. Ineligible vBad must receive 0 direct sends.
	// 2. Eligible vGood with stale prohibited cand.modelEnum must receive 0 direct sends.
	h.mgr.executeSiblingWitnessCancels([]siblingWitnessCancel{
		{swarmID: f.id, memberName: vBad.Name, convID: vBad.ConversationID, modelEnum: "gpt-6-3-astra", taskName: "t1", dissenter: vDis.Name, generation: 1, seq: 1},
		{swarmID: f.id, memberName: vGood.Name, convID: vGood.ConversationID, modelEnum: "explorer-only", taskName: "t1", dissenter: vDis.Name, generation: 1, seq: 2},
	})
	wantEq(t, len(h.ls.sentFor(vBad.ConversationID)), badBefore, "ineligible sibling must receive 0 supersede sends")
	wantEq(t, len(h.ls.sentFor(vGood.ConversationID)), goodBefore, "stale prohibited modelEnum override must receive 0 supersede sends")

	// 3. Eligible vGood with matching modelEnum still receives the supersede notice.
	h.mgr.executeSiblingWitnessCancels([]siblingWitnessCancel{
		{swarmID: f.id, memberName: vGood.Name, convID: vGood.ConversationID, modelEnum: vGood.ModelEnum, taskName: "t1", dissenter: vDis.Name, generation: 1, seq: 3},
	})
	sent := h.ls.sentFor(vGood.ConversationID)
	wantEq(t, len(sent), goodBefore+1, "eligible sibling should receive supersede notice")
	wantTrue(t, strings.Contains(sent[len(sent)-1].Prompt, "Supersede"), "expected supersede notice prompt")
}

func TestEligibilityReview_ExecutableMembersGated(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	h := newEligReviewHarness(t)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")
	noErr(t, h.mgr.LoadAgentRegistry(filepath.Join(repoRoot, "agents")), "LoadAgentRegistry")

	f := h.initSwarm("conv-exec-coord", "Exec Gate", "Gate executable reviews and wakes", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	wExec := f.spawn("w-exec", RoleWorker, "gpt-6-1-terra", parked)
	vExec := f.spawn("v-exec", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("t_exec", "Implement helper", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/exec.go"}
		r.Witnesses = []string{vExec.Name}
	})
	f.task("t_exec_w", "Active exec work", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/exec_w.go"}
		r.Witnesses = []string{vExec.Name}
	})
	f.claim("t_exec", w.Name, func(r *ClaimTaskRequest) { r.Witness = vExec.Name })
	f.report("w1", "t_exec", "artifact payload")
	f.claim("t_exec_w", wExec.Name, func(r *ClaimTaskRequest) { r.Witness = vExec.Name })

	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, vExec.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
		m.Agent = "zero-token-gate-witness"
		m.ConversationID = "exec:" + vExec.Name
		m.CapabilityTags = []string{"explorer-only"}
	})
	editMemberFixtureLocked(ls, wExec.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
		m.Agent = "brokered-verify-worker"
		m.ConversationID = "exec:" + wExec.Name
		m.ModelEnum = "explorer-only"
		m.ModelLabel = "explorer-only"
		m.ModelRequested = "explorer-only"
	})
	execSnap := cloneMember(ls.aggregate.Member(vExec.Name))
	wExecSnap := cloneMember(ls.aggregate.Member(wExec.Name))
	taskSnap := cloneTask(ls.aggregate.Task("t_exec"))
	ls.mu.Unlock()

	// deliverExecutableReview fails closed before execProcesses == nil check (TransportExec respects
	// reviewEligibilityLocked, e.g. explorer-only capability tag without verified parent linkage).
	if err := h.mgr.deliverExecutableReview(h.ctx, f.id, execSnap, taskSnap, "output"); err == nil {
		t.Fatal("expected error from deliverExecutableReview for ineligible exec witness")
	}

	// deliverExecutableReview also denies stale ineligible snapshot when live member is cleared.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, vExec.Name, func(m *MemberRecord) { m.CapabilityTags = nil })
	ls.mu.Unlock()
	if err := h.mgr.deliverExecutableReview(h.ctx, f.id, execSnap, taskSnap, "output"); err == nil {
		t.Fatal("expected error for stale ineligible exec review snapshot")
	}

	// deliverExecutableWake returns (true, err) and does not advance LastWokenSeq when ineligible
	// (both verifier via reviewEligibilityLocked and worker via eligibilityForTaskLocked).
	ls.mu.Lock()
	editMemberFixtureLocked(ls, vExec.Name, func(m *MemberRecord) { m.CapabilityTags = []string{"explorer-only"} })
	ls.mu.Unlock()
	handled, err := h.mgr.deliverExecutableWake(h.ctx, &swarmruntime.WakeObservation{
		SwarmID: f.id, MemberName: vExec.Name, ConversationID: execSnap.ConversationID,
		Seq: 99, Reason: "review",
	})
	wantTrue(t, handled && err != nil, "expected deliverExecutableWake verifier handled=true with err, got handled=%v err=%v", handled, err)
	wantEq(t, f.state().Members[vExec.Name].LastWokenSeq, uint64(0), "verifier LastWokenSeq must not advance on denied exec wake")

	handledW, errW := h.mgr.deliverExecutableWake(h.ctx, &swarmruntime.WakeObservation{
		SwarmID: f.id, MemberName: wExec.Name, ConversationID: wExecSnap.ConversationID,
		ModelEnum: "explorer-only", Seq: 99, Reason: "work",
	})
	wantTrue(t, handledW && errW != nil, "expected deliverExecutableWake worker handled=true with err, got handled=%v err=%v", handledW, errW)
	wantEq(t, f.state().Members[wExec.Name].LastWokenSeq, uint64(0), "worker LastWokenSeq must not advance on denied exec wake")

	// resumeExecutableReviews skips ineligible exec verifier before unmarshaling LastVerifiedReceipt.
	// Using valid JSON "123" (wrong shape for savedReport) guarantees json.Unmarshal would fail if reached.
	now := time.Now().UTC()
	payloadHash, err := h.mgr.operationJournal.PutPayload(f.id, []byte("{}"))
	noErr(t, err, "put payload")
	opRec, err := h.mgr.operationJournal.Begin(state.OperationRecord{
		FormatVersion:      state.OperationFormatVersion,
		Revision:           1,
		OperationID:        "op-exec-resume-1",
		RootSwarmID:        f.id,
		SwarmID:            f.id,
		Kind:               reportOperationKind,
		Actor:              w.Name,
		FenceOwner:         w.Name,
		TaskName:           "t_exec",
		ExpectedGeneration: taskSnap.Generation,
		Phase:              state.OperationIntended,
		PayloadHash:        payloadHash,
		CreatedAt:          now,
		UpdatedAt:          now,
	})
	noErr(t, err, "begin report op")
	opRec.Revision++
	opRec.Phase = state.OperationDispatching
	opRec, err = h.mgr.operationJournal.Advance(opRec, 1)
	noErr(t, err, "advance dispatching")
	badReceipt := []byte("123")
	opRec.Revision++
	opRec.Phase = state.OperationConfirmed
	opRec.LastVerifiedReceipt = badReceipt
	opRec.ReceiptHash = state.OperationDigest(badReceipt)
	_, err = h.mgr.operationJournal.Advance(opRec, 2)
	noErr(t, err, "advance confirmed")
	if err := h.mgr.resumeExecutableReviews(h.ctx); err != nil {
		t.Fatalf("expected resumeExecutableReviews to skip ineligible exec verifier cleanly, got %v", err)
	}
}

func TestEligibilityReview_HealerAndLivenessRecoveryGated(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	h := newEligReviewHarness(t, withClock(t0))
	fed := newWatchProbeFedMock(onlinePeer("peer-h1"))
	h.mgr.SetFederationDispatcher(fed)

	parent := h.initSwarm("conv-healer-p", "Healer Parent", "Host verifier pool", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
	pv := parent.spawn("pv-root", RoleVerifier, "gemini-2-5-pro", parked)
	parent.task("pt", "Parent scope", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/"}
		r.Witnesses = []string{pv.Name}
	})
	parent.claim("pt", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pv.Name })

	f := parent.sprout(pw.Name, "pt", "Healer Child", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Verify healer and liveness gating"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"pkg/"}
		r.TTLSeconds = 3600
	})
	healer := f.spawn("h1", RoleHealer, "gpt-6-1-terra", parked)
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	vStalled := f.spawn("v-stalled", RoleVerifier, "gemini-2-5-pro", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gemini-2-5-pro", parked)
	vGood := f.spawn("v-good", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_heal", "Heal target", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/h.go"}
		r.Witnesses = []string{vStalled.Name}
	})
	f.task("t_pending", "Pre-claim task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/p.go"}
		r.Witnesses = []string{vStalled.Name}
	})
	f.claim("t_heal", w.Name, func(r *ClaimTaskRequest) { r.Witness = vStalled.Name })
	f.report("w1", "t_heal", "done")

	ls := f.live()
	setMemberExplorerOnly(ls, vBad.Name)
	h.mgr.refreshChildEligibilitySnapshot(ls)

	// Mark pv-root killed so pool-bad (0 completed) vs pool-good (4 completed) are the sole active candidates.
	ls.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{Name: pv.Name, Killed: true})
	ls.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{
		Name: "pool-bad", ConvID: "conv-pb", PublicID: "pub-pb",
		ModelEnum: "explorer-only", ModelLabel: "explorer-only", ModelFamily: "google",
		Transport: TransportLocal, ReviewsCompleted: 0,
	})
	ls.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{
		Name: "pool-good", ConvID: "conv-pg", PublicID: "pub-pg",
		ModelEnum: "gemini-2-5-pro", ModelLabel: "Gemini 2.5 Pro", ModelFamily: "google",
		Transport: TransportLocal, ReviewsCompleted: 4,
	})

	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		rec := ls.aggregate.Task("t_heal")
		wMem := ls.aggregate.Member(w.Name)
		badMem := ls.aggregate.Member(vBad.Name)
		goodMem := ls.aggregate.Member(vGood.Name)
		if err := validateReplacementWitnessLocked(ls, rec, "t_heal", vStalled.Name, wMem, "google", "openai", nil, badMem); err == nil {
			t.Fatal("validateReplacementWitnessLocked must reject explorer-only candidate")
		}
		noErr(t, validateReplacementWitnessLocked(ls, rec, "t_heal", vStalled.Name, wMem, "google", "openai", nil, goodMem), "eligible candidate")

		picked := h.mgr.selectPoolReplacementForSwapLocked(ls, parent.id, rec, "t_heal", vStalled.Name, wMem, "google", "openai", nil)
		wantTrue(t, picked != nil && picked.Name == "pool-good", "expected pool-good over pool-bad, got %+v", picked)

		if _, err := h.mgr.enrollPoolReplacementForSwapLocked(ls, resources.PoolVerifierInfo{
			Name: "pool-bad", ConvID: "conv-pb", PublicID: "pub-pb",
			ModelEnum: "explorer-only", ModelLabel: "explorer-only", ModelFamily: "google",
			Transport: TransportLocal,
		}, "t_heal", t0); err == nil {
			t.Fatal("enrollPoolReplacementForSwapLocked must reject explorer-only pool verifier")
		}
		wantTrue(t, ls.aggregate.Member("pool-bad") == nil, "pool-bad must not be enrolled")

		// Liveness recovery: pickHealthyFamilyVerifierLocked skips v-bad.
		wantEq(t, ls.pickHealthyFamilyVerifierLocked("google", vStalled.Name), vGood.Name, "pickHealthyFamilyVerifierLocked must skip ineligible v-bad")
		wantEq(t, ls.pickHealthyFamilyVerifierLocked("google", vStalled.Name, vGood.Name), "", "pickHealthyFamilyVerifierLocked must return empty when only ineligible remains")

		// rewritePreClaimWitnessLocked refuses to rewrite to v-bad; substitutes v-good or leaves unchanged when none.
		mutateTaskForTest(ls, "t_pending", func(tr *TaskRecord) {
			tr.PendingReclaim = &model.PendingReclaimSpec{Caller: RoleCoordinator, Assignee: w.Name, Witnesses: []string{vStalled.Name}}
		})
		_ = h.mgr.rewritePreClaimWitnessLocked(ls, vStalled.Name, vBad.Name, t0)
		tPend := ls.aggregate.Task("t_pending")
		wantTrue(t, !slices.Contains(tPend.RequiredWitnesses, vBad.Name), "RequiredWitnesses must not contain ineligible v-bad: %v", tPend.RequiredWitnesses)
		wantTrue(t, tPend.PendingReclaim == nil || !slices.Contains(tPend.PendingReclaim.Witnesses, vBad.Name), "PendingReclaim.Witnesses must not contain ineligible v-bad")
	}()

	// Explicit SwapStalledWitness to v-bad fails with 0 deliveries.
	h.advance(120 * time.Second)
	badSentBefore := len(h.ls.sentFor(vBad.ConversationID))
	_, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_heal",
		StalledWitness: vStalled.Name, ReplacementWitness: vBad.Name,
		ReasonCode: nex.TransitionReasonAuthorizedRevocation, Reason: "stalled",
	})
	wantErr(t, err, modelguide.OutcomeDenyAuthority)
	wantEq(t, len(h.ls.sentFor(vBad.ConversationID)), badSentBefore, "0 sends to ineligible replacement")
	wantEq(t, len(fed.reviewCalls()), 0, "0 remote dispatches on rejected swap")
}

func TestEligibilityReview_ReviewPortStaleWakeBlocked(t *testing.T) {
	h := newEligReviewHarness(t)
	fed := newWatchProbeFedMock(onlinePeer("peer-rp"))
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("conv-rp-coord", "Review Port Gate", "Block stale/ineligible repair wakes", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v1 := f.spawn("v1", RoleVerifier, "gpt-6-3-astra", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gemini-2-5-pro", parked)
	vGood := f.spawn("v-good", RoleVerifier, "gemini-2-5-pro", parked)
	vRem := f.spawn("v-rem", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("t_rp", "Repair port task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/rp.go"}
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_rp", w.Name, func(r *ClaimTaskRequest) { r.Witness = v1.Name })
	f.report("w1", "t_rp", "done")

	ls := f.live()
	setMemberExplorerOnly(ls, vBad.Name)
	setMemberRemoteFixture(ls, vRem.Name, "peer-rp", "explorer-only", "explorer-only", "google")

	ls.mu.RLock()
	rec := ls.aggregate.Task("t_rp")
	goodMem := ls.aggregate.Member(vGood.Name)
	goodSHA := claimModelSHA256(goodMem)
	cands := h.mgr.buildPortCandidatesLocked(ls, rec, rec.ReviewSlotState.Slots[0])
	ls.mu.RUnlock()

	candNames := make([]string, 0, len(cands))
	for _, c := range cands {
		candNames = append(candNames, c.MemberName)
	}
	wantTrue(t, slices.Contains(candNames, vGood.Name), "buildPortCandidatesLocked should include eligible v-good: %v", candNames)
	wantTrue(t, !slices.Contains(candNames, vBad.Name), "buildPortCandidatesLocked must exclude v-bad: %v", candNames)
	wantTrue(t, !slices.Contains(candNames, vRem.Name), "buildPortCandidatesLocked must exclude ineligible remote v-rem: %v", candNames)

	curSHA := modelguide.EligibilityPolicySHA()
	cases := []struct {
		key string
		rc  *durableRepairReceipt
	}{
		{"eff-stale-enum", &durableRepairReceipt{EffectKey: "eff-stale-enum", SwarmID: f.id, TaskName: "t_rp", WakePending: true, WakeMember: vGood.Name, WakeConvID: vGood.ConversationID, WakeModelEnum: "explorer-only", PolicySHA: curSHA, WakeModelSHA: goodSHA}},
		{"eff-stale-policy", &durableRepairReceipt{EffectKey: "eff-stale-policy", SwarmID: f.id, TaskName: "t_rp", WakePending: true, WakeMember: vGood.Name, WakeConvID: vGood.ConversationID, WakeModelEnum: vGood.ModelEnum, PolicySHA: strings.Repeat("0", 64), WakeModelSHA: goodSHA}},
		{"eff-stale-modelsha", &durableRepairReceipt{EffectKey: "eff-stale-modelsha", SwarmID: f.id, TaskName: "t_rp", WakePending: true, WakeMember: vGood.Name, WakeConvID: vGood.ConversationID, WakeModelEnum: vGood.ModelEnum, PolicySHA: curSHA, WakeModelSHA: "stale-model-sha"}},
		{"eff-inelig-local", &durableRepairReceipt{EffectKey: "eff-inelig-local", SwarmID: f.id, TaskName: "t_rp", WakePending: true, WakeMember: vBad.Name, WakeConvID: vBad.ConversationID, WakeModelEnum: "explorer-only", PolicySHA: curSHA}},
		{"eff-inelig-remote", &durableRepairReceipt{EffectKey: "eff-inelig-remote", SwarmID: f.id, TaskName: "t_rp", WakePending: true, WakeMember: vRem.Name, WakeConvID: "comlink:peer-rp:v-rem", WakeModelEnum: "explorer-only", PolicySHA: curSHA}},
		{"eff-missing-swarm", &durableRepairReceipt{EffectKey: "eff-missing-swarm", SwarmID: "nonexistent-swarm", TaskName: "t_rp", WakePending: true, WakeMember: vGood.Name, WakeConvID: vGood.ConversationID, WakeModelEnum: vGood.ModelEnum, PolicySHA: curSHA}},
	}
	goodBefore := len(h.ls.sentFor(vGood.ConversationID))
	badBefore := len(h.ls.sentFor(vBad.ConversationID))
	for _, tc := range cases {
		delivered, blocked := h.mgr.deliverReviewSlotRepairWake(tc.rc)
		wantTrue(t, !delivered && blocked, "%s: expected delivered=false blocked=true, got delivered=%v blocked=%v", tc.key, delivered, blocked)
		h.mgr.reviewPort.mu.Lock()
		h.mgr.reviewPort.repairs[tc.key] = tc.rc
		h.mgr.reviewPort.mu.Unlock()
		ok, err := h.mgr.reviewPort.deliverPendingWakeOnce(tc.key)
		noErr(t, err, tc.key)
		wantTrue(t, !ok, "%s: deliverPendingWakeOnce must not report delivered", tc.key)
		h.mgr.reviewPort.mu.Lock()
		stillPending := h.mgr.reviewPort.repairs[tc.key].WakePending
		h.mgr.reviewPort.mu.Unlock()
		wantTrue(t, stillPending, "%s: WakePending must remain true when blocked", tc.key)
	}
	wantEq(t, h.mgr.ReconcilePendingReviewSlotWakes(), 0, "ReconcilePendingReviewSlotWakes must dispatch 0 blocked wakes")
	wantEq(t, len(h.ls.sentFor(vGood.ConversationID)), goodBefore, "0 local sends to v-good")
	wantEq(t, len(h.ls.sentFor(vBad.ConversationID)), badBefore, "0 local sends to v-bad")
	wantEq(t, len(fed.reviewCalls()), 0, "0 remote review dispatches")
}

func TestEligibilityReview_ReviewPortRepairPartialFailureD(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	h := newEligReviewHarness(t, withClock(t0))
	f := h.initSwarm("conv-rpr-coord", "Partial Failure D", "No confirmed loss without eligible replacement", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	healer := f.spawn("h1", RoleHealer, "gpt-6-1-terra", parked)
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v1 := f.spawn("v1", RoleVerifier, "gpt-6-3-astra", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_d", "Task D", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/d.go"}
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_d", w.Name, func(r *ClaimTaskRequest) { r.Witness = v1.Name })
	f.report("w1", "t_d", "done")

	ls := f.live()
	setMemberExplorerOnly(ls, vBad.Name)
	sl := f.state().Tasks["t_d"].ReviewSlotState.Slots[0]
	h.advance(120 * time.Second)

	// Auto swap when only v-bad exists: must error AND NOT record MarkReviewerConfirmedLoss.
	_, err := h.mgr.swapWitnessInPlaceSlot(h.ctx, ls, healer.Name, healer.Name, "t_d", v1.Name, "", SwapStalledWitnessRequest{
		SwarmID: f.id, TaskName: "t_d", StalledWitness: v1.Name, ReasonCode: nex.TransitionReasonAuthorizedRevocation,
	}, "stalled")
	wantErr(t, err, "no preauthorized eligible")
	if _, hasLoss := h.mgr.reviewPort.lookupLoss(f.id, "t_d", sl.SlotID, sl.CurrentEpoch); hasLoss {
		t.Fatal("partial-failure (d): MarkReviewerConfirmedLoss recorded despite no eligible replacement")
	}

	// Explicit swap to v-bad: must error AND NOT record MarkReviewerConfirmedLoss.
	_, err = h.mgr.swapWitnessInPlaceSlot(h.ctx, ls, healer.Name, healer.Name, "t_d", v1.Name, vBad.Name, SwapStalledWitnessRequest{
		SwarmID: f.id, TaskName: "t_d", StalledWitness: v1.Name, ReplacementWitness: vBad.Name, ReasonCode: nex.TransitionReasonAuthorizedRevocation,
	}, "stalled")
	wantErr(t, err, modelguide.OutcomeDenyAuthority)
	if _, hasLoss := h.mgr.reviewPort.lookupLoss(f.id, "t_d", sl.SlotID, sl.CurrentEpoch); hasLoss {
		t.Fatal("partial-failure (d): MarkReviewerConfirmedLoss recorded on explicit ineligible replacement")
	}

	// GuidedPin slot even with an eligible replacement: must error AND NOT record confirmed loss.
	vGood := f.spawn("v-good", RoleVerifier, "gemini-2-5-pro", parked)
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_d", func(tr *TaskRecord) {
		tr.ReviewSlotState.Slots[0].GuidedPin = true
		tr.ReviewSlotState.Slots[0].PinnedPrincipalID = v1.PublicID
	})
	ls.mu.Unlock()
	_, err = h.mgr.swapWitnessInPlaceSlot(h.ctx, ls, healer.Name, healer.Name, "t_d", v1.Name, vGood.Name, SwapStalledWitnessRequest{
		SwarmID: f.id, TaskName: "t_d", StalledWitness: v1.Name, ReplacementWitness: vGood.Name, ReasonCode: nex.TransitionReasonAuthorizedRevocation,
	}, "stalled")
	wantErr(t, err, "forbids automatic substitution")
	if _, hasLoss := h.mgr.reviewPort.lookupLoss(f.id, "t_d", sl.SlotID, sl.CurrentEpoch); hasLoss {
		t.Fatal("partial-failure (d): MarkReviewerConfirmedLoss recorded on pinned slot")
	}

	// repairPendingSlot with only ineligible candidate fails closed and does not assign v-bad.
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_d", func(tr *TaskRecord) {
		tr.ReviewSlotState.Slots[0].GuidedPin = false
		tr.ReviewSlotState.Slots[0].PinnedPrincipalID = ""
	})
	ls.mu.Unlock()
	setMemberExplorerOnly(ls, vGood.Name)
	noErr(t, h.mgr.MarkReviewerConfirmedLoss(f.id, "t_d", v1.Name, "loss-ref", nex.TransitionReasonConfirmedTerminalLoss), "mark loss")
	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_d"})
	noErr(t, err, "snapshot")
	repReq, err := evnectere.NewRepairPendingSlotRequest("eff-d-1", snap.Slots[0].Subject, snap.Slots[0].Slot, snap.Slots[0].Epoch, snap.Slots[0].CurrentAssignment.AssignmentID, "loss")
	noErr(t, err, "new repair req")
	repRes, repErr := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, repReq)
	if repErr == nil && repRes.Outcome == evnectere.RepairApplied {
		t.Fatalf("repairPendingSlot must not apply ineligible replacement, got %+v", repRes)
	}
	wantEq(t, f.state().Tasks["t_d"].ReviewSlotState.Slots[0].CurrentMember, v1.Name, "slot assignment must remain unchanged")
}

func TestEligibilityReview_TaskClaimWitnessPartialFailureE(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newEligReviewHarness(t)
	parent := h.initSwarm("conv-e-parent", "Pool Parent", "Parent pool", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
	pvRoot := parent.spawn("pv-root", RoleVerifier, "gemini-2-5-pro", parked)
	parent.task("pt", "Parent task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/"}
		r.Witnesses = []string{pvRoot.Name}
	})
	parent.claim("pt", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pvRoot.Name })

	// Create child with a dead pinned witness and two pool verifiers (pv-bad has lower load).
	child := parent.sprout(pw.Name, "pt", "Pool Child", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Verify partial-failure (e)"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"pkg/"}
		r.TTLSeconds = 3600
	})
	cw := child.spawn("cw", RoleWorker, "gpt-6-1-terra", parked)
	vDead := child.spawn("v-dead", RoleVerifier, "gemini-2-5-pro", parked)
	vLocalBad := child.spawn("v-local-bad", RoleVerifier, "gemini-2-5-pro", parked)
	_, err := h.mgr.KillMember(h.ctx, child.id, child.coordConv, vDead.Name, false)
	noErr(t, err, "kill v-dead")
	ct := child.task("t_e", "Child task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/e.go"}
		r.Witnesses = []string{vDead.Name}
	})

	childLS := child.live()
	setMemberExplorerOnly(childLS, vLocalBad.Name)
	h.mgr.refreshChildEligibilitySnapshot(childLS)

	// Remove pv-root from pool so we control the exact pool candidates.
	childLS.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{
		Name: pvRoot.Name, Killed: true,
	})
	childLS.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{
		Name: "pv-bad", ConvID: "conv-pv-bad", PublicID: "pub-pv-bad",
		ModelEnum: "explorer-only", ModelLabel: "explorer-only", ModelFamily: "google",
		Transport: TransportLocal, ReviewsCompleted: 0,
	})
	// 1. Only pv-bad in pool: must NOT enroll pv-bad.
	func() {
		childLS.mu.Lock()
		defer childLS.mu.Unlock()
		resolvedEmpty := h.mgr.resolvePinnedWitnessesLocked(childLS, childLS.aggregate.Task(ct.Name), cw.Name, "")
		wantTrue(t, !slices.Contains(resolvedEmpty, "pv-bad"), "must not pick pv-bad: %v", resolvedEmpty)
		wantTrue(t, !slices.Contains(resolvedEmpty, vLocalBad.Name), "must not pick v-local-bad: %v", resolvedEmpty)
		wantTrue(t, childLS.aggregate.Member("pv-bad") == nil, "partial-failure (e): pv-bad must NOT be enrolled")
	}()

	// 2. Add pv-good (higher ReviewsCompleted=10 than pv-bad=0): picks pv-good, pv-bad still NOT enrolled.
	childLS.treeTracker.UpsertPoolVerifier(parent.id, resources.PoolVerifierInfo{
		Name: "pv-good", ConvID: "conv-pv-good", PublicID: "pub-pv-good",
		ModelEnum: "gemini-2-5-pro", ModelLabel: "Gemini 2.5 Pro", ModelFamily: "google",
		Transport: TransportLocal, ReviewsCompleted: 10,
	})
	func() {
		childLS.mu.Lock()
		defer childLS.mu.Unlock()
		resolved := h.mgr.resolvePinnedWitnessesLocked(childLS, childLS.aggregate.Task(ct.Name), cw.Name, "")
		wantTrue(t, slices.Contains(resolved, "pv-good"), "expected pv-good selected, got %v", resolved)
		wantTrue(t, childLS.aggregate.Member("pv-bad") == nil, "partial-failure (e): pv-bad must stay unenrolled when pv-good chosen")
		localElig := eligibleLocalVerifiersForTaskLocked(childLS, childLS.aggregate.Task(ct.Name), cw.Name)
		wantTrue(t, !slices.Contains(localElig, vLocalBad.Name), "eligibleLocalVerifiersForTaskLocked must filter v-local-bad: %v", localElig)
	}()
}

func TestEligibilityReview_TaskReportStabilityAndDispatch(t *testing.T) {
	// 1. reportModelStable / reportModelStableWithPolicy checks.
	baseMem := func() *MemberRecord {
		return &MemberRecord{
			Name: "w", Role: RoleWorker, Transport: TransportLocal,
			ModelEnum: "gpt-6-3-astra", ModelLabel: "GPT-6.3 Astra", ModelRequested: "gpt-6-3-astra",
			ModelFamily: "openai", ProviderFamily: "openai", EscalationRung: 2,
		}
	}
	baseTask := func(m *MemberRecord) *TaskRecord {
		adv := modelGuideAdvice(modelGuideWork(RoleWorker, CostTierStandard, false), m.ModelEnum)
		return &TaskRecord{
			Name: "t", Purpose: "Implement helper", CostTier: CostTierStandard,
			ClaimModelSHA256: claimModelSHA256(m), ModelGuide: adv,
		}
	}
	curSHA := modelguide.EligibilityPolicySHA()
	m0 := baseMem()
	wantTrue(t, reportModelStableWithPolicy(baseTask(m0), m0, nil, curSHA), "baseline stable")
	wantTrue(t, !reportModelStableWithPolicy(baseTask(m0), m0, nil, strings.Repeat("0", 64)), "stale PolicySHA")

	tStaleDigest := baseTask(m0)
	tStaleDigest.ModelGuide.Digest = "stale-digest"
	wantTrue(t, !reportModelStable(tStaleDigest, m0, nil), "stale ModelGuide.Digest")

	mAlias := baseMem()
	mAlias.ModelRequested = "review-specialist"
	wantTrue(t, !reportModelStable(baseTask(mAlias), mAlias, nil), "alias mismatch ModelRequested vs ModelEnum")

	mLabel := baseMem()
	mLabel.ModelLabel = "Review Specialist"
	wantTrue(t, !reportModelStable(baseTask(mLabel), mLabel, nil), "guide mismatch ModelEnum vs ModelLabel")

	mEffDiff := baseMem()
	mEffDiff.ModelRequested = "gpt-6-3-astra:high"
	mEffDiff.ModelEnum = "gpt-6-3-astra:low"
	wantTrue(t, !reportModelStable(baseTask(mEffDiff), mEffDiff, nil), "effort mismatch high vs low")

	mEffDrop := baseMem()
	mEffDrop.ModelRequested = "gpt-6-3-astra:high"
	mEffDrop.ModelEnum = "gpt-6-3-astra"
	wantTrue(t, !reportModelStable(baseTask(mEffDrop), mEffDrop, nil), "dropped explicit effort")

	tMixed := baseTask(m0)
	tMixed.CapabilityTags = []string{"mixed-chain"}
	wantTrue(t, !reportModelStable(tMixed, m0, nil), "mixed-chain tag must mark unstable")

	mRem := baseMem()
	mRem.Transport = TransportComlink
	wantTrue(t, !reportModelStable(baseTask(mRem), mRem, nil), "remote needs concrete attestation")
	wantTrue(t, reportModelStable(baseTask(mRem), mRem, &nex.ExecutionAttestation{ModelID: mRem.ModelEnum, ProviderFamily: "openai", EscalationRung: 2}), "remote matching attestation")
	wantTrue(t, !reportModelStable(baseTask(mRem), mRem, &nex.ExecutionAttestation{ModelID: mRem.ModelEnum, ProviderFamily: "google"}), "remote family mismatch")
	wantTrue(t, !reportModelStable(baseTask(mRem), mRem, &nex.ExecutionAttestation{ModelID: mRem.ModelEnum, EscalationRung: 1}), "remote escalation rung mismatch")

	// 2. reportWorkWithExpectedGen & prohibited reviewer dispatch + .Prompt() check.
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(10*time.Millisecond, 5*time.Millisecond))
	h.ls.setModels(eligReviewTestModels())
	fed := newWatchProbeFedMock(onlinePeer("peer-rep"))
	h.mgr.SetFederationDispatcher(fed)

	var wakeMu sync.Mutex
	wakesByMember := map[string][]lsclient.SendMessageParams{}
	h.mgr.waker.SetHostDelivery(func(_ context.Context, o swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
		wakeMu.Lock()
		wakesByMember[o.MemberName] = append(wakesByMember[o.MemberName], p)
		wakeMu.Unlock()
		return nil
	})

	f := h.initSwarm("conv-rep-coord", "Report Gate", "Gate report and review dispatch", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	vGood := f.spawn("v-good", RoleVerifier, "review-specialist", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gpt-6-3-astra", parked)
	vRemBad := f.spawn("v-rem-bad", RoleVerifier, "gpt-6-3-astra", parked)

	f.task("t_rep", "Implement handler", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/handler.go"}
		r.Witnesses = []string{vGood.Name, vBad.Name, vRemBad.Name}
	})
	f.claim("t_rep", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{vGood.Name, vBad.Name, vRemBad.Name} })
	ls := f.live()

	// Ineligible worker attestation rejected.
	if _, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_rep", Content: "bad att",
		Attestation: &nex.ExecutionAttestation{ModelID: "explorer-only"},
	}); err == nil {
		t.Fatal("expected ReportWork with ineligible attestation rejected")
	}
	// Prohibited worker rejected.
	setMemberExplorerOnly(ls, w.Name)
	if _, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_rep", Content: "bad worker",
	}); err == nil {
		t.Fatal("expected ReportWork by explorer-only worker rejected")
	}
	setMemberModelFixture(ls, w.Name, "gpt-6-1-terra", "GPT-6.1 Terra", "gpt-6-1-terra", "openai")

	// Protected ML task with unstable model rejected; non-protected allowed.
	w2 := f.spawn("w2", RoleWorker, "gpt-6-1-terra", parked)
	f.task("t_ml", "Update weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/model.safetensors"}
		r.Witnesses = []string{vGood.Name}
	})
	f.claim("t_ml", w2.Name, func(r *ClaimTaskRequest) { r.Witness = vGood.Name })
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_ml", func(tr *TaskRecord) { tr.ClaimModelSHA256 = "drifted-sha" })
	ls.mu.Unlock()
	if _, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w2.ConversationID, TaskName: "t_ml", Content: "unstable ml",
	}); err == nil || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnattested) {
		t.Fatalf("expected hold:unattested on unstable protected report, got %v", err)
	}

	// Mutate vBad and vRemBad to explorer-only before reporting t_rep.
	setMemberExplorerOnly(ls, vBad.Name)
	setMemberRemoteFixture(ls, vRemBad.Name, "peer-rep", "explorer-only", "explorer-only", "google")
	f.report("w1", "t_rep", "clean deliverable")

	waitFor(t, 2*time.Second, "eligible reviewer woken", func() bool {
		wakeMu.Lock()
		defer wakeMu.Unlock()
		return len(wakesByMember[vGood.Name]) >= 1
	})
	time.Sleep(50 * time.Millisecond)
	wakeMu.Lock()
	goodWakes := slices.Clone(wakesByMember[vGood.Name])
	badWakes := slices.Clone(wakesByMember[vBad.Name])
	wakeMu.Unlock()
	wantEq(t, len(badWakes), 0, "prohibited local reviewer must receive 0 wakes")
	wantTrue(t, strings.Contains(goodWakes[0].Prompt, "Review without editing"), "allowed reviewer wake should include guide prompt")
	wantEq(t, len(fed.reviewCalls()), 0, "prohibited remote reviewer must receive 0 dispatches")

	// Direct dispatchRemoteReviewsAsync with stale prohibited modelEnum snapshot and drifted PolicySHA blocks cleanly.
	vRemGood := f.spawn("v-rem-good", RoleVerifier, "gpt-6-3-astra", parked)
	setMemberRemoteFixture(ls, vRemGood.Name, "peer-rep", "gpt-6-3-astra", "GPT-6.3 Astra", "openai")
	wantTrue(t, canDispatchRemoteReview(ls, vRemGood.Name, "t_rep", "gpt-6-3-astra", curSHA), "eligible remote allowed")
	wantTrue(t, !canDispatchRemoteReview(ls, vRemGood.Name, "t_rep", "gpt-6-1-terra", curSHA), "drifted enum blocked")
	wantTrue(t, !canDispatchRemoteReview(ls, vRemGood.Name, "t_rep", "gpt-6-3-astra", strings.Repeat("0", 64)), "drifted policy blocked")

	staleRem := cloneMember(f.state().Members[vRemGood.Name])
	staleRem.ModelEnum = "explorer-only"
	h.mgr.dispatchRemoteReviewsAsync(ls, f.id, f.state().Tasks["t_rep"], "deadbeef", []byte("x"), []*MemberRecord{staleRem})
	time.Sleep(50 * time.Millisecond)
	wantEq(t, len(fed.reviewCalls()), 0, "stale prohibited snapshot must trigger 0 remote dispatches")

	// Verify permanentEligibilityError is non-retryable and flipped-to-ineligible remote reviewer gets 0 dispatches.
	wantTrue(t, isNonRetryableRemoteDispatchErr(permanentEligibilityError{err: errEligibilityDenied}), "permanentEligibilityError must be non-retryable")
	setMemberRemoteFixture(ls, vRemGood.Name, "peer-rep", "gpt-6-3-astra", "GPT-6.3 Astra", "openai")
	snapGood := cloneMember(f.state().Members[vRemGood.Name])
	setMemberExplorerOnly(ls, vRemGood.Name)
	h.mgr.dispatchRemoteReviewsAsync(ls, f.id, f.state().Tasks["t_rep"], "deadbeef", []byte("x"), []*MemberRecord{snapGood})
	time.Sleep(50 * time.Millisecond)
	wantEq(t, len(fed.reviewCalls()), 0, "flipped-to-ineligible remote reviewer gets 0 dispatches")
}

func TestEligibilityReview_TaskReviewAndEscalation(t *testing.T) {
	h := newEligReviewHarness(t)
	f := h.initSwarm("conv-rev-coord", "Review Gate", "Gate WitnessReview, deferred precheck, and escalation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "flash-lite", parked)
	vPre := f.spawn("v-pre", RoleVerifier, "gemini-2-5-pro", parked)
	vGood := f.spawn("v-good", RoleVerifier, "review-specialist", parked)
	vBad := f.spawn("v-bad", RoleVerifier, "gpt-6-3-astra", parked)
	vRemBad := f.spawn("v-rem-bad", RoleVerifier, "gpt-6-3-astra", parked)

	f.task("t_rev", "Implement feature", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/feat.go"}
		r.Witnesses = []string{vPre.Name, vGood.Name, vBad.Name, vRemBad.Name}
	})
	f.claim("t_rev", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{vPre.Name, vGood.Name, vBad.Name, vRemBad.Name} })
	f.report("w1", "t_rev", "deliverable")

	ls := f.live()
	// 1. Ineligible reviewer attestation and mismatched family rejected.
	if _, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: vBad.ConversationID, TaskName: "t_rev", Assessment: "ok",
		Attestation: &nex.ExecutionAttestation{ModelID: "explorer-only"},
	}); err == nil {
		t.Fatal("expected WitnessReview with explorer-only attestation rejected")
	}
	if _, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: vBad.ConversationID, TaskName: "t_rev", Assessment: "ok",
		Attestation: &nex.ExecutionAttestation{ModelID: vBad.ModelEnum, ProviderFamily: "google"},
	}); err == nil {
		t.Fatal("expected WitnessReview with mismatched provider family rejected")
	}
	// Prohibited reviewer rejected (not recorded as observation).
	setMemberExplorerOnly(ls, vBad.Name)
	setMemberRemoteFixture(ls, vRemBad.Name, "peer-rev", "explorer-only", "explorer-only", "google")
	if _, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: vBad.ConversationID, TaskName: "t_rev", Assessment: "ok",
	}); err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyAuthority) {
		t.Fatalf("expected deny:authority on prohibited reviewer, got %v", err)
	}
	wantEq(t, len(f.state().Tasks["t_rev"].Reviews), 0, "rejected review must not be recorded")

	// 2. handlePrecheckDeferredWitnessesLocked skips vBad and vRemBad; keeps vGood with .Prompt().
	var wakes []wakeRequest
	var extras []deferredPrecheckWakeExtra
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		// Precheck witness v-pre has approved with no dissent; remaining witnesses are deferred.
		mutateTaskForTest(ls, "t_rev", func(tr *TaskRecord) {
			tr.Reviews = []ReviewRecord{{Witness: vPre.Name, Dissent: false}}
		})
		rec := ls.aggregate.Task("t_rev")
		h.mgr.expRuntime().deferredPrecheck.Store(expPrecheckMapKey(f.id, "t_rev", rec.Generation), &precheckDeferredEntry{
			deferredAt:   time.Now().UTC(),
			witnessNames: []string{vGood.Name, vBad.Name, vRemBad.Name},
			reportBytes:  []byte("deliverable"),
			artSlot:      "output",
			artDigest:    "abc",
			artSize:      11,
		})
		wakes = h.mgr.handlePrecheckDeferredWitnessesLocked(ls, rec, vPre.Name, "t_rev", "google", false, 10, time.Now().UTC(), &extras)
	}()
	woken := make([]string, 0, len(wakes))
	for _, wk := range wakes {
		woken = append(woken, wk.memberName)
		if wk.memberName == vGood.Name {
			wantTrue(t, strings.Contains(wk.actionPrompt, "Review without editing"), "allowed deferred witness should receive guide prompt")
		}
	}
	wantTrue(t, slices.Contains(woken, vGood.Name), "v-good should be woken: %v", woken)
	wantTrue(t, !slices.Contains(woken, vBad.Name), "v-bad must NOT be woken: %v", woken)
	for _, ex := range extras {
		wantEq(t, len(ex.remote), 0, "prohibited remote deferred witness must NOT be dispatched")
	}

	// 3. canEscalateToTopRungLocked filters all 3 probed paths.
	// Path A: live catalog emptied after filtering (only explorer-only & review-specialist on writable task).
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
		mkInfo("Explorer Only", "explorer-only", 100),
		mkInfo("Review Specialist", "review-specialist", 100),
	})
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		writeTask := &TaskRecord{Name: "t_w", Purpose: "Implement handler", OwnedPaths: []string{"pkg/w.go"}, CostTier: CostTierStandard}
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.ExplicitModelPin = false
			m.AllowSpillover = true
		})
		wantTrue(t, !h.mgr.canEscalateToTopRungLocked(ls, w.Name, writeTask, nil), "empty-after-filter live catalog must return false")

		// Path B: reheat to ineligible explorer-only returns false.
		h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
			mkInfo("Flash Lite", "flash-lite", 100),
			mkInfo("Explorer Only", "explorer-only", 100),
		})
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.AnnealStep = 1
			m.AnnealedFrom = "explorer-only"
			m.InitialModel = "explorer-only"
		})
		wantTrue(t, !h.mgr.canEscalateToTopRungLocked(ls, w.Name, writeTask, nil), "reheat to ineligible model must return false")

		// Path C: custom ladder with only ineligible higher rung & explorer agent without parent -> false.
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.AnnealStep = 0
			m.AnnealedFrom = ""
			m.InitialModel = ""
			m.Agent = "explorer"
		})
		mutateMetadataForTest(ls, func(md *SwarmSnapshot) {
			md.EscalationLadder = []string{"explorer-only"}
		})
		h.mgr.bucketCtrl.ForgetModelsSnapshot()
		wantTrue(t, !h.mgr.canEscalateToTopRungLocked(ls, w.Name, writeTask, nil), "offline/custom ladder with ineligible rung must return false")
	}()
}

func TestEligibilityReview_TaskSettlementAndRework(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newEligReviewHarness(t)
	f := h.initSwarm("conv-set-coord", "Settlement Gate", "Gate accept while preserving #207 non-accept", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v1", RoleVerifier, "gpt-6-3-astra", parked)
	vGood2 := f.spawn("v2", RoleVerifier, "gemini-2-5-pro", parked)

	f.task("t_acc", "Implement module", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/m.go"}
		r.CostTier = CostTierComplex
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_acc", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.report("w1", "t_acc", "done")
	f.review(v.Name, "t_acc", false, "looks good")
	ls := f.live()

	// Refuse accept when worker is ineligible.
	setMemberExplorerOnly(ls, w.Name)
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_acc", Outcome: "accept", Reason: "ok"}); err == nil {
		t.Fatal("accept must refuse prohibited worker")
	}
	setMemberModelFixture(ls, w.Name, "gpt-6-1-terra", "GPT-6.1 Terra", "gpt-6-1-terra", "openai")

	// Refuse accept when reviewer is ineligible.
	setMemberExplorerOnly(ls, v.Name)
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_acc", Outcome: "accept", Reason: "ok"}); err == nil {
		t.Fatal("accept must refuse prohibited reviewer")
	}
	setMemberModelFixture(ls, v.Name, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra", "openai")

	// Refuse accept when worker ModelGuide digest is stale.
	ls.mu.Lock()
	origDigest := ls.aggregate.Task("t_acc").ModelGuide.Digest
	mutateTaskForTest(ls, "t_acc", func(tr *TaskRecord) { tr.ModelGuide.Digest = "stale-digest" })
	ls.mu.Unlock()
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_acc", Outcome: "accept", Reason: "ok"}); err == nil {
		t.Fatal("accept must refuse stale worker ModelGuide digest")
	}
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_acc", func(tr *TaskRecord) { tr.ModelGuide.Digest = origDigest })
	ls.mu.Unlock()

	// Refuse accept on protected ML task when ReportModelStable == false.
	f.task("t_ml_acc", "Train weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/w.safetensors"}
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_ml_acc", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.report("w1", "t_ml_acc", "weights")
	f.review(v.Name, "t_ml_acc", false, "ok")
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_ml_acc", func(tr *TaskRecord) { tr.ReportModelStable = false })
	ls.mu.Unlock()
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_ml_acc", Outcome: "accept", Reason: "ok"}); err == nil {
		t.Fatal("accept must refuse unstable protected ReportModelStable")
	}
	// #207: incomplete and reject STILL succeed even when worker and reviewer are prohibited.
	setMemberExplorerOnly(ls, w.Name)
	setMemberExplorerOnly(ls, v.Name)
	_, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_ml_acc", Outcome: "incomplete", Reason: "orphan cleanup"})
	noErr(t, err, "#207 incomplete allowed for prohibited worker/reviewer")
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_acc", Outcome: "reject", Reason: "reject cleanup", AutoReclaim: false})
	noErr(t, err, "#207 reject allowed for prohibited worker/reviewer")

	// resolveAutoReclaimTargetLocked rejects ineligible target when explicitReassign or no eligible fallback.
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		recAcc := ls.aggregate.Task("t_acc")
		if target, _, _, rErr := h.mgr.resolveAutoReclaimTargetLocked(ls, recAcc, w.Name, w.Name, true, false); rErr == nil && target == w.Name {
			t.Fatal("resolveAutoReclaimTargetLocked must not return ineligible worker on explicit reassign")
		}
		if target, _, deferRework, rErr := h.mgr.resolveAutoReclaimTargetLocked(ls, recAcc, "", w.Name, false, false); rErr == nil && !deferRework && target == w.Name {
			t.Fatal("resolveAutoReclaimTargetLocked must reject/defer ineligible fallback worker")
		}
	}()

	// selectIndependentReworkWitnessesWithErrLocked filters out explorer-only even when !guided
	// AND passes the real task record (NOT empty &TaskRecord{}).
	setMemberModelFixture(ls, w.Name, "gpt-6-1-terra", "GPT-6.1 Terra", "gpt-6-1-terra", "openai")
	var sawRealTask bool
	var sawEmptyTask bool
	overrideEvalReviewGuide(t, func(mem *MemberRecord, rec *TaskRecord) modelguide.Advice {
		if rec == nil || rec.Name == "" || rec.CostTier == "" || len(rec.OwnedPaths) == 0 {
			sawEmptyTask = true
		} else if rec.Name == "t_acc" && rec.CostTier == CostTierComplex && rec.OwnedPaths[0] == "pkg/m.go" {
			sawRealTask = true
		}
		return reviewGuide(mem, rec)
	})
	ls.mu.Lock()
	wits, _, wErr := h.mgr.selectIndependentReworkWitnessesWithErrLocked(ls, ls.aggregate.Task("t_acc"), w.Name)
	ls.mu.Unlock()
	noErr(t, wErr, "selectIndependentReworkWitnessesWithErrLocked")
	wantTrue(t, slices.Contains(wits, vGood2.Name) && !slices.Contains(wits, v.Name), "expected v2 and not ineligible v1, got %v", wits)
	wantTrue(t, sawRealTask && !sawEmptyTask, "selectIndependentReworkWitnesses must pass real task record, not empty &TaskRecord{} (real=%v empty=%v)", sawRealTask, sawEmptyTask)
}

func TestEligibilityReview_RecoveryStaleCheckpoints(t *testing.T) {
	// 1. Report recovery: stale PolicySHA retains operation as OperationUnknown without projecting report.
	t.Run("report_stale_policy", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f := newEligReviewJournalFixture(t, false, false)
		ls := f.live()
		ls.mu.Lock()
		task := cloneTask(ls.aggregate.Task("task"))
		member := cloneMember(ls.aggregate.Member("worker"))
		pub, ok, err := ls.vault.PublicKey("worker")
		ls.mu.Unlock()
		noErr(t, err, "pub")
		wantTrue(t, ok, "worker pub")
		adapter := commitment.ReportAdapter{Artifacts: ls.artifacts, Signer: memberSigner{ls.vault, "worker"}}
		arts, err := adapter.StoreArtifacts(lifecycle.ReportArtifactCommand{Content: "durable"})
		noErr(t, err, "store")
		cmd := lifecycle.ReportCommit{TaskName: task.Name, ProtocolID: task.ProtocolID, Scope: task.Scope, Slot: task.Outputs[0], Purpose: task.Purpose, Expected: lifecycle.VersionOf(task), Height: task.AttemptHeight, Worker: pub, Outcome: nex.WorkCompleted, Artifacts: arts, AllowedSlots: slices.Clone(task.Outputs)}
		prep, err := adapter.PrepareReportV3(cmd)
		noErr(t, err, "prepare")
		cp := reportCheckpoint{Version: 1, Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID}, Commit: cmd, Prepared: prep, Transition: lifecycle.ReportTransition{Expected: cmd.Expected, Height: cmd.Height, Summary: "durable", Slot: cmd.Slot, PrimaryArtifact: arts.Primary, ProtocolVersion: ProtocolVersionV3}, PolicySHA: strings.Repeat("0", 64)}
		ls.mu.Lock()
		_, err = f.mgr.beginTaskJournalLocked(ls, reportOperationKind, "worker", "task", cmd.Expected, cp)
		ls.mu.Unlock()
		noErr(t, err, "begin journal")
		stores, _, rel, err := ls.residency.Acquire()
		noErr(t, err, "stores")
		adapter.Stores = stores
		_, err = adapter.CommitPreparedReportV3(cmd, prep)
		rel()
		noErr(t, err, "commit")

		f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
		rec := onlyTaskJournalOperation(t, f, reportOperationKind)
		wantEq(t, rec.Phase, state.OperationUnknown, "stale report checkpoint must stay OperationUnknown")
		wantEq(t, f.state().Tasks["task"].ReportHash, "", "stale report checkpoint must not project")
	})

	// 2. Review recovery: stale PolicySHA retains operation as OperationUnknown without projecting review.
	t.Run("review_stale_policy", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f := newEligReviewJournalFixture(t, true, false)
		ls := f.live()
		var wv *KeyVault
		var cmd lifecycle.ReviewCommit
		func() {
			ls.mu.Lock()
			defer ls.mu.Unlock()
			task, member := ls.aggregate.Task("task"), ls.aggregate.Member("witness")
			wv = ls.memberVaultLocked("witness")
			pub, ok, err := wv.PublicKey("witness")
			noErr(t, err, "pub")
			wantTrue(t, ok, "witness pub")
			cmd = lifecycle.ReviewCommit{TaskName: task.Name, Caller: "witness", ProtocolID: task.ProtocolID, ActorID: pub.ID(), Scope: task.Scope, ReportHash: task.ReportHash, AssessmentHash: nex.Hash("ok"), Generation: task.Generation, Height: task.AttemptHeight}
			cp := reviewCheckpoint{Version: 1, Expected: lifecycle.VersionOf(task), Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID}, Commit: cmd, Record: ReviewRecord{Witness: "witness", WitnessID: pub.ID(), Assessment: "ok", AssessmentHash: cmd.AssessmentHash, ProtocolVersion: ProtocolVersionV3}, PolicySHA: strings.Repeat("0", 64)}
			_, err = f.mgr.beginJournaledReviewLocked(ls, cp)
			noErr(t, err, "begin review journal")
		}()
		stores, _, rel, err := ls.residency.Acquire()
		noErr(t, err, "stores")
		_, err = (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{wv, "witness"}}).CommitReview(cmd)
		rel()
		noErr(t, err, "commit review")

		f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
		rec := onlyTaskJournalOperation(t, f, reviewOperationKind)
		wantEq(t, rec.Phase, state.OperationUnknown, "stale review checkpoint must stay OperationUnknown")
		wantEq(t, len(f.state().Tasks["task"].Reviews), 0, "stale review checkpoint must not project")
	})

	// 3. Settlement recovery: stale PolicySHA on accept retained; reject with ineligible AutoReclaim completes without PendingReclaim.
	t.Run("settlement_stale_accept_and_reject_reclaim", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f := newEligReviewJournalFixture(t, true, true)
		ls := f.live()
		ls.mu.Lock()
		task := ls.aggregate.Task("task")
		actor, worker := ls.aggregate.Member(RoleCoordinator), ls.aggregate.Member("worker")
		dig, _, _ := primaryTaskArtifact(task)
		cp := settlementCheckpoint{
			Version: 1, PolicySHA: strings.Repeat("0", 64),
			Actor:  lifecycle.MemberIdentity{Name: actor.Name, ConversationID: actor.ConversationID, PublicID: actor.PublicID},
			Worker: lifecycle.MemberIdentity{Name: worker.Name, ConversationID: worker.ConversationID, PublicID: worker.PublicID},
			Commit: lifecycle.ResolveCommit{TaskName: task.Name, TaskID: task.TaskID, ProtocolID: task.ProtocolID, Scope: task.Scope, Expected: lifecycle.VersionOf(task), Lease: *cloneNexTaskLease(task.Lease), CoordinatorID: actor.PublicID, WorkerID: worker.PublicID, ResolverID: actor.PublicID, ResolverGrant: "owner", Outcome: "accept", Disposition: "continue", Reason: "ok", PrimaryDigest: dig, ReportHash: task.ReportHash, AttemptHeight: task.AttemptHeight, ReturnByHeight: task.ReturnByHeight, Outputs: slices.Clone(task.Outputs), FailureOutputs: slices.Clone(task.FailureOutputs), Artifacts: cloneTask(task).Artifacts},
		}
		_, err := f.mgr.beginTaskJournalLocked(ls, settlementOperationKind, RoleCoordinator, "task", cp.Commit.Expected, cp)
		ls.mu.Unlock()
		noErr(t, err, "begin settlement journal")
		stores, _, rel, err := ls.residency.Acquire()
		noErr(t, err, "stores")
		_, err = (commitment.ResolveAdapter{Protocols: stores.Protocols, Coordination: stores.Coordination, Artifacts: ls.artifacts, Claims: ls.vault, Coordinator: memberSigner{ls.vault, RoleCoordinator}, Worker: memberSigner{ls.vault, "worker"}, Resolver: memberSigner{ls.vault, RoleCoordinator}}).CommitResolve(cp.Commit)
		rel()
		noErr(t, err, "commit accept")

		f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
		rec := onlyTaskJournalOperation(t, f, settlementOperationKind)
		wantEq(t, rec.Phase, state.OperationUnknown, "stale accept checkpoint must stay OperationUnknown")
		wantTrue(t, f.state().Tasks["task"].Status != TaskStatusAccepted, "stale accept must not project")

		// Reject with ineligible AutoReclaim worker: #207 completes reject, omits PendingReclaim.
		f2 := newEligReviewJournalFixture(t, true, true)
		ls2 := f2.live()
		var cpRej settlementCheckpoint
		func() {
			ls2.mu.Lock()
			defer ls2.mu.Unlock()
			task2 := ls2.aggregate.Task("task")
			actor2, worker2 := ls2.aggregate.Member(RoleCoordinator), ls2.aggregate.Member("worker")
			dig2, _, _ := primaryTaskArtifact(task2)
			cpRej = settlementCheckpoint{
				Version: 1, PolicySHA: modelguide.EligibilityPolicySHA(),
				AutoReclaim: true, ReclaimAssignee: "worker", ReclaimWitnesses: []string{"witness"},
				Actor:  lifecycle.MemberIdentity{Name: actor2.Name, ConversationID: actor2.ConversationID, PublicID: actor2.PublicID},
				Worker: lifecycle.MemberIdentity{Name: worker2.Name, ConversationID: worker2.ConversationID, PublicID: worker2.PublicID},
				Commit: lifecycle.ResolveCommit{TaskName: task2.Name, TaskID: task2.TaskID, ProtocolID: task2.ProtocolID, Scope: task2.Scope, Expected: lifecycle.VersionOf(task2), Lease: *cloneNexTaskLease(task2.Lease), CoordinatorID: actor2.PublicID, WorkerID: worker2.PublicID, ResolverID: actor2.PublicID, ResolverGrant: "owner", Outcome: "reject", Disposition: "retry", Reason: "fix", PrimaryDigest: dig2, ReportHash: task2.ReportHash, AttemptHeight: task2.AttemptHeight, ReturnByHeight: task2.ReturnByHeight, Outputs: slices.Clone(task2.Outputs), FailureOutputs: slices.Clone(task2.FailureOutputs), Artifacts: cloneTask(task2).Artifacts},
			}
			_, err := f2.mgr.beginTaskJournalLocked(ls2, settlementOperationKind, RoleCoordinator, "task", cpRej.Commit.Expected, cpRej)
			noErr(t, err, "begin reject journal")
			editMemberFixtureLocked(ls2, "worker", func(m *MemberRecord) {
				m.ModelEnum = "explorer-only"
				m.ModelLabel = "explorer-only"
				m.ModelRequested = "explorer-only"
			})
			noErr(t, ls2.persistDurableProjectionLocked(), "persist ineligible worker")
		}()
		stores2, _, rel2, err := ls2.residency.Acquire()
		noErr(t, err, "stores2")
		_, err = (commitment.ResolveAdapter{Protocols: stores2.Protocols, Coordination: stores2.Coordination, Artifacts: ls2.artifacts, Claims: ls2.vault, Coordinator: memberSigner{ls2.vault, RoleCoordinator}, Worker: memberSigner{ls2.vault, "worker"}, Resolver: memberSigner{ls2.vault, RoleCoordinator}}).CommitResolve(cpRej.Commit)
		rel2()
		noErr(t, err, "commit reject")

		f2 = f2.bind(f2.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
		wantEq(t, f2.state().Tasks["task"].Status, TaskStatusRejected, "reject recovery must still complete")
		wantTrue(t, f2.state().Tasks["task"].PendingReclaim == nil, "ineligible reclaim worker must not receive PendingReclaim")
	})
}

func TestEligibilityReview_ReviewSlotsProvenanceAndPolicy(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	h := newEligReviewHarness(t, withClock(t0))
	f := h.initSwarm("conv-slot-coord", "Slots Gate", "Verify slot verdict and settlement provenance", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	healer := f.spawn("h1", RoleHealer, "gpt-6-1-terra", parked)
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v1 := f.spawn("v1", RoleVerifier, "gpt-6-3-astra", parked)
	v2 := f.spawn("v2", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_slot", "Slot task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/s.go"}
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_slot", w.Name, func(r *ClaimTaskRequest) { r.Witness = v1.Name })
	f.report("w1", "t_slot", "done")

	ls := f.live()
	ls.mu.RLock()
	st := model.CloneReviewSlotTaskState(ls.aggregate.Task("t_slot").ReviewSlotState)
	v1Vault := ls.memberVaultLocked(v1.Name)
	v1Pub, _, _ := v1Vault.PublicKey(v1.Name)
	v2Pub, _, _ := ls.memberVaultLocked(v2.Name).PublicKey(v2.Name)
	ls.mu.RUnlock()

	// Principal mismatch rejected.
	if _, err := signActiveSlotVerdict(ls, "t_slot", st, v1.Name, v1Vault, v2Pub, "openai", nex.SeverityAdvisory, 1, false, "ok", nex.Hash("ok"), nil); err == nil {
		t.Fatal("signActiveSlotVerdict must reject principal mismatch")
	}
	// Family mismatch rejected.
	if _, err := signActiveSlotVerdict(ls, "t_slot", st, v1.Name, v1Vault, v1Pub, "google", nex.SeverityAdvisory, 1, false, "ok", nex.Hash("ok"), nil); err == nil {
		t.Fatal("signActiveSlotVerdict must reject family mismatch")
	}
	// Ineligible before signing rejected.
	setMemberExplorerOnly(ls, v1.Name)
	if _, err := signActiveSlotVerdict(ls, "t_slot", st, v1.Name, v1Vault, v1Pub, "google", nex.SeverityAdvisory, 1, false, "ok", nex.Hash("ok"), nil); err == nil {
		t.Fatal("signActiveSlotVerdict must reject ineligible reviewer")
	}
	// Becomes ineligible between signing and commit closure -> commit closure rejects.
	setMemberModelFixture(ls, v1.Name, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra", "openai")
	commitFn, err := signActiveSlotVerdict(ls, "t_slot", st, v1.Name, v1Vault, v1Pub, "openai", nex.SeverityAdvisory, 1, false, "ok", nex.Hash("ok"), nil)
	noErr(t, err, "sign eligible verdict")
	setMemberExplorerOnly(ls, v1.Name)
	if _, err := commitFn(); err == nil {
		t.Fatal("signActiveSlotVerdict commit closure must reject reviewer made ineligible before submit")
	}

	// Swap v1 -> v2, then test handleLateFencedSlotVerdictLocked rejects ineligible v1.
	setMemberModelFixture(ls, v1.Name, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra", "openai")
	h.advance(120 * time.Second)
	_, err = h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_slot",
		StalledWitness: v1.Name, ReplacementWitness: v2.Name,
		ReasonCode: nex.TransitionReasonAuthorizedRevocation, Reason: "swap",
	})
	noErr(t, err, "swap v1->v2")
	setMemberExplorerOnly(ls, v1.Name)
	ls.mu.Lock()
	_, _, handled, lateErr := h.mgr.handleLateFencedSlotVerdictLocked(ls, ls.aggregate.Task("t_slot"), v1.Name, WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v1.ConversationID, TaskName: "t_slot", Dissent: true, Assessment: "late dissent",
	})
	ls.mu.Unlock()
	wantTrue(t, handled && lateErr != nil, "handleLateFencedSlotVerdictLocked must reject ineligible v1, got handled=%v err=%v", handled, lateErr)

	// buildAndPersistReviewSlotSettlementLocked: accept rejects ineligible v2; reject allows (#207) on a dissented slot.
	f.review(v2.Name, "t_slot", false, "ok")
	f.task("t_slot_rej", "Rejected slot task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/sr.go"}
		r.Witnesses = []string{v2.Name}
	})
	f.claim("t_slot_rej", w.Name, func(r *ClaimTaskRequest) { r.Witness = v2.Name })
	f.report("w1", "t_slot_rej", "bad")
	f.review(v2.Name, "t_slot_rej", true, "blocking defect")
	setMemberExplorerOnly(ls, v2.Name)
	stores, _, rel, err := ls.residency.Acquire()
	noErr(t, err, "stores")
	defer rel()
	ls.mu.Lock()
	rec := ls.aggregate.Task("t_slot")
	recRej := ls.aggregate.Task("t_slot_rej")
	_, _, accErr := buildAndPersistReviewSlotSettlementLocked(ls, stores, ls.artifacts, rec, nex.TaskAccepted, rec.AttemptHeight+1, "accept", "continue", "ok")
	_, _, rejErr := buildAndPersistReviewSlotSettlementLocked(ls, stores, ls.artifacts, recRej, nex.TaskRejected, recRej.AttemptHeight+1, "reject", "retry", "cleanup")
	ls.mu.Unlock()
	wantErr(t, accErr, modelguide.OutcomeDenyAuthority)
	noErr(t, rejErr, "#207 reject slot settlement allowed")
}

func TestEligibilityReview_TurnloopLocalReviewAndWatchProbe(t *testing.T) {
	// 1. turnloop_local_review: prepareWakeDelivery & ExecuteAction / checkDirectSendEligibility.
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tl.sqlite")
	recvDB := filepath.Join(dir, "recv.sqlite")
	recvLS := newConfirmingTestLS(t, recvDB, n04ReceiverConfirm)
	recvLS.setModels(eligReviewTestModels())
	mgr, err := NewManager(recvLS, dir, dir, nil)
	noErr(t, err, "NewManager")
	mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	t.Cleanup(mgr.Close)

	nowUTC := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(nowUTC, "boot-elig")
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath: dbPath, Clock: clk, HostRuntime: contract.RuntimeCodex,
		DriverHooksWired: true, DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{Enabled: true, ReceiverDBPath: recvDB, AllowNewLocal: true},
	})
	noErr(t, err, "EnableTurnLoop")
	recvLS.ctrl.Store(ctrl)

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "tl-elig-swarm", false)
	worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Model: "gpt-6-1-terra", StartParked: true, Brief: "worker"})
	noErr(t, err, "spawn worker")
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, Model: "review-specialist", StartParked: true, Brief: "verifier"})
	noErr(t, err, "spawn verifier")
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_tl", Purpose: "Implement x", OwnedPaths: []string{"pkg/x.go"}, Witnesses: []string{ver.Name}})
	noErr(t, err, "create task")
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t_tl", Witness: ver.Name})
	noErr(t, err, "claim task")
	_, err = mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t_tl", Content: "work"})
	noErr(t, err, "report task")

	ls, err := mgr.getLive(snap.SwarmID)
	noErr(t, err, "getLive")
	ls.mu.RLock()
	tr := ls.aggregate.Task("t_tl")
	binding := turnloopruntime.LocalReviewBinding{
		DecisionID: "dec-1", ActionID: "act-1", MaterOpID: "op-1", SwarmID: snap.SwarmID,
		TaskName: "t_tl", TaskGeneration: tr.Generation, TaskReportHash: tr.ReportHash,
		AuthorMember: worker.Name, WitnessName: ver.Name, WitnessConvID: ver.ConversationID,
	}
	ls.mu.RUnlock()

	// Allowed: includes review guide prompt.
	_, params, _, vetoed, err := ctrl.localReview.prepareWakeDelivery(ctx, snap.SwarmID, "dec-1", "act-1", "op-1", "cid-1", binding, nowUTC)
	noErr(t, err, "prepareWakeDelivery allowed")
	wantTrue(t, !vetoed, "eligible review-specialist should not be vetoed")
	wantTrue(t, strings.Contains(params.Prompt, "Review without editing"), "turnloop wake prompt should include review guide")

	// checkDirectSendEligibility blocks stale prohibited planModel even when live member is eligible.
	_, planVetoed := ctrl.localReview.checkDirectSendEligibility(ls, "dec-1", "act-1", binding, "explorer-only", nowUTC)
	wantTrue(t, planVetoed, "checkDirectSendEligibility must veto stale prohibited planModel")

	// Mutate verifier to explorer-only -> prepareWakeDelivery vetoes AND ObserveTurnWithResult sends 0 messages.
	setMemberExplorerOnly(ls, ver.Name)
	_, _, _, vetoedBad, err := ctrl.localReview.prepareWakeDelivery(ctx, snap.SwarmID, "dec-2", "act-2", "op-2", "cid-2", binding, nowUTC)
	noErr(t, err, "prepareWakeDelivery ineligible")
	wantTrue(t, vetoedBad, "ineligible verifier must be vetoed by prepareWakeDelivery")

	sentBefore := len(recvLS.sentFor(ver.ConversationID))
	ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-elig-1", worker.Name, 1, clk)
	_, err = ctrl.Service().ObserveTurnWithResult(ctx, ev)
	noErr(t, err, "ObserveTurnWithResult")
	wantEq(t, len(recvLS.sentFor(ver.ConversationID)), sentBefore, "ineligible verifier must receive 0 direct SendUserCascadeMessage calls")

	// 2. watch_probe: probeRemoteComlinkReviewSlot blocks ineligible remote verifier.
	h := newFastHarness(t, withClock(nowUTC), withTiming(10*time.Millisecond, 5*time.Millisecond))
	h.ls.setModels(eligReviewTestModels())
	peerWP := onlinePeer("peer-wp-0001")
	fed := newWatchProbeFedMock(offlinePeer("peer-wp-0001")).withInspector()
	fed.setReviewErr(permanentEligibilityError{err: errors.New("simulated initial remote drop")})
	h.mgr.SetFederationDispatcher(fed)
	f := h.initSwarm("conv-wp-coord", "WatchProbe Gate", "Block ineligible remote re-dispatch", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.GuidedReview = true
	})
	ww := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	vr := attachComlinkVerifierForTest(f, "v-rem", "gemini-2-5-pro", peerWP.PeerNumber, "comlink:peer-wp-0001:v-rem")
	f.task("t_wp", "Remote probe task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/wp.go"}
		r.Witnesses = []string{vr.Name}
	})
	f.claim("t_wp", ww.Name)
	f.report("w1", "t_wp", "done")
	waitFor(t, 2*time.Second, "initial dropped remote review hazard recorded", func() bool {
		return len(boardEntriesWithAction(t, f, boardActionRemoteDispatchFailed)) >= 1
	})
	fed.clearReviews()
	fed.setReviewErr(nil)
	fed.setPeers(peerWP)
	fed.setTurnStatus(f.id, "t_wp", vr.Name, RemoteReviewTurnStatus{Known: true, Idle: true, State: "idle", ConfirmedDrop: true})

	wpLS := f.live()
	wpSlot := f.state().Tasks["t_wp"].ReviewSlotState.Slots[0]
	// First confirm eligible probe passes pinnedOK and eligibilityOK.
	wpLS.mu.RLock()
	eligCand := resolveRemoteComlinkProbeLocked(h.mgr, wpLS, f.id, "t_wp", wpSlot.SlotID, vr.Name, 1, wpSlot.CurrentEpoch)
	wpLS.mu.RUnlock()
	wantTrue(t, eligCand.eligibilityOK && eligCand.pinnedOK, "baseline eligible pinned remote probe should pass: %+v", eligCand)

	// Mutate remote verifier to explorer-only -> ProbeSilentReviewSlot must block re-dispatch.
	setMemberExplorerOnly(wpLS, vr.Name)
	callsBefore := len(fed.reviewCalls())
	res, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t_wp", wpSlot.SlotID, vr.Name, 1, wpSlot.CurrentEpoch, "probe-inelig-1")
	noErr(t, err, "ProbeSilentReviewSlot")
	wantEq(t, res.Action, "noop_not_pending", "ineligible remote verifier must fail closed as noop_not_pending")
	time.Sleep(50 * time.Millisecond)
	wantEq(t, len(fed.reviewCalls()), callsBefore, "0 new DispatchRemoteReview calls for ineligible remote verifier")

	// Suppress unused encoding/json warning if any future refactor trims; verify valid JSON marshaling of durableRepairReceipt additive fields.
	raw, err := json.Marshal(durableRepairReceipt{PolicySHA: modelguide.EligibilityPolicySHA(), WakeModelSHA: "sha"})
	noErr(t, err, "marshal durableRepairReceipt")
	wantTrue(t, strings.Contains(string(raw), "policy_sha256") && strings.Contains(string(raw), "wake_model_sha256"), "additive receipt fields serialized")
}

func TestEligibilityReview_ProtectedRemoteProvenanceAndWorkerBinding(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	// 1. buildExecutionAttestation never synthesizes model identity for Comlink when override is nil.
	remMem := &MemberRecord{
		Name: "v-rem", Role: RoleVerifier, Transport: TransportComlink,
		ConversationID: "comlink:peer-p1:v-rem", ComlinkPeer: "peer-p1",
		ModelEnum: "gemini-2-5-pro", ModelLabel: "Gemini 2.5 Pro", ModelFamily: "google", ProviderFamily: "google",
	}
	wantTrue(t, buildExecutionAttestation(remMem, nil) == nil, "Comlink nil attestation must not synthesize parent model")
	metaOnly := buildExecutionAttestationWithMetadata(remMem, nil, "meta-digest-1")
	wantTrue(t, metaOnly != nil && metaOnly.ModelID == "" && metaOnly.ProviderFamily == "" && metaOnly.MetadataHash == "meta-digest-1",
		"Comlink metadata-only attestation must keep empty model/family: %+v", metaOnly)
	peerSupplied := buildExecutionAttestationWithMetadata(remMem, &nex.ExecutionAttestation{
		ModelID: "gemini-2-5-pro", ProviderFamily: "google", MetadataHash: "untrusted",
	}, "meta-digest-2")
	wantTrue(t, peerSupplied != nil && peerSupplied.ModelID == "gemini-2-5-pro" && peerSupplied.ProviderFamily == "google" && peerSupplied.MetadataHash == "meta-digest-2",
		"Comlink peer-supplied attestation must preserve model/family and strip caller metadata hash: %+v", peerSupplied)

	// 2. Live WitnessReview & slot signing on a protected ML task with Comlink reviewer.
	h := newEligReviewHarness(t, withClock(t0))
	fed := newWatchProbeFedMock(onlinePeer("peer-prov-1"))
	h.mgr.SetFederationDispatcher(fed)
	f := h.initSwarm("conv-prov-coord", "Remote Provenance", "Require concrete peer attestation on protected Comlink reviews", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	healer := f.spawn("h1", RoleHealer, "gpt-6-1-terra", parked)
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	vRem := f.spawn("v-rem", RoleVerifier, "gemini-2-5-pro", parked)
	vLoc := f.spawn("v-loc", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_prot", "Train model weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/model.safetensors"}
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_prot", w.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
	ls := f.live()
	setMemberRemoteFixture(ls, vRem.Name, "peer-prov-1", "gemini-2-5-pro", "Gemini 2.5 Pro", "google")
	f.report("w1", "t_prot", "trained weights")

	remConv := "comlink:peer-prov-1:" + vRem.Name
	badAtts := []struct {
		name string
		att  *nex.ExecutionAttestation
	}{
		{"nil", nil},
		{"family_only", &nex.ExecutionAttestation{ProviderFamily: "google"}},
		{"auto_query", &nex.ExecutionAttestation{ModelID: "auto", ProviderFamily: "google"}},
		{"wrong_model_same_family", &nex.ExecutionAttestation{ModelID: "flash-lite", ProviderFamily: "google"}},
		{"wrong_family", &nex.ExecutionAttestation{ModelID: "gpt-6-3-astra", ProviderFamily: "openai"}},
		{"model_family_conflict", &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "openai"}},
		{"prohibited_model", &nex.ExecutionAttestation{ModelID: "explorer-only", ProviderFamily: "google"}},
	}
	ls.mu.RLock()
	slotSnap := model.CloneReviewSlotTaskState(ls.aggregate.Task("t_prot").ReviewSlotState)
	vRemVault := ls.memberVaultLocked(vRem.Name)
	vRemPub, _, _ := vRemVault.PublicKey(vRem.Name)
	ls.mu.RUnlock()

	for _, tc := range badAtts {
		t.Run("deny_"+tc.name, func(t *testing.T) {
			if _, err := h.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: f.id, CallerConvID: remConv, TaskName: "t_prot", Assessment: "ok", Attestation: tc.att,
			}); err == nil {
				t.Fatalf("WitnessReview must reject %s attestation on protected Comlink review", tc.name)
			}
			st := f.state().Tasks["t_prot"]
			wantEq(t, len(st.Reviews), 0, "0 recorded reviews after denied attestation")
			wantEq(t, len(st.ReviewSlotState.CountedVerdicts), 0, "0 counted verdicts after denied attestation")

			if _, err := signActiveSlotVerdict(ls, "t_prot", slotSnap, vRem.Name, vRemVault, vRemPub, "google", nex.SeverityAdvisory, 1, false, "ok", nex.Hash("ok"), tc.att); err == nil {
				t.Fatalf("signActiveSlotVerdict must reject %s attestation on protected Comlink review", tc.name)
			}
		})
	}

	// Valid control: concrete matching peer-supplied attestation succeeds and records 1 review + 1 counted verdict.
	validAtt := &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"}
	_, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: remConv, TaskName: "t_prot", Assessment: "verified weights", Attestation: validAtt,
	})
	noErr(t, err, "valid concrete peer-supplied attestation")
	stProt := f.state().Tasks["t_prot"]
	wantEq(t, len(stProt.Reviews), 1, "1 recorded review for valid control")
	wantEq(t, len(stProt.ReviewSlotState.CountedVerdicts), 1, "1 counted verdict for valid control")
	wantTrue(t, stProt.Reviews[0].Attestation != nil && stProt.Reviews[0].Attestation.ModelID == "gemini-2-5-pro", "recorded review retains peer ModelID")

	// 3. Accept path rejects nil, family-only, mismatched, or orphan CountedVerdict on protected Comlink review.
	origAtt := stProt.Reviews[0].Attestation
	for _, tc := range []struct {
		name string
		att  *nex.ExecutionAttestation
	}{
		{"nil", nil},
		{"family_only", &nex.ExecutionAttestation{ProviderFamily: "google"}},
		{"mismatched", &nex.ExecutionAttestation{ModelID: "flash-lite", ProviderFamily: "google"}},
	} {
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_prot", func(tr *TaskRecord) { tr.Reviews[0].Attestation = tc.att })
		ls.mu.Unlock()
		if _, err := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot", Outcome: "accept", Reason: "ok",
		}); err == nil {
			t.Fatalf("accept must reject %s Comlink review attestation on protected task", tc.name)
		}
	}
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_prot", func(tr *TaskRecord) { tr.Reviews[0].Attestation = origAtt })
	// Orphan CountedVerdict without matching ReviewRecord PrincipalID must also fail accept.
	origReviews := slices.Clone(ls.aggregate.Task("t_prot").Reviews)
	mutateTaskForTest(ls, "t_prot", func(tr *TaskRecord) { tr.Reviews = nil })
	ls.mu.Unlock()
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot", Outcome: "accept", Reason: "ok",
	}); err == nil {
		t.Fatal("accept must reject protected Comlink CountedVerdict lacking matching ReviewRecord")
	}
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_prot", func(tr *TaskRecord) { tr.Reviews = origReviews })
	ls.mu.Unlock()

	// 4. Worker PublicID binding: same-name replacement (different PublicID) is rejected on accept, while non-accept stays open.
	origWorkerPub := f.state().Members[w.Name].PublicID
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.PublicID = strings.Repeat("b", 64) })
	ls.mu.Unlock()
	_, accErr := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot", Outcome: "accept", Reason: "ok",
	})
	wantErr(t, accErr, "identity mismatch with lease")
	// Empty worker PublicID also rejected.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.PublicID = "" })
	ls.mu.Unlock()
	_, accErrEmpty := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot", Outcome: "accept", Reason: "ok",
	})
	wantErr(t, accErrEmpty, "identity mismatch with lease")
	// Restore original worker PublicID -> accept succeeds!
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.PublicID = origWorkerPub })
	ls.mu.Unlock()
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot", Outcome: "accept", Reason: "verified",
	})
	noErr(t, err, "valid protected Comlink review and bound worker accept")
	wantEq(t, f.state().Tasks["t_prot"].Status, TaskStatusAccepted, "task accepted")

	// Non-accept cleanup remains available even with nil attestation / replaced worker PublicID.
	f.task("t_prot_cleanup", "Train backup weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/backup.safetensors"}
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_prot_cleanup", w.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
	f.report("w1", "t_prot_cleanup", "backup")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.PublicID = strings.Repeat("c", 64) })
	ls.mu.Unlock()
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_prot_cleanup", Outcome: "incomplete", Reason: "cleanup",
	})
	noErr(t, err, "#207 non-accept cleanup allowed even when worker PublicID drifted")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.PublicID = origWorkerPub })
	ls.mu.Unlock()

	// 5. Late fenced slot verdict on protected Comlink reviewer rejects nil & family-only with 0 LateAuditVerdicts.
	f.task("t_prot_late", "Train late weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/late.safetensors"}
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_prot_late", w.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
	f.report("w1", "t_prot_late", "late")
	h.advance(120 * time.Second)
	_, err = h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_prot_late",
		StalledWitness: vRem.Name, ReplacementWitness: vLoc.Name,
		ReasonCode: nex.TransitionReasonAuthorizedRevocation, Reason: "swap",
	})
	noErr(t, err, "swap v-rem -> v-loc")
	for _, tc := range []struct {
		name string
		att  *nex.ExecutionAttestation
	}{
		{"nil", nil},
		{"family_only", &nex.ExecutionAttestation{ProviderFamily: "google"}},
	} {
		var handled bool
		var lateErr error
		func() {
			ls.mu.Lock()
			defer ls.mu.Unlock()
			_, _, handled, lateErr = h.mgr.handleLateFencedSlotVerdictLocked(ls, ls.aggregate.Task("t_prot_late"), vRem.Name, WitnessReviewRequest{
				SwarmID: f.id, CallerConvID: remConv, TaskName: "t_prot_late", Dissent: true, Assessment: "late", Attestation: tc.att,
			})
		}()
		wantTrue(t, handled && lateErr != nil, "late fenced protected Comlink verdict %s must fail: handled=%v err=%v", tc.name, handled, lateErr)
		wantEq(t, len(f.state().Tasks["t_prot_late"].ReviewSlotState.LateAuditVerdicts), 0, "0 late audit verdicts after denied attestation")
	}

	// 6. Non-protected Comlink review with nil attestation stays allowed and does NOT fabricate ModelID/ProviderFamily.
	f.task("t_plain", "Edit helper", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/plain.go"}
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_plain", w.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
	f.report("w1", "t_plain", "plain")
	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: remConv, TaskName: "t_plain", Assessment: "ok", Attestation: nil,
	})
	noErr(t, err, "non-protected Comlink review with nil attestation")
	wantTrue(t, f.state().Tasks["t_plain"].Reviews[0].Attestation == nil, "non-protected Comlink nil attestation must not be synthesized")

	// 7. Replay path (recoverReviewLocked) rejects nil, family-only, and PeerAttested=false (legacy synthesized)
	// checkpoints on protected Comlink reviews, and accepts PeerAttested=true with matching concrete attestation.
	for _, tc := range []struct {
		name         string
		att          *nex.ExecutionAttestation
		peerAttested bool
		signProv     bool
		wantRecover  bool
	}{
		{"nil_att", nil, false, false, false},
		{"family_only", &nex.ExecutionAttestation{ProviderFamily: "google"}, false, false, false},
		{"synthesized_unmarked", &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"}, false, false, false},
		{"marked_without_sig", &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"}, true, false, false},
		{"mismatched_marked", &nex.ExecutionAttestation{ModelID: "flash-lite", ProviderFamily: "google"}, true, true, false},
		{"valid_marked", &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"}, true, true, true},
	} {
		t.Run("replay_"+tc.name, func(t *testing.T) {
			enableClaimJournal(t, StoreBackendSQLite)
			rh := newEligReviewHarness(t)
			rf := rh.initSwarm("conv-rep-prov", "Replay Prov", "Verify replay attestation gate", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
			rw := rf.spawn("worker", RoleWorker, "gpt-6-1-terra", parked)
			rv := rf.spawn("witness", RoleVerifier, "gemini-2-5-pro", parked)
			rf.task("task", "Train replay weights", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"weights/replay.safetensors"}
				r.Witnesses = []string{rv.Name}
			})
			rf.claim("task", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })
			rls := rf.live()
			setMemberRemoteFixture(rls, rv.Name, "peer-rp-prov", "gemini-2-5-pro", "Gemini 2.5 Pro", "google")
			rf.report("worker", "task", "done")
			stopSurgeryFixtureBackground(t, rh.mgr)

			var wv *KeyVault
			var cmd lifecycle.ReviewCommit
			func() {
				rls.mu.Lock()
				defer rls.mu.Unlock()
				task, member := rls.aggregate.Task("task"), rls.aggregate.Member("witness")
				wv = rls.memberVaultLocked("witness")
				pub, ok, pErr := wv.PublicKey("witness")
				noErr(t, pErr, "pub")
				wantTrue(t, ok, "witness pub")
				var cpAtt *nex.ExecutionAttestation
				if tc.att != nil {
					attCopy := *tc.att
					if tc.signProv {
						sig, sErr := signRemoteReviewProvenanceLocked(rls, task, nil, "witness", pub.ID(), &attCopy, nex.Hash("ok"), modelguide.EligibilityPolicySHA())
						noErr(t, sErr, "sign checkpoint provenance")
						attCopy.MetadataHash = sig
					}
					cpAtt = &attCopy
				}
				cmd = lifecycle.ReviewCommit{
					TaskName: task.Name, Caller: "witness", ProtocolID: task.ProtocolID, ActorID: pub.ID(),
					Scope: task.Scope, ReportHash: task.ReportHash, AssessmentHash: nex.Hash("ok"),
					Generation: task.Generation, Height: task.AttemptHeight, Attestation: cpAtt,
				}
				cp := reviewCheckpoint{
					Version: 1, Expected: lifecycle.VersionOf(task),
					Member:    lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID},
					Commit:    cmd,
					Record:    ReviewRecord{Witness: "witness", WitnessID: pub.ID(), Assessment: "ok", AssessmentHash: cmd.AssessmentHash, Attestation: cpAtt, ProtocolVersion: ProtocolVersionV3},
					PolicySHA: modelguide.EligibilityPolicySHA(), ReviewerModelEnum: member.ModelEnum, ReviewerModelLabel: member.ModelLabel,
					PeerAttested: tc.peerAttested,
				}
				_, jErr := rf.mgr.beginJournaledReviewLocked(rls, cp)
				noErr(t, jErr, "begin review journal")
				noErr(t, rls.persistDurableProjectionLocked(), "persist projection")
			}()
			stores, _, rel, sErr := rls.residency.Acquire()
			noErr(t, sErr, "stores")
			_, cErr := (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{wv, "witness"}}).CommitReview(cmd)
			rel()
			noErr(t, cErr, "commit review")

			rf = rf.bind(rf.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
			gotTask := rf.state().Tasks["task"]
			if tc.wantRecover {
				wantEq(t, len(gotTask.Reviews), 1, "valid marked replay must recover review")
				wantTrue(t, gotTask.Reviews[0].Attestation != nil && strings.HasPrefix(gotTask.Reviews[0].Attestation.MetadataHash, remoteReviewProvenancePrefix),
					"recovered valid remote review must carry signed peer-v1 provenance")
				return
			}
			op := onlyTaskJournalOperation(t, rf, reviewOperationKind)
			wantEq(t, op.Phase, state.OperationUnknown, "invalid replay must stay OperationUnknown")
			wantEq(t, len(gotTask.Reviews), 0, "invalid replay must not project review")
			if gotTask.ReviewSlotState != nil {
				wantEq(t, len(gotTask.ReviewSlotState.CountedVerdicts), 0, "invalid replay must have 0 counted verdicts")
			}
		})
	}

	// 8. Projected protected remote verdicts across restart (with NO pending review journal entry):
	//    - pre-fix synthetic matching ModelID without peer-v1 provenance marker -> rejected on accept
	//    - stale review-time PolicySHA (signed by coordinator under old SHA) -> rejected on accept
	//    - tampered receipt hash / forged signature -> rejected on accept
	//    - genuine current positive across restart -> accepted
	for _, tc := range []struct {
		name       string
		mode       string
		noJournal  bool
		wantAccept bool
		wantSubstr string
	}{
		{"prefix_synthetic_no_marker", "strip_marker", false, false, "provenance marker"},
		{"stale_review_policy_sha", "stale_policy", false, false, "provenance does not match"},
		{"forged_signature", "forged_sig", false, false, "provenance does not match"},
		{"tampered_receipt_hash", "tamper_receipt", false, false, "receipt commitment binding"},
		{"tampered_subject_digest", "tamper_subject", false, false, "provenance does not match"},
		{"cleared_slot_verdict_digest", "clear_slot_digest", false, false, "receipt commitment binding"},
		{"empty_counted_principal", "clear_counted_principal", false, false, modelguide.OutcomeHoldUnattested},
		{"genuine_current_positive", "valid", false, true, ""},
		{"no_journal_prefix_synthetic", "strip_marker", true, false, "provenance marker"},
		{"no_journal_genuine_positive", "valid", true, true, ""},
	} {
		t.Run("restart_projected_"+tc.name, func(t *testing.T) {
			if tc.noJournal {
				t.Setenv("NECTERE_OPERATION_JOURNAL", "0")
			} else {
				enableClaimJournal(t, StoreBackendSQLite)
			}
			rh := newEligReviewHarness(t, withClock(t0))
			rf := rh.initSwarm("conv-rst-prov", "Restart Prov", "Verify projected provenance across restart", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
			rw := rf.spawn("worker", RoleWorker, "gpt-6-1-terra", parked)
			rv := rf.spawn("witness", RoleVerifier, "gemini-2-5-pro", parked)
			rf.task("task", "Train restart weights", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"weights/restart.safetensors"}
				r.Witnesses = []string{rv.Name}
			})
			rf.claim("task", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })
			rls := rf.live()
			setMemberRemoteFixture(rls, rv.Name, "peer-rst-prov", "gemini-2-5-pro", "Gemini 2.5 Pro", "google")
			rf.report("worker", "task", "done")
			_, rErr := rh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: rf.id, CallerConvID: "comlink:peer-rst-prov:" + rv.Name, TaskName: "task", Assessment: "verified",
				Attestation: &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"},
			})
			noErr(t, rErr, "valid WitnessReview")
			// Confirm genuine review stamped peer-v1 provenance and left 0 pending review journal entries.
			curTask := rf.state().Tasks["task"]
			wantTrue(t, len(curTask.Reviews) == 1 && curTask.Reviews[0].Attestation != nil &&
				strings.HasPrefix(curTask.Reviews[0].Attestation.MetadataHash, remoteReviewProvenancePrefix),
				"expected peer-v1 provenance stamped on ReviewRecord")
			if tc.noJournal {
				wantTrue(t, rh.mgr.operationJournal == nil, "expected operation journal disabled")
			} else if rh.mgr.operationJournal != nil {
				ops, lErr := rh.mgr.operationJournal.List(rf.id)
				noErr(t, lErr, "list journal")
				for _, op := range ops {
					wantTrue(t, op.Kind != reviewOperationKind || op.Phase == state.OperationConfirmed,
						"expected 0 pending review journal ops, got %s phase=%s", op.OperationID, op.Phase)
				}
			}

			func() {
				rls.mu.Lock()
				defer rls.mu.Unlock()
				tr := rls.aggregate.Task("task")
				switch tc.mode {
				case "strip_marker":
					// Matches old task_report.go enrollment-derived synthetic attestation verbatim.
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						trec.Reviews[0].Attestation = &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"}
					})
				case "stale_policy":
					rv0 := tr.Reviews[0]
					att := *rv0.Attestation
					staleSig, sErr := signRemoteReviewProvenanceLocked(rls, tr, nil, rv0.Witness, rv0.WitnessID, &att, rv0.AssessmentHash, strings.Repeat("0", 64))
					noErr(t, sErr, "sign stale policy provenance")
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						attCopy := *trec.Reviews[0].Attestation
						attCopy.MetadataHash = staleSig
						trec.Reviews[0].Attestation = &attCopy
					})
				case "forged_sig":
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						attCopy := *trec.Reviews[0].Attestation
						attCopy.MetadataHash = remoteReviewProvenancePrefix + strings.Repeat("A", 86)
						trec.Reviews[0].Attestation = &attCopy
					})
				case "tamper_receipt":
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						trec.Reviews[0].ReceiptHash = strings.Repeat("d", 64)
					})
				case "tamper_subject":
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						trec.ReviewSubjectDigest = strings.Repeat("e", 64)
						if trec.ReviewSlotState != nil {
							trec.ReviewSlotState.SubjectDigest = strings.Repeat("e", 64)
						}
					})
				case "clear_slot_digest":
					wantTrue(t, tr.Reviews[0].SlotVerdictDigest != "", "expected non-empty SlotVerdictDigest on fixture")
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						trec.Reviews[0].SlotVerdictDigest = ""
					})
				case "clear_counted_principal":
					wantTrue(t, tr.ReviewSlotState != nil && len(tr.ReviewSlotState.CountedVerdicts) == 1, "expected 1 counted verdict on fixture")
					mutateTaskForTest(rls, "task", func(trec *TaskRecord) {
						trec.ReviewSlotState.CountedVerdicts[0].PrincipalID = ""
					})
				}
				rls.dirtySet.MarkTask("task")
				noErr(t, rls.persistDurableProjectionLocked(), "persist snapshot")
			}()
			stopSurgeryFixtureBackground(t, rh.mgr)

			rf = rf.bind(rf.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
			_, aErr := rf.mgr.ResolveTask(ResolveTaskRequest{
				SwarmID: rf.id, CallerConvID: rf.coordConv, TaskName: "task", Outcome: "accept", Reason: "settle after restart",
			})
			if tc.wantAccept {
				noErr(t, aErr, "genuine current protected remote review must accept across restart")
				wantEq(t, rf.state().Tasks["task"].Status, TaskStatusAccepted, "task accepted after restart")
				return
			}
			wantErr(t, aErr, modelguide.OutcomeHoldUnattested)
			if tc.wantSubstr != "" {
				wantErr(t, aErr, tc.wantSubstr)
			}
			wantTrue(t, rf.state().Tasks["task"].Status != TaskStatusAccepted, "unverified projected remote review must not be accepted")
			// Non-accept cleanup remains available (#207).
			_, cErr := rf.mgr.ResolveTask(ResolveTaskRequest{
				SwarmID: rf.id, CallerConvID: rf.coordConv, TaskName: "task", Outcome: "incomplete", Reason: "cleanup legacy",
			})
			noErr(t, cErr, "#207 non-accept cleanup allowed for rejected projected remote review")
		})
	}
}

func TestEligibilityReview_TaskReportSubSlotStaging(t *testing.T) {
	h := newEligReviewHarness(t)
	fed := newWatchProbeFedMock(onlinePeer("peer-sub"))
	h.mgr.SetFederationDispatcher(fed)
	f := h.initSwarm("conv-subslot-coord", "Sub-Slot Gate", "Verify secondary slot staging enforces eligibility, attestation, stability, and post-unlock rechecks", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	wLoc := f.spawn("w-loc", RoleWorker, "gpt-6-1-terra", parked)
	wRem := f.spawn("w-rem", RoleWorker, "gpt-6-1-terra", parked)
	vGood := f.spawn("v-good", RoleVerifier, "review-specialist", parked)
	ls := f.live()

	setMemberRemoteFixture(ls, wRem.Name, "peer-sub", "gpt-6-1-terra", "GPT-6.1 Terra", "openai")
	var remConv string
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		remConv = ls.aggregate.Member(wRem.Name).ConversationID
	}()

	f.task("t_loc", "Update model weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/model.safetensors"}
		r.Outputs = []string{"output", "metrics"}
		r.Witnesses = []string{vGood.Name}
	})
	f.claim("t_loc", wLoc.Name, func(r *ClaimTaskRequest) { r.Witness = vGood.Name })

	f.task("t_rem", "Update remote model weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/remote.safetensors"}
		r.Outputs = []string{"output", "metrics"}
		r.Witnesses = []string{vGood.Name}
	})
	f.claim("t_rem", wRem.Name, func(r *ClaimTaskRequest) { r.Witness = vGood.Name })

	artCount := func() int {
		entries, err := os.ReadDir(filepath.Join(ls.dir, "artifacts"))
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		noErr(t, err, "ReadDir artifacts")
		return len(entries)
	}
	slotContribCount := func(taskName string) int {
		var n int
		func() {
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			for _, e := range ls.boardCache {
				if e.TaskName == taskName && e.Action == "slot_contributed" {
					n++
				}
			}
		}()
		return n
	}
	assertUnstaged := func(taskName string, wantArts int) {
		t.Helper()
		st := f.state().Tasks[taskName]
		wantEq(t, st.Status, TaskStatusActive, taskName+" remains active")
		_, hasMetrics := st.Artifacts["metrics"]
		wantTrue(t, !hasMetrics, "%s must not stage metrics artifact", taskName)
		wantEq(t, slotContribCount(taskName), 0, taskName+" slot_contributed count")
		if wantArts >= 0 {
			wantEq(t, artCount(), wantArts, taskName+" artifact dir file count")
		}
		var ops int
		func() {
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			ops = ls.aggregate.TaskOperationCount()
		}()
		wantEq(t, ops, 0, taskName+" leaked task operation")
	}

	baseArts := artCount()
	var origLocSHA string
	var origLocGuide modelguide.Advice
	var origLocPub string
	func() {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		tr := ls.aggregate.Task("t_loc")
		origLocSHA, origLocGuide = tr.ClaimModelSHA256, tr.ModelGuide
		origLocPub = ls.aggregate.Member(wLoc.Name).PublicID
	}()

	// 1. Preflight rejections via ReportWork (local protected task).
	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: "bad-explorer",
		Attestation: &nex.ExecutionAttestation{ModelID: "explorer-only"},
	})
	wantErr(t, err, modelguide.OutcomeDenyAuthority)
	assertUnstaged("t_loc", baseArts)

	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: "bad-mismatch",
		Attestation: &nex.ExecutionAttestation{ModelID: "gpt-6-3-astra"},
	})
	wantErr(t, err, modelguide.OutcomeHoldUnattested)
	assertUnstaged("t_loc", baseArts)

	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: "bad-meta",
		Attestation: &nex.ExecutionAttestation{ModelID: "gpt-6-1-terra", MetadataHash: "forged"},
	})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "metadata_hash"), "expected metadata_hash rejection, got %v", err)
	assertUnstaged("t_loc", baseArts)

	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ClaimModelSHA256 = "drifted-sha" })
	}()
	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: "bad-sha",
	})
	wantErr(t, err, modelguide.OutcomeHoldUnattested)
	assertUnstaged("t_loc", baseArts)

	// 2. Direct stageContributionSubSlot (models drift between RUnlock and Lock before StoreContribution).
	_, err = h.mgr.stageContributionSubSlot(ls, wLoc.Name, "t_loc", "metrics", ReportWorkRequest{
		TaskName: "t_loc", Slot: "metrics", Content: "direct-drifted-sha",
	}, 1, localReceipt{})
	wantErr(t, err, modelguide.OutcomeHoldUnattested)
	assertUnstaged("t_loc", baseArts)

	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ClaimModelSHA256 = origLocSHA })
	}()
	_, err = h.mgr.stageContributionSubSlot(ls, wLoc.Name, "t_loc", "metrics", ReportWorkRequest{
		TaskName: "t_loc", Slot: "metrics", Content: "direct-explorer-att",
		Attestation: &nex.ExecutionAttestation{ModelID: "explorer-only"},
	}, 1, localReceipt{})
	wantErr(t, err, modelguide.OutcomeDenyAuthority)
	assertUnstaged("t_loc", baseArts)

	// Preflight and direct stageContributionSubSlot reject populated denials/stale guides without Model.
	for _, mc := range []struct {
		name  string
		guide modelguide.Advice
	}{
		{"denied_no_model_reason_digest", modelguide.Advice{Allowed: false, Reason: "deny:authority", Digest: origLocGuide.Digest}},
		{"denied_reason_only", modelguide.Advice{Allowed: false, Reason: "deny:authority"}},
		{"denied_stale_digest_only", modelguide.Advice{Digest: "stale-digest"}},
		{"denied_digest_only_current", modelguide.Advice{Allowed: false, Digest: origLocGuide.Digest}},
		{"denied_work_only", modelguide.Advice{Allowed: false, Work: modelguide.Work{Role: "implement"}}},
		{"allowed_no_model", modelguide.Advice{Allowed: true, Digest: origLocGuide.Digest}},
		{"allowed_no_model_stale_digest", modelguide.Advice{Allowed: true, Digest: "stale-digest"}},
		{"allowed_empty_digest", modelguide.Advice{Model: origLocGuide.Model, Allowed: true, Work: origLocGuide.Work}},
	} {
		var stable bool
		func() {
			ls.mu.Lock()
			defer ls.mu.Unlock()
			mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = mc.guide })
			stable = reportModelStable(ls.aggregate.Task("t_loc"), ls.aggregate.Member(wLoc.Name), nil)
		}()
		wantTrue(t, !stable, "%s: reportModelStable must return false", mc.name)
		_, pErr := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: "preflight-" + mc.name,
		})
		wantErr(t, pErr, modelguide.OutcomeHoldUnattested)
		assertUnstaged("t_loc", baseArts)
		_, dErr := h.mgr.stageContributionSubSlot(ls, wLoc.Name, "t_loc", "metrics", ReportWorkRequest{
			TaskName: "t_loc", Slot: "metrics", Content: "direct-" + mc.name,
		}, 1, localReceipt{})
		wantErr(t, dErr, modelguide.OutcomeHoldUnattested)
		assertUnstaged("t_loc", baseArts)
	}
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
	}()

	// 3. Post-unlock drift between StoreContribution and CommitContribution.
	driftCases := []struct {
		name    string
		mutate  func()
		restore func()
		wantSub string
	}{
		{
			name: "model_enum_changed",
			mutate: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.ModelEnum = "explorer-only" })
			},
			restore: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.ModelEnum = "gpt-6-1-terra" })
			},
			wantSub: "changed concurrently",
		},
		{
			name: "model_requested_changed",
			mutate: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.ModelRequested = "gpt-6-3-astra" })
			},
			restore: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.ModelRequested = "gpt-6-1-terra" })
			},
			wantSub: "changed concurrently",
		},
		{
			name: "claim_sha_drifted",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ClaimModelSHA256 = "post-store-drift" })
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ClaimModelSHA256 = origLocSHA })
			},
			wantSub: "changed concurrently",
		},
		{
			name: "model_guide_denied_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Model: "gpt-6-1-terra", Allowed: false, Digest: origLocGuide.Digest}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_denied_no_model_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: false, Reason: "deny:authority", Digest: origLocGuide.Digest}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_denied_reason_only_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: false, Reason: "deny:authority"}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_denied_stale_digest_only_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Digest: "stale-digest"}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_denied_digest_only_current_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: false, Digest: origLocGuide.Digest}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_denied_work_only_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: false, Work: modelguide.Work{Role: "implement"}}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_allowed_no_model_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: true, Digest: origLocGuide.Digest}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_allowed_no_model_stale_digest_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Allowed: true, Digest: "stale-digest"}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "model_guide_empty_digest_post_store",
			mutate: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) {
					tr.ModelGuide = modelguide.Advice{Model: origLocGuide.Model, Allowed: true, Work: origLocGuide.Work}
				})
			},
			restore: func() {
				mutateTaskForTest(ls, "t_loc", func(tr *TaskRecord) { tr.ModelGuide = origLocGuide })
			},
			wantSub: modelguide.OutcomeHoldUnattested,
		},
		{
			name: "enrollment_public_id_changed",
			mutate: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.PublicID = "reenrolled-pub" })
			},
			restore: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.PublicID = origLocPub })
			},
			wantSub: "changed concurrently",
		},
		{
			name: "member_killed",
			mutate: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.State = MemberStateKilled })
			},
			restore: func() {
				editMemberFixtureLocked(ls, wLoc.Name, func(m *MemberRecord) { m.State = MemberStateWaiting })
			},
			wantSub: "changed concurrently",
		},
	}
	for _, tc := range driftCases {
		t.Run("post_unlock/"+tc.name, func(t *testing.T) {
			storeFn := func(slot, content, mediaType string) (nex.ArtifactRef, error) {
				ref, pErr := (commitment.ReportAdapter{Artifacts: ls.artifacts}).StoreContribution(slot, content, mediaType)
				ls.mu.Lock()
				tc.mutate()
				ls.mu.Unlock()
				return ref, pErr
			}
			_, dErr := h.mgr.stageContributionSubSlotWithStore(ls, wLoc.Name, "t_loc", "metrics", ReportWorkRequest{
				TaskName: "t_loc", Slot: "metrics", Content: "payload-" + tc.name,
			}, 1, localReceipt{}, storeFn)
			ls.mu.Lock()
			tc.restore()
			ls.mu.Unlock()
			wantTrue(t, dErr != nil && strings.Contains(dErr.Error(), tc.wantSub), "%s: want %q, got %v", tc.name, tc.wantSub, dErr)
			assertUnstaged("t_loc", -1)
		})
	}

	// 4. Remote protected Comlink worker rejections (nil attestation, empty ModelID, mismatched ModelID).
	remBaseArts := artCount()
	for _, rc := range []struct {
		name string
		att  *nex.ExecutionAttestation
	}{
		{"nil_att", nil},
		{"empty_model_id", &nex.ExecutionAttestation{ProviderFamily: "openai"}},
		{"mismatched_model_id", &nex.ExecutionAttestation{ModelID: "gpt-6-3-astra", ProviderFamily: "openai"}},
	} {
		t.Run("remote/"+rc.name, func(t *testing.T) {
			_, rErr := h.mgr.ReportWork(ReportWorkRequest{
				SwarmID: f.id, CallerConvID: remConv, TaskName: "t_rem", Slot: "metrics", Content: "rem-" + rc.name,
				Attestation: rc.att,
			})
			wantErr(t, rErr, modelguide.OutcomeHoldUnattested)
			assertUnstaged("t_rem", remBaseArts)
		})
	}

	// 5. Valid positive sub-slot + primary ReportWork (local and remote protected).
	locSub, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "metrics", Content: `{"loss":0.1}`,
	})
	noErr(t, err, "valid local sub-slot")
	wantEq(t, locSub.Status, TaskStatusActive, "local task active after sub-slot")
	wantTrue(t, locSub.Artifacts["metrics"].Digest != "", "local metrics digest recorded")
	wantEq(t, slotContribCount("t_loc"), 1, "local slot_contributed count")

	locDone, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLoc.ConversationID, TaskName: "t_loc", Slot: "output", Content: "final local output",
	})
	noErr(t, err, "valid local primary report")
	wantEq(t, locDone.Status, TaskStatusReported, "local task reported")
	wantTrue(t, locDone.Artifacts["output"].Digest != "" && locDone.Artifacts["metrics"].Digest == locSub.Artifacts["metrics"].Digest, "local primary preserves staged metrics")

	validRemAtt := &nex.ExecutionAttestation{ModelID: "gpt-6-1-terra", ProviderFamily: "openai"}
	remSub, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: remConv, TaskName: "t_rem", Slot: "metrics", Content: `{"loss":0.2}`,
		Attestation: validRemAtt,
	})
	noErr(t, err, "valid remote sub-slot")
	wantEq(t, remSub.Status, TaskStatusActive, "remote task active after sub-slot")
	wantTrue(t, remSub.Artifacts["metrics"].Digest != "", "remote metrics digest recorded")

	remDone, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: remConv, TaskName: "t_rem", Slot: "output", Content: "final remote output",
		Attestation: validRemAtt,
	})
	noErr(t, err, "valid remote primary report")
	wantEq(t, remDone.Status, TaskStatusReported, "remote task reported")
	wantTrue(t, remDone.Artifacts["output"].Digest != "" && remDone.Artifacts["metrics"].Digest == remSub.Artifacts["metrics"].Digest, "remote primary preserves staged metrics")
}

func TestEligibilityReview_PopulatedModelGuideWithoutModel(t *testing.T) {
	activeAdv := modelGuideAdvice(modelGuideWork(RoleWorker, CostTierStandard, false), "gpt-6-1-terra")
	wantTrue(t, activeAdv.Allowed && activeAdv.Model != "" && activeAdv.Digest != "", "expected valid active worker advice: %+v", activeAdv)
	curSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())

	// 1. Predicate & active-catalog helper across zero-value and every populated edge shape.
	cases := []struct {
		name    string
		adv     modelguide.Advice
		wantHas bool
		wantOK  bool
	}{
		{"zero_legacy_absent", modelguide.Advice{}, false, true},
		{"valid_active", activeAdv, true, true},
		{"denied_no_model_reason_digest", modelguide.Advice{Allowed: false, Reason: "deny:authority", Digest: activeAdv.Digest}, true, false},
		{"denied_reason_only", modelguide.Advice{Allowed: false, Reason: "missing member"}, true, false},
		{"denied_stale_digest_only", modelguide.Advice{Digest: "stale-digest"}, true, false},
		{"denied_digest_only_current", modelguide.Advice{Allowed: false, Digest: activeAdv.Digest}, true, false},
		{"denied_work_role_only", modelguide.Advice{Allowed: false, Work: modelguide.Work{Role: "implement"}}, true, false},
		{"denied_work_readonly_only", modelguide.Advice{Allowed: false, Work: modelguide.Work{ReadOnly: true}}, true, false},
		{"denied_score_only", modelguide.Advice{Allowed: false, Score: 1}, true, false},
		{"denied_brief_only", modelguide.Advice{Allowed: false, Brief: "stale"}, true, false},
		{"whitespace_model_only", modelguide.Advice{Model: "   "}, true, false},
		{"allowed_without_model", modelguide.Advice{Allowed: true}, true, false},
		{"allowed_digest_without_model", modelguide.Advice{Allowed: true, Digest: activeAdv.Digest}, true, false},
		{"allowed_stale_digest_without_model", modelguide.Advice{Allowed: true, Digest: "stale-digest"}, true, false},
		{"allowed_empty_digest", modelguide.Advice{Model: activeAdv.Model, Allowed: true, Work: activeAdv.Work}, true, false},
		{"allowed_stale_digest", modelguide.Advice{Model: activeAdv.Model, Allowed: true, Work: activeAdv.Work, Digest: "stale-digest"}, true, false},
		{"allowed_unknown_model", modelguide.Advice{Model: "nonexistent-guide-id", Allowed: true, Work: activeAdv.Work, Digest: activeAdv.Digest}, true, false},
		{"denied_with_model", modelguide.Advice{Model: activeAdv.Model, Allowed: false, Work: activeAdv.Work, Digest: activeAdv.Digest, Reason: "denied"}, true, false},
	}
	mem := &MemberRecord{
		Name: "w", Role: RoleWorker, Transport: TransportLocal,
		ModelEnum: "gpt-6-1-terra", ModelLabel: "GPT-6.1 Terra", ModelRequested: "gpt-6-1-terra",
		ModelFamily: "openai", ProviderFamily: "openai",
	}
	for _, tc := range cases {
		t.Run("helper/"+tc.name, func(t *testing.T) {
			wantEq(t, hasRecordedModelGuide(tc.adv), tc.wantHas, "hasRecordedModelGuide")
			wantEq(t, reviewGuideMatchesActive(tc.adv), tc.wantOK, "reviewGuideMatchesActive")
			tr := &TaskRecord{
				Name: "t", Purpose: "Implement helper", CostTier: CostTierStandard,
				ClaimModelSHA256: claimModelSHA256(mem), ModelGuide: tc.adv,
			}
			wantEq(t, reportModelStableWithPolicy(tr, mem, nil, curSHA), tc.wantOK, "reportModelStableWithPolicy")
		})
	}

	// 2. Worker report eligibility (:749) and acceptance (:865 worker, :897 reviewer).
	h := newEligReviewHarness(t)
	f := h.initSwarm("conv-mg-nomodel", "ModelGuide NoModel", "Verify populated modelless guides rejected across report and accept", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v1", RoleVerifier, "review-specialist", parked)
	f.task("t1", "Update handler", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/handler.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim("t1", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	ls := f.live()
	requiredInvalid := func(validDigest string) []struct {
		name  string
		guide modelguide.Advice
	} {
		return []struct {
			name  string
			guide modelguide.Advice
		}{
			{"denied_no_model_reason_digest", modelguide.Advice{Allowed: false, Reason: "deny:authority", Digest: validDigest}},
			{"denied_reason_only", modelguide.Advice{Allowed: false, Reason: "deny:authority"}},
			{"denied_stale_digest_only", modelguide.Advice{Digest: "stale-digest"}},
			{"allowed_no_model", modelguide.Advice{Allowed: true, Digest: validDigest}},
		}
	}

	var origWGuide modelguide.Advice
	func() {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		origWGuide = ls.aggregate.Task("t1").ModelGuide
	}()
	for _, tc := range requiredInvalid(origWGuide.Digest) {
		t.Run("report/"+tc.name, func(t *testing.T) {
			func() {
				ls.mu.Lock()
				defer ls.mu.Unlock()
				wMem := ls.aggregate.Member(w.Name)
				mutateTaskForTest(ls, "t1", func(tr *TaskRecord) { tr.ModelGuide = tc.guide })
				wantTrue(t, !reportModelStableWithPolicy(ls.aggregate.Task("t1"), wMem, nil, curSHA), "reportModelStableWithPolicy must reject %s", tc.name)
				_, err := verifyWorkerReportEligibilityLocked(ls, wMem, ls.aggregate.Task("t1"), nil, curSHA, true, nex.WorkCompleted)
				wantErr(t, err, modelguide.OutcomeHoldUnattested)
			}()
			_, repErr := h.mgr.ReportWork(ReportWorkRequest{
				SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t1", Content: "blocked-" + tc.name,
			})
			wantErr(t, repErr, modelguide.OutcomeHoldUnattested)
			wantEq(t, f.state().Tasks["t1"].Status, TaskStatusActive, "primary ReportWork must stay active on %s", tc.name)
		})
	}
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		wMem := ls.aggregate.Member(w.Name)
		mutateTaskForTest(ls, "t1", func(tr *TaskRecord) {
			tr.ModelGuide = modelguide.Advice{Allowed: false, Reason: "deny:authority", Digest: origWGuide.Digest}
		})
		// TransportExec skip preserved even when ModelGuide is populated and denied.
		execMem := *cloneMember(wMem)
		execMem.Transport = TransportExec
		_, execErr := verifyWorkerReportEligibilityLocked(ls, &execMem, ls.aggregate.Task("t1"), nil, curSHA, false, nex.WorkCompleted)
		noErr(t, execErr, "TransportExec worker bypasses recorded ModelGuide check")
		// Zero-value legacy ModelGuide stays accepted.
		mutateTaskForTest(ls, "t1", func(tr *TaskRecord) { tr.ModelGuide = modelguide.Advice{} })
		wantTrue(t, reportModelStableWithPolicy(ls.aggregate.Task("t1"), wMem, nil, curSHA), "zero-value legacy ModelGuide stays stable")
		_, zeroErr := verifyWorkerReportEligibilityLocked(ls, wMem, ls.aggregate.Task("t1"), nil, curSHA, true, nex.WorkCompleted)
		noErr(t, zeroErr, "zero-value legacy ModelGuide stays allowed")
		mutateTaskForTest(ls, "t1", func(tr *TaskRecord) { tr.ModelGuide = origWGuide })
	}()

	f.report(w.Name, "t1", "done")
	_, rErr := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t1", Assessment: "looks good",
	})
	noErr(t, rErr, "WitnessReview")

	var origRGuide modelguide.Advice
	func() {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		origRGuide = ls.aggregate.Task("t1").Reviews[0].ModelGuide
	}()
	for _, tc := range requiredInvalid(origWGuide.Digest) {
		t.Run("accept_worker/"+tc.name, func(t *testing.T) {
			ls.mu.Lock()
			defer ls.mu.Unlock()
			mutateTaskForTest(ls, "t1", func(tr *TaskRecord) {
				tr.ModelGuide = tc.guide
				tr.Reviews[0].ModelGuide = origRGuide
			})
			err := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t1"), curSHA)
			wantTrue(t, err != nil && strings.Contains(err.Error(), "recorded worker model guide"), "want worker guide rejection, got %v", err)
		})
	}
	for _, tc := range requiredInvalid(origRGuide.Digest) {
		t.Run("accept_reviewer/"+tc.name, func(t *testing.T) {
			ls.mu.Lock()
			defer ls.mu.Unlock()
			mutateTaskForTest(ls, "t1", func(tr *TaskRecord) {
				tr.ModelGuide = origWGuide
				tr.Reviews[0].ModelGuide = tc.guide
			})
			err := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t1"), curSHA)
			wantTrue(t, err != nil && strings.Contains(err.Error(), "model guide is denied or stale"), "want reviewer guide rejection, got %v", err)
		})
	}
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		mutateTaskForTest(ls, "t1", func(tr *TaskRecord) {
			tr.ModelGuide = modelguide.Advice{}
			tr.Reviews[0].ModelGuide = modelguide.Advice{}
		})
		noErr(t, verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t1"), curSHA), "zero-value legacy guides accept")

		mutateTaskForTest(ls, "t1", func(tr *TaskRecord) {
			tr.ModelGuide = origWGuide
			tr.Reviews[0].ModelGuide = origRGuide
		})
		noErr(t, verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t1"), curSHA), "valid active guides accept")
	}()

	// 3. Journal replay (recoverReviewLocked :242) rejects all required invalid shapes and allows zero-value and valid active guides.
	replayCases := []struct {
		name        string
		guide       modelguide.Advice
		wantRecover bool
	}{
		{"zero_legacy_recovers", modelguide.Advice{}, true},
		{"valid_active_recovers", origRGuide, true},
	}
	for _, tc := range requiredInvalid(origRGuide.Digest) {
		replayCases = append(replayCases, struct {
			name        string
			guide       modelguide.Advice
			wantRecover bool
		}{tc.name + "_retained", tc.guide, false})
	}
	for _, rc := range replayCases {
		t.Run("replay/"+rc.name, func(t *testing.T) {
			enableClaimJournal(t, StoreBackendSQLite)
			rh := newEligReviewHarness(t)
			rf := rh.initSwarm("conv-mg-replay", "MG Replay", "Verify recoverReviewLocked rejects modelless guide denial", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
			rw := rf.spawn("worker", RoleWorker, "gpt-6-1-terra", parked)
			rv := rf.spawn("witness", RoleVerifier, "review-specialist", parked)
			rf.task("task", "Update module", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/mod.go"}
				r.Witnesses = []string{rv.Name}
			})
			rf.claim("task", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })
			rf.report(rw.Name, "task", "done")
			stopSurgeryFixtureBackground(t, rh.mgr)

			rls := rf.live()
			var wv *KeyVault
			var cmd lifecycle.ReviewCommit
			func() {
				rls.mu.Lock()
				defer rls.mu.Unlock()
				task, member := rls.aggregate.Task("task"), rls.aggregate.Member("witness")
				wv = rls.memberVaultLocked("witness")
				pub, ok, pErr := wv.PublicKey("witness")
				noErr(t, pErr, "pub")
				wantTrue(t, ok, "witness pub")
				cmd = lifecycle.ReviewCommit{
					TaskName: task.Name, Caller: "witness", ProtocolID: task.ProtocolID, ActorID: pub.ID(),
					Scope: task.Scope, ReportHash: task.ReportHash, AssessmentHash: nex.Hash("ok"),
					Generation: task.Generation, Height: task.AttemptHeight,
				}
				cp := reviewCheckpoint{
					Version: 1, Expected: lifecycle.VersionOf(task),
					Member:    lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID, CreatedAt: member.CreatedAt},
					Commit:    cmd,
					Record:    ReviewRecord{ModelGuide: rc.guide, Witness: "witness", WitnessID: pub.ID(), Assessment: "ok", AssessmentHash: cmd.AssessmentHash, ProtocolVersion: ProtocolVersionV3},
					PolicySHA: curSHA, ReviewerModelEnum: member.ModelEnum, ReviewerModelLabel: member.ModelLabel,
				}
				_, jErr := rf.mgr.beginJournaledReviewLocked(rls, cp)
				noErr(t, jErr, "begin review journal")
				noErr(t, rls.persistDurableProjectionLocked(), "persist projection")
			}()
			stores, _, rel, sErr := rls.residency.Acquire()
			noErr(t, sErr, "stores")
			_, cErr := (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{wv, "witness"}}).CommitReview(cmd)
			rel()
			noErr(t, cErr, "commit review")

			rf = rf.bind(rf.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
			gotTask := rf.state().Tasks["task"]
			if rc.wantRecover {
				wantEq(t, len(gotTask.Reviews), 1, "zero-value legacy guide must recover review")
				return
			}
			op := onlyTaskJournalOperation(t, rf, reviewOperationKind)
			wantEq(t, op.Phase, state.OperationUnknown, "modelless denied guide replay must stay OperationUnknown")
			wantEq(t, len(gotTask.Reviews), 0, "modelless denied guide replay must not project review")
		})
	}
}

func TestEligibilityReview_OpaqueEnumAttestation(t *testing.T) {
	cat, err := modelguide.BuiltinCatalog()
	noErr(t, err, "BuiltinCatalog")
	prevGuide := modelguide.Active()
	modelguide.SetActive(cat)
	t.Cleanup(func() { modelguide.SetActive(prevGuide) })

	const (
		opaqueEnum  = "MODEL_SYNTH_OPAQUE_PRO_NEXT"
		opaqueLabel = "Gemini Pro Next"
		knownAlt    = "flash-lite"
	)
	wantEq(t, cat.Match(opaqueEnum), "default", "opaque enum must not match a named catalog entry directly")
	guideModel := cat.Match(opaqueEnum, opaqueLabel, "pro-next")
	if guideModel == "default" || guideModel == "" {
		// Pick a guaranteed non-default catalog entry label if builtin names differ.
		for _, id := range cat.IDs() {
			if id != "default" && id != knownAlt {
				guideModel = id
				break
			}
		}
	}
	wantTrue(t, guideModel != "default" && guideModel != "", "expected non-default guide model, got %q", guideModel)
	wantTrue(t, cat.Match(knownAlt) != guideModel, "alternate model must differ from %q", guideModel)

	if exp, suf := splitModelEffort("openai:gpt-5.4"); exp != "" || suf != "" {
		t.Fatalf("provider-prefixed model ID must not be parsed as effort: exp=%q suf=%q", exp, suf)
	}
	if exp, _ := splitModelEffort("openai:gpt-5.4:high"); exp != "high" {
		t.Fatalf("expected explicit effort high on provider-prefixed ID, got %q", exp)
	}
	if exp, suf := splitModelEffort("gemini-2-5-pro-high:low"); exp != "low" || suf != "high" {
		t.Fatalf("expected (low, high) on gemini-2-5-pro-high:low, got (%q, %q)", exp, suf)
	}

	const (
		plainModel     = "gemini-2-5-pro"
		opaqueNoEffort = "MODEL_SYNTH_OPAQUE_NO_EFFORT"
	)
	wantEq(t, cat.Match(plainModel), plainModel, "plainModel must resolve to itself")
	if exp, suf := splitModelEffort(plainModel); exp != "" || suf != "" {
		t.Fatalf("plainModel %q must be effort-free, got exp=%q suf=%q", plainModel, exp, suf)
	}
	wantEq(t, cat.Match(opaqueNoEffort), "default", "opaqueNoEffort must not match catalog directly")

	baseRM := &MemberRecord{
		Name:           "v1",
		Role:           RoleVerifier,
		ModelEnum:      opaqueEnum,
		ModelLabel:     guideModel,
		ModelRequested: guideModel,
		ModelFamily:    "google",
	}
	cases := []struct {
		name     string
		attID    string
		guide    string
		rm       *MemberRecord
		switched bool
		want     bool
	}{
		{"opaque_matching_unswitched", opaqueEnum, guideModel, baseRM, false, true},
		{"opaque_mismatched_enum", "MODEL_SYNTH_OTHER_99", guideModel, baseRM, false, false},
		{"opaque_empty_member_enum", opaqueEnum, guideModel, &MemberRecord{ModelLabel: guideModel}, false, false},
		{"known_mismatched_model", knownAlt, guideModel, baseRM, false, false},
		{"known_matching_model", guideModel, guideModel, baseRM, false, true},
		{"opaque_switched_after_review", opaqueEnum, guideModel, baseRM, true, false},
		{"known_mismatched_after_switch", knownAlt, guideModel, baseRM, true, false},
		{"known_matching_after_switch", guideModel, guideModel, baseRM, true, true},
		{"opaque_effort_mismatch_vs_label", "MODEL_SYNTH_OPAQUE_LOW", guideModel, &MemberRecord{
			ModelEnum: "MODEL_SYNTH_OPAQUE_LOW", ModelLabel: guideModel + " (High)", ModelRequested: guideModel,
		}, false, false},
		{"opaque_effort_mismatch_vs_req", "MODEL_SYNTH_OPAQUE_LOW", guideModel, &MemberRecord{
			ModelEnum: "MODEL_SYNTH_OPAQUE_LOW", ModelLabel: guideModel, ModelRequested: guideModel + ":high",
		}, false, false},
		{"known_effort_mismatch_vs_enum", guideModel + ":low", guideModel, &MemberRecord{
			ModelEnum: guideModel + ":high", ModelLabel: guideModel,
		}, false, false},
		{"opaque_default_guide_mismatch", "MODEL_SYNTH_SPOOF", "default", &MemberRecord{
			ModelEnum: "MODEL_SYNTH_REAL",
		}, false, false},
		{"opaque_default_guide_match", "MODEL_SYNTH_REAL", "default", &MemberRecord{
			ModelEnum: "MODEL_SYNTH_REAL",
		}, false, true},
		{"opaque_default_guide_label_req_conflict", "MODEL_SYNTH_REAL", "default", &MemberRecord{
			ModelEnum: "MODEL_SYNTH_REAL", ModelLabel: "Custom (High)", ModelRequested: "custom:low",
		}, false, false},
		{"known_plain_label_req_effort_conflict", plainModel, plainModel, &MemberRecord{
			ModelEnum: plainModel, ModelLabel: plainModel + " (High)", ModelRequested: plainModel + ":low",
		}, false, false},
		{"known_guide_label_req_effort_conflict", guideModel, guideModel, &MemberRecord{
			ModelEnum: guideModel, ModelLabel: guideModel + " (High)", ModelRequested: guideModel + ":low",
		}, false, false},
		{"known_plain_label_req_effort_conflict_after_switch", plainModel, plainModel, &MemberRecord{
			ModelEnum: plainModel, ModelLabel: plainModel + " (High)", ModelRequested: plainModel + ":low",
		}, true, true},
		{"known_plain_att_vs_label_effort_conflict", plainModel + ":low", plainModel, &MemberRecord{
			ModelEnum: plainModel, ModelLabel: plainModel + " (High)",
		}, false, false},
		{"known_plain_att_vs_req_effort_conflict", plainModel + ":low", plainModel, &MemberRecord{
			ModelEnum: plainModel, ModelRequested: plainModel + ":high",
		}, false, false},
		{"known_plain_dropped_enum_effort", plainModel, plainModel, &MemberRecord{
			ModelEnum: plainModel + ":high", ModelLabel: plainModel + " (High)",
		}, false, false},
		{"known_plain_matching_effort", plainModel + ":high", plainModel, &MemberRecord{
			ModelEnum: plainModel + ":high", ModelLabel: plainModel + " (High)", ModelRequested: plainModel + ":high",
		}, false, true},
		{"known_plain_self_conflicting_after_switch", plainModel + "-high:low", plainModel, nil, true, false},
		{"opaque_effort_free_label_req_conflict", opaqueNoEffort, plainModel, &MemberRecord{
			ModelEnum: opaqueNoEffort, ModelLabel: plainModel + " (High)", ModelRequested: plainModel + ":low",
		}, false, false},
		{"opaque_effort_free_label_only_positive", opaqueNoEffort, plainModel, &MemberRecord{
			ModelEnum: opaqueNoEffort, ModelLabel: plainModel + " (High)", ModelRequested: plainModel,
		}, false, true},
		{"opaque_effort_free_matching_effort", opaqueNoEffort, plainModel, &MemberRecord{
			ModelEnum: opaqueNoEffort, ModelLabel: plainModel + " (High)", ModelRequested: plainModel + ":high",
		}, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := attestedReviewerModelMatchesGuide(cat, tc.attID, tc.guide, tc.rm, tc.switched)
			if got != tc.want {
				t.Fatalf("attestedReviewerModelMatchesGuide(%q, %q, switched=%v) = %v, want %v", tc.attID, tc.guide, tc.switched, got, tc.want)
			}
		})
	}

	// End-to-end acceptance gate: opaque ModelEnum accepted unswitched, rejected when spoofed or switched after review.
	t0 := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)
	h := newEligReviewHarness(t, withClock(t0))
	h.ls.setModels(append(eligReviewTestModels(), mkInfo(guideModel, opaqueEnum, 100)))
	f := h.initSwarm("conv-opaque-coord", "Opaque Enum", "Verify opaque reviewer enum acceptance", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v1", RoleVerifier, "gemini-2-5-pro", parked)
	ls := f.live()
	setMemberModelFixture(ls, v.Name, opaqueEnum, guideModel, guideModel, "google")
	f.task("t_opaque", "Implement helper", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_opaque", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.report(w.Name, "t_opaque", "done")
	f.review(v.Name, "t_opaque", false, "verified")

	// Spoofed unknown attestation fails acceptance.
	var origAtt *nex.ExecutionAttestation
	var origSwitch time.Time
	ls.mu.Lock()
	origAtt = ls.aggregate.Task("t_opaque").Reviews[0].Attestation
	origSwitch = ls.aggregate.Member(v.Name).LastModelSwitchAt
	mutateTaskForTest(ls, "t_opaque", func(tr *TaskRecord) {
		cp := *origAtt
		cp.ModelID = "MODEL_SYNTH_SPOOFED"
		tr.Reviews[0].Attestation = &cp
	})
	spoofErr := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t_opaque"), modelguide.EligibilityPolicySHA())
	mutateTaskForTest(ls, "t_opaque", func(tr *TaskRecord) {
		tr.Reviews[0].Attestation = origAtt
	})
	// Switching the reviewer after the review rejects the now-unverifiable opaque enum.
	editMemberFixtureLocked(ls, v.Name, func(m *MemberRecord) {
		m.LastModelSwitchAt = t0.Add(time.Minute)
	})
	switchErr := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t_opaque"), modelguide.EligibilityPolicySHA())
	editMemberFixtureLocked(ls, v.Name, func(m *MemberRecord) {
		m.LastModelSwitchAt = origSwitch
	})
	okErr := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task("t_opaque"), modelguide.EligibilityPolicySHA())
	ls.mu.Unlock()
	wantTrue(t, spoofErr != nil && strings.Contains(spoofErr.Error(), "mismatches recorded model guide"), "spoofed opaque enum must fail: %v", spoofErr)
	wantTrue(t, switchErr != nil && strings.Contains(switchErr.Error(), "mismatches recorded model guide"), "post-switch opaque enum must fail: %v", switchErr)
	noErr(t, okErr, "unswitched opaque enum matching rm.ModelEnum must accept")

	t.Run("coarser_checkpoint_fallback", func(t *testing.T) {
		prof := syntheticMultiBucketProfile()
		prof.Models = append(prof.Models, modelprofile.ModelSpec{
			Code: "MODEL_SYNTH_GPT54_OPAQUE", Alias: "gpt-5-4", Label: "gpt-5-4", Family: "openai", Checkpoint: "gpt-5", Rank: 3, BucketID: synthBucketProNext,
		})
		t.Cleanup(modelprofile.SetActiveForTest(prof))
		wantEq(t, cat.Match("MODEL_SYNTH_GPT54_OPAQUE"), "gpt-5", "single-arg match falls back to coarser checkpoint")
		wantEq(t, cat.Match("MODEL_SYNTH_GPT54_OPAQUE", "gpt-5-4", ""), "gpt-5-4", "full tuple matches specific guide")

		rm := &MemberRecord{ModelEnum: "MODEL_SYNTH_GPT54_OPAQUE", ModelLabel: "gpt-5-4", ModelRequested: "gpt-5-4"}
		wantTrue(t, attestedReviewerModelMatchesGuide(cat, "MODEL_SYNTH_GPT54_OPAQUE", "gpt-5-4", rm, false), "unswitched coarser checkpoint enum must match")
		wantTrue(t, !attestedReviewerModelMatchesGuide(cat, "MODEL_SYNTH_GPT54_OPAQUE", "gpt-5-4", rm, true), "switched coarser checkpoint enum must fail closed")
		wantTrue(t, !attestedReviewerModelMatchesGuide(cat, "gpt-5", "gpt-5-4", &MemberRecord{ModelEnum: "gpt-5", ModelLabel: "gpt-5-4"}, false), "direct alias of coarser model must fail closed")
		wantTrue(t, !attestedReviewerModelMatchesGuide(cat, synthCodeFlashNext, "pro-max", &MemberRecord{ModelEnum: synthCodeFlashNext, ModelLabel: "Gemini Pro Next"}, false), "conflicting checkpoint vs guide must fail closed")
		wantTrue(t, !attestedReviewerModelMatchesGuide(cat, synthCodeFlashNext, "gpt-5-4", &MemberRecord{ModelEnum: synthCodeFlashNext, ModelLabel: "gpt-5-4"}, false), "conflicting checkpoint vs gpt-5-4 must fail closed")
	})

	t.Run("unprotected_supplied_id_witness_review", func(t *testing.T) {
		uh := newEligReviewHarness(t, withClock(t0))
		uh.ls.setModels(append(eligReviewTestModels(), mkInfo(opaqueLabel, opaqueEnum, 100)))
		uh.mgr.SetFederationDispatcher(newWatchProbeFedMock(onlinePeer("peer-unprot")))
		uf := uh.initSwarm("conv-unprot-coord", "Unprotected Supplied ID", "Verify non-protected reviewer supplied ID cannot self-record mismatched guide", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
		uw := uf.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
		vLoc := uf.spawn("v-loc", RoleVerifier, "gemini-2-5-pro", parked)
		vRem := uf.spawn("v-rem", RoleVerifier, "gemini-2-5-pro", parked)
		vOpq := uf.spawn("v-opq", RoleVerifier, "gemini-2-5-pro", parked)
		uls := uf.live()
		setMemberRemoteFixture(uls, vRem.Name, "peer-unprot", "gemini-2-5-pro", "Gemini 2.5 Pro", "google")
		setMemberModelFixture(uls, vOpq.Name, opaqueEnum, opaqueLabel, "pro-next", "google")
		remConv := "comlink:peer-unprot:" + vRem.Name

		const fakeQuota429 = `fail-closed dissent: remote verifier execution failed: rpc /exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle status 500: {"code":"internal","message":"transport error (ResourceExhausted, HTTP 429): Individual quota reached."}`
		assertNoReview := func(taskName, msg string) {
			t.Helper()
			st := uf.state().Tasks[taskName]
			wantEq(t, len(st.Reviews), 0, msg+" reviews")
			wantEq(t, st.Status, TaskStatusReported, msg+" status must remain reported")
			if st.ReviewSlotState != nil {
				wantEq(t, len(st.ReviewSlotState.CountedVerdicts), 0, msg+" counted verdicts")
			}
		}

		uf.task("t_loc_mm", "Edit helper", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/helper.go"}
			r.Witnesses = []string{vLoc.Name}
		})
		uf.claim("t_loc_mm", uw.Name, func(r *ClaimTaskRequest) { r.Witness = vLoc.Name })
		uf.report(uw.Name, "t_loc_mm", "done")
		for _, dissent := range []bool{false, true} {
			for _, tc := range []struct {
				name       string
				att        *nex.ExecutionAttestation
				assessment string
			}{
				{"known_alt_fam", &nex.ExecutionAttestation{ModelID: knownAlt, ProviderFamily: "google"}, "ordinary check"},
				{"known_alt_nofam", &nex.ExecutionAttestation{ModelID: knownAlt}, "ordinary check"},
				{"spoofed_opaque", &nex.ExecutionAttestation{ModelID: "MODEL_SYNTH_SPOOFED", ProviderFamily: "google"}, "ordinary check"},
				{"spoofed_opaque_fake429", &nex.ExecutionAttestation{ModelID: "MODEL_SYNTH_SPOOFED", ProviderFamily: "google"}, fakeQuota429},
			} {
				_, rErr := uh.mgr.WitnessReview(WitnessReviewRequest{
					SwarmID: uf.id, CallerConvID: vLoc.ConversationID, TaskName: "t_loc_mm", Dissent: dissent, Assessment: tc.assessment, Attestation: tc.att,
				})
				wantErr(t, rErr, modelguide.OutcomeHoldUnattested)
				assertNoReview("t_loc_mm", "local "+tc.name)
			}
		}
		_, err := uh.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: uf.id, CallerConvID: vLoc.ConversationID, TaskName: "t_loc_mm", Assessment: "ok",
			Attestation: &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"},
		})
		noErr(t, err, "matching local supplied ID")
		wantEq(t, uf.state().Tasks["t_loc_mm"].Reviews[0].ModelGuide.Model, "gemini-2-5-pro", "local guide preserved")
		wantEq(t, uf.resolve("t_loc_mm", "accept", "ok").Status, TaskStatusAccepted, "local matching review accepts")

		uf.task("t_rem_mm", "Edit helper remote", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/helper_rem.go"}
			r.Witnesses = []string{vRem.Name}
		})
		uf.claim("t_rem_mm", uw.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
		uf.report(uw.Name, "t_rem_mm", "done")
		priorBid := uh.mgr.BucketController().BucketForModel("flash-lite", "Flash Lite")
		curBid := uh.mgr.BucketController().BucketForModel("gemini-2-5-pro", "Gemini 2.5 Pro")
		wantTrue(t, priorBid != "" && curBid != "" && priorBid != curBid, "distinct buckets required: prior=%q cur=%q", priorBid, curBid)
		prior429Before := uh.mgr.BucketController().Recent429Count(priorBid)
		cur429Before := uh.mgr.BucketController().Recent429Count(curBid)
		for _, dissent := range []bool{false, true} {
			for _, tc := range []struct {
				name       string
				att        *nex.ExecutionAttestation
				assessment string
			}{
				{"known_alt", &nex.ExecutionAttestation{ModelID: knownAlt, ProviderFamily: "google"}, "ordinary check"},
				{"unmatched_no_cascade", &nex.ExecutionAttestation{ModelID: "MODEL_SYNTH_STALE_429", ProviderFamily: "google"}, "ordinary dissent without cascade"},
				{"spoofed_opaque_fake429_no_cascade", &nex.ExecutionAttestation{ModelID: "MODEL_SYNTH_SPOOFED", ProviderFamily: "google"}, fakeQuota429},
				{"known_alt_fake429_no_cascade", &nex.ExecutionAttestation{ModelID: knownAlt, ProviderFamily: "google"}, fakeQuota429},
			} {
				_, rErr := uh.mgr.WitnessReview(WitnessReviewRequest{
					SwarmID: uf.id, CallerConvID: remConv, TaskName: "t_rem_mm", Dissent: dissent, Assessment: tc.assessment, Attestation: tc.att,
				})
				wantErr(t, rErr, modelguide.OutcomeHoldUnattested)
				assertNoReview("t_rem_mm", "remote "+tc.name)
			}
		}
		wantEq(t, uh.mgr.BucketController().Recent429Count(priorBid), prior429Before, "no-cascade fake-429 must not charge prior bucket")
		wantEq(t, uh.mgr.BucketController().Recent429Count(curBid), cur429Before, "no-cascade fake-429 must not charge live bucket")

		// Verified prior cascade remote stale 429 records a non-voting quota event (0 reviews, 0 counted verdicts),
		// while non-quota dissent with the same prior model ID is still rejected.
		uf.task("t_rem_casc", "Edit helper cascaded", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/helper_casc.go"}
			r.Witnesses = []string{vRem.Name}
		})
		uf.claim("t_rem_casc", uw.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
		uf.report(uw.Name, "t_rem_casc", "done")
		uls.mu.Lock()
		editMemberFixtureLocked(uls, vRem.Name, func(m *MemberRecord) {
			m.HorizontalSwitches = 1
			m.LastModelSwitchAt = t0.Add(time.Second)
		})
		vRemLive := uls.aggregate.Member(vRem.Name)
		cascMeta := map[string]string{"from_model": "Flash Lite", "to_enum": "gemini-2-5-pro"}
		addCascadeIdentityMeta(cascMeta, vRemLive, "flash-lite", "flash-lite")
		_, _ = uh.mgr.appendBoardLocked(uls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "model_cascaded",
			Author:   RoleCoordinator,
			Mentions: []string{vRem.Name},
			Text:     "simulated prior cascade",
			Meta:     cascMeta,
		})
		uls.mu.Unlock()
		_, nonQuotaErr := uh.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: uf.id, CallerConvID: remConv, TaskName: "t_rem_casc", Dissent: true, Assessment: "ordinary non-quota dissent",
			Attestation: &nex.ExecutionAttestation{ModelID: "flash-lite", ProviderFamily: "google"},
		})
		wantErr(t, nonQuotaErr, modelguide.OutcomeHoldUnattested)
		assertNoReview("t_rem_casc", "cascaded non-quota mismatched dissent")
		_, staleQuotaErr := uh.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: uf.id, CallerConvID: remConv, TaskName: "t_rem_casc", Dissent: true, Assessment: fakeQuota429,
			Attestation: &nex.ExecutionAttestation{ModelID: "flash-lite", ProviderFamily: "google"},
		})
		noErr(t, staleQuotaErr, "verified prior cascade stale quota 429 handled non-voting")
		assertNoReview("t_rem_casc", "verified prior cascade stale quota 429 must be non-voting")
		wantEq(t, uh.mgr.BucketController().Recent429Count(priorBid), prior429Before+1, "prior cascaded bucket charged")
		wantEq(t, uh.mgr.BucketController().Recent429Count(curBid), cur429Before, "live bucket not charged")
		wantTrue(t, len(boardEntriesWithAction(t, uf, "stale_remote_quota_ignored")) == 1, "expected 1 stale_remote_quota_ignored audit entry")

		// #438 negative & positive controls: typed stale-only error, exact prior model identity,
		// same-bucket wrong-ID rejection, rung mismatch, re-enrolled same-name rejection,
		// same-enum effort conflict, and multi-hop chain + canonical alias acceptance.
		t.Run("stale_remote_quota_strict_identity_and_enrollment", func(t *testing.T) {
			prof := syntheticMultiBucketProfile()
			t.Cleanup(modelprofile.SetActiveForTest(prof))
			sh := newEligReviewHarness(t, withClock(t0))
			sh.ls.setModels(makeCatalogWith(t0, map[string]float64{
				synthBucketAlpha:     80,
				synthBucketFlashNext: 80,
				synthBucketProNext:   80,
				synthBucketBetaWTU:   80,
			}))
			sh.mgr.bucketCtrl.UpdateFromModels(makeCatalogWith(t0, map[string]float64{
				synthBucketAlpha:     80,
				synthBucketFlashNext: 80,
				synthBucketProNext:   80,
				synthBucketBetaWTU:   80,
			}))
			sh.mgr.SetFederationDispatcher(newWatchProbeFedMock(onlinePeer("peer-s438")))
			sf := sh.initSwarm("conv-s438-coord", "Strict Stale 429", "Verify exact prior identity and enrollment binding", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
			sw := sf.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
			sv := sf.spawn("v-rem", RoleVerifier, "pro-next", parked)
			sv2 := sf.spawn("v-eff", RoleVerifier, "gemini-2-5-pro", parked)
			sls := sf.live()
			setMemberRemoteFixture(sls, sv.Name, "peer-s438", synthCodeProNext, "Gemini Pro Next", "google")
			svConv := "comlink:peer-s438:" + sv.Name
			sf.task("t_s438", "Edit helper", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/s438.go"}
				r.Witnesses = []string{sv.Name}
			})
			sf.claim("t_s438", sw.Name, func(r *ClaimTaskRequest) { r.Witness = sv.Name })
			sf.report(sw.Name, "t_s438", "done")
			sf.task("t_eff", "Edit helper effort", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/eff.go"}
				r.Witnesses = []string{sv2.Name}
			})
			sf.claim("t_eff", sw.Name, func(r *ClaimTaskRequest) { r.Witness = sv2.Name })
			sf.report(sw.Name, "t_eff", "done")

			assertZero := func(tn, msg string) {
				t.Helper()
				st := sf.state().Tasks[tn]
				wantEq(t, len(st.Reviews), 0, msg+" reviews")
				wantEq(t, st.Status, TaskStatusReported, msg+" status")
				if st.ReviewSlotState != nil {
					wantEq(t, len(st.ReviewSlotState.CountedVerdicts), 0, msg+" counted verdicts")
				}
			}

			// Verify typed staleReviewerModelError wrapping boundaries directly.
			sls.mu.Lock()
			editMemberFixtureLocked(sls, sv.Name, func(m *MemberRecord) {
				m.EscalationRung = 1
				m.HorizontalSwitches = 2
				m.LastModelSwitchAt = t0.Add(2 * time.Second)
			})
			editMemberFixtureLocked(sls, sv2.Name, func(m *MemberRecord) {
				m.ModelEnum = "gemini-2-5-pro"
				m.ModelLabel = "gemini-2-5-pro (High)"
				m.ModelRequested = "gemini-2-5-pro:low"
			})
			svMem := sls.aggregate.Member(sv.Name)
			sTask := sls.aggregate.Task("t_s438")
			var staleErr staleReviewerModelError
			_, rungErr := verifyReviewerEligibilityLocked(sls, svMem, sTask, &nex.ExecutionAttestation{
				ModelID: synthCodeAlphaHigh, EscalationRung: 2,
			}, modelguide.EligibilityPolicySHA())
			_, famErr := verifyReviewerEligibilityLocked(sls, svMem, sTask, &nex.ExecutionAttestation{
				ModelID: synthCodeAlphaHigh, ProviderFamily: "openai",
			}, modelguide.EligibilityPolicySHA())
			_, plainStaleErr := verifyReviewerEligibilityLocked(sls, svMem, sTask, &nex.ExecutionAttestation{
				ModelID: synthCodeAlphaHigh,
			}, modelguide.EligibilityPolicySHA())
			_, sameEnumEffErr := verifyReviewerEligibilityLocked(sls, sls.aggregate.Member(sv2.Name), sls.aggregate.Task("t_eff"), &nex.ExecutionAttestation{
				ModelID: "gemini-2-5-pro", ProviderFamily: "google",
			}, modelguide.EligibilityPolicySHA())
			protTask := &TaskRecord{Name: "t_prot", OwnedPaths: []string{"weights/m.safetensors"}}
			_, protErr := verifyReviewerEligibilityLocked(sls, svMem, protTask, &nex.ExecutionAttestation{
				ModelID: synthCodeAlphaHigh, ProviderFamily: "google",
			}, modelguide.EligibilityPolicySHA())
			sls.mu.Unlock()
			wantTrue(t, rungErr != nil && !errors.As(rungErr, &staleErr), "rung mismatch must NOT wrap staleReviewerModelError: %v", rungErr)
			wantTrue(t, famErr != nil && !errors.As(famErr, &staleErr), "family mismatch must NOT wrap staleReviewerModelError: %v", famErr)
			wantTrue(t, plainStaleErr != nil && errors.As(plainStaleErr, &staleErr), "plain stale mismatch MUST wrap staleReviewerModelError: %v", plainStaleErr)
			wantTrue(t, sameEnumEffErr != nil && !errors.As(sameEnumEffErr, &staleErr), "same-enum effort conflict must NOT wrap staleReviewerModelError: %v", sameEnumEffErr)
			wantTrue(t, protErr != nil && !errors.As(protErr, &staleErr), "protected mismatch must NOT wrap staleReviewerModelError: %v", protErr)

			// Same-enum effort-conflict negative control via WitnessReview.
			_, effWErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: sv2.ConversationID, TaskName: "t_eff", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro", ProviderFamily: "google"},
			})
			wantErr(t, effWErr, modelguide.OutcomeHoldUnattested)
			assertZero("t_eff", "same-enum effort conflict")

			// Verify synthetic bucket setup: alpha-high and alpha-med share synthBucketAlpha.
			wantEq(t, sh.mgr.BucketController().BucketForModel(synthCodeAlphaHigh, synthCodeAlphaHigh), synthBucketAlpha, "alpha-high bucket")
			wantEq(t, sh.mgr.BucketController().BucketForModel(synthCodeAlphaMed, synthCodeAlphaMed), synthBucketAlpha, "alpha-med shares alpha bucket")
			alphaBefore := sh.mgr.BucketController().Recent429Count(synthBucketAlpha)
			flashBefore := sh.mgr.BucketController().Recent429Count(synthBucketFlashNext)
			proBefore := sh.mgr.BucketController().Recent429Count(synthBucketProNext)

			// 1. Re-enrolled same-name member negative control (different member_public_id / member_conv_id).
			sls.mu.Lock()
			oldMeta := map[string]string{
				"from_model":       "Gemini Alpha (High)",
				"from_enum":        synthCodeAlphaHigh,
				"from_requested":   "alpha-high",
				"to_enum":          synthCodeProNext,
				"member_public_id": "pub-old-killed-member",
				"member_conv_id":   "conv-old-killed-member",
			}
			_, _ = sh.mgr.appendBoardLocked(sls, BoardEntry{
				Kind: BoardKindSystem, Action: "model_cascaded", Author: RoleCoordinator,
				Mentions: []string{sv.Name}, Text: "old enrollment cascade", Meta: oldMeta,
			})
			sls.mu.Unlock()
			_, oldEnrErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh},
			})
			wantErr(t, oldEnrErr, modelguide.OutcomeHoldUnattested)
			assertZero("t_s438", "re-enrolled same-name")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketAlpha), alphaBefore, "old enrollment must not charge alpha")

			// Append verified multi-hop chain for current enrollment: alpha-high -> flash-next -> pro-next.
			sls.mu.Lock()
			liveSV := sls.aggregate.Member(sv.Name)
			hop1Meta := map[string]string{"from_model": "Gemini Alpha (High)", "to_enum": synthCodeFlashNext}
			addCascadeIdentityMeta(hop1Meta, liveSV, synthCodeAlphaHigh, "alpha-high")
			_, _ = sh.mgr.appendBoardLocked(sls, BoardEntry{
				Kind: BoardKindSystem, Action: "model_cascaded", Author: RoleCoordinator,
				Mentions: []string{sv.Name}, Text: "hop 1 alpha->flash", Meta: hop1Meta,
			})
			hop2Meta := map[string]string{"from_model": "Gemini Flash Next", "to_enum": synthCodeProNext}
			addCascadeIdentityMeta(hop2Meta, liveSV, synthCodeFlashNext, "flash-next")
			_, _ = sh.mgr.appendBoardLocked(sls, BoardEntry{
				Kind: BoardKindSystem, Action: "model_cascaded", Author: RoleCoordinator,
				Mentions: []string{sv.Name}, Text: "hop 2 flash->pro", Meta: hop2Meta,
			})
			sls.mu.Unlock()

			// 2. Same-bucket wrong-ID negative control (#438 exact counterexample).
			_, sameBidErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: synthCodeAlphaMed},
			})
			wantErr(t, sameBidErr, modelguide.OutcomeHoldUnattested)
			assertZero("t_s438", "same-bucket wrong-ID")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketAlpha), alphaBefore, "same-bucket wrong-ID must not charge alpha")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketProNext), proBefore, "same-bucket wrong-ID must not charge pro-next")

			// 3. Rung-mismatch negative control (#438 exact counterexample).
			_, rungWErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh, EscalationRung: 2},
			})
			wantErr(t, rungWErr, modelguide.OutcomeHoldUnattested)
			assertZero("t_s438", "rung mismatch")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketAlpha), alphaBefore, "rung mismatch must not charge alpha")

			// 4. Unmatched opaque ID negative control.
			_, unkErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: "MODEL_SYNTH_OTHER_UNRELATED"},
			})
			wantErr(t, unkErr, modelguide.OutcomeHoldUnattested)
			assertZero("t_s438", "unrelated opaque ID")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketAlpha), alphaBefore, "unrelated opaque must not charge alpha")

			// 5. Genuine delayed 429 positive control: exact prior enum across multi-hop chain (alpha-high -> flash-next -> pro-next).
			_, okAlphaErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh},
			})
			noErr(t, okAlphaErr, "genuine delayed 429 on multi-hop exact prior enum")
			assertZero("t_s438", "genuine delayed 429 non-voting")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketAlpha), alphaBefore+1, "exact prior bucket charged")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketProNext), proBefore, "live bucket untouched")

			// 6. Canonical alias match for intermediate hop (gemini-flash-next == synthCodeFlashNext).
			_, okAliasErr := sh.mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: sf.id, CallerConvID: svConv, TaskName: "t_s438", Dissent: true, Assessment: fakeQuota429,
				Attestation: &nex.ExecutionAttestation{ModelID: "gemini-flash-next"},
			})
			noErr(t, okAliasErr, "genuine delayed 429 via canonical alias")
			assertZero("t_s438", "canonical alias delayed 429 non-voting")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketFlashNext), flashBefore+1, "alias prior bucket charged")
			wantEq(t, sh.mgr.BucketController().Recent429Count(synthBucketProNext), proBefore, "live bucket still untouched")
		})

		uf.task("t_opq_mm", "Edit helper opaque", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/helper_opq.go"}
			r.Witnesses = []string{vOpq.Name}
		})
		uf.claim("t_opq_mm", uw.Name, func(r *ClaimTaskRequest) { r.Witness = vOpq.Name })
		uf.report(uw.Name, "t_opq_mm", "done")
		for _, dissent := range []bool{false, true} {
			for _, badID := range []string{knownAlt, "MODEL_SYNTH_SPOOFED"} {
				_, oErr := uh.mgr.WitnessReview(WitnessReviewRequest{
					SwarmID: uf.id, CallerConvID: vOpq.ConversationID, TaskName: "t_opq_mm", Dissent: dissent, Assessment: "mismatch",
					Attestation: &nex.ExecutionAttestation{ModelID: badID, ProviderFamily: "google"},
				})
				wantErr(t, oErr, modelguide.OutcomeHoldUnattested)
				assertNoReview("t_opq_mm", "opaque "+badID)
			}
		}

		_, oErr := uh.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: uf.id, CallerConvID: vOpq.ConversationID, TaskName: "t_opq_mm", Assessment: "ok",
			Attestation: &nex.ExecutionAttestation{ModelID: opaqueEnum, ProviderFamily: "google"},
		})
		noErr(t, oErr, "opaque-enrolled matching supplied ID")
		wantEq(t, uf.state().Tasks["t_opq_mm"].Reviews[0].ModelGuide.Model, guideModel, "opaque matching supplied ID must preserve enrolled guide rather than downgrading to default")
		wantEq(t, uf.resolve("t_opq_mm", "accept", "ok").Status, TaskStatusAccepted, "opaque matching supplied ID accepts")

		// Replay path (recoverReviewLocked) must reject mismatched supplied ID on dissent checkpoints
		// both with a populated ModelGuide and with a zero-value legacy ModelGuide.
		for _, withGuide := range []bool{true, false} {
			label := "zero_guide"
			if withGuide {
				label = "populated_guide"
			}
			t.Run("replay_dissent_mismatch_"+label, func(t *testing.T) {
				enableClaimJournal(t, StoreBackendSQLite)
				rh := newEligReviewHarness(t)
				rf := rh.initSwarm("conv-rep-mm", "Replay Mismatch", "Reject mismatched dissent on replay", func(r *InitSwarmRequest) {
					r.AutoDispatch = boolPtr(false)
					r.AutoSettle = false
				})
				rw := rf.spawn("worker", RoleWorker, "gpt-6-1-terra", parked)
				rv := rf.spawn("witness", RoleVerifier, "gemini-2-5-pro", parked)
				rf.task("task", "Edit helper", func(r *CreateTaskRequest) {
					r.OwnedPaths = []string{"pkg/rep.go"}
					r.Witnesses = []string{rv.Name}
				})
				rf.claim("task", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })
				rf.report(rw.Name, "task", "done")
				stopSurgeryFixtureBackground(t, rh.mgr)

				rls := rf.live()
				var wv *KeyVault
				var cmd lifecycle.ReviewCommit
				func() {
					rls.mu.Lock()
					defer rls.mu.Unlock()
					task, member := rls.aggregate.Task("task"), rls.aggregate.Member("witness")
					wv = rls.memberVaultLocked("witness")
					pub, ok, pErr := wv.PublicKey("witness")
					noErr(t, pErr, "pub")
					wantTrue(t, ok, "witness pub")
					badAtt := &nex.ExecutionAttestation{ModelID: knownAlt, ProviderFamily: "google"}
					cmd = lifecycle.ReviewCommit{
						TaskName: task.Name, Caller: "witness", ProtocolID: task.ProtocolID, ActorID: pub.ID(),
						Scope: task.Scope, ReportHash: task.ReportHash, AssessmentHash: nex.Hash("dissent"),
						Generation: task.Generation, Height: task.AttemptHeight, Dissent: true, Attestation: badAtt,
					}
					var mg modelguide.Advice
					if withGuide {
						mg = rls.reviewGuideLocked(member, task)
					}
					cp := reviewCheckpoint{
						Version: 1, Expected: lifecycle.VersionOf(task),
						Member:             lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID},
						Commit:             cmd,
						Record:             ReviewRecord{ModelGuide: mg, Witness: "witness", WitnessID: pub.ID(), Dissent: true, Assessment: "dissent", AssessmentHash: cmd.AssessmentHash, Attestation: badAtt, ProtocolVersion: ProtocolVersionV3},
						PolicySHA:          modelguide.EligibilityPolicySHA(),
						ReviewerModelEnum:  member.ModelEnum,
						ReviewerModelLabel: member.ModelLabel,
					}
					_, jErr := rf.mgr.beginJournaledReviewLocked(rls, cp)
					noErr(t, jErr, "begin review journal")
					noErr(t, rls.persistDurableProjectionLocked(), "persist projection")
				}()
				stores, _, rel, sErr := rls.residency.Acquire()
				noErr(t, sErr, "stores")
				_, cErr := (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{wv, "witness"}}).CommitReview(cmd)
				rel()
				noErr(t, cErr, "commit review")

				rf = rf.bind(rf.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
				op := onlyTaskJournalOperation(t, rf, reviewOperationKind)
				wantEq(t, op.Phase, state.OperationUnknown, "mismatched dissent replay must stay OperationUnknown")
				gotTask := rf.state().Tasks["task"]
				wantEq(t, len(gotTask.Reviews), 0, "mismatched dissent replay must record 0 reviews")
				if gotTask.ReviewSlotState != nil {
					wantEq(t, len(gotTask.ReviewSlotState.CountedVerdicts), 0, "mismatched dissent replay must record 0 counted verdicts")
				}
			})
		}
	})
}

func TestEligibilityReview_RemoteFallbackModelFamilyAndStrictCrossFamily(t *testing.T) {
	remMem := &MemberRecord{Name: "v-rem", Transport: TransportComlink, ModelFamily: "openai", ProviderFamily: "openai"}
	locMem := &MemberRecord{Name: "v-loc", Transport: TransportLocal, ModelFamily: "openai", ProviderFamily: "openai"}
	plainScope := defaultClassifiedScope()
	protScope := modelguide.ProtectedScope{Domains: []string{modelguide.DomainSecurity}, Classified: true, Risk: modelguide.RiskHigh}

	// (i) Non-protected remote review with nil attestation uses enrolled concrete family.
	wantEq(t, reviewAdapterFallbackModelFamily(remMem, plainScope, "openai", nil), "openai", "non-protected remote nil att")
	// (ii) Remote review with concrete ModelID and empty ProviderFamily must NOT inherit enrolled witFamily.
	wantEq(t, reviewAdapterFallbackModelFamily(remMem, plainScope, "openai", &nex.ExecutionAttestation{ModelID: "gemini-2-5-pro"}), "google", "infer strictly from peer ModelID")
	wantEq(t, reviewAdapterFallbackModelFamily(remMem, plainScope, "openai", &nex.ExecutionAttestation{ModelID: "MODEL_UNKNOWN_99"}), "", "unknown peer ModelID must not inherit enrolled family")
	// (iii) Protected remote review always passes empty fallback family.
	wantEq(t, reviewAdapterFallbackModelFamily(remMem, protScope, "openai", nil), "", "protected remote nil att")
	wantEq(t, reviewAdapterFallbackModelFamily(remMem, protScope, "openai", &nex.ExecutionAttestation{ModelID: "gpt-6-3-astra"}), "", "protected remote with ModelID")
	// Local member keeps enrolled concrete family fallback.
	wantEq(t, reviewAdapterFallbackModelFamily(locMem, protScope, "openai", nil), "openai", "local member keeps fallback")

	// End-to-end: non-protected strict cross-family swarm with remote Comlink reviewer submitting nil attestation
	// satisfies Nexum v3 RequireStrictCrossFamily settlement without fabricating ReviewRecord.Attestation.
	h := newEligReviewHarness(t)
	h.mgr.SetFederationDispatcher(newWatchProbeFedMock(onlinePeer("peer-cf-1")))
	f := h.initSwarm("conv-cf-coord", "Cross Family Remote", "Verify nil attestation remote review under strict cross family", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DefaultWitnessStrategy = "cross_family"
		r.RequireStrictCrossFamily = true
	})
	w := f.spawn("w-goog", RoleWorker, "gemini-2-5-pro", parked)
	vRem := f.spawn("v-oai-rem", RoleVerifier, "gpt-6-3-astra", parked)
	ls := f.live()
	setMemberRemoteFixture(ls, vRem.Name, "peer-cf-1", "gpt-6-3-astra", "GPT-6.3 Astra", "openai")
	f.task("t_cf", "Implement helper", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_cf", w.Name, func(r *ClaimTaskRequest) { r.Witness = vRem.Name })
	f.report(w.Name, "t_cf", "done")
	_, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: "comlink:peer-cf-1:" + vRem.Name, TaskName: "t_cf", Assessment: "approved", Attestation: nil,
	})
	noErr(t, err, "non-protected remote nil-attestation review")
	st := f.state().Tasks["t_cf"]
	wantEq(t, len(st.Reviews), 1, "expected 1 recorded review")
	wantTrue(t, st.Reviews[0].Attestation == nil, "ReviewRecord.Attestation must remain nil on non-protected remote review without peer attestation")
	accepted := f.resolve("t_cf", "accept", "ok")
	wantEq(t, accepted.Status, TaskStatusAccepted, "strict cross-family task must accept cleanly")
}

func TestEligibilityReview_AutoReclaimExplicitMissingKilledIneligible(t *testing.T) {
	h := newEligReviewHarness(t)
	f := h.initSwarm("conv-ar-coord", "AutoReclaim Targets", "Verify explicit AutoReclaim target validation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "gpt-6-1-terra", parked)
	wKilled := f.spawn("w-killed", RoleWorker, "gpt-6-1-terra", parked)
	wInelig := f.spawn("w-inelig", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v1", RoleVerifier, "gpt-6-3-astra", parked)
	_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, wKilled.Name, false)
	noErr(t, err, "kill w-killed")
	ls := f.live()
	setMemberExplorerOnly(ls, wInelig.Name)
	f.task("t_ar", "Implement handler", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/handler.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_ar", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.report(w.Name, "t_ar", "draft")
	f.review(v.Name, "t_ar", true, "needs work")

	for _, tc := range []struct {
		target string
		substr string
	}{
		{"nonexistent", "not found"},
		{wKilled.Name, "is killed"},
		{wInelig.Name, "ineligible"},
	} {
		_, rErr := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_ar",
			Outcome: "reject", Reason: "retry", AutoReclaim: true, ReassignTo: tc.target,
		})
		wantTrue(t, rErr != nil && strings.Contains(rErr.Error(), tc.substr), "target=%q: got err=%v, want %q", tc.target, rErr, tc.substr)
		wantEq(t, f.state().Tasks["t_ar"].Status, TaskStatusReviewed, "target=%q: status must remain reviewed on error", tc.target)
	}
}
