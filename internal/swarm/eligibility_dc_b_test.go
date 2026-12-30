package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nexum/v3/nex"
)

type codexDriverLS struct{ *testFakeLS }

func (codexDriverLS) DriverMeta() harness.Meta {
	return harness.Meta{Name: harness.HostCodex, Connected: true}
}

type fakeRawChildFed struct {
	cl1BaseFed
	mu          sync.Mutex
	dispatched  int
	lastGrant   json.RawMessage
	dispatchErr error
}

func (f *fakeRawChildFed) DispatchChildSwarmRaw(_ context.Context, _, _, _, _ string, grantRaw, _ json.RawMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dispatched++
	f.lastGrant = append(json.RawMessage(nil), grantRaw...)
	return f.dispatchErr
}
func (f *fakeRawChildFed) PruneChildSwarmRaw(context.Context, string, string, string, string) error {
	return nil
}
func (f *fakeRawChildFed) ReturnChildRollupRaw(context.Context, string, string, string, string, json.RawMessage, []byte) error {
	return nil
}
func (f *fakeRawChildFed) PromoteBlackboardRaw(context.Context, string, string, json.RawMessage) error {
	return nil
}
func (f *fakeRawChildFed) RequestAccordVoteRaw(context.Context, string, string, string, string, json.RawMessage) error {
	return nil
}

func TestEligibilityDCBTaskClaimReadinessNilClosed(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-ready", "readiness", "verify nil-closed readiness", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	f.task("t1", "simple check", roTask)
	w := f.spawn("w1", RoleWorker, "flash-lite", parked)
	ls := f.live()
	ls.mu.RLock()
	task := ls.aggregate.Task("t1")
	mem := ls.aggregate.Member(w.Name)
	scoreNilMem, okNilMem := taskRouteScore(nil, task)
	scoreNilTask, okNilTask := taskRouteScore(mem, nil)
	errNilMem := guideTaskClaimError(nil, task)
	errNilTask := guideTaskClaimError(mem, nil)
	misNilMem := taskRequirementMismatchErr(nil, task)
	misNilTask := taskRequirementMismatchErr(mem, nil)
	cand, total := h.mgr.findNextReadyTaskLocked(ls, "", WorkspaceInherit, 3, nil)
	ls.mu.RUnlock()

	if scoreNilMem != 0 || okNilMem {
		t.Fatalf("taskRouteScore(nil, task) = (%d, %v), want (0, false)", scoreNilMem, okNilMem)
	}
	if scoreNilTask != 0 || okNilTask {
		t.Fatalf("taskRouteScore(mem, nil) = (%d, %v), want (0, false)", scoreNilTask, okNilTask)
	}
	if errNilMem == nil || errNilTask == nil {
		t.Fatalf("guideTaskClaimError must fail closed on nil: mem=%v task=%v", errNilMem, errNilTask)
	}
	if misNilMem == nil || misNilTask == nil {
		t.Fatalf("taskRequirementMismatchErr must fail closed on nil: mem=%v task=%v", misNilMem, misNilTask)
	}
	if cand != nil || total != 0 {
		t.Fatalf("findNextReadyTaskLocked(nil) = (%v, %d), want (nil, 0)", cand, total)
	}
}

func TestEligibilityDCBTaskClaimPostUnlockRejectAndRevert(t *testing.T) {
	t.Run("post_unlock_model_change_rejected_no_wake", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		h.mgr.waker.SetScheduleGuard(h.mgr.checkWakeEligibility)
		h.mgr.waker.SetPreSendGuard(h.mgr.CheckWakeSendEligibility)
		f := h.initSwarm("coord-unlock", "unlock gate", "verify post-unlock model check", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("w1", RoleWorker, "pro-next", parked)
		f.task("t1", "Update handler", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a.go"} })
		ls := f.live()
		sentBefore := len(h.ls.sentFor(w.ConversationID))

		var fired atomic.Bool
		fn := func(swarmID, taskName string) {
			if swarmID == f.id && taskName == "t1" && fired.CompareAndSwap(false, true) {
				ls.mu.Lock()
				mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
					m.ModelEnum = "review-specialist"
					m.ModelLabel = "review-specialist"
					m.ModelRequested = "review-specialist"
					m.LastModelSwitchAt = time.Now().UTC().Add(time.Second)
				})
				ls.mu.Unlock()
			}
		}
		claimAfterUnlockTestHook.Store(&fn)
		t.Cleanup(func() { claimAfterUnlockTestHook.Store(nil) })

		if _, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: w.Name,
		}); err == nil {
			t.Fatal("expected ClaimTask to reject after model changed across unlock")
		}
		if !fired.Load() {
			t.Fatal("expected unlock hook to run")
		}
		if got := f.state().Tasks["t1"]; got.Status != TaskStatusUnclaimed || got.Generation != 0 {
			t.Fatalf("rejected claim mutated task state: %+v", got)
		}
		if len(h.ls.sentFor(w.ConversationID)) != sentBefore {
			t.Fatal("rejected post-unlock claim sent a wake")
		}
	})

	t.Run("revert_member_model_on_rejected_pre_claim_mutation", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		f := h.initSwarm("coord-rev", "revert", "partial failure b", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("w1", RoleWorker, "pro-next", parked)
		f.task("t1", "Write go code", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b.go"} })
		ls := f.live()
		ls.mu.Lock()
		orig := cloneMember(ls.aggregate.Member(w.Name))
		cur := ls.aggregate.Member(w.Name)
		mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
			m.ModelEnum = "review-specialist"
			m.ModelLabel = "review-specialist"
			m.AnnealStep = 2
		})
		cur = ls.aggregate.Member(w.Name)
		revertMemberModelLocked(ls, cur, orig)
		after := ls.aggregate.Member(w.Name)
		ls.mu.Unlock()
		if after.ModelEnum != orig.ModelEnum || after.AnnealStep != orig.AnnealStep || cur.ModelEnum != orig.ModelEnum {
			t.Fatalf("revertMemberModelLocked failed: got %+v / %+v, want %+v", after, cur, orig)
		}
	})

	t.Run("post_unlock_checkpoint_refresh_and_recovery", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f := newClaimJournalFixture(t)
		ls := f.live()
		ls.mu.Lock()
		ls.stateStore = claimProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), snapshot: true}
		ls.mu.Unlock()
		_, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: "worker", SuppressWake: true,
		})
		if !errors.Is(err, ErrClaimOutcomeUnknown) {
			t.Fatalf("expected ErrClaimOutcomeUnknown, got %v", err)
		}
		rec := onlyClaimOperation(t, f)
		raw, rErr := f.mgr.operationJournal.ReadPayload(f.id, rec.PayloadHash)
		noErr(t, rErr, "ReadPayload")
		var cp claimCheckpoint
		noErr(t, json.Unmarshal(raw, &cp), "Unmarshal")
		if cp.PolicySHA != modelguide.EligibilityPolicySHA() || cp.PolicySHA == "" {
			t.Fatalf("checkpoint missing PolicySHA: %q", cp.PolicySHA)
		}

		// Simulate post-unlock taper updating checkpoint via refreshModel (append-only StagingRefs)
		// followed by a crash before the task claim projection itself was persisted.
		ls.mu.Lock()
		ls.stateStore = ls.stateStore.(claimProjectionFault).SwarmStateStore
		newMem := mutateMemberForTest(ls, "worker", func(m *MemberRecord) {
			m.ModelEnum = "gemini-3-flash"
			m.ModelLabel = "Gemini 3 Flash"
			m.ModelRequested = "flash"
			m.LastModelSwitchAt = time.Now().UTC().Add(2 * time.Second)
		})
		task := mutateTaskForTest(ls, "task", func(tk *TaskRecord) {
			tk.Status = TaskStatusUnclaimed
			tk.Generation = 0
			tk.ProtocolID = ""
			tk.ProtocolHead = ""
			tk.Assignee = ""
			tk.ClaimModelSHA256 = ""
		})
		newDec := ls.eligibilityForTaskLocked(newMem, task)
		newAdv := eligibilityDecisionToAdvice(newDec, newDec.Advice.Work, newDec.Advice.Model)
		op := &journaledClaim{journal: f.mgr.operationJournal, record: rec, checkpoint: cp}
		refErr := op.refreshModel(newAdv, newDec.PolicySHA, claimModelSHA256(newMem), newMem)
		ls.dirtySet.MarkMember("worker")
		ls.dirtySet.MarkTask("task")
		flushErr := ls.flushDirtyLocked()
		ls.mu.Unlock()
		noErr(t, refErr, "refreshModel")
		noErr(t, flushErr, "flushDirtyLocked")

		// Reopen: reconcileClaimOperationsOnStartup must adopt the refreshed StagingRefs checkpoint.
		f = f.bind(f.h.reopen())
		recovered := onlyClaimOperation(t, f)
		if recovered.Phase != state.OperationConfirmed {
			t.Fatalf("expected refreshed checkpoint recovery to confirm, got %+v", recovered)
		}
		snap := f.state()
		if snap.Tasks["task"].ClaimModelSHA256 != claimModelSHA256(snap.Members["worker"]) {
			t.Fatal("refreshed checkpoint ClaimModelSHA256 not projected")
		}
	})
}

func TestEligibilityDCBClaimRecoveryRejectsStaleCheckpoint(t *testing.T) {
	for _, mode := range []string{"policy_sha_mismatch", "model_drifted_to_prohibited"} {
		t.Run(mode, func(t *testing.T) {
			enableClaimJournal(t, StoreBackendSQLite)
			f := newClaimJournalFixture(t)
			ls := f.live()
			ls.mu.Lock()
			ls.stateStore = claimProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), snapshot: true}
			ls.mu.Unlock()
			_, err := f.mgr.ClaimTask(ClaimTaskRequest{
				SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: "worker", SuppressWake: false,
			})
			if !errors.Is(err, ErrClaimOutcomeUnknown) {
				t.Fatalf("expected ErrClaimOutcomeUnknown, got %v", err)
			}
			rec := onlyClaimOperation(t, f)
			raw, rErr := f.mgr.operationJournal.ReadPayload(f.id, rec.PayloadHash)
			noErr(t, rErr, "ReadPayload")
			var cp claimCheckpoint
			noErr(t, json.Unmarshal(raw, &cp), "Unmarshal")
			var saved claimSavedReceipt
			noErr(t, json.Unmarshal(rec.LastVerifiedReceipt, &saved), "Unmarshal receipt")

			ls.mu.Lock()
			ls.stateStore = ls.stateStore.(claimProjectionFault).SwarmStateStore
			if tok := ls.aggregate.TaskOperationToken("task"); tok != 0 {
				_ = ls.aggregate.CompleteTaskOperationHold("task", tok, rec.OperationID)
				ls.aggregate.ReleaseTaskOperation("task", tok, true)
			}
			mutateTaskForTest(ls, "task", func(tk *TaskRecord) {
				tk.Status = TaskStatusUnclaimed
				tk.Generation = 0
				tk.ProtocolID = ""
				tk.ProtocolHead = ""
				tk.Assignee = ""
				tk.ClaimModelSHA256 = ""
			})
			if mode == "policy_sha_mismatch" {
				cp.PolicySHA = "0000000000000000000000000000000000000000000000000000000000000000"
			} else {
				mutateMemberForTest(ls, "worker", func(m *MemberRecord) {
					m.ModelEnum = "review-specialist"
					m.ModelLabel = "review-specialist"
					m.ModelRequested = "review-specialist"
					m.LastModelSwitchAt = time.Now().UTC().Add(time.Second)
				})
				mutateTaskForTest(ls, "task", func(tk *TaskRecord) {
					tk.ReadOnly = false
					tk.OwnedPaths = []string{"pkg/edit.go"}
				})
			}
			op := &journaledClaim{journal: f.mgr.operationJournal, record: rec, checkpoint: cp, saved: saved}
			recErr := f.mgr.recoverClaimLocked(ls, op)
			tkAfter := ls.aggregate.Task("task")
			memAfter := ls.aggregate.Member("worker")
			ls.mu.Unlock()

			if !errors.Is(recErr, ErrClaimOutcomeUnknown) {
				t.Fatalf("%s: expected ErrClaimOutcomeUnknown, got %v", mode, recErr)
			}
			if tkAfter.Status != TaskStatusUnclaimed || tkAfter.Generation != 0 {
				t.Fatalf("%s: stale checkpoint was projected: %+v", mode, tkAfter)
			}
			if memAfter.PendingWakeSeq != 0 {
				t.Fatalf("%s: stale checkpoint deferred wake seq=%d", mode, memAfter.PendingWakeSeq)
			}
		})
	}
}

func TestEligibilityDCBTaskDispatchSentinelModelSigAndReworkWitness(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-disp", "dispatch", "verify dispatch gating", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "pro-next", parked)
	f.task("t_agent", "Needs specialist", func(r *CreateTaskRequest) {
		r.RequiredAgent = "custom-specialist"
		r.ReadOnly = true
	})

	ls := f.live()
	ls.mu.Lock()
	idx := buildDispatchIndex(h.mgr, ls, ls.aggregate.Members(), map[string]bool{})
	chosen, _ := h.mgr.selectDispatchWorkerForTaskLocked(ls, ls.aggregate.Task("t_agent"), idx, map[string]bool{}, map[string]modelguide.Advice{}, time.Now().UTC())
	errMsg := ls.readyDispatchErr["t_agent"]
	ls.mu.Unlock()
	if chosen != nil {
		t.Fatalf("expected nil chosen worker for mismatched agent, got %+v", chosen)
	}
	if !strings.Contains(errMsg, "required_agent/capability_tags") {
		t.Fatalf("expected mismatch code 7 preserved, got %q", errMsg)
	}

	// modelSig must contain PolicySHA and distinguish eligibility scope / member attributes.
	ls.mu.RLock()
	dw1 := buildDispatchWorker(ls, ls.aggregate.Member(w.Name))
	memAlt := cloneMember(ls.aggregate.Member(w.Name))
	memAlt.FallbackFrom3P = true
	dw2 := buildDispatchWorker(ls, memAlt)
	ls.mu.RUnlock()
	if !strings.Contains(dw1.modelSig, modelguide.EligibilityPolicySHA()) {
		t.Fatalf("modelSig missing PolicySHA: %q", dw1.modelSig)
	}
	if dw1.modelSig == dw2.modelSig {
		t.Fatal("modelSig failed to distinguish FallbackFrom3P")
	}

	// hasIndependentReworkWitnessRLocked must reject an ineligible witness on ML tasks (checked-in catalog fixture).
	fML := h.initSwarm("coord-ml", "ml dispatch", "train ml model weights", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	wML := fML.spawn("w-ml", RoleWorker, "pro-next", parked)
	vInelig := fML.spawn("v-bad", RoleVerifier, "pro-next", parked)
	fML.task("t_ml", "update weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"models/lora.pt"}
	})
	lsML := fML.live()
	lsML.mu.Lock()
	mutateMemberForTest(lsML, vInelig.Name, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
	// Also mark coordinator as anthropic so coordinator cannot act as eligible fallback witness at depth 0.
	mutateMemberForTest(lsML, RoleCoordinator, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
	tkML := lsML.aggregate.Task("t_ml")
	tkML.RequiredWitnesses = []string{vInelig.Name}
	hasBad := h.mgr.hasIndependentReworkWitnessRLocked(lsML, tkML, wML.Name)
	lsML.mu.Unlock()
	if hasBad {
		t.Fatal("hasIndependentReworkWitnessRLocked accepted ineligible witness")
	}
	fML.spawn("v-good", RoleVerifier, "pro-next", parked)
	lsML.mu.RLock()
	hasGood := h.mgr.hasIndependentReworkWitnessRLocked(lsML, tkML, wML.Name)
	lsML.mu.RUnlock()
	if !hasGood {
		t.Fatal("hasIndependentReworkWitnessRLocked rejected eligible witness")
	}

	// ensureCodexClaimRouteLocked rejects empty catalog when ineligible.
	hCodex := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	hCodex.ls.setModels(nil)
	hCodex.mgr.bucketCtrl.UpdateFromModels(nil)
	hCodex.mgr.ls = codexDriverLS{hCodex.ls}
	fC := hCodex.initSwarm("coord-codex", "codex ml", "train ml weights", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	wC := fC.spawn("wc", RoleWorker, "pro-next", parked)
	fC.task("tc", "train", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"ml/run.py"} })
	lsC := fC.live()
	lsC.mu.Lock()
	mutateMemberForTest(lsC, wC.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "review-specialist"
	})
	memC := lsC.aggregate.Member(wC.Name)
	_, avail := hCodex.mgr.ensureCodexClaimRouteLocked(lsC, memC, "tc")
	// applyAutomaticModelChangeLocked must reject switching onto a prohibited model.
	_, adaptErr := hCodex.mgr.applyAutomaticModelChangeLocked(lsC, memC, lsC.aggregate.Task("tc"), lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(memC), Kind: lifecycle.ModelCascade,
		Enum: "review-specialist", Label: "review-specialist", Now: time.Now().UTC(),
	}, false)
	lsC.mu.Unlock()
	if avail {
		t.Fatal("ensureCodexClaimRouteLocked allowed empty Codex catalog for ineligible member")
	}
	if adaptErr == nil {
		t.Fatal("applyAutomaticModelChangeLocked allowed prohibited target model")
	}

	// scheduleDispatchWakes blocks when member is on a prohibited model even if GuardMemberTurn keeps it.
	lsC.mu.Lock()
	mutateTaskForTest(lsC, "tc", func(tk *TaskRecord) {
		tk.Assignee = wC.Name
		tk.Status = TaskStatusActive
	})
	lsC.mu.Unlock()
	sentBefore := len(hCodex.ls.sentFor(wC.ConversationID))
	hCodex.mgr.scheduleDispatchWakes([]wakeRequest{{
		swarmID: fC.id, memberName: wC.Name, convID: wC.ConversationID,
		modelEnum: "review-specialist", taskName: "tc", seq: 1, commitment: true,
	}}, false)
	if hCodex.mgr.waker.Pending(fC.id, wC.Name) || len(hCodex.ls.sentFor(wC.ConversationID)) != sentBefore {
		t.Fatal("scheduleDispatchWakes scheduled a wake for a prohibited model")
	}
}

func TestEligibilityDCBLineageDispatchModelRestoreAndAutoScale(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-lin", "ml lineage", "train neural network weights", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "pro-next", parked)
	v := f.spawn("v1", RoleVerifier, "pro-next", parked)
	f.task("t_ml", "train model", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"weights/m.safetensors"} })

	// 1. triggerDeferredDispatches must block ModelRestore back to an ML-excluded 3P model (checked-in fixture).
	anthModel := lsclient.ModelInfo{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", BucketID: "b-anth", QuotaKnown: true, QuotaPct: 90}
	h.ls.setModels([]lsclient.ModelInfo{anthModel})
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{anthModel})
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, v.Name, func(m *MemberRecord) {
		m.FallbackFrom3P = true
		m.OriginalModel = "claude-opus-4-6"
		m.State = MemberStateWaiting
	})
	ls.mu.Unlock()

	h.mgr.triggerDeferredDispatches(context.Background())
	vAfter := f.state().Members[v.Name]
	if !vAfter.FallbackFrom3P || vAfter.ModelEnum == "claude-opus-4-6" {
		t.Fatalf("triggerDeferredDispatches restored ML-excluded 3P model: %+v", vAfter)
	}

	// 2. isLocalVerifierAutoScaleBlockedForSwarm blocks when catalog filters to empty.
	if !h.mgr.isLocalVerifierAutoScaleBlockedForSwarm(ls, "anthropic", "claude-opus-4-6", "b-anth", []lsclient.ModelInfo{anthModel}) {
		t.Fatal("expected auto-scale blocked when all live models are filtered out")
	}

	// 3. attachLazyPoolVerifiersLocked skips ineligible pool verifiers without enrolling them.
	tracker := newRootTreeTracker(f.id, RecursionPolicy{}, TreeBudget{MaxTokens: 100000}, time.Now().UTC())
	tracker.UpsertPoolVerifier("pool-ml", poolVerifierInfo{
		Name: "pv-bad", ConvID: "conv-pv-bad", PublicID: "pub-pv-bad",
		ModelEnum: "claude-opus-4-6", ModelLabel: "Claude Opus 4.6", ModelFamily: "anthropic",
	})
	tracker.UpsertPoolVerifier("pool-ml", poolVerifierInfo{
		Name: "pv-ok", ConvID: "conv-pv-ok", PublicID: "pub-pv-ok",
		ModelEnum: "gpt-6-3-astra", ModelLabel: "GPT-6.3 Astra", ModelFamily: "openai",
	})
	ls.mu.Lock()
	ls.treeTracker = tracker
	ls.aggregate.InstallChildLineage(&SwarmLineage{RootSwarmID: f.id, VerifierPoolSwarmID: "pool-ml"})
	picked := h.mgr.attachLazyPoolVerifiersLocked(ls, w.Name, ls.aggregate.Member(w.Name), ClaimTaskRequest{TaskName: "t_ml", WitnessCount: 2})
	badEnrolled := ls.aggregate.Member("pv-bad")
	ls.mu.Unlock()
	if badEnrolled != nil || len(picked) != 1 || picked[0] != "pv-ok" {
		t.Fatalf("attachLazyPoolVerifiersLocked enrolled ineligible verifier: picked=%v bad=%v", picked, badEnrolled)
	}
}

func TestEligibilityDCBComlinkHooksChildDelegation(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	fed := &fakeRawChildFed{}
	h.mgr.SetFederationDispatcher(fed)

	// Valid ML-scoped parent forwards protected_scope and policy_sha256.
	f := h.initSwarm("coord-child", "ml parent", "train ml weights", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "pro-next", parked)
	f.task("tp", "train step", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"models/lora.pt"} })
	f.claim("tp", w.Name)
	grant := DelegationGrant{Version: 1, ParentSwarmID: f.id, ChildSwarmID: "c-ok", Depth: 1}
	noErr(t, h.mgr.DispatchRemoteChildSwarm(context.Background(), "peer-1", f.id, "tp", "c-ok", grant, nil), "valid DispatchRemoteChildSwarm")
	if fed.dispatched != 1 {
		t.Fatalf("expected 1 dispatch, got %d", fed.dispatched)
	}
	var decoded struct {
		Grant          *DelegationGrant          `json:"grant"`
		ProtectedScope modelguide.ProtectedScope `json:"protected_scope"`
		PolicySHA      string                    `json:"policy_sha256"`
	}
	noErr(t, json.Unmarshal(fed.lastGrant, &decoded), "unmarshal forwarded grant envelope")
	if decoded.Grant == nil || decoded.Grant.ChildSwarmID != "c-ok" || !decoded.ProtectedScope.TouchesML || decoded.PolicySHA != modelguide.EligibilityPolicySHA() {
		t.Fatalf("forwarded envelope missing scope/policySHA: %+v", decoded)
	}

	// Empty peer on protected scope fails closed with 0 additional dispatches.
	if err := h.mgr.DispatchRemoteChildSwarm(context.Background(), "", f.id, "tp", "c-nopeer", grant, nil); err == nil {
		t.Fatal("expected error for empty peer on protected scope")
	}

	// Unclassified parent scope fails closed.
	fUnk := h.initSwarm("coord-unk", "unclassified work", "ml-unknown domain:unknown", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	if err := h.mgr.DispatchRemoteChildSwarm(context.Background(), "peer-1", fUnk.id, "", "c-unk", grant, nil); err == nil {
		t.Fatal("expected error for unclassified/ml-unknown parent scope")
	}

	// Ineligible parent task assignee fails closed.
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
	ls.mu.Unlock()
	if err := h.mgr.DispatchRemoteChildSwarm(context.Background(), "peer-1", f.id, "tp", "c-bad", grant, nil); err == nil {
		t.Fatal("expected error for ineligible parent task assignee")
	}
	if fed.dispatched != 1 {
		t.Fatalf("prohibited delegations reached transport: count=%d", fed.dispatched)
	}
}

func TestEligibilityDCBTurnloopActionsBlocked(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedPromptSupervisor(), withStoppedWaker())
	ctrl, err := h.mgr.EnableTurnLoop(context.Background(), TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-dcb.sqlite"),
		Clock:            contract.NewFakeClock(t0, "boot"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	noErr(t, err, "EnableTurnLoop")

	f := h.initSwarm("coord-tl", "turnloop gate", "edit package", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "pro-next", parked)
	f.task("t1", "write code", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/x.go"} })
	f.claim("t1", w.Name)

	// execModelSwitch must reject switching active writer onto review-specialist.
	res, err := ctrl.execModelSwitch(context.Background(), f.id, f.coordConv, contract.Action{
		ActionID: "a-sw", Kind: contract.ActionTaperModel,
		Subject: contract.ActionSubject{MemberName: w.Name},
	}, actionExecPlan{SwitchMember: w.Name, SwitchTarget: "review-specialist"})
	noErr(t, err, "execModelSwitch")
	if res.Status != contract.ApplyRejected {
		t.Fatalf("expected execModelSwitch rejected, got %+v", res)
	}

	// execInvokeHelper must reject an ineligible exec helper (explorer without parent linkage).
	helper := f.spawn("h-exp", RoleWorker, "pro-next", parked)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, helper.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
		m.Agent = "explorer"
	})
	// Also mutate w1 to review-specialist to verify guardAndScheduleWake blocks even when GuardMemberTurn keeps it.
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "review-specialist"
	})
	ls.mu.Unlock()

	hRes, err := ctrl.execInvokeHelper(f.id, "dec-1", contract.Action{
		ActionID: "a-help", Kind: contract.ActionInvokeHelper,
		Subject: contract.ActionSubject{TaskName: "t1"},
	}, actionExecPlan{HelperMember: helper.Name})
	noErr(t, err, "execInvokeHelper")
	if hRes.Status != contract.ApplyRejected {
		t.Fatalf("expected execInvokeHelper rejected, got %+v", hRes)
	}
	if h.mgr.waker.Pending(f.id, helper.Name) {
		t.Fatal("blocked exec helper wake was scheduled")
	}

	ctrl.guardAndScheduleWake(context.Background(), wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: "review-specialist", taskName: "t1", seq: 2, commitment: true,
	})
	ctrl.guardAndScheduleReviewWake(context.Background(), wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: "review-specialist", taskName: "t1", seq: 3, commitment: true,
	})
	if h.mgr.waker.Pending(f.id, w.Name) {
		t.Fatal("guardAndSchedule* scheduled wake for prohibited model")
	}
}

func TestEligibilityDCBHostDeliveryStalePlanModel(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	w := f.state().Members["worker"]
	ls := f.live()
	f.task("tw", "write file", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/w.go"} })
	f.claim("tw", w.Name)

	// 1. journalHostWake rejects a prohibited/stale PlanModel before journaling.
	badObs := swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w.Name, ConversationID: w.ConversationID, Seq: 10, ModelEnum: "review-specialist"}
	badMsg := lsclient.SendMessageParams{CascadeID: w.ConversationID, ClientMessageID: "bad-10", PlanModel: "review-specialist", Prompt: "hello"}
	if err := f.mgr.journalHostWake(context.Background(), badObs, badMsg); err == nil {
		t.Fatal("journalHostWake accepted prohibited PlanModel")
	}
	sentBefore := len(f.h.ls.sentFor(w.ConversationID))

	// 2. Journal a valid wake that fails its first RPC, then mutate worker model so stored PlanModel is stale.
	okObs := swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w.Name, ConversationID: w.ConversationID, Seq: 11, ModelEnum: w.ModelEnum}
	okMsg := lsclient.SendMessageParams{CascadeID: w.ConversationID, ClientMessageID: "stale-11", PlanModel: w.ModelEnum, Prompt: "hello"}
	f.h.ls.locked(func() { f.h.ls.failNextSend[w.ConversationID] = 1 })
	if err := f.mgr.journalHostWake(context.Background(), okObs, okMsg); err == nil {
		t.Fatal("expected initial injected send failure")
	}
	sentAfterFail := len(f.h.ls.sentFor(w.ConversationID))
	_ = sentBefore

	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "gemini-3-flash"
		m.ModelLabel = "Gemini 3 Flash"
		m.LastModelSwitchAt = time.Now().UTC().Add(time.Second)
	})
	ls.mu.Unlock()

	if err := f.mgr.resumeHostWakes(context.Background()); err == nil {
		t.Fatal("resumeHostWakes must reject stale PlanModel")
	}
	if got := len(f.h.ls.sentFor(w.ConversationID)); got != sentAfterFail {
		t.Fatalf("resumeHostWakes replayed stale PlanModel: sent %d -> %d", sentAfterFail, got)
	}
}

func TestEligibilityDCBRemoteDeliveryBlocked(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-rem", "remote elig", "verify remote retry gate", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	rw := f.spawn("rw", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.StartParked = true
	})
	f.task("t1", "remote write", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/r.go"} })
	f.claim("t1", rw.Name)
	ls := f.live()
	ls.mu.RLock()
	tk := cloneTask(ls.aggregate.Task("t1"))
	mem := cloneMember(ls.aggregate.Member(rw.Name))
	ls.mu.RUnlock()

	// 1. Mismatched PolicySHA blocks attempt 0 (0 sends).
	var zeroCalls atomic.Int32
	h.mgr.dispatchRemoteWithPolicySHA(ls, tk, mem, false, "stale-policy-sha", func(context.Context) error {
		zeroCalls.Add(1)
		return nil
	})
	time.Sleep(50 * time.Millisecond)
	if zeroCalls.Load() != 0 {
		t.Fatalf("expected 0 sends on PolicySHA mismatch, got %d", zeroCalls.Load())
	}

	// 2. Retry after member model mutates to prohibited model is blocked (only attempt 0 runs).
	var calls atomic.Int32
	firstDone := make(chan struct{})
	h.mgr.dispatchRemote(ls, tk, mem, false, func(context.Context) error {
		n := calls.Add(1)
		if n == 1 {
			ls.mu.Lock()
			mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
				m.ModelEnum = "review-specialist"
				m.ModelLabel = "review-specialist"
				m.LastModelSwitchAt = time.Now().UTC().Add(time.Second)
			})
			ls.mu.Unlock()
			close(firstDone)
		}
		return errors.New("transient error")
	})
	<-firstDone
	time.Sleep(1300 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected retry blocked after model mutation, got %d attempts", got)
	}
}

func TestEligibilityDCBWakeScheduleAndPreSendGuards(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 5*time.Millisecond))
	h.mgr.waker.SetScheduleGuard(h.mgr.checkWakeEligibility)
	h.mgr.waker.SetPreSendGuard(h.mgr.CheckWakeSendEligibility)
	var extCalls atomic.Int32
	h.mgr.waker.SetExternalWakeCallback(func(wakeRequest) bool {
		extCalls.Add(1)
		return true
	})

	f := h.initSwarm("coord-wk", "wake guard", "verify wake guards", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "pro-next", parked)
	f.task("t1", "write", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/z.go"} })
	f.claim("t1", w.Name)
	extBefore := extCalls.Load()
	sentBefore := len(h.ls.sentFor(w.ConversationID))

	// ScheduleGuard blocks prohibited model before onExternalWake and embedded ScheduleEvent.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: "review-specialist", taskName: "t1", seq: 5, commitment: true,
	})
	time.Sleep(30 * time.Millisecond)
	if extCalls.Load() != extBefore || len(h.ls.sentFor(w.ConversationID)) != sentBefore {
		t.Fatalf("ScheduleGuard leaked wake: ext=%d sent=%d", extCalls.Load()-extBefore, len(h.ls.sentFor(w.ConversationID))-sentBefore)
	}

	// PreSendGuard blocks flush when ScheduleGuard is unset and member switched to prohibited model.
	h.mgr.waker.SetScheduleGuard(nil)
	h.mgr.waker.SetExternalWakeCallback(nil)
	h.mgr.waker.SetHostDelivery(nil)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "review-specialist"
	})
	ls.mu.Unlock()
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: "review-specialist", taskName: "t1", seq: 6, commitment: true,
	})
	time.Sleep(50 * time.Millisecond)
	if got := len(h.ls.sentFor(w.ConversationID)); got != sentBefore {
		t.Fatalf("PreSendGuard leaked wake: sent %d -> %d", sentBefore, got)
	}
}

func newWitnessClaimTestFixture(t *testing.T, journaled bool) (*swarmFixture, *MemberRecord, *MemberRecord, *MemberRecord) {
	t.Helper()
	if journaled {
		enableClaimJournal(t, StoreBackendSQLite)
	}
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-wit", "witness claim", "ordinary worker task witness identity check", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	worker := f.spawn("worker", RoleWorker, "pro-next", parked)
	v1 := f.spawn("v1", RoleVerifier, "pro-next", parked)
	vRes := f.spawn("v-reserve", RoleVerifier, "pro-next", parked)
	f.task("task", "Update ordinary handler", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/work.go"}
		r.Witnesses = []string{"v1"}
	})
	h.mgr.FlushDirty()
	return f, worker, v1, vRes
}

func removeMemberForTestLocked(ls *liveSwarm, name string) {
	members := ls.aggregate.Members()
	delete(members, name)
	ls.aggregate.RestoreMembers(members)
	ls.dirtySet.All = true
}

func TestEligibilityDCBTaskClaimPostUnlockWitnessKillAndReplace(t *testing.T) {
	modes := []string{
		"killed",
		"absent",
		"replaced_new_public_id",
		"replaced_member_pubid_only",
		"replaced_same_pubid_new_enrollment",
		"reserve_killed_still_succeeds",
	}
	for _, journaled := range []bool{false, true} {
		prefix := "unjournaled"
		if journaled {
			prefix = "journaled"
		}
		for _, mode := range modes {
			t.Run(prefix+"/"+mode, func(t *testing.T) {
				f, worker, v1, vRes := newWitnessClaimTestFixture(t, journaled)
				ls := f.live()
				var workerScheduleCalls atomic.Int32
				f.mgr.waker.SetScheduleGuard(func(r wakeRequest) error {
					if r.memberName == worker.Name {
						workerScheduleCalls.Add(1)
					}
					return f.mgr.checkWakeEligibility(r)
				})
				f.mgr.waker.SetPreSendGuard(f.mgr.CheckWakeSendEligibility)
				sentBefore := len(f.h.ls.sentFor(worker.ConversationID))

				var fired atomic.Bool
				var hookErr error
				hook := func(swarmID, taskName string) {
					if swarmID != f.id || taskName != "task" || !fired.CompareAndSwap(false, true) {
						return
					}
					switch mode {
					case "killed":
						_, hookErr = f.mgr.KillMember(f.h.ctx, f.id, f.coordConv, "v1", true)
					case "absent":
						ls.mu.Lock()
						removeMemberForTestLocked(ls, "v1")
						ls.mu.Unlock()
					case "replaced_new_public_id":
						if _, hookErr = f.mgr.KillMember(f.h.ctx, f.id, f.coordConv, "v1", true); hookErr != nil {
							return
						}
						var newID nex.Identity
						newID, hookErr = nex.NewIdentity()
						if hookErr != nil {
							return
						}
						var newPub nex.Public
						newPub, hookErr = newID.Public()
						if hookErr != nil {
							return
						}
						if _, hookErr = f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
							SwarmID: f.id, CallerConvID: f.coordConv, Name: "v1",
							Role: RoleVerifier, Model: "pro-next", Brief: "replacement verifier", StartParked: true,
						}); hookErr != nil {
							return
						}
						ls.mu.Lock()
						_, hookErr = ls.vault.PutIdentity("v1", newID)
						if hookErr == nil {
							mutateMemberForTest(ls, "v1", func(m *MemberRecord) {
								m.PublicID = newPub.ID()
								m.CreatedAt = m.CreatedAt.Add(time.Second)
							})
							ls.dirtySet.MarkMember("v1")
						}
						ls.mu.Unlock()
					case "replaced_member_pubid_only":
						ls.mu.Lock()
						mutateMemberForTest(ls, "v1", func(m *MemberRecord) {
							m.PublicID = "forged-witness-pub-id"
						})
						ls.dirtySet.MarkMember("v1")
						ls.mu.Unlock()
					case "replaced_same_pubid_new_enrollment":
						if _, hookErr = f.mgr.KillMember(f.h.ctx, f.id, f.coordConv, "v1", true); hookErr != nil {
							return
						}
						_, hookErr = f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
							SwarmID: f.id, CallerConvID: f.coordConv, Name: "v1",
							Role: RoleVerifier, Model: "pro-next", Brief: "replacement verifier", StartParked: true,
						})
					case "reserve_killed_still_succeeds":
						_, hookErr = f.mgr.KillMember(f.h.ctx, f.id, f.coordConv, "v-reserve", true)
					}
				}
				claimAfterUnlockTestHook.Store(&hook)
				t.Cleanup(func() { claimAfterUnlockTestHook.Store(nil) })

				got, err := f.mgr.ClaimTask(ClaimTaskRequest{
					SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task",
					Assignee: worker.Name, Witnesses: []string{"v1"}, SuppressWake: false,
				})
				if !fired.Load() {
					t.Fatal("expected claimAfterUnlockTestHook to fire")
				}
				noErr(t, hookErr, "unlock hook mutation")

				if mode == "reserve_killed_still_succeeds" {
					noErr(t, err, "killing non-required reserve must not reject claim")
					if got.Status != TaskStatusActive || got.Generation != 1 || !slices.Equal(got.RequiredWitnesses, []string{"v1"}) {
						t.Fatalf("unexpected claimed task with dead reserve: %+v", got)
					}
					if journaled {
						rec := onlyClaimOperation(t, f)
						if rec.Phase != state.OperationConfirmed {
							t.Fatalf("expected confirmed op, got %+v", rec)
						}
						raw, rErr := f.mgr.operationJournal.ReadPayload(f.id, rec.PayloadHash)
						noErr(t, rErr, "ReadPayload")
						var cp claimCheckpoint
						noErr(t, json.Unmarshal(raw, &cp), "Unmarshal")
						if !slices.Equal(cp.Commit.RequiredWitnessIDs, []string{v1.PublicID}) || !slices.Contains(cp.Commit.AllowedWitnessIDs, vRes.PublicID) {
							t.Fatalf("expected reserve preauthorized separately: req=%v allowed=%v", cp.Commit.RequiredWitnessIDs, cp.Commit.AllowedWitnessIDs)
						}
					}
					return
				}

				if err == nil {
					t.Fatalf("expected ClaimTask to reject/quarantine for mode %q", mode)
				}
				if journaled && !errors.Is(err, ErrClaimOutcomeUnknown) {
					t.Fatalf("expected ErrClaimOutcomeUnknown for journaled %q, got %v", mode, err)
				}
				snap := f.state()
				if tk := snap.Tasks["task"]; tk.Status != TaskStatusUnclaimed || tk.Generation != 0 || tk.Assignee != "" || tk.ProtocolID != "" {
					t.Fatalf("rejected claim projected task: %+v", tk)
				}
				if workerScheduleCalls.Load() != 0 || len(f.h.ls.sentFor(worker.ConversationID)) != sentBefore || snap.Members[worker.Name].PendingWakeSeq != 0 {
					t.Fatalf("rejected claim scheduled/sent wake: sched=%d sent=%d pending=%d",
						workerScheduleCalls.Load(), len(f.h.ls.sentFor(worker.ConversationID))-sentBefore, snap.Members[worker.Name].PendingWakeSeq)
				}
				if entries := claimBoardEntries(t, f); len(entries) != 0 {
					t.Fatalf("rejected claim wrote board entry: %+v", entries)
				}
				if journaled {
					rec := onlyClaimOperation(t, f)
					if rec.Phase != state.OperationQuarantined {
						t.Fatalf("expected OperationQuarantined, got %+v", rec)
					}
					ls.mu.Lock()
					held := ls.aggregate.HeldTaskOperation("task")
					ls.mu.Unlock()
					if held != rec.OperationID {
						t.Fatalf("expected held op %q, got %q", rec.OperationID, held)
					}
					f.mgr.FlushDirty()
					f = f.bind(f.h.reopen())
					reopened := onlyClaimOperation(t, f)
					if reopened.Phase != state.OperationQuarantined {
						t.Fatalf("reopened quarantined op changed phase: %+v", reopened)
					}
					rSnap := f.state()
					if tk := rSnap.Tasks["task"]; tk.Status != TaskStatusUnclaimed || tk.Generation != 0 || tk.Assignee != "" {
						t.Fatalf("reopened quarantined op projected task: %+v", tk)
					}
					if rSnap.Members[worker.Name].PendingWakeSeq != 0 || len(claimBoardEntries(t, f)) != 0 {
						t.Fatalf("reopened quarantined op emitted board/wake: pending=%d board=%d",
							rSnap.Members[worker.Name].PendingWakeSeq, len(claimBoardEntries(t, f)))
					}
				}
			})
		}
	}
}

func TestEligibilityDCBClaimRecoveryWitnessIdentityAndReserves(t *testing.T) {
	setupFaultedClaim := func(t *testing.T) (*swarmFixture, *MemberRecord, *MemberRecord, *MemberRecord, state.OperationRecord, claimCheckpoint, claimSavedReceipt) {
		t.Helper()
		f, worker, v1, vRes := newWitnessClaimTestFixture(t, true)
		ls := f.live()
		ls.mu.Lock()
		ls.stateStore = claimProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), board: true}
		ls.mu.Unlock()
		_, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task",
			Assignee: worker.Name, Witnesses: []string{"v1"}, SuppressWake: false,
		})
		if !errors.Is(err, ErrClaimOutcomeUnknown) {
			t.Fatalf("expected ErrClaimOutcomeUnknown, got %v", err)
		}
		rec := onlyClaimOperation(t, f)
		raw, rErr := f.mgr.operationJournal.ReadPayload(f.id, rec.PayloadHash)
		noErr(t, rErr, "ReadPayload")
		var cp claimCheckpoint
		noErr(t, json.Unmarshal(raw, &cp), "Unmarshal checkpoint")
		var saved claimSavedReceipt
		noErr(t, json.Unmarshal(rec.LastVerifiedReceipt, &saved), "Unmarshal receipt")
		if !slices.Equal(cp.Commit.RequiredWitnessIDs, []string{v1.PublicID}) || !slices.Contains(cp.Commit.AllowedWitnessIDs, vRes.PublicID) {
			t.Fatalf("checkpoint reserve separation mismatch: req=%v allowed=%v", cp.Commit.RequiredWitnessIDs, cp.Commit.AllowedWitnessIDs)
		}
		return f, worker, v1, vRes, rec, cp, saved
	}

	resetTaskUnclaimedLocked := func(ls *liveSwarm) {
		mutateTaskForTest(ls, "task", func(tk *TaskRecord) {
			tk.Status = TaskStatusUnclaimed
			tk.Generation = 0
			tk.ProtocolID = ""
			tk.ProtocolHead = ""
			tk.Assignee = ""
			tk.ClaimModelSHA256 = ""
			tk.Lease = nil
			tk.RequiredWitnesses = []string{"v1"}
		})
		ls.dirtySet.MarkTask("task")
	}

	reopenModes := []string{
		"killed_on_replay",
		"absent_on_replay",
		"replaced_new_public_id_on_replay",
		"replaced_same_pubid_new_enrollment_on_replay",
		"reserve_killed_on_replay_confirms",
	}
	for _, mode := range reopenModes {
		t.Run(mode, func(t *testing.T) {
			f, worker, _, _, _, _, _ := setupFaultedClaim(t)
			ls := f.live()
			ls.mu.Lock()
			ls.stateStore = ls.stateStore.(claimProjectionFault).SwarmStateStore
			resetTaskUnclaimedLocked(ls)
			var mutErr error
			switch mode {
			case "killed_on_replay":
				mutateMemberForTest(ls, "v1", func(m *MemberRecord) { m.State = MemberStateKilled })
				ls.dirtySet.MarkMember("v1")
			case "absent_on_replay":
				removeMemberForTestLocked(ls, "v1")
			case "replaced_new_public_id_on_replay":
				var newID nex.Identity
				var newPub nex.Public
				if newID, mutErr = nex.NewIdentity(); mutErr == nil {
					if newPub, mutErr = newID.Public(); mutErr == nil {
						if _, mutErr = ls.vault.PutIdentity("v1", newID); mutErr == nil {
							mutateMemberForTest(ls, "v1", func(m *MemberRecord) {
								m.PublicID = newPub.ID()
								m.ConversationID = "v1-replacement-conv"
								m.CreatedAt = m.CreatedAt.Add(time.Second)
							})
							ls.dirtySet.MarkMember("v1")
						}
					}
				}
			case "replaced_same_pubid_new_enrollment_on_replay":
				mutateMemberForTest(ls, "v1", func(m *MemberRecord) {
					m.ConversationID = "v1-reenrolled-conv"
					m.CreatedAt = m.CreatedAt.Add(time.Second)
				})
				ls.dirtySet.MarkMember("v1")
			case "reserve_killed_on_replay_confirms":
				mutateMemberForTest(ls, "v-reserve", func(m *MemberRecord) { m.State = MemberStateKilled })
				ls.dirtySet.MarkMember("v-reserve")
			}
			flushErr := ls.flushDirtyLocked()
			ls.mu.Unlock()
			noErr(t, mutErr, "mutate witness")
			noErr(t, flushErr, "flushDirtyLocked")

			f = f.bind(f.h.reopen())
			recovered := onlyClaimOperation(t, f)
			snap := f.state()
			if mode == "reserve_killed_on_replay_confirms" {
				if recovered.Phase != state.OperationConfirmed {
					t.Fatalf("expected recovery confirmation when only reserve died, got %+v", recovered)
				}
				if tk := snap.Tasks["task"]; tk.Status != TaskStatusActive || tk.Generation != 1 || !slices.Equal(tk.RequiredWitnesses, []string{"v1"}) {
					t.Fatalf("unexpected recovered task: %+v", tk)
				}
				return
			}
			if recovered.Phase != state.OperationQuarantined {
				t.Fatalf("%s: expected OperationQuarantined, got %+v", mode, recovered)
			}
			if tk := snap.Tasks["task"]; tk.Status != TaskStatusUnclaimed || tk.Generation != 0 || tk.Assignee != "" {
				t.Fatalf("%s: replay projected task despite witness defect: %+v", mode, tk)
			}
			if snap.Members[worker.Name].PendingWakeSeq != 0 || len(claimBoardEntries(t, f)) != 0 {
				t.Fatalf("%s: replay emitted board/wake: pending=%d board=%d",
					mode, snap.Members[worker.Name].PendingWakeSeq, len(claimBoardEntries(t, f)))
			}
		})
	}

	directModes := []string{
		"witness_missing_from_signed_participants",
		"reserve_promoted_to_required_witness",
		"witness_identities_missing",
		"already_projected_witness_killed",
	}
	for _, mode := range directModes {
		t.Run(mode, func(t *testing.T) {
			f, worker, v1, vRes, rec, cp, saved := setupFaultedClaim(t)
			ls := f.live()
			ls.mu.Lock()
			ls.stateStore = ls.stateStore.(claimProjectionFault).SwarmStateStore
			if tok := ls.aggregate.TaskOperationToken("task"); tok != 0 {
				_ = ls.aggregate.CompleteTaskOperationHold("task", tok, rec.OperationID)
				ls.aggregate.ReleaseTaskOperation("task", tok, true)
			}
			if mode != "already_projected_witness_killed" {
				resetTaskUnclaimedLocked(ls)
			}
			switch mode {
			case "witness_missing_from_signed_participants":
				filtered := make([]nex.Public, 0, len(cp.Commit.Participants))
				for _, p := range cp.Commit.Participants {
					if p.ID() != v1.PublicID {
						filtered = append(filtered, p)
					}
				}
				cp.Commit.Participants = filtered
			case "reserve_promoted_to_required_witness":
				cp.Witnesses = []string{"v-reserve"}
				cp.Commit.Witnesses = []lifecycle.ClaimWitness{{Name: "v-reserve", PublicID: vRes.PublicID}}
				cp.Commit.RequiredWitnessIDs = []string{vRes.PublicID}
				cp.WitnessIdentities = []lifecycle.MemberIdentity{{
					Name: "v-reserve", ConversationID: vRes.ConversationID, PublicID: vRes.PublicID, CreatedAt: vRes.CreatedAt,
				}}
			case "witness_identities_missing":
				cp.WitnessIdentities = nil
			case "already_projected_witness_killed":
				mutateMemberForTest(ls, "v1", func(m *MemberRecord) { m.State = MemberStateKilled })
			}
			op := &journaledClaim{journal: f.mgr.operationJournal, record: rec, checkpoint: cp, saved: saved}
			recErr := f.mgr.recoverClaimLocked(ls, op)
			tkAfter := cloneTask(ls.aggregate.Task("task"))
			memAfter := cloneMember(ls.aggregate.Member(worker.Name))
			ls.mu.Unlock()

			if !errors.Is(recErr, ErrClaimOutcomeUnknown) {
				t.Fatalf("%s: expected ErrClaimOutcomeUnknown, got %v", mode, recErr)
			}
			stored := onlyClaimOperation(t, f)
			if stored.Phase != state.OperationQuarantined {
				t.Fatalf("%s: expected OperationQuarantined, got %+v", mode, stored)
			}
			if mode != "already_projected_witness_killed" && (tkAfter.Status != TaskStatusUnclaimed || tkAfter.Generation != 0) {
				t.Fatalf("%s: tampered/invalid witness checkpoint projected: %+v", mode, tkAfter)
			}
			if memAfter.PendingWakeSeq != 0 || len(claimBoardEntries(t, f)) != 0 {
				t.Fatalf("%s: tampered/invalid witness emitted board/wake: pending=%d board=%d",
					mode, memAfter.PendingWakeSeq, len(claimBoardEntries(t, f)))
			}
		})
	}
}

func TestEligibilityDCBQueuedWakeScopeDriftAndReassignmentBeforeFlush(t *testing.T) {
	modes := []string{
		"worker_witness_scope_drift_review_wake",
		"worker_witness_inferred_review_wake_scope_drift",
		"worker_witness_taskless_wake_scope_drift",
		"worker_witness_reassigned_before_flush",
		"worker_witness_valid_without_drift_delivers",
		"worker_task_reassigned_same_gen_before_flush",
		"worker_task_reassigned_gen_bump_before_flush",
		"worker_task_reassigned_coalesced_with_valid_task",
	}
	for _, withHost := range []bool{false, true} {
		deliveryLabel := "direct"
		if withHost {
			deliveryLabel = "host_delivery"
		}
		for _, mode := range modes {
			t.Run(deliveryLabel+"/"+mode, func(t *testing.T) {
				h := newTestHarness(t, withStoppedPromptSupervisor())
				f := h.initSwarm("coord-qw", "neutral swarm", "maintain general documentation notes", func(r *InitSwarmRequest) {
					r.AutoDispatch = boolPtr(false)
				})
				wAuthor := f.spawn("w-author", RoleWorker, "pro-next", parked)
				wWit := f.spawn("w-wit", RoleWorker, "pro-next", parked)
				vOther := f.spawn("v-other", RoleVerifier, "pro-next", parked)
				w1 := f.spawn("w1", RoleWorker, "pro-next", parked)
				w2 := f.spawn("w2", RoleWorker, "pro-next", parked)
				ls := f.live()

				// Assign an existing checked-in catalog fixture model to w-wit (nominal RoleWorker)
				// so neutral general review is permitted while ML-protected review is excluded.
				ls.mu.Lock()
				mutateMemberForTest(ls, wWit.Name, func(m *MemberRecord) {
					m.ModelEnum = "claude-opus-4-6"
					m.ModelLabel = "Claude Opus 4.6"
					m.ModelRequested = "claude-opus-4-6"
					m.ModelFamily = "anthropic"
					m.ProviderFamily = "anthropic"
				})
				ls.mu.Unlock()

				f.task("t-rev", "Review documentation note", func(r *CreateTaskRequest) {
					r.OwnedPaths = []string{"docs/note.md"}
					r.Witnesses = []string{wWit.Name}
				})
				f.claim("t-rev", wAuthor.Name, func(r *ClaimTaskRequest) {
					r.Witnesses = []string{wWit.Name}
					r.SuppressWake = true
				})
				f.report(wAuthor.Name, "t-rev", "updated general documentation note")

				f.task("t1", "Update helper", func(r *CreateTaskRequest) {
					r.OwnedPaths = []string{"pkg/h1.go"}
					r.Witnesses = []string{vOther.Name}
				})
				f.claim("t1", w1.Name, func(r *ClaimTaskRequest) {
					r.Witnesses = []string{vOther.Name}
					r.SuppressWake = true
				})
				f.task("t2", "Update second helper", func(r *CreateTaskRequest) {
					r.OwnedPaths = []string{"pkg/h2.go"}
					r.Witnesses = []string{vOther.Name}
				})
				f.claim("t2", w1.Name, func(r *ClaimTaskRequest) {
					r.Witnesses = []string{vOther.Name}
					r.SuppressWake = true
					r.AllowMultiLease = true
				})

				for _, mn := range []string{RoleCoordinator, wAuthor.Name, wWit.Name, vOther.Name, w1.Name, w2.Name} {
					waitWakerIdle(t, h.mgr, f.id, mn, 2*time.Second)
				}

				targetMem := wWit.Name
				targetConv := wWit.ConversationID
				targetModel := "claude-opus-4-6"
				if strings.HasPrefix(mode, "worker_task_") {
					targetMem = w1.Name
					targetConv = w1.ConversationID
					targetModel = w1.ModelEnum
				}

				var hostCalls atomic.Int32
				var obsMu sync.Mutex
				var lastObs swarmruntime.WakeObservation
				guardDone := make(chan error, 4)
				h.mgr.waker.SetAdaptiveDebounces(30*time.Second, 30*time.Second, 30*time.Second)
				h.mgr.waker.SetScheduleGuard(h.mgr.checkWakeEligibility)
				h.mgr.waker.SetPreSendGuard(func(ctx context.Context, o swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
					err := h.mgr.CheckWakeSendEligibility(ctx, o, p)
					if o.MemberName == targetMem {
						obsMu.Lock()
						lastObs = o
						obsMu.Unlock()
						select {
						case guardDone <- err:
						default:
						}
					}
					return err
				})
				if withHost {
					h.mgr.waker.SetHostDelivery(func(ctx context.Context, o swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
						if o.MemberName == targetMem {
							hostCalls.Add(1)
						}
						return h.ls.SendUserCascadeMessage(ctx, p)
					})
				} else {
					h.mgr.waker.SetHostDelivery(nil)
				}
				sentBefore := len(h.ls.sentFor(targetConv))

				revGen := f.state().Tasks["t-rev"].Generation
				t1Gen := f.state().Tasks["t1"].Generation
				t2Gen := f.state().Tasks["t2"].Generation
				switch mode {
				case "worker_witness_scope_drift_review_wake", "worker_witness_reassigned_before_flush", "worker_witness_valid_without_drift_delivers":
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 50, reason: "review ready", taskName: "t-rev", generation: revGen, review: true,
						commitment: true, debounce: 30 * time.Second,
					})
					// Coalesce a taskless ping to confirm task/review identity is retained.
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv,
						seq: 51, reason: "casual ping", debounce: 30 * time.Second,
					})
				case "worker_witness_inferred_review_wake_scope_drift":
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 52, reason: `review requested on task "t-rev"`, taskName: "t-rev", generation: revGen,
						deliveryKey: reportWakeDeliveryKey("t-rev", revGen, 52),
						commitment:  true, debounce: 30 * time.Second,
					})
				case "worker_witness_taskless_wake_scope_drift":
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 53, reason: "board mention", commitment: true, debounce: 30 * time.Second,
					})
				case "worker_task_reassigned_same_gen_before_flush", "worker_task_reassigned_gen_bump_before_flush":
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 60, reason: "leased task", taskName: "t1", generation: t1Gen,
						commitment: true, debounce: 30 * time.Second,
					})
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv,
						seq: 61, reason: "casual ping", debounce: 30 * time.Second,
					})
				case "worker_task_reassigned_coalesced_with_valid_task":
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 62, reason: "leased t1", taskName: "t1", generation: t1Gen,
						commitment: true, debounce: 30 * time.Second,
					})
					h.mgr.waker.ScheduleEvent(wakeRequest{
						swarmID: f.id, memberName: targetMem, convID: targetConv, modelEnum: targetModel,
						seq: 63, reason: "leased t2", taskName: "t2", generation: t2Gen,
						commitment: true, debounce: 30 * time.Second,
					})
				}
				if !h.mgr.waker.Pending(f.id, targetMem) {
					t.Fatalf("%s: expected queued wake pending before flush", mode)
				}

				ls.mu.Lock()
				switch mode {
				case "worker_witness_scope_drift_review_wake", "worker_witness_inferred_review_wake_scope_drift", "worker_witness_taskless_wake_scope_drift":
					mutateTaskForTest(ls, "t-rev", func(tk *TaskRecord) {
						tk.Purpose = "Train pytorch model on training dataset"
						tk.OwnedPaths = []string{"ml/train.py"}
					})
				case "worker_witness_reassigned_before_flush":
					mutateTaskForTest(ls, "t-rev", func(tk *TaskRecord) {
						tk.RequiredWitnesses = []string{vOther.Name}
					})
				case "worker_task_reassigned_same_gen_before_flush", "worker_task_reassigned_coalesced_with_valid_task":
					mutateTaskForTest(ls, "t1", func(tk *TaskRecord) {
						tk.Assignee = w2.Name
					})
				case "worker_task_reassigned_gen_bump_before_flush":
					mutateTaskForTest(ls, "t1", func(tk *TaskRecord) {
						tk.Generation = t1Gen + 1
					})
				}
				ls.mu.Unlock()

				h.mgr.waker.SetAdaptiveDebounces(5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond)
				if !h.mgr.waker.FlushDeferredForMember(f.id, targetMem) {
					t.Fatalf("%s: FlushDeferredForMember returned false", mode)
				}
				var guardErr error
				select {
				case guardErr = <-guardDone:
				case <-time.After(3 * time.Second):
					t.Fatalf("%s: timed out waiting for preSendGuard", mode)
				}
				waitWakerIdle(t, h.mgr, f.id, targetMem, 2*time.Second)

				sentDelta := len(h.ls.sentFor(targetConv)) - sentBefore
				obsMu.Lock()
				obs := lastObs
				obsMu.Unlock()

				if mode == "worker_witness_valid_without_drift_delivers" {
					noErr(t, guardErr, "valid worker-witness review wake must pass")
					wantIDs := []swarmruntime.WakeTaskIdentity{{TaskName: "t-rev", Generation: revGen, Review: true}}
					if !slices.Equal(obs.TaskIdentities(), wantIDs) {
						t.Fatalf("unexpected observation identities: %+v", obs.TaskIdentities())
					}
					if withHost && hostCalls.Load() != 1 {
						t.Fatalf("expected 1 hostDelivery call, got %d", hostCalls.Load())
					}
					if sentDelta != 1 {
						t.Fatalf("expected 1 direct send, got %d", sentDelta)
					}
					return
				}

				if guardErr == nil {
					t.Fatalf("%s: expected preSendGuard to block wake", mode)
				}
				if mode == "worker_witness_inferred_review_wake_scope_drift" && !obs.Review {
					t.Fatalf("expected inferred review flag preserved on observation: %+v", obs)
				}
				if hostCalls.Load() != 0 || sentDelta != 0 {
					t.Fatalf("%s: blocked wake leaked delivery: hostCalls=%d sentDelta=%d", mode, hostCalls.Load(), sentDelta)
				}
			})
		}
	}
}

func TestEligibilityDCBWakeDestinationCascadeIDAndHostReplay(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	w1 := f.state().Members["worker"]
	w2 := f.spawn("worker-2", RoleWorker, "flash-lite", parked)
	wWit := f.spawn("w-wit", RoleWorker, "flash-lite", parked)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wWit.Name, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelRequested = "claude-opus-4-6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
	ls.mu.Unlock()

	f.task("tw", "Update handler", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/tw.go"}
		r.Witnesses = []string{RoleCoordinator}
	})
	f.claim("tw", w1.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })
	f.task("tr", "Update neutral doc", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/tr.md"}
		r.Witnesses = []string{wWit.Name}
	})
	f.claim("tr", w2.Name, func(r *ClaimTaskRequest) {
		r.Witnesses = []string{wWit.Name}
		r.SuppressWake = true
	})
	f.report(w2.Name, "tr", "doc update")

	baseObs := swarmruntime.WakeObservation{
		Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w1.Name,
		ConversationID: w1.ConversationID, ModelEnum: w1.ModelEnum, Seq: 10,
	}
	baseParams := lsclient.SendMessageParams{CascadeID: w1.ConversationID, PlanModel: w1.ModelEnum, ClientMessageID: "m-1"}
	noErr(t, f.mgr.CheckWakeSendEligibility(context.Background(), baseObs, baseParams), "matching destination should pass")

	badCases := []struct {
		name   string
		obs    swarmruntime.WakeObservation
		params lsclient.SendMessageParams
	}{
		{"cascade_mismatch", baseObs, lsclient.SendMessageParams{CascadeID: w2.ConversationID, PlanModel: w1.ModelEnum, ClientMessageID: "m-2"}},
		{"empty_cascade", baseObs, lsclient.SendMessageParams{CascadeID: "", PlanModel: w1.ModelEnum, ClientMessageID: "m-3"}},
		{"empty_obs_conv", swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w1.Name, ModelEnum: w1.ModelEnum, Seq: 10}, baseParams},
		{"plan_model_mismatch", baseObs, lsclient.SendMessageParams{CascadeID: w1.ConversationID, PlanModel: "pro-next", ClientMessageID: "m-4"}},
		{"tasks_overflow", swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w1.Name, ConversationID: w1.ConversationID, ModelEnum: w1.ModelEnum, Seq: 10, TasksOverflow: true}, baseParams},
	}
	for _, tc := range badCases {
		if err := f.mgr.CheckWakeSendEligibility(context.Background(), tc.obs, tc.params); err == nil {
			t.Fatalf("%s: expected CheckWakeSendEligibility to reject", tc.name)
		}
	}
	if err := f.mgr.journalHostWake(context.Background(), baseObs, badCases[0].params); err == nil {
		t.Fatal("journalHostWake must reject mismatched CascadeID")
	}

	// Journal a valid worker wake and a valid worker-witness review wake, failing their first RPCs.
	twObs := swarmruntime.WakeObservation{
		Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: w1.Name,
		ConversationID: w1.ConversationID, ModelEnum: w1.ModelEnum, Seq: 20,
		TaskName: "tw", Generation: 1,
		Tasks: []swarmruntime.WakeTaskIdentity{{TaskName: "tw", Generation: 1}},
	}
	twMsg := lsclient.SendMessageParams{CascadeID: w1.ConversationID, PlanModel: w1.ModelEnum, ClientMessageID: "host-tw-20", Prompt: "work"}
	f.h.ls.locked(func() { f.h.ls.failNextSend[w1.ConversationID] = 1 })
	if err := f.mgr.journalHostWake(context.Background(), twObs, twMsg); err == nil {
		t.Fatal("expected initial injected failure for tw")
	}
	twSent := len(f.h.ls.sentFor(w1.ConversationID))

	trObs := swarmruntime.WakeObservation{
		Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: wWit.Name,
		ConversationID: wWit.ConversationID, ModelEnum: "claude-opus-4-6", Seq: 21,
		TaskName: "tr", Generation: 1, Review: true,
		Tasks: []swarmruntime.WakeTaskIdentity{{TaskName: "tr", Generation: 1, Review: true}},
	}
	trMsg := lsclient.SendMessageParams{CascadeID: wWit.ConversationID, PlanModel: "claude-opus-4-6", ClientMessageID: "host-tr-21", Prompt: "review"}
	f.h.ls.locked(func() { f.h.ls.failNextSend[wWit.ConversationID] = 1 })
	if err := f.mgr.journalHostWake(context.Background(), trObs, trMsg); err == nil {
		t.Fatal("expected initial injected failure for tr")
	}
	trSent := len(f.h.ls.sentFor(wWit.ConversationID))

	// Mutate before replay: reassign tw to worker-2, and drift tr to ML scope.
	ls.mu.Lock()
	mutateTaskForTest(ls, "tw", func(tk *TaskRecord) { tk.Assignee = w2.Name })
	mutateTaskForTest(ls, "tr", func(tk *TaskRecord) {
		tk.Purpose = "Train pytorch model"
		tk.OwnedPaths = []string{"ml/tr.py"}
	})
	ls.mu.Unlock()

	if err := f.mgr.resumeHostWakes(context.Background()); err == nil {
		t.Fatal("resumeHostWakes must reject reassigned worker wake and drifted worker-witness wake")
	}
	if len(f.h.ls.sentFor(w1.ConversationID)) != twSent || len(f.h.ls.sentFor(wWit.ConversationID)) != trSent {
		t.Fatal("resumeHostWakes leaked RPC send for reassigned/drifted wake")
	}
	recs, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err, "List journal")
	hostRecs := 0
	for _, r := range recs {
		if r.Kind != hostWakeKind {
			continue
		}
		hostRecs++
		if r.Phase != state.OperationQuarantined {
			t.Fatalf("expected host wake %s quarantined, got %+v", r.OperationID, r)
		}
	}
	if hostRecs != 2 {
		t.Fatalf("expected 2 host wake records, got %d", hostRecs)
	}
}

type recordingRemoteControlBridge struct {
	stubRemoteControlBridge
	mu    sync.Mutex
	calls []struct {
		peer string
		wake MemberWakeNotification
	}
	ch chan struct{}
}

func (b *recordingRemoteControlBridge) WakeRemoteMember(_ context.Context, peer string, wake MemberWakeNotification) error {
	b.mu.Lock()
	b.calls = append(b.calls, struct {
		peer string
		wake MemberWakeNotification
	}{peer: peer, wake: wake})
	b.mu.Unlock()
	if b.ch != nil {
		select {
		case b.ch <- struct{}{}:
		default:
		}
	}
	return nil
}

func (b *recordingRemoteControlBridge) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.calls)
}

func TestEligibilityDCBDispatchExternalWakeRequest(t *testing.T) {
	setup := func(t *testing.T, mlTask, wireGuards bool) (*testHarness, *swarmFixture, *MemberRecord, *recordingRemoteControlBridge, string, int) {
		t.Helper()
		h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
		f := h.initSwarm("coord-ext", "external wake", "verify comlink wake gating", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		rw := f.spawn("rw", RoleWorker, "pro-next", parked)
		v := f.spawn("v1", RoleVerifier, "pro-next", parked)
		taskName := "tw"
		if mlTask {
			taskName = "tml"
			f.task(taskName, "Train pytorch model on training dataset", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"ml/train.py"}
				r.Witnesses = []string{v.Name}
			})
		} else {
			f.task(taskName, "Update Go handler", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/handler.go"}
				r.Witnesses = []string{v.Name}
			})
		}
		f.claim(taskName, rw.Name, func(r *ClaimTaskRequest) {
			r.Witnesses = []string{v.Name}
			r.SuppressWake = true
		})
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
			m.Transport = TransportComlink
			m.ComlinkPeer = "peer-live"
			m.ConversationID = "remote-conv-non-synthetic"
		})
		ls.mu.Unlock()
		rw = f.state().Members[rw.Name]
		for _, mn := range []string{RoleCoordinator, rw.Name, v.Name} {
			waitWakerIdle(t, h.mgr, f.id, mn, 2*time.Second)
		}
		bridge := &recordingRemoteControlBridge{ch: make(chan struct{}, 4)}
		h.mgr.SetRemoteControlBridge(bridge)
		h.mgr.ensureExternalWakeHook()
		if wireGuards {
			h.mgr.waker.SetScheduleGuard(h.mgr.checkWakeEligibility)
			h.mgr.waker.SetPreSendGuard(h.mgr.CheckWakeSendEligibility)
		} else {
			h.mgr.waker.SetScheduleGuard(nil)
			h.mgr.waker.SetPreSendGuard(nil)
		}
		h.mgr.waker.SetHostDelivery(nil)
		sentBefore := len(h.ls.sentFor(rw.ConversationID))
		return h, f, rw, bridge, taskName, sentBefore
	}

	t.Run("stale_allowed_modelEnum_vs_prohibited_live_member", func(t *testing.T) {
		cases := []struct {
			name   string
			mlTask bool
			mutate func(*MemberRecord)
		}{
			{
				name:   "ml_anthropic_enum",
				mlTask: true,
				mutate: func(m *MemberRecord) {
					m.ModelEnum = "claude-opus-4-6"
					m.ModelLabel = "Claude Opus 4.6"
					m.ModelRequested = "claude-opus-4-6"
					m.ModelFamily = "anthropic"
					m.ProviderFamily = "anthropic"
				},
			},
			{
				name:   "write_review_specialist_enum",
				mlTask: false,
				mutate: func(m *MemberRecord) {
					m.ModelEnum = "review-specialist"
					m.ModelLabel = "review-specialist"
					m.ModelRequested = "review-specialist"
				},
			},
			{
				name:   "ml_empty_enum_anthropic_label",
				mlTask: true,
				mutate: func(m *MemberRecord) {
					m.ModelEnum = ""
					m.ModelLabel = "Claude Opus 4.6"
					m.ModelRequested = ""
					m.ModelFamily = "anthropic"
					m.ProviderFamily = "anthropic"
				},
			},
			{
				name:   "write_empty_enum_prohibited_requested",
				mlTask: false,
				mutate: func(m *MemberRecord) {
					m.ModelEnum = ""
					m.ModelLabel = ""
					m.ModelRequested = "review-specialist"
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h, f, rw, bridge, taskName, sentBefore := setup(t, tc.mlTask, true)
				ls := f.live()
				ls.mu.Lock()
				mutateMemberForTest(ls, rw.Name, tc.mutate)
				ls.mu.Unlock()

				staleReq := wakeRequest{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					modelEnum: "pro-next", peer: "peer-live",
					taskName: taskName, generation: 1, seq: 10, reason: "leased task", commitment: true,
				}
				// Even with both guards wired, ScheduleEvent must drop stale allowed modelEnum.
				h.mgr.waker.ScheduleEvent(staleReq)
				// Direct call to dispatchExternalWakeRequest must also return true (drop, no fallthrough).
				if handled := h.mgr.dispatchExternalWakeRequest(staleReq); !handled {
					t.Fatal("expected dispatchExternalWakeRequest to return true (drop) for stale modelEnum")
				}
				// Even with requirePlanModelMatch=false, live mem must still be evaluated alongside &cand.
				ls.mu.RLock()
				relaxedErr := h.mgr.checkWakeEligibilityLocked(ls, wakeEligibilityOptions{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					destCascadeID: rw.ConversationID, modelEnum: "pro-next",
					tasks:             []swarmruntime.WakeTaskIdentity{{TaskName: taskName, Generation: 1}},
					requireConvMatch:  true,
					requireAssignment: true,
				})
				ls.mu.RUnlock()
				if relaxedErr == nil {
					t.Fatal("expected checkWakeEligibilityLocked(requirePlanModelMatch=false) to reject prohibited live member")
				}
				time.Sleep(40 * time.Millisecond)
				if h.mgr.waker.Pending(f.id, rw.Name) {
					t.Fatal("blocked external wake was enqueued on local WakeRouter")
				}
				if bridge.count() != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
					t.Fatalf("blocked external wake leaked send: remote=%d local=%d", bridge.count(), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
				}
			})
		}
	})

	t.Run("blocked_comlink_wake_drops_without_local_fallthrough", func(t *testing.T) {
		for _, wirePreSend := range []bool{false, true} {
			label := "without_presend_guard"
			if wirePreSend {
				label = "with_presend_guard"
			}
			t.Run(label, func(t *testing.T) {
				h, f, rw, bridge, taskName, sentBefore := setup(t, false, false)
				if wirePreSend {
					h.mgr.waker.SetPreSendGuard(h.mgr.CheckWakeSendEligibility)
				}
				ls := f.live()
				ls.mu.Lock()
				mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
					m.ModelEnum = "review-specialist"
					m.ModelLabel = "review-specialist"
				})
				ls.mu.Unlock()

				req := wakeRequest{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					modelEnum: "pro-next", peer: "peer-live",
					taskName: taskName, generation: 1, seq: 20, reason: "leased task",
					commitment: true, debounce: 5 * time.Millisecond,
				}
				if handled := h.mgr.dispatchExternalWakeRequest(req); !handled {
					t.Fatal("expected dispatchExternalWakeRequest to return true (drop)")
				}
				// ScheduleEvent without ScheduleGuard invokes dispatchExternalWakeRequest directly;
				// returning true prevents falling through to local WakeRouter for non-synthetic convID.
				h.mgr.waker.ScheduleEvent(req)
				time.Sleep(40 * time.Millisecond)
				if h.mgr.waker.Pending(f.id, rw.Name) {
					t.Fatal("blocked Comlink wake fell through and enqueued on local WakeRouter")
				}
				if bridge.count() != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
					t.Fatalf("blocked Comlink wake leaked send: remote=%d local=%d", bridge.count(), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
				}
			})
		}
	})

	t.Run("mismatched_peer_dropped_no_send", func(t *testing.T) {
		h, f, rw, bridge, taskName, sentBefore := setup(t, false, false)
		req := wakeRequest{
			swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
			modelEnum: rw.ModelEnum, peer: "peer-stale",
			taskName: taskName, generation: 1, seq: 30, reason: "leased task",
			commitment: true, debounce: 5 * time.Millisecond,
		}
		if handled := h.mgr.dispatchExternalWakeRequest(req); !handled {
			t.Fatal("expected dispatchExternalWakeRequest to return true (drop) on peer mismatch")
		}
		h.mgr.waker.ScheduleEvent(req)
		time.Sleep(40 * time.Millisecond)
		if h.mgr.waker.Pending(f.id, rw.Name) {
			t.Fatal("mismatched-peer Comlink wake fell through to local WakeRouter")
		}
		if bridge.count() != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
			t.Fatalf("mismatched-peer wake leaked send: remote=%d local=%d", bridge.count(), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
		}
	})

	t.Run("matching_eligible_external_wake_delivers", func(t *testing.T) {
		h, f, rw, bridge, taskName, sentBefore := setup(t, false, true)
		req := wakeRequest{
			swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
			modelEnum: rw.ModelEnum, peer: "peer-live",
			taskName: taskName, generation: 1, seq: 40, reason: "leased task", commitment: true,
		}
		h.mgr.waker.ScheduleEvent(req)
		select {
		case <-bridge.ch:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for eligible WakeRemoteMember")
		}
		if bridge.count() != 1 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
			t.Fatalf("unexpected delivery counts: remote=%d local=%d", bridge.count(), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
		}
		bridge.mu.Lock()
		gotPeer := bridge.calls[0].peer
		bridge.mu.Unlock()
		if gotPeer != "peer-live" {
			t.Fatalf("got peer %q, want peer-live", gotPeer)
		}
	})
}

func TestEligibilityDCBCancelRemoteIsolation(t *testing.T) {
	setup := func(t *testing.T, wireGuards bool) (*testHarness, *swarmFixture, *MemberRecord, *recordingRemoteControlBridge, *cl1ProfileSelectFed, string, int) {
		t.Helper()
		h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
		f := h.initSwarm("coord-cancel-iso", "cancel isolation", "verify cancelRemote never reaches prompt delivery", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		rw := f.spawn("rw", RoleWorker, "pro-next", parked)
		v := f.spawn("v1", RoleVerifier, "pro-next", parked)
		taskName := "tw-cancel"
		f.task(taskName, "Update Go handler", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/handler.go"}
			r.Witnesses = []string{v.Name}
		})
		f.claim(taskName, rw.Name, func(r *ClaimTaskRequest) {
			r.Witnesses = []string{v.Name}
			r.SuppressWake = true
		})
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
			m.Transport = TransportComlink
			m.ComlinkPeer = "peer-live"
			m.ConversationID = "remote-conv-cancel-iso"
			m.ModelEnum = "review-specialist"
			m.ModelLabel = "review-specialist"
			m.ModelRequested = "review-specialist"
		})
		ls.mu.Unlock()
		rw = f.state().Members[rw.Name]
		for _, mn := range []string{RoleCoordinator, rw.Name, v.Name} {
			waitWakerIdle(t, h.mgr, f.id, mn, 2*time.Second)
		}
		bridge := &recordingRemoteControlBridge{ch: make(chan struct{}, 4)}
		h.mgr.SetRemoteControlBridge(bridge)
		fed := &cl1ProfileSelectFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "peer-live", pickerSlots: 2, pickerOK: true},
		}
		h.mgr.SetFederationDispatcher(fed)
		h.mgr.ensureExternalWakeHook()
		if wireGuards {
			h.mgr.waker.SetScheduleGuard(h.mgr.checkWakeEligibility)
			h.mgr.waker.SetPreSendGuard(h.mgr.CheckWakeSendEligibility)
		} else {
			h.mgr.waker.SetScheduleGuard(nil)
			h.mgr.waker.SetPreSendGuard(nil)
		}
		h.mgr.waker.SetHostDelivery(nil)
		sentBefore := len(h.ls.sentFor(rw.ConversationID))
		return h, f, rw, bridge, fed, taskName, sentBefore
	}
	cancelsOf := func(fed *cl1ProfileSelectFed) []RemoteTaskCancelRequest {
		fed.mu.Lock()
		defer fed.mu.Unlock()
		return slices.Clone(fed.cancels)
	}

	t.Run("stale_peer_prohibited_non_synthetic_drops", func(t *testing.T) {
		for _, wireGuards := range []bool{true, false} {
			name := "guards_off"
			if wireGuards {
				name = "guards_on"
			}
			t.Run(name, func(t *testing.T) {
				h, f, rw, bridge, fed, taskName, sentBefore := setup(t, wireGuards)
				req := wakeRequest{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					modelEnum: "pro-next", peer: "peer-stale",
					taskName: taskName, generation: 1, seq: 50,
					reason: "superseded", actionPrompt: "must never reach model",
					cancelRemote: true, commitment: true, debounce: 5 * time.Millisecond,
				}
				if err := h.mgr.checkWakeEligibility(req); err == nil {
					t.Fatal("expected checkWakeEligibility to reject stale-peer cancelRemote")
				}
				if err := h.mgr.checkReviewWakeEligibility(req); err == nil {
					t.Fatal("expected checkReviewWakeEligibility to reject stale-peer cancelRemote")
				}
				if _, ok := h.mgr.prepareGuardedWake(context.Background(), req, "wake", false); ok {
					t.Fatal("expected prepareGuardedWake to reject stale-peer cancelRemote")
				}
				if handled := h.mgr.dispatchExternalWakeRequest(req); !handled {
					t.Fatal("expected dispatchExternalWakeRequest to return true (drop) for stale-peer cancelRemote")
				}
				h.mgr.waker.ScheduleEvent(req)
				time.Sleep(40 * time.Millisecond)
				if h.mgr.waker.Pending(f.id, rw.Name) {
					t.Fatal("stale-peer cancelRemote enqueued on local WakeRouter")
				}
				if bridge.count() != 0 || len(cancelsOf(fed)) != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
					t.Fatalf("stale-peer cancelRemote leaked: wakeRemote=%d cancel=%d local=%d",
						bridge.count(), len(cancelsOf(fed)), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
				}
			})
		}
	})

	t.Run("matching_or_empty_peer_prohibited_non_synthetic_cancels_only", func(t *testing.T) {
		for _, reqPeer := range []string{"peer-live", ""} {
			label := "matching_peer"
			if reqPeer == "" {
				label = "empty_req_peer"
			}
			t.Run(label, func(t *testing.T) {
				h, f, rw, bridge, fed, taskName, sentBefore := setup(t, true)
				req := wakeRequest{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					modelEnum: "pro-next", peer: reqPeer,
					taskName: taskName, generation: 1, seq: 51,
					reason: "task_superseded", actionPrompt: "must never reach model prompt",
					cancelRemote: true, commitment: true, debounce: 5 * time.Millisecond,
				}
				noErr(t, h.mgr.checkWakeEligibility(req), "checkWakeEligibility must exempt validated non-synthetic cancelRemote")
				noErr(t, h.mgr.checkReviewWakeEligibility(req), "checkReviewWakeEligibility must exempt validated non-synthetic cancelRemote")
				if _, ok := h.mgr.prepareGuardedWake(context.Background(), req, "wake", false); !ok {
					t.Fatal("prepareGuardedWake must exempt validated non-synthetic cancelRemote")
				}
				h.mgr.waker.ScheduleEvent(req)
				waitFor(t, 2*time.Second, "1 CancelRemoteTask to peer-live", func() bool {
					return len(cancelsOf(fed)) == 1
				})
				time.Sleep(40 * time.Millisecond)
				if h.mgr.waker.Pending(f.id, rw.Name) {
					t.Fatal("cancelRemote enqueued on local WakeRouter")
				}
				got := cancelsOf(fed)
				wantEq(t, len(got), 1, "CancelRemoteTask count")
				wantEq(t, got[0].Peer, "peer-live", "cancel peer")
				wantEq(t, got[0].SwarmID, f.id, "cancel swarmID")
				wantEq(t, got[0].MemberName, rw.Name, "cancel memberName")
				wantEq(t, got[0].TaskName, taskName, "cancel taskName")
				wantEq(t, got[0].Generation, uint64(1), "cancel generation")
				wantEq(t, got[0].ConvID, rw.ConversationID, "cancel convID")
				if bridge.count() != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
					t.Fatalf("cancelRemote leaked prompt delivery: wakeRemote=%d local=%d",
						bridge.count(), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
				}
			})
		}
	})

	t.Run("local_non_comlink_prohibited_blocked", func(t *testing.T) {
		for _, wireGuards := range []bool{true, false} {
			h, f, rw, bridge, fed, taskName, sentBefore := setup(t, wireGuards)
			ls := f.live()
			ls.mu.Lock()
			mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
				m.Transport = ""
				m.ComlinkPeer = ""
			})
			ls.mu.Unlock()
			req := wakeRequest{
				swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
				modelEnum: "pro-next", peer: "peer-live",
				taskName: taskName, generation: 1, seq: 52,
				reason: "superseded", actionPrompt: "must not bypass local eligibility",
				cancelRemote: true, commitment: true, debounce: 5 * time.Millisecond,
			}
			if err := h.mgr.checkWakeEligibility(req); err == nil {
				t.Fatal("expected checkWakeEligibility to reject local cancelRemote")
			}
			if err := h.mgr.checkReviewWakeEligibility(req); err == nil {
				t.Fatal("expected checkReviewWakeEligibility to reject local cancelRemote")
			}
			if _, ok := h.mgr.prepareGuardedWake(context.Background(), req, "wake", false); ok {
				t.Fatal("expected prepareGuardedWake to reject local cancelRemote")
			}
			if handled := h.mgr.dispatchExternalWakeRequest(req); !handled {
				t.Fatal("expected dispatchExternalWakeRequest to drop non-comlink cancelRemote")
			}
			h.mgr.waker.ScheduleEvent(req)
			time.Sleep(40 * time.Millisecond)
			if h.mgr.waker.Pending(f.id, rw.Name) {
				t.Fatal("local cancelRemote enqueued on WakeRouter")
			}
			if bridge.count() != 0 || len(cancelsOf(fed)) != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
				t.Fatalf("local cancelRemote leaked (wireGuards=%v): wakeRemote=%d cancel=%d local=%d",
					wireGuards, bridge.count(), len(cancelsOf(fed)), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
			}
		}
	})

	t.Run("synthetic_comlink_positive_control", func(t *testing.T) {
		h, f, rw, bridge, fed, taskName, _ := setup(t, true)
		synthConv := "comlink:" + f.id + ":" + rw.Name
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
			m.ConversationID = synthConv
		})
		ls.mu.Unlock()
		sentBefore := len(h.ls.sentFor(synthConv))
		req := wakeRequest{
			swarmID: f.id, memberName: rw.Name, convID: synthConv,
			modelEnum: "pro-next", peer: "peer-live",
			taskName: taskName, generation: 1, seq: 53,
			reason: "block_fast_superseded_by:@v1", actionPrompt: "unused prompt",
			cancelRemote: true, commitment: true, urgent: true,
		}
		noErr(t, h.mgr.checkWakeEligibility(req), "synthetic comlink cancelRemote must be exempt")
		if _, ok := h.mgr.prepareGuardedWake(context.Background(), req, "wake", true); !ok {
			t.Fatal("prepareGuardedWake must exempt synthetic comlink cancelRemote")
		}
		h.mgr.waker.ScheduleEvent(req)
		waitFor(t, 2*time.Second, "synthetic comlink CancelRemoteTask", func() bool {
			return len(cancelsOf(fed)) == 1
		})
		time.Sleep(40 * time.Millisecond)
		got := cancelsOf(fed)
		wantEq(t, len(got), 1, "synthetic CancelRemoteTask count")
		wantEq(t, got[0].Peer, "peer-live", "synthetic cancel peer")
		wantEq(t, got[0].ConvID, synthConv, "synthetic cancel convID")
		wantEq(t, got[0].Dissenter, "v1", "synthetic cancel dissenter")
		if bridge.count() != 0 || len(h.ls.sentFor(synthConv)) != sentBefore {
			t.Fatalf("synthetic cancelRemote leaked: wakeRemote=%d local=%d",
				bridge.count(), len(h.ls.sentFor(synthConv))-sentBefore)
		}
	})

	t.Run("killed_non_synthetic_comlink_drops_no_fallthrough", func(t *testing.T) {
		for _, wireGuards := range []bool{true, false} {
			h, f, rw, bridge, fed, taskName, sentBefore := setup(t, wireGuards)
			ls := f.live()
			ls.mu.Lock()
			mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) {
				m.State = MemberStateKilled
			})
			ls.mu.Unlock()
			cancelReq := wakeRequest{
				swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
				modelEnum: "pro-next", peer: "peer-live",
				taskName: taskName, generation: 1, seq: 54,
				reason: "superseded", actionPrompt: "must not reach killed member",
				cancelRemote: true, commitment: true, debounce: 5 * time.Millisecond,
			}
			if err := h.mgr.checkWakeEligibility(cancelReq); err == nil {
				t.Fatal("expected checkWakeEligibility to reject killed member cancelRemote")
			}
			if handled := h.mgr.dispatchExternalWakeRequest(cancelReq); !handled {
				t.Fatal("expected dispatchExternalWakeRequest to drop killed member cancelRemote without fallthrough")
			}
			h.mgr.waker.ScheduleEvent(cancelReq)
			// Ordinary wake to killed non-synthetic Comlink member must also not fall through.
			plainReq := cancelReq
			plainReq.cancelRemote = false
			plainReq.seq = 55
			if handled := h.mgr.dispatchExternalWakeRequest(plainReq); !handled {
				t.Fatal("expected dispatchExternalWakeRequest to drop killed member wake without fallthrough")
			}
			h.mgr.waker.ScheduleEvent(plainReq)
			time.Sleep(40 * time.Millisecond)
			if h.mgr.waker.Pending(f.id, rw.Name) {
				t.Fatal("killed Comlink member wake fell through to local WakeRouter")
			}
			if bridge.count() != 0 || len(cancelsOf(fed)) != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore {
				t.Fatalf("killed Comlink member leaked (wireGuards=%v): wakeRemote=%d cancel=%d local=%d",
					wireGuards, bridge.count(), len(cancelsOf(fed)), len(h.ls.sentFor(rw.ConversationID))-sentBefore)
			}
		}
	})

	t.Run("empty_peer_nil_canceler_and_identity_mismatch_drop", func(t *testing.T) {
		cases := []struct {
			name    string
			prep    func(h *testHarness, ls *liveSwarm, rw *MemberRecord)
			mutReq  func(r *wakeRequest)
			wantErr bool
		}{
			{
				name: "empty_live_peer",
				prep: func(_ *testHarness, ls *liveSwarm, rw *MemberRecord) {
					ls.mu.Lock()
					mutateMemberForTest(ls, rw.Name, func(m *MemberRecord) { m.ComlinkPeer = "" })
					ls.mu.Unlock()
				},
				mutReq:  func(r *wakeRequest) { r.peer = "peer-stale" },
				wantErr: true,
			},
			{
				name: "nil_canceler_and_bridge",
				prep: func(h *testHarness, _ *liveSwarm, _ *MemberRecord) {
					h.mgr.SetFederationDispatcher(nil)
					h.mgr.SetRemoteControlBridge(nil)
				},
				mutReq:  func(*wakeRequest) {},
				wantErr: false,
			},
			{
				name:    "mismatched_conv_id",
				prep:    func(*testHarness, *liveSwarm, *MemberRecord) {},
				mutReq:  func(r *wakeRequest) { r.convID = "other-non-synthetic-conv" },
				wantErr: true,
			},
			{
				name:    "mismatched_member_name",
				prep:    func(*testHarness, *liveSwarm, *MemberRecord) {},
				mutReq:  func(r *wakeRequest) { r.memberName = "ghost-member" },
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h, f, rw, bridge, fed, taskName, sentBefore := setup(t, false)
				tc.prep(h, f.live(), rw)
				req := wakeRequest{
					swarmID: f.id, memberName: rw.Name, convID: rw.ConversationID,
					modelEnum: "pro-next", peer: "peer-live",
					taskName: taskName, generation: 1, seq: 60,
					reason: "superseded", actionPrompt: "must not fall through",
					cancelRemote: true, commitment: true, debounce: 5 * time.Millisecond,
				}
				tc.mutReq(&req)
				gotErr := h.mgr.checkWakeEligibility(req)
				if tc.wantErr && gotErr == nil {
					t.Fatalf("expected checkWakeEligibility error for %s", tc.name)
				}
				if !tc.wantErr && gotErr != nil {
					t.Fatalf("unexpected checkWakeEligibility error for %s: %v", tc.name, gotErr)
				}
				if handled := h.mgr.dispatchExternalWakeRequest(req); !handled {
					t.Fatalf("expected dispatchExternalWakeRequest to return true for %s", tc.name)
				}
				h.mgr.waker.ScheduleEvent(req)
				time.Sleep(40 * time.Millisecond)
				if h.mgr.waker.Pending(f.id, req.memberName) || h.mgr.waker.Pending(f.id, rw.Name) {
					t.Fatalf("%s fell through to local WakeRouter", tc.name)
				}
				if bridge.count() != 0 || len(cancelsOf(fed)) != 0 || len(h.ls.sentFor(rw.ConversationID)) != sentBefore || len(h.ls.sentFor(req.convID)) != 0 {
					t.Fatalf("%s leaked delivery", tc.name)
				}
			})
		}
	})

	t.Run("runtime_schedule_event_drops_non_comlink_cancel_remote", func(t *testing.T) {
		ls := newWakeTelemetryFakeLS()
		ls.setStatus("conv-rt-local", "CASCADE_RUN_STATUS_IDLE")
		ls.setStatus("conv-rt-ok", "CASCADE_RUN_STATUS_IDLE")
		var localWoken atomic.Int32
		var execWoken atomic.Int32
		wr := newWakeRouter(ls, 5*time.Millisecond, func(string, string, uint64, string) {
			localWoken.Add(1)
		})
		defer wr.Stop()
		wr.SetExecutableWake(func(context.Context, *swarmruntime.WakeObservation) (bool, error) {
			execWoken.Add(1)
			return true, nil
		})
		wr.ScheduleEvent(wakeRequest{
			swarmID: "swm-rt-cancel", memberName: "w-local", convID: "conv-rt-local",
			seq: 1, reason: "superseded", actionPrompt: "must drop",
			cancelRemote: true, urgent: true, commitment: true,
		})
		wr.ScheduleEvent(wakeRequest{
			swarmID: "swm-rt-cancel", memberName: "w-exec", convID: activeconv.ExecConvID("swm-rt-cancel", "w-exec"),
			seq: 2, reason: "superseded", actionPrompt: "must drop",
			cancelRemote: true, urgent: true, commitment: true,
		})
		wr.ScheduleEvent(wakeRequest{
			swarmID: "swm-rt-cancel", memberName: "w-ok", convID: "conv-rt-ok",
			seq: 3, reason: "normal wake", urgent: true, commitment: true,
		})
		waitForWakeCondition(t, 2*time.Second, func() bool {
			return localWoken.Load() == 1
		}, "normal local wake delivered")
		time.Sleep(40 * time.Millisecond)
		wr.Stop()
		if wr.Pending("swm-rt-cancel", "w-local") || wr.Pending("swm-rt-cancel", "w-exec") {
			t.Fatal("non-comlink cancelRemote remained pending")
		}
		wantEq(t, execWoken.Load(), int32(0), "execWake calls for cancelRemote")
		sent := ls.sentAll()
		wantEq(t, len(sent), 1, "LS send count")
		wantEq(t, sent[0].CascadeID, "conv-rt-ok", "only non-cancel wake sent")
	})
}
