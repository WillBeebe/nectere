package swarm

import (
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestDagSurgeryAccords_ResolveAccordAutoBypassAndCascade(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-w2-acc", "Wave 2 Accord AutoBypass", "Verify ResolveAccord invokes autoBypassDeadBranchesLocked cleanly", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.AutoSettle = true
		r.AutoDispatch = dagBoolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	v2 := f.spawn("v2", RoleVerifier, "hydrogen-high", parked)

	autoFalse := false
	f.openAccord("gate_deploy", "Choose deploy path", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Deploy A"},
		{ID: "opt_b", Title: "Deploy B"},
		{ID: "opt_c", Title: "Deploy C"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AutoResolve = &autoFalse
	})

	f.task("t_win", "Execute winning opt_a path", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_deploy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}}
		r.Witnesses = []string{"v1"}
	})
	f.task("t_lose_gate", "Losing option B task", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_deploy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}
		r.OwnedPaths = []string{"pkg/lose_b.go"}
	})
	f.task("t_lose_c", "Losing option C task", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_deploy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_c"}}
	})
	f.task("t_phase_mismatch", "Task requiring deadlocked phase", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_deploy", RequiredPhase: nex.AccordPhaseDeadlocked}}
	})
	f.task("t_downstream_dead", "Depends on bypassed t_lose_gate", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_lose_gate", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	f.task("t_held_gate", "Operator held losing task stays waiting_hold", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_deploy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}
	})
	_, err := h.mgr.HoldTask(HoldTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_held_gate",
		Reason:       "operator hold check",
	})
	noErr(t, err, "HoldTask(t_held_gate)")

	f.vote(v1.ConversationID, "gate_deploy", "opt_a", nex.BallotApprove, "A is optimal")
	f.vote(v2.ConversationID, "gate_deploy", "opt_a", nex.BallotApprove, "A confirmed")
	resolved := f.resolveAccord("gate_deploy", "manual resolve after votes")
	wantEq(t, resolved.Phase, nex.AccordPhaseDecided, "Accord phase decided")
	wantEq(t, resolved.Outcome.WinningOptionID, "opt_a", "WinningOptionID")

	st := f.state()
	trusted := trustedAuthoritiesForTest(t, h.mgr, f.id)

	// Winning branch unlocked cleanly.
	wantEq(t, st.Tasks["t_win"].Status, TaskStatusUnclaimed, "t_win unlocked")

	// Losing branches & phase mismatch transitioned straight to bypassed with signed receipts (never lingering as blocked/waiting_gate).
	for _, tn := range []string{"t_lose_gate", "t_lose_c", "t_phase_mismatch"} {
		rec := st.Tasks[tn]
		wantEq(t, rec.Status, TaskStatusBypassed, tn+" status")
		wantEq(t, rec.BypassedByGate, "gate_deploy", tn+" BypassedByGate")
		noErr(t, VerifyTaskLifecycleReceipt(rec.LifecycleReceipt, trusted), tn+" receipt")
	}

	// Multi-hop downstream depending on t_lose_gate cascade-bypassed automatically!
	downRec := st.Tasks["t_downstream_dead"]
	wantEq(t, downRec.Status, TaskStatusBypassed, "t_downstream_dead status")
	wantEq(t, downRec.BypassedByTask, "t_lose_gate", "t_downstream_dead BypassedByTask")
	noErr(t, VerifyTaskLifecycleReceipt(downRec.LifecycleReceipt, trusted), "t_downstream_dead receipt")

	// Explicit operator hold respected.
	wantEq(t, st.Tasks["t_held_gate"].Status, TaskStatusWaitingHold, "t_held_gate stays on hold")

	// Accord resolved board entry records bypassed_tasks metadata.
	entries, _, err := h.mgr.ReadBoard(f.id, "", 0, "", "", "gate_deploy", 50)
	noErr(t, err, "ReadBoard gate_deploy")
	var accMeta map[string]string
	for _, e := range entries {
		if e.Action == "accord_resolved" {
			accMeta = e.Meta
		}
	}
	wantTrue(t, accMeta != nil && accMeta["bypassed_tasks"] != "", "expected accord_resolved bypassed_tasks meta, got %+v", accMeta)

	// Execute t_win + skip t_held_gate -> verify proofs pass offline!
	f.claim("t_win", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	f.report("w1", "t_win", "winning branch complete")
	f.review(v1.ConversationID, "t_win", false, "verified winning branch")
	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_gate", Reason: "done checking hold"})
	noErr(t, err, "SkipTask(t_held_gate)")

	rep := f.verifyProofs(false)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified, "VerifySwarmProofs after ResolveAccord auto-bypass=%+v", rep)
}

func TestAutoBypass_ExpireAccordAndAutoResolve(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-w2-exp", "Wave 2 AutoResolve & Expire", "Verify AutoResolve and ExpireAccord invoke auto-bypass", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	v2 := f.spawn("v2", RoleVerifier, "hydrogen-high", parked)

	// 1. AutoResolve=true on CastAccordBallot automatically bypasses losing branch.
	f.openAccord("gate_auto", "Auto-resolve decision", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "go", Title: "Go"},
		{ID: "stop", Title: "Stop"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
	})
	f.task("t_auto_go", "Go branch", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_auto", RequiredPhase: nex.AccordPhaseDecided, OptionID: "go"}}
	})
	f.task("t_auto_stop", "Stop branch", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_auto", RequiredPhase: nex.AccordPhaseDecided, OptionID: "stop"}}
	})
	f.vote(v1.ConversationID, "gate_auto", "go", nex.BallotApprove, "go 1")
	f.vote(v2.ConversationID, "gate_auto", "go", nex.BallotApprove, "go 2")

	trusted := trustedAuthoritiesForTest(t, h.mgr, f.id)
	st := f.state()
	wantEq(t, st.Accords["gate_auto"].Phase, nex.AccordPhaseDecided, "gate_auto auto-resolved")
	wantEq(t, st.Tasks["t_auto_go"].Status, TaskStatusUnclaimed, "t_auto_go unclaimed")
	wantEq(t, st.Tasks["t_auto_stop"].Status, TaskStatusBypassed, "t_auto_stop auto-bypassed")
	wantEq(t, st.Tasks["t_auto_stop"].BypassedByGate, "gate_auto", "t_auto_stop BypassedByGate")
	noErr(t, VerifyTaskLifecycleReceipt(st.Tasks["t_auto_stop"].LifecycleReceipt, trusted), "t_auto_stop receipt")

	// 2. ExpireAccord bypasses tasks expecting AccordPhaseDecided cleanly.
	autoFalse := false
	f.openAccord("gate_exp", "Expiring gate", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "ship", Title: "Ship"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AutoResolve = &autoFalse
	})
	f.task("t_need_decided", "Requires decided gate_exp", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_exp", RequiredPhase: nex.AccordPhaseDecided, OptionID: "ship"}}
	})
	expRec, err := h.mgr.ExpireAccord(ResolveAccordRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		GateID:       "gate_exp",
		Reason:       "window elapsed",
	})
	noErr(t, err, "ExpireAccord")
	wantEq(t, expRec.Phase, nex.AccordPhaseExpired, "gate_exp expired")

	stAfterExp := f.state()
	expTask := stAfterExp.Tasks["t_need_decided"]
	wantEq(t, expTask.Status, TaskStatusBypassed, "t_need_decided bypassed on accord expiration")
	wantEq(t, expTask.BypassedByGate, "gate_exp", "t_need_decided BypassedByGate")
	noErr(t, VerifyTaskLifecycleReceipt(expTask.LifecycleReceipt, trusted), "t_need_decided receipt")
}

func TestExportSwarmProofs_AndVerifySwarmProofs_LifecycleReceipts(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-w2-proof", "Wave 2 Lifecycle Proofs", "Verify ExportSwarmProofs and VerifySwarmProofs cover TaskLifecycleReceipts", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	v2 := f.spawn("v2", RoleVerifier, "hydrogen-high", parked)

	// 1. Normal task -> accepted.
	f.task("t_done", "Accepted task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_done", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	f.complete("t_done", "w1", v1.ConversationID, "done output")

	// 2. Skipped task -> skipped receipt.
	f.task("t_skip", "Task to skip", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	_, err := h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_skip", Reason: "redundant check"})
	noErr(t, err, "SkipTask(t_skip)")

	// 3. Cancelled active task -> cancelled receipt.
	f.task("t_cancel", "Active task to cancel", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_cancel", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	_, err = h.mgr.CancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_cancel", Reason: "superseded scope"})
	noErr(t, err, "CancelTask(t_cancel)")

	// 4. Split task -> superseded parent receipt + completed child.
	f.task("t_split", "Task to split", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	_, err = h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split",
		Subtasks:     []CreateTaskRequest{{Name: "t_sub1", Purpose: "Child piece", Witnesses: []string{"v1"}}},
		Reason:       "narrow scope",
	})
	noErr(t, err, "SplitTask(t_split)")
	f.claim("t_sub1", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	f.complete("t_sub1", "w1", v1.ConversationID, "sub1 done")

	// 5. Accord resolution -> bypassed losing option receipt.
	autoFalse := false
	f.openAccord("gate_proof", "Decide path", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "win", Title: "Win"},
		{ID: "lose", Title: "Lose"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AutoResolve = &autoFalse
	})
	f.task("t_lose", "Losing branch", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_proof", RequiredPhase: nex.AccordPhaseDecided, OptionID: "lose"}}
	})
	f.vote(v1.ConversationID, "gate_proof", "win", nex.BallotApprove, "win")
	f.vote(v2.ConversationID, "gate_proof", "win", nex.BallotApprove, "win")
	f.resolveAccord("gate_proof", "win chosen")

	// VerifySwarmProofs with includeRawJSON=true must verify all 4 lifecycle receipts as kind="task_lifecycle".
	rep, err := h.mgr.VerifySwarmProofs(f.id, true)
	noErr(t, err, "VerifySwarmProofs")
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified, "expected AllVerified & GoalPlanVerified, got %+v", rep)

	lifecycleItems := make(map[string]ProofVerificationItem)
	for _, it := range rep.Items {
		if it.Kind == "task_lifecycle" {
			lifecycleItems[it.Name] = it
			wantTrue(t, it.Verified, "expected task_lifecycle %q verified, err=%q", it.Name, it.Error)
			wantTrue(t, it.Head != "", "expected non-empty Head hash on %q", it.Name)
			wantTrue(t, it.ExportJSON != "", "expected ExportJSON on %q when includeRawJSON=true", it.Name)
			var parsed TaskLifecycleReceipt
			noErr(t, json.Unmarshal([]byte(it.ExportJSON), &parsed), "unmarshal ExportJSON")
			wantEq(t, parsed.TaskName, it.Name, "ExportJSON task_name")
		}
	}
	wantEq(t, len(lifecycleItems), 4, "expected 4 task_lifecycle proof items (skip/cancel/split/lose)")
	wantEq(t, lifecycleItems["t_skip"].Outcome, TaskStatusSkipped, "t_skip outcome")
	wantEq(t, lifecycleItems["t_cancel"].Outcome, TaskStatusCancelled, "t_cancel outcome")
	wantEq(t, lifecycleItems["t_split"].Outcome, TaskStatusSuperseded, "t_split outcome")
	wantEq(t, lifecycleItems["t_lose"].Outcome, TaskStatusBypassed, "t_lose outcome")

	// ExportSwarmProofs exports LifecycleReceipts + ClaimedLifecycleAuthorities metadata;
	// offline verification MUST rely strictly on an external trust anchor map (never bundle metadata).
	bundle, err := h.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f.id, IncludeChildren: true})
	noErr(t, err, "ExportSwarmProofs")
	wantTrue(t, bundle.AllVerified, "expected ExportSwarmProofs AllVerified=true")
	wantEq(t, len(bundle.LifecycleReceipts), 4, "expected 4 LifecycleReceipts on bundle")
	wantTrue(t, len(bundle.ClaimedLifecycleAuthorities) >= 1, "expected ClaimedLifecycleAuthorities populated")

	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	stores, _, releaseStores, err := ls.residency.Acquire()
	noErr(t, err, "acquireSwarmStores")
	ls.mu.RLock()
	externalTrusted, authErr := resolveSwarmTrustedLifecycleAuthorities(stores, ls.snapshotLocked(), ls.trustedLifecycleAuthoritiesLocked())
	ls.mu.RUnlock()
	releaseStores()
	noErr(t, authErr, "resolveSwarmTrustedLifecycleAuthorities")
	wantTrue(t, len(externalTrusted) >= 1, "expected non-empty external trust anchor")

	// Empty or nil external trust anchor map MUST fail closed offline even when ClaimedLifecycleAuthorities is populated.
	wantErr(t, VerifyExportedLifecycleReceipts(bundle, nil))
	wantErr(t, VerifyExportedLifecycleReceipts(bundle, map[string]nex.Public{}))
	noErr(t, VerifyExportedLifecycleReceipts(bundle, externalTrusted), "VerifyExportedLifecycleReceipts(valid)")

	// Filtered export selects requested lifecycle receipts cleanly.
	filteredBundle, err := h.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f.id, TaskNames: []string{"t_skip"}})
	noErr(t, err, "ExportSwarmProofs filtered")
	wantTrue(t, filteredBundle.AllVerified, "filtered bundle AllVerified")
	wantEq(t, len(filteredBundle.LifecycleReceipts), 1, "filtered bundle 1 receipt")
	wantEq(t, filteredBundle.LifecycleReceipts[0].TaskName, "t_skip", "filtered receipt name")
	noErr(t, VerifyExportedLifecycleReceipts(filteredBundle, externalTrusted), "VerifyExportedLifecycleReceipts(filtered)")

	// Offline mutation on exported bundle must fail closed!
	tamperedBundle := *bundle
	tamperedBundle.LifecycleReceipts = append([]TaskLifecycleReceipt(nil), bundle.LifecycleReceipts...)
	tamperedBundle.LifecycleReceipts[0].Reason = "offline-tamper"
	wantErr(t, VerifyExportedLifecycleReceipts(&tamperedBundle, externalTrusted))

	// Attacker minting a fresh keypair, re-signing a forged receipt, AND injecting their
	// public key into ClaimedLifecycleAuthorities MUST be rejected offline.
	foreignID, err := nex.NewIdentity()
	noErr(t, err, "foreign NewIdentity")
	foreignPub, err := foreignID.Public()
	noErr(t, err, "foreign Public")

	forgedBundle := *bundle
	forgedBundle.LifecycleReceipts = append([]TaskLifecycleReceipt(nil), bundle.LifecycleReceipts...)
	forged := forgedBundle.LifecycleReceipts[0]
	forged.Reason = "forged-claim-key"
	forged.AuthorityPub = foreignPub
	forged.AuthorityPubID = foreignPub.ID()
	forged.Signature = hex.EncodeToString(nex.Sign(foreignID, TaskLifecycleReceiptDomain, taskLifecycleReceiptPreimage(forged)))
	forgedBundle.LifecycleReceipts[0] = forged
	forgedBundle.ClaimedLifecycleAuthorities = map[string]nex.Public{foreignPub.ID(): foreignPub}
	wantErr(t, VerifyExportedLifecycleReceipts(&forgedBundle, externalTrusted))
	wantErr(t, VerifyExportedLifecycleReceipts(&forgedBundle, nil))

	// Adversarial tamper & key-forgery tests on live snapshot -> BOTH VerifySwarmProofs and ExportSwarmProofs MUST fail closed!

	runTamperCheck := func(name string, mutate func(st *SwarmSnapshot) (restore func())) {
		t.Run(name, func(t *testing.T) {
			ls.mu.Lock()
			projection := ls.snapshotLocked()
			restore := mutate(projection)
			ls.aggregate.RestoreTasks(projection.Tasks, projection.TaskOrder)
			ls.mu.Unlock()
			defer func() {
				ls.mu.Lock()
				restore()
				ls.aggregate.RestoreTasks(projection.Tasks, projection.TaskOrder)
				ls.mu.Unlock()
			}()

			badRep, vErr := h.mgr.VerifySwarmProofs(f.id, false)
			noErr(t, vErr, "VerifySwarmProofs("+name+")")
			wantTrue(t, !badRep.AllVerified, "VerifySwarmProofs(%s) must fail closed (AllVerified=false)", name)
			foundFailed := false
			for _, it := range badRep.Items {
				if it.Kind == "task_lifecycle" && !it.Verified {
					foundFailed = true
					break
				}
			}
			wantTrue(t, foundFailed, "expected failed task_lifecycle item on %s, got %+v", name, badRep.Items)

			badBundle, eErr := h.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f.id})
			noErr(t, eErr, "ExportSwarmProofs("+name+")")
			wantTrue(t, !badBundle.AllVerified, "ExportSwarmProofs(%s) must fail closed (AllVerified=false)", name)
		})
	}

	runTamperCheck("tampered_reason", func(st *SwarmSnapshot) func() {
		orig := st.Tasks["t_skip"].LifecycleReceipt
		cp := cloneTaskLifecycleReceiptPtr(orig)
		cp.Reason = "forged reason"
		st.Tasks["t_skip"].LifecycleReceipt = cp
		return func() { st.Tasks["t_skip"].LifecycleReceipt = orig }
	})

	runTamperCheck("corrupt_signature", func(st *SwarmSnapshot) func() {
		orig := st.Tasks["t_cancel"].LifecycleReceipt
		cp := cloneTaskLifecycleReceiptPtr(orig)
		b := []byte(cp.Signature)
		if b[0] == 'a' {
			b[0] = 'b'
		} else {
			b[0] = 'a'
		}
		cp.Signature = string(b)
		st.Tasks["t_cancel"].LifecycleReceipt = cp
		return func() { st.Tasks["t_cancel"].LifecycleReceipt = orig }
	})

	runTamperCheck("foreign_resigned_receipt", func(st *SwarmSnapshot) func() {
		orig := st.Tasks["t_split"].LifecycleReceipt
		cp := cloneTaskLifecycleReceiptPtr(orig)
		cp.Reason = "forged split"
		cp.AuthorityPub = foreignPub
		cp.AuthorityPubID = foreignPub.ID()
		cp.Signature = hex.EncodeToString(nex.Sign(foreignID, TaskLifecycleReceiptDomain, taskLifecycleReceiptPreimage(*cp)))
		st.Tasks["t_split"].LifecycleReceipt = cp
		return func() { st.Tasks["t_split"].LifecycleReceipt = orig }
	})

	runTamperCheck("swapped_task_receipt", func(st *SwarmSnapshot) func() {
		origLose := st.Tasks["t_lose"].LifecycleReceipt
		st.Tasks["t_lose"].LifecycleReceipt = st.Tasks["t_skip"].LifecycleReceipt
		return func() { st.Tasks["t_lose"].LifecycleReceipt = origLose }
	})

	runTamperCheck("missing_receipt_on_omitted_task", func(st *SwarmSnapshot) func() {
		orig := st.Tasks["t_skip"].LifecycleReceipt
		st.Tasks["t_skip"].LifecycleReceipt = nil
		return func() { st.Tasks["t_skip"].LifecycleReceipt = orig }
	})
}
