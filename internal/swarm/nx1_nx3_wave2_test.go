package swarm

import (
	"context"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/swarm/commitment/v3"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func buildTestV2ProtocolSpec(t *testing.T, coordPub, workerPub, witnessPub nex.Public, nonce, purpose string) nex.ProtocolSpec {
	t.Helper()
	scope := "swarm/successor/" + sanitizeName(nonce)
	return nex.ProtocolSpec{
		Version:           nex.ProtocolVersionV2,
		Nonce:             sanitizeName(nonce),
		Purpose:           purpose,
		IntendedOutcome:   purpose,
		Scope:             scope,
		SpecificationHash: nex.Hash("spec:" + nonce),
		AcceptanceHash:    nex.Hash("accept:" + nonce),
		FailurePolicyHash: nex.Hash("fail:" + nonce),
		Initiator:         coordPub.ID(),
		Participants:      []nex.Public{coordPub, workerPub, witnessPub},
		Roles: []nex.RoleGrant{
			{
				ID:                 "owner",
				Actor:              coordPub.ID(),
				Label:              "owner",
				Scope:              scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitCommit, nex.PermitDecide, nex.PermitReturn},
				ExpiresAtHeight:    200,
				LimitsHash:         nex.Hash(scope + ":owner"),
				EvidenceObligation: nex.Hash("accept:" + nonce),
			},
			{
				ID:                 "worker",
				Actor:              workerPub.ID(),
				Label:              "worker",
				Scope:              scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitWork, nex.PermitReturn},
				ExpiresAtHeight:    200,
				LimitsHash:         nex.Hash(scope + ":worker"),
				EvidenceObligation: nex.Hash("accept:" + nonce),
			},
			{
				ID:                 "witness-v1",
				Actor:              witnessPub.ID(),
				Label:              "witness",
				Scope:              scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitReview},
				ExpiresAtHeight:    200,
				LimitsHash:         nex.Hash(scope + ":witness"),
				EvidenceObligation: nex.Hash("accept:" + nonce),
			},
		},
		WorkByHeight:      100,
		ReturnByHeight:    200,
		RequiredWitnesses: []string{witnessPub.ID()},
		DissentPolicy:     "block",
		MaxEvents:         32,
		Return: nex.ReturnRequirements{
			SuccessArtifacts:   []string{"output"},
			FailureArtifacts:   []string{"partial"},
			AllowedDisposition: []string{"continue", "retry", "renegotiate", "refuse"},
			AllowSuccessors:    true,
		},
	}
}

func TestAccordActuation_BindingTaskSpec_AndTamperReject(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	boundSpec := nex.TaskSpec{
		Nonce:   "task-actuated-deploy",
		Purpose: "Deploy approved rollout plan after Accord decision",
		Scope:   "swarm/actuated-deploy",
		Outputs: []string{"output"},
	}

	autoResolve := true
	opened, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		GateID:             "g-actuate-task",
		Purpose:            "Authorize and materialize deployment task",
		Voters:             []string{"v1", "v2"},
		AutoResolve:        &autoResolve,
		AutoActuateBinding: true,
		Options: []AccordOptionSpec{
			{ID: "launch", Title: "Launch rollout task"},
			{ID: "defer", Title: "Defer rollout", Disposition: "hold"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"launch": {
				Kind:     nex.BindingTaskSpec,
				TaskSpec: &boundSpec,
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	if !opened.AutoActuateBinding {
		t.Fatalf("expected AutoActuateBinding=true on AccordRecord")
	}

	// Cast both votes -> AutoResolve decides "launch" -> AutoActuateBinding creates and anchors task!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g-actuate-task",
		OptionID:     "launch",
		Position:     nex.BallotApprove,
		Rationale:    "Verified readiness",
	}); err != nil {
		t.Fatalf("v1 vote: %v", err)
	}
	decided, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v2"],
		GateID:       "g-actuate-task",
		OptionID:     "launch",
		Position:     nex.BallotApprove,
		Rationale:    "Approved launch binding",
	})
	if err != nil {
		t.Fatalf("v2 vote: %v", err)
	}
	if decided.Phase != nex.AccordPhaseDecided {
		t.Fatalf("expected decided phase, got %s", decided.Phase)
	}
	if len(decided.ActuatedResults) != 1 {
		t.Fatalf("expected 1 actuation result, got %+v", decided.ActuatedResults)
	}
	act := decided.ActuatedResults[0]
	if !act.Verified || !act.Actuated || act.BindingKind != nex.BindingTaskSpec {
		t.Fatalf("expected verified actuated BindingTaskSpec, got %+v", act)
	}
	if act.CreatedTaskName != "actuated-deploy" {
		t.Fatalf("expected CreatedTaskName=actuated-deploy, got %q", act.CreatedTaskName)
	}
	if act.CreatedTaskID != decided.Outcome.WinningCommitment {
		t.Fatalf("CreatedTaskID %s != WinningCommitment %s", act.CreatedTaskID, decided.Outcome.WinningCommitment)
	}

	// Verify the actuated task is live, ready, claimable, completable, and VerifySwarmProofs passes!
	ready, err := mgr.ReadyTasks(sid)
	if err != nil {
		t.Fatalf("ReadyTasks: %v", err)
	}
	foundReady := false
	for _, rn := range ready {
		if rn == act.CreatedTaskName {
			foundReady = true
		}
	}
	if !foundReady {
		t.Fatalf("expected actuated task %q in ReadyTasks, got %v", act.CreatedTaskName, ready)
	}

	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     act.CreatedTaskName,
		Assignee:     "w1",
		Witness:      "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(actuated): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: convs["w1"],
		TaskName:     act.CreatedTaskName,
		Content:      "Actuated deployment completed cleanly.",
		Summary:      "Done",
	}); err != nil {
		t.Fatalf("ReportWork(actuated): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		TaskName:     act.CreatedTaskName,
		Dissent:      false,
		Assessment:   "Verified deployment output",
	}); err != nil {
		t.Fatalf("WitnessReview(actuated): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     act.CreatedTaskName,
		Outcome:      "accept",
		Reason:       "Accepted actuated task",
	}); err != nil {
		t.Fatalf("ResolveTask(actuated): %v", err)
	}

	proofRep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofRep.AllVerified {
		t.Fatalf("VerifySwarmProofs failed after BindingTaskSpec actuation: err=%v rep=%+v", err, proofRep)
	}

	// Fail-closed tamper/mismatch checks:
	ls, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatalf("acquireSwarmStores: %v", err)
	}
	bundle, err := stores.Accords.Export(decided.AccordID)
	releaseStores()
	if err != nil {
		t.Fatalf("Export bundle: %v", err)
	}

	// 1) Wrong expectedHead -> fails closed.
	wrongHead := nex.Hash("wrong-head")
	if _, _, err := VerifyAndAuthorizeAccordBinding(bundle, decided.AccordID, wrongHead, AccordActuationOptions{}); err == nil {
		t.Fatal("expected VerifyAndAuthorizeAccordBinding to reject mismatched expectedHead")
	}
	if _, err := mgr.ActuateAccordBinding(sid, coordConv, "g-actuate-task", bundle, wrongHead, nil); err == nil {
		t.Fatal("expected ActuateAccordBinding to fail closed on mismatched expectedHead")
	}

	// 2) Tampered bundle option purpose -> fails closed.
	tampered := bundle
	tampered.Spec.Purpose = "TAMPERED PURPOSE"
	if _, _, err := VerifyAndAuthorizeAccordBinding(tampered, decided.AccordID, decided.Head, AccordActuationOptions{}); err == nil {
		t.Fatal("expected VerifyAndAuthorizeAccordBinding to reject tampered AccordBundle Spec")
	}
	if _, err := mgr.ActuateAccordBinding(sid, coordConv, "g-actuate-task", tampered, decided.Head, nil); err == nil {
		t.Fatal("expected ActuateAccordBinding to fail closed on tampered AccordBundle")
	}
}

func TestAccordActuation_BindingProtocolSpec_AndDisposition(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	ls, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}
	ls.mu.RLock()
	_, coordPub, _, _ := ls.vault.Identity(RoleCoordinator)
	wPub, _, _ := ls.vault.PublicKey("w1")
	v1Pub, _, _ := ls.vault.PublicKey("v1")
	ls.mu.RUnlock()

	protoSpec := buildTestV2ProtocolSpec(t, coordPub, wPub, v1Pub, "proto-bound-1", "Authorized standalone protocol")
	wantProtoID := nex.Hash(protoSpec)

	autoResolve := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		GateID:             "g-actuate-proto",
		Purpose:            "Authorize v2 ProtocolSpec creation",
		Voters:             []string{"v1", "v2"},
		AutoResolve:        &autoResolve,
		AutoActuateBinding: true,
		Options: []AccordOptionSpec{
			{ID: "create_proto", Title: "Create authorized protocol"},
			{ID: "abort", Title: "Abort", Disposition: "refuse"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"create_proto": {
				Kind:         nex.BindingProtocolSpec,
				ProtocolSpec: &protoSpec,
			},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(proto): %v", err)
	}

	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g-actuate-proto",
		OptionID: "create_proto", Position: nex.BallotApprove, Rationale: "LGTM",
	}); err != nil {
		t.Fatalf("v1 vote: %v", err)
	}
	decidedProto, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "g-actuate-proto",
		OptionID: "create_proto", Position: nex.BallotApprove, Rationale: "LGTM",
	})
	if err != nil {
		t.Fatalf("v2 vote: %v", err)
	}
	if len(decidedProto.ActuatedResults) != 1 || !decidedProto.ActuatedResults[0].Actuated {
		t.Fatalf("expected actuated BindingProtocolSpec result, got %+v", decidedProto.ActuatedResults)
	}
	if len(decidedProto.ActuatedResults[0].ProtocolIDs) != 1 || decidedProto.ActuatedResults[0].ProtocolIDs[0] != wantProtoID {
		t.Fatalf("expected created protocol ID %s, got %+v", wantProtoID, decidedProto.ActuatedResults[0].ProtocolIDs)
	}

	// Confirm the Protocol actually exists inside ProtocolStore!
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatalf("acquireSwarmStores: %v", err)
	}
	pView, pErr := stores.Protocols.View(wantProtoID)
	releaseStores()
	if pErr != nil || pView.ID != wantProtoID {
		t.Fatalf("expected actuated protocol %s in ProtocolStore, got view=%+v err=%v", wantProtoID, pView, pErr)
	}

	// Subtest: BindingDisposition "refuse" blocks unclaimed evidence task and records attention event.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_cancel_me",
		Purpose:      "Unclaimed task subject to refusal Accord",
	}); err != nil {
		t.Fatalf("CreateTask(t_cancel_me): %v", err)
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		GateID:             "g-actuate-refuse",
		Purpose:            "Refuse risky task",
		Voters:             []string{"v1", "v2"},
		EvidenceTasks:      []string{"t_cancel_me"},
		AutoResolve:        &autoResolve,
		AutoActuateBinding: true,
		Options: []AccordOptionSpec{
			{ID: "refuse_plan", Title: "Refuse and block", Disposition: "refuse"},
			{ID: "proceed", Title: "Proceed", Disposition: "continue"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"refuse_plan": {
				Kind:           nex.BindingDisposition,
				Disposition:    "refuse",
				ActionHash:     nex.Hash("refuse:t_cancel_me"),
				ParametersHash: nex.Hash(`{"task":"t_cancel_me"}`),
			},
		},
		// Explicitly allow unattested t_cancel_me so AutoResolve proceeds cleanly.
		OptionGuards: map[string]nex.OptionGuard{
			"refuse_plan": {
				AllOf: []nex.EvidencePredicate{{EvidenceID: "t_cancel_me", Op: nex.GuardNotAttested}},
			},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(refuse): %v", err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g-actuate-refuse",
		OptionID: "refuse_plan", Position: nex.BallotApprove, Rationale: "Too risky",
	}); err != nil {
		t.Fatalf("v1 refuse vote: %v", err)
	}
	decidedRefuse, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "g-actuate-refuse",
		OptionID: "refuse_plan", Position: nex.BallotApprove, Rationale: "Refuse",
	})
	if err != nil {
		t.Fatalf("v2 refuse vote: %v", err)
	}
	if len(decidedRefuse.ActuatedResults) != 1 || decidedRefuse.ActuatedResults[0].AppliedDisposition != "refuse" {
		t.Fatalf("expected actuated refuse disposition, got %+v", decidedRefuse.ActuatedResults)
	}
	snap, _ := mgr.GetSwarm(sid)
	if snap.Tasks["t_cancel_me"].Status != TaskStatusBlocked {
		t.Fatalf("expected t_cancel_me blocked after refuse actuation, got %s", snap.Tasks["t_cancel_me"].Status)
	}
	if snap.Tasks["t_cancel_me"].ResolutionDisposition != "refuse" {
		t.Fatalf("expected t_cancel_me ResolutionDisposition=refuse, got %q", snap.Tasks["t_cancel_me"].ResolutionDisposition)
	}
}

func TestNX1_EvidenceProtocolBundle_AndEvaluateGuards(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	// Finalize first task so its ProtocolBundle is immediately terminal.
	doneTask := completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_proto_done", "w1", "v1", "Done artifact", false)

	// Create and claim a second task (not yet terminal) so its ProtocolBundle slot is deferred!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_proto_deferred",
		Purpose:       "Deferred protocol evidence task",
		Witnesses:     []string{"v1"},
		DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(t_proto_deferred): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_proto_deferred",
		Assignee:     "w1",
		Witness:      "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(t_proto_deferred): %v", err)
	}

	autoResolve := false
	opened, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g-proto-ev",
		Purpose:      "Verify EvidenceProtocolBundle attestation and EvaluateGuards",
		Voters:       []string{"v1", "v2"},
		AutoResolve:  &autoResolve,
		EvidenceProtocols: []EvidenceProtocolSpec{
			{ID: "ev_done", ProtocolID: doneTask.ProtocolID, TaskName: "t_proto_done"},
			{ID: "ev_deferred", TaskName: "t_proto_deferred"},
		},
		Options: []AccordOptionSpec{
			{ID: "opt_both", Title: "Require both protocol bundles"},
			{ID: "opt_done_only", Title: "Require done protocol bundle only"},
		},
		OptionGuards: map[string]nex.OptionGuard{
			"opt_both": {
				AllOf: []nex.EvidencePredicate{
					{EvidenceID: "ev_done", Op: nex.GuardOutcomeIn, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}},
					{EvidenceID: "ev_deferred", Op: nex.GuardAttested},
					{EvidenceID: "ev_deferred", Op: nex.GuardDispositionIn, Dispositions: []string{"continue"}},
				},
			},
			"opt_done_only": {
				AllOf: []nex.EvidencePredicate{
					{EvidenceID: "ev_done", Op: nex.GuardNoWitnessDissent},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(proto evidence): %v", err)
	}
	if len(opened.EvidenceProtocols) != 2 {
		t.Fatalf("expected 2 EvidenceProtocols, got %+v", opened.EvidenceProtocols)
	}

	// EvaluateGuards right after OpenAccord: opt_done_only passes, opt_both fails on ev_deferred!
	guardsBefore, err := mgr.EvaluateAccordGuards(sid, "g-proto-ev")
	if err != nil {
		t.Fatalf("EvaluateAccordGuards(before): %v", err)
	}
	guardMap := func(gs []nex.OptionGuardStatus) map[string]nex.OptionGuardStatus {
		m := make(map[string]nex.OptionGuardStatus, len(gs))
		for _, g := range gs {
			m[g.OptionID] = g
		}
		return m
	}
	gmBefore := guardMap(guardsBefore)
	if gmBefore["opt_both"].Passed {
		t.Fatalf("expected opt_both guard to FAIL before deferred protocol attested, got %+v", gmBefore["opt_both"])
	}
	if !gmBefore["opt_done_only"].Passed {
		t.Fatalf("expected opt_done_only guard to PASS immediately, got %+v", gmBefore["opt_done_only"])
	}
	// OpenAccord's returned GuardStatuses must match EvaluateAccordGuards!
	if len(opened.GuardStatuses) != 2 || guardMap(opened.GuardStatuses)["opt_both"].Passed {
		t.Fatalf("expected opened.GuardStatuses populated consistently, got %+v", opened.GuardStatuses)
	}

	// Finalize t_proto_deferred -> auto-attests EvidenceProtocolBundle ev_deferred!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: convs["w1"], TaskName: "t_proto_deferred",
		Content: "Deferred protocol complete", Summary: "Done",
	}); err != nil {
		t.Fatalf("ReportWork(t_proto_deferred): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: convs["v1"], TaskName: "t_proto_deferred",
		Dissent: false, Assessment: "Verified",
	}); err != nil {
		t.Fatalf("WitnessReview(t_proto_deferred): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_proto_deferred",
		Outcome: "accept", Reason: "Accepted",
	}); err != nil {
		t.Fatalf("ResolveTask(t_proto_deferred): %v", err)
	}

	// Now EvaluateAccordGuards MUST report opt_both Passed=true!
	guardsAfter, err := mgr.EvaluateAccordGuards(sid, "g-proto-ev")
	if err != nil {
		t.Fatalf("EvaluateAccordGuards(after): %v", err)
	}
	gmAfter := guardMap(guardsAfter)
	if !gmAfter["opt_both"].Passed {
		t.Fatalf("expected opt_both guard to PASS after deferred EvidenceProtocolBundle attested, got %+v", gmAfter["opt_both"])
	}

	// Vote & resolve opt_both -> decided!
	for _, vn := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "g-proto-ev",
			OptionID: "opt_both", Position: nex.BallotApprove, Rationale: "Both protocols verified",
		}); err != nil {
			t.Fatalf("vote %s: %v", vn, err)
		}
	}
	resolved, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g-proto-ev", Reason: "Resolve proto evidence accord",
	})
	if err != nil {
		t.Fatalf("ResolveAccord: %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome.WinningOptionID != "opt_both" {
		t.Fatalf("expected decided opt_both, got phase=%s outcome=%+v", resolved.Phase, resolved.Outcome)
	}
	if len(resolved.GuardStatuses) != 2 || !guardMap(resolved.GuardStatuses)["opt_both"].Passed {
		t.Fatalf("expected resolved.GuardStatuses with opt_both passed, got %+v", resolved.GuardStatuses)
	}
}

func TestSuccessorSpecs_ResolveRenegotiate_AndAccordAuthorization(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	ls, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}
	ls.mu.RLock()
	_, coordPub, _, _ := ls.vault.Identity(RoleCoordinator)
	wPub, _, _ := ls.vault.PublicKey("w1")
	v1Pub, _, _ := ls.vault.PublicKey("v1")
	ls.mu.RUnlock()

	succ1 := buildTestV2ProtocolSpec(t, coordPub, wPub, v1Pub, "succ-proto-1", "Revised successor task A")
	succ2 := buildTestV2ProtocolSpec(t, coordPub, wPub, v1Pub, "succ-proto-2", "Revised successor task B")
	rogue := buildTestV2ProtocolSpec(t, coordPub, wPub, v1Pub, "succ-proto-rogue", "Unproposed rogue successor")
	succID1 := nex.Hash(succ1)
	succID2 := nex.Hash(succ2)

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_reneg",
		Purpose:       "Task requiring renegotiation into 2 successors",
		Witnesses:     []string{"v1"},
		DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_reneg", Assignee: "w1", Witness: "v1",
	})
	if err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// Verify AllowSuccessors: true is wired on nex.ProtocolSpec!
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatalf("acquireSwarmStores: %v", err)
	}
	pBundlePre, err := stores.Protocols.Export(claimed.ProtocolID)
	releaseStores()
	if err != nil {
		t.Fatalf("Export protocol: %v", err)
	}
	if !pBundlePre.Spec.Return.AllowSuccessors {
		t.Fatalf("expected ProtocolSpec.Return.AllowSuccessors=true, got false")
	}

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: convs["w1"], TaskName: "t_reneg",
		Outcome: nex.WorkSpecDefect,
		Content: "Specification is contradictory; propose splitting into succ-proto-1 and succ-proto-2.",
		Summary: "Spec defect found",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: convs["v1"], TaskName: "t_reneg",
		Dissent: true, Assessment: "Confirmed spec contradiction; renegotiate with successor specs",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}

	// AutoReclaim + disposition=renegotiate MUST be rejected fail-closed!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_reneg",
		Outcome: "reject", Disposition: "renegotiate", AutoReclaim: true,
		Reason: "Illegal combo",
	}); err == nil {
		t.Fatal("expected ResolveTask to reject auto_reclaim=true with disposition=renegotiate")
	}

	// Invalid non-hex successor_specs MUST be rejected fail-closed!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_reneg",
		Outcome: "reject", Disposition: "renegotiate", SuccessorSpecs: []string{"not-a-sha256"},
		Reason: "Bad hash",
	}); err == nil {
		t.Fatal("expected ResolveTask to reject invalid non-hex successor_specs")
	}

	// Resolve cleanly with disposition="renegotiate" + successor_specs=[succID1, succID2]!
	resolvedTask, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:        sid,
		CallerConvID:   coordConv,
		TaskName:       "t_reneg",
		Outcome:        "reject",
		Disposition:    "renegotiate",
		SuccessorSpecs: []string{succID1, succID2},
		Reason:         "Renegotiating into 2 clean successor protocols",
	})
	if err != nil {
		t.Fatalf("ResolveTask(renegotiate): %v", err)
	}
	if resolvedTask.ResolutionDisposition != "renegotiate" {
		t.Fatalf("expected ResolutionDisposition=renegotiate, got %q", resolvedTask.ResolutionDisposition)
	}
	if len(resolvedTask.SuccessorSpecs) != 2 {
		t.Fatalf("expected 2 SuccessorSpecs on TaskRecord, got %v", resolvedTask.SuccessorSpecs)
	}

	// Verify ReturnManifest in ProtocolStore actually carries Disposition="renegotiate" and SuccessorSpecs!
	stores, _, releaseStores, err = ls.residency.Acquire()
	if err != nil {
		t.Fatalf("acquireSwarmStores: %v", err)
	}
	pView, pErr := stores.Protocols.View(resolvedTask.ProtocolID)
	releaseStores()
	if pErr != nil || pView.Return == nil {
		t.Fatalf("load finalized protocol view: view=%+v err=%v", pView, pErr)
	}
	if pView.Return.Disposition != "renegotiate" || len(pView.Return.SuccessorSpecs) != 2 {
		t.Fatalf("expected ReturnManifest disposition=renegotiate & 2 successor specs, got %+v", pView.Return)
	}

	// Now open an Accord with AllowSuccessors=true, AutoActuateBinding=true, referencing t_reneg via EvidenceProtocols!
	autoResolve := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		GateID:             "g-adopt-succ",
		Purpose:            "Authorize proposed renegotiated successor protocols",
		Voters:             []string{"v1", "v2"},
		AutoResolve:        &autoResolve,
		AutoActuateBinding: true,
		AllowSuccessors:    true,
		SuccessorSpecs:     []nex.ProtocolSpec{succ1, succ2},
		EvidenceProtocols:  []EvidenceProtocolSpec{{ID: "reneg_proto", TaskName: "t_reneg"}},
		Options: []AccordOptionSpec{
			{ID: "adopt_successors", Title: "Adopt both successor protocols", Disposition: "continue"},
			{ID: "refuse_all", Title: "Refuse renegotiation", Disposition: "refuse"},
		},
		OptionGuards: map[string]nex.OptionGuard{
			"adopt_successors": {
				AllOf: []nex.EvidencePredicate{
					{EvidenceID: "reneg_proto", Op: nex.GuardDispositionIn, Dispositions: []string{"renegotiate"}},
				},
			},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(successors): %v", err)
	}

	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g-adopt-succ",
		OptionID: "adopt_successors", Position: nex.BallotApprove, Rationale: "Adopt revised specs",
	}); err != nil {
		t.Fatalf("v1 vote: %v", err)
	}
	decided, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "g-adopt-succ",
		OptionID: "adopt_successors", Position: nex.BallotApprove, Rationale: "Approved successors",
	})
	if err != nil {
		t.Fatalf("v2 vote: %v", err)
	}
	if decided.Phase != nex.AccordPhaseDecided || len(decided.ActuatedResults) != 1 || !decided.ActuatedResults[0].Actuated {
		t.Fatalf("expected decided & actuated successors, got phase=%s actuated=%+v", decided.Phase, decided.ActuatedResults)
	}
	if len(decided.ActuatedResults[0].ProtocolIDs) != 2 {
		t.Fatalf("expected 2 created successor protocol IDs, got %+v", decided.ActuatedResults[0].ProtocolIDs)
	}

	// Verify both successor protocols were durably created in ProtocolStore!
	stores, _, releaseStores, err = ls.residency.Acquire()
	if err != nil {
		t.Fatalf("acquireSwarmStores: %v", err)
	}
	v1, e1 := stores.Protocols.View(succID1)
	v2, e2 := stores.Protocols.View(succID2)
	accBundle, bErr := stores.Accords.Export(decided.AccordID)
	releaseStores()
	if e1 != nil || e2 != nil || v1.ID != succID1 || v2.ID != succID2 {
		t.Fatalf("expected both successor protocols in ProtocolStore, got e1=%v e2=%v", e1, e2)
	}
	if bErr != nil {
		t.Fatalf("Export accord bundle: %v", bErr)
	}

	// Tamper check: substituting unproposed rogue ProtocolSpec MUST fail closed with ErrAccordBinding!
	if _, _, err := VerifyAndAuthorizeAccordBinding(accBundle, decided.AccordID, decided.Head, AccordActuationOptions{
		AllowSuccessors: true,
		SuccessorSpecs:  []nex.ProtocolSpec{succ1, rogue},
	}); !errors.Is(err, nex.ErrAccordBinding) {
		t.Fatalf("expected ErrAccordBinding for unproposed rogue successor, got %v", err)
	}
}

func TestWorkSpecDefect_RoutesOutOfBlindAutoSettle(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(30*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-spec-defect"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "WorkSpecDefect AutoSettle Routing Test",
		GoalPurpose:       "Ensure specification_defect_reported bypasses blind AutoSettle rework",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	reneg, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "reneg", Role: RoleWorker, Agent: "spec-defect-renegotiator", Brief: "Spec defect renegotiator",
	})
	if err != nil {
		t.Fatalf("SpawnMember(reneg): %v", err)
	}
	_ = reneg

	// Case 1: Witness confirms defect with Dissent=true under AutoSettle=true.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_defect_dissent",
		Purpose: "Task with contradictory spec", Witnesses: []string{"v1"}, DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_defect_dissent", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_defect_dissent",
		Outcome: nex.WorkSpecDefect,
		Content: "Requirement A conflicts directly with Requirement B.",
		Summary: "Contradictory spec",
	}); err != nil {
		t.Fatalf("ReportWork(WorkSpecDefect): %v", err)
	}

	revTask, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_defect_dissent",
		Dissent: true, Assessment: "Verified spec contradiction; must renegotiate",
	})
	if err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}

	// MUST NOT have auto-reclaimed to gen 2 or escalated w1!
	if revTask.Generation != 1 {
		t.Fatalf("WorkSpecDefect triggered blind AutoSettle rework! expected gen=1, got gen=%d status=%s", revTask.Generation, revTask.Status)
	}
	if revTask.Status != TaskStatusReviewed {
		t.Fatalf("expected status=reviewed awaiting renegotiation, got %s", revTask.Status)
	}
	curSnap, _ := mgr.GetSwarm(sid)
	if curSnap.Members["w1"].EscalationRung != 0 {
		t.Fatalf("expected w1 EscalationRung=0 (no blind escalation), got %d", curSnap.Members["w1"].EscalationRung)
	}
	hasRenegAttn := false
	for _, ev := range curSnap.Attention {
		if ev.Kind == "spec_defect_renegotiate" && ev.TaskName == "t_defect_dissent" && ev.Pending {
			hasRenegAttn = true
		}
	}
	if !hasRenegAttn {
		t.Fatalf("expected pending spec_defect_renegotiate attention event, got %+v", curSnap.Attention)
	}

	// Verify spec_defect_routed commitment card mentioned both @coordinator and @reneg!
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: coordConv, Actions: []string{"spec_defect_routed"}})
	if err != nil || len(board.Entries) == 0 {
		t.Fatalf("expected spec_defect_routed board entry, got err=%v entries=%+v", err, board)
	}
	if !strings.Contains(strings.Join(board.Entries[0].Mentions, ","), "reneg") {
		t.Fatalf("expected spec_defect_routed to mention spec-defect-renegotiator @reneg, got mentions=%v", board.Entries[0].Mentions)
	}

	// Case 2: Witness submits Dissent=false on WorkSpecDefect under AutoSettle=true -> ALSO routed cleanly (no illegal accept attempt)!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_defect_nodissent",
		Purpose: "Another defective spec", Witnesses: []string{"v1"}, DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask(nodissent): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_defect_nodissent", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(nodissent): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_defect_nodissent",
		Outcome: nex.WorkSpecDefect,
		Content: "Missing external schema definition.",
		Summary: "Missing schema",
	}); err != nil {
		t.Fatalf("ReportWork(nodissent): %v", err)
	}
	revNoDissent, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_defect_nodissent",
		Dissent: false, Assessment: "Worker accurately diagnosed missing schema",
	})
	if err != nil {
		t.Fatalf("WitnessReview(nodissent): %v", err)
	}
	if revNoDissent.Generation != 1 || revNoDissent.Status != TaskStatusReviewed {
		t.Fatalf("expected WorkSpecDefect (dissent=false) routed out of AutoSettle at gen=1 reviewed, got gen=%d status=%s", revNoDissent.Generation, revNoDissent.Status)
	}

	// Coordinator resolves t_defect_dissent with disposition=refuse -> clears pending spec_defect_* attention!
	fin, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_defect_dissent",
		Outcome: "reject", Disposition: "refuse", Reason: "Refused contradictory requirement",
	})
	if err != nil {
		t.Fatalf("ResolveTask(refuse): %v", err)
	}
	if fin.ResolutionDisposition != "refuse" {
		t.Fatalf("expected ResolutionDisposition=refuse, got %q", fin.ResolutionDisposition)
	}
	afterResolve, _ := mgr.GetSwarm(sid)
	for _, ev := range afterResolve.Attention {
		if ev.TaskName == "t_defect_dissent" && ev.Pending {
			t.Fatalf("expected pending spec_defect attention cleared on task resolution, still pending: %+v", ev)
		}
	}
}

func TestPaillierPool_PreWarmFourKeys_ConcurrentAcquireRelease(t *testing.T) {
	// 1. Env parsing & clamping (default 8, clamp 1..8).
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "")
	if got := PaillierKeyPoolSizeFromEnv(); got != 8 {
		t.Fatalf("default PaillierKeyPoolSizeFromEnv = %d, want 8", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "6")
	if got := PaillierKeyPoolSizeFromEnv(); got != 6 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(6) = %d, want 6", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "0")
	if got := PaillierKeyPoolSizeFromEnv(); got != 1 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(0) = %d, want 1", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "42")
	if got := PaillierKeyPoolSizeFromEnv(); got != 8 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(42) = %d, want 8", got)
	}

	// 2. Bounded concurrency semaphore verification under -race.
	var activeKeygen atomic.Int32
	var maxObserved atomic.Int32
	var totalGenerated atomic.Int32
	// Generate one real 3072-bit key once for fast deterministic semaphore concurrency test.
	seedKey, err := nex.NewSealedTallyKey(3072)
	if err != nil {
		t.Fatalf("NewSealedTallyKey(3072): %v", err)
	}
	semPool := v3.NewPaillierKeyPoolForTesting(6, 2, func() (*nex.SealedTallyKey, error) {
		cur := activeKeygen.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		activeKeygen.Add(-1)
		totalGenerated.Add(1)
		return seedKey, nil
	})
	semPool.Warm()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := semPool.Stats()
		if st.Available == 6 && st.InFlight == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := semPool.Stats()
	if st.Capacity != 6 || st.Available != 6 || st.MaxConcurrentKeygen != 2 {
		t.Fatalf("expected 6/6 warmed keys with sem=2, got %+v", st)
	}
	if maxObserved.Load() > 2 {
		t.Fatalf("concurrent keygen exceeded semaphore bound 2: maxObserved=%d", maxObserved.Load())
	}

	// A warm acquisition must complete even when replacement keys cannot
	// be generated. Block refills after the four real keys are available.
	var generated atomic.Int32
	stopRefill := make(chan struct{})
	defer close(stopRefill)
	realPool := v3.NewPaillierKeyPoolForTesting(4, 2, func() (*nex.SealedTallyKey, error) {
		if generated.Add(1) <= 4 {
			return nex.NewSealedTallyKey(3072)
		}
		<-stopRefill
		return nil, errors.New("test finished")
	})
	realPool.Warm()
	deadline = time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if realPool.Stats().Available == 4 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := realPool.Stats().Available; got != 4 {
		t.Fatalf("expected 4 pre-warmed 3072-bit Paillier keys, got %d", got)
	}

	type acquisition struct {
		key *nex.SealedTallyKey
		err error
	}
	keys := make([]*nex.SealedTallyKey, 4)
	results := make(chan acquisition, len(keys))
	for range keys {
		go func() {
			key, err := realPool.Acquire()
			results <- acquisition{key, err}
		}()
	}
	// Guard against a deadlock without timing goroutine scheduling under -race.
	timeout := time.After(5 * time.Second)
	for i := range keys {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatalf("concurrent Acquire failed: %v", result.err)
			}
			keys[i] = result.key
		case <-timeout:
			t.Fatalf("only %d warm acquisitions completed while refills were blocked", i)
		}
	}
	if got := realPool.Stats().Available; got != 0 {
		t.Fatalf("expected all four warm keys to be consumed, got %d remaining", got)
	}

	// Verify all 4 acquired keys are distinct valid 3072-bit keys.
	seenPub := make(map[string]bool, 4)
	for i, k := range keys {
		if k == nil {
			t.Fatalf("key[%d] is nil", i)
		}
		pubHash := nex.Hash(k.PublicKey())
		if seenPub[pubHash] {
			t.Fatalf("duplicate Paillier key returned at index %d", i)
		}
		seenPub[pubHash] = true
	}

	// No background refill can account for the newly available key.
	realPool.Release(keys[0])
	if got := realPool.Stats().Available; got != 1 {
		t.Fatalf("expected one released key, got %d available", got)
	}
}

func TestNX3_RaisedScaleCaps_VotersTasksGates(t *testing.T) {
	if MaxAccordParticipants != 256 || MaxAccordVoters != 255 || MaxAccordEvents != 4096 || MaxPlanTasks != 2048 || MaxPlanGates != 128 {
		t.Fatalf("unexpected NX-3 cap constants: participants=%d voters=%d events=%d tasks=%d gates=%d",
			MaxAccordParticipants, MaxAccordVoters, MaxAccordEvents, MaxPlanTasks, MaxPlanGates)
	}

	// 1. Open & resolve an Accord with 70 voters (> legacy 63 cap!) proving 256-participant cap works end-to-end.
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(30*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-nx3-caps"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NX-3 Raised Caps Scale Test",
		GoalPurpose:       "Verify >63 Accord voters, >256 plan tasks, and >32 Accord gates",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	const numVoters = 70
	spawnReqs := make([]SpawnMemberRequest, numVoters)
	voterNames := make([]string, numVoters)
	for i := 0; i < numVoters; i++ {
		vn := fmt.Sprintf("v%03d", i)
		voterNames[i] = vn
		spawnReqs[i] = SpawnMemberRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Name:         vn,
			Role:         RoleVerifier,
			Brief:        "Scale voter",
		}
	}
	spawned, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members:      spawnReqs,
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed(%d): %v", numVoters, err)
	}
	if len(spawned) != numVoters {
		t.Fatalf("expected %d spawned voters, got %d", numVoters, len(spawned))
	}

	autoResolve := false
	acc70, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		GateID:           "g-70-voters",
		Purpose:          "Verify 70 non-coordinator voters (>63 legacy cap)",
		Voters:           voterNames,
		Quorum:           2,
		MinApprovalCount: 2,
		MinApprovalW:     2,
		AutoResolve:      &autoResolve,
		Options: []AccordOptionSpec{
			{ID: "yes", Title: "Approve"},
			{ID: "no", Title: "Reject"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(70 voters): %v", err)
	}
	if len(acc70.Voters) != numVoters {
		t.Fatalf("expected %d voters on Accord, got %d", numVoters, len(acc70.Voters))
	}
	for i := 0; i < 2; i++ {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: spawned[i].ConversationID, GateID: "g-70-voters",
			OptionID: "yes", Position: nex.BallotApprove, Rationale: "Scale vote",
		}); err != nil {
			t.Fatalf("CastAccordBallot(%d): %v", i, err)
		}
	}
	if res70, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g-70-voters", Reason: "Quorum reached",
	}); err != nil || res70.Phase != nex.AccordPhaseDecided {
		t.Fatalf("ResolveAccord(70 voters): res=%+v err=%v", res70, err)
	}

	// 2. Register 35 additional Accord gates (36 total > legacy 32 cap!) before large task batch.
	for i := 0; i < 35; i++ {
		if _, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			GateID:       fmt.Sprintf("g-scale-%02d", i),
			Purpose:      fmt.Sprintf("Scale gate %d", i),
			Voters:       voterNames[:2],
			AutoResolve:  &autoResolve,
			Options:      []AccordOptionSpec{{ID: "ok", Title: "OK"}},
		}); err != nil {
			t.Fatalf("OpenAccord(g-scale-%02d): %v", i, err)
		}
	}

	// 3. Register 300 tasks (> legacy 256 cap!) in GoalStore.
	const numTasks = 300
	taskReqs := make([]CreateTaskRequest, numTasks)
	for i := 0; i < numTasks; i++ {
		taskReqs[i] = CreateTaskRequest{
			Name:    fmt.Sprintf("scale_t_%03d", i),
			Purpose: fmt.Sprintf("Scale task %d", i),
		}
	}
	createdTasks, err := mgr.CreateTasksBatch(sid, coordConv, taskReqs)
	if err != nil || len(createdTasks) != numTasks {
		t.Fatalf("CreateTasksBatch(%d): count=%d err=%v", numTasks, len(createdTasks), err)
	}

	proofRep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofRep.AllVerified || !proofRep.GoalPlanVerified {
		t.Fatalf("VerifySwarmProofs failed at scale (70 voters, 300 tasks, 36 gates): err=%v rep=%+v", err, proofRep)
	}
}

func TestProofExport_HandoffsAccordsProtocolBundlesAndChildren(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(30*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-proof-export"
	parentSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Proof Export Parent Swarm",
		GoalPurpose:       "Verify ExportSwarmProofs across handoffs, accords, protocol bundles, and children",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm(parent): %v", err)
	}
	parentID := parentSnap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: parentID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Parent worker"})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: parentID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Parent verifier"})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}

	// Create & claim parent task, then sprout a child swarm on it!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: parentID, CallerConvID: coordConv, Name: "t_parent",
		Purpose: "Parent delegated task", Witnesses: []string{"v1"}, DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(t_parent): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: parentID, CallerConvID: coordConv, TaskName: "t_parent", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(t_parent): %v", err)
	}

	childSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child Swarm",
		GoalPurpose:       "Child task for proof export rollup",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     parentID,
		ParentTaskName:    "t_parent",
	})
	if err != nil {
		t.Fatalf("InitSwarm(child): %v", err)
	}
	childID := childSnap.SwarmID

	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "Child worker"})
	if err != nil {
		t.Fatalf("SpawnMember(cw1): %v", err)
	}
	cv1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cv1", Role: RoleVerifier, Brief: "Child verifier"})
	if err != nil {
		t.Fatalf("SpawnMember(cv1): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       childID,
		CallerConvID:  w1.ConversationID,
		Name:          "t_child_leaf",
		Purpose:       "Child leaf task for proof export",
		ReadOnly:      true,
		Witnesses:     []string{"cv1"},
		DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(t_child_leaf): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, TaskName: "t_child_leaf", Assignee: "cw1", Witness: "cv1",
	}); err != nil {
		t.Fatalf("ClaimTask(t_child_leaf): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: childID, CallerConvID: cw1.ConversationID, TaskName: "t_child_leaf",
		Content: "Child verified deliverable", Summary: "Completed t_child_leaf",
	}); err != nil {
		t.Fatalf("ReportWork(t_child_leaf): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: childID, CallerConvID: cv1.ConversationID, TaskName: "t_child_leaf",
		Dissent: false, Assessment: "Verified child deliverable",
	}); err != nil {
		t.Fatalf("WitnessReview(t_child_leaf): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, TaskName: "t_child_leaf",
		Outcome: "accept", Reason: "Accepted child leaf",
	}); err != nil {
		t.Fatalf("ResolveTask(t_child_leaf): %v", err)
	}

	// Report parent task with AutoFinishChildren=true so ChildSwarmProofRollup is committed!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:            parentID,
		CallerConvID:       w1.ConversationID,
		TaskName:           "t_parent",
		Content:            "Parent synthesis incorporating child proof rollup",
		Summary:            "Parent done",
		ChildSwarmIDs:      []string{childID},
		AutoFinishChildren: true,
	}); err != nil {
		t.Fatalf("ReportWork(t_parent): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: parentID, CallerConvID: v1.ConversationID, TaskName: "t_parent",
		Dissent: false, Assessment: "Verified parent and child rollup",
	}); err != nil {
		t.Fatalf("WitnessReview(t_parent): %v", err)
	}
	parentFin, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: parentID, CallerConvID: coordConv, TaskName: "t_parent",
		Outcome: "accept", Reason: "Accepted parent",
	})
	if err != nil {
		t.Fatalf("ResolveTask(t_parent): %v", err)
	}

	// Open & resolve an Accord attesting t_parent as an EvidenceProtocolBundle!
	autoResolve := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:           parentID,
		CallerConvID:      coordConv,
		GateID:            "g-export",
		Purpose:           "Export test accord with EvidenceProtocolBundle",
		Voters:            []string{"v1"},
		AutoResolve:       &autoResolve,
		EvidenceProtocols: []EvidenceProtocolSpec{{ID: "parent_proto", ProtocolID: parentFin.ProtocolID, TaskName: "t_parent"}},
		Options:           []AccordOptionSpec{{ID: "ship", Title: "Ship it"}},
		OptionGuards: map[string]nex.OptionGuard{
			"ship": {AllOf: []nex.EvidencePredicate{{EvidenceID: "parent_proto", Op: nex.GuardOutcomeIn, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}}}},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(g-export): %v", err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: parentID, CallerConvID: v1.ConversationID, GateID: "g-export",
		OptionID: "ship", Position: nex.BallotApprove, Rationale: "Ship",
	}); err != nil {
		t.Fatalf("CastAccordBallot: %v", err)
	}

	// Export full proofs including children!
	exported, err := mgr.ExportSwarmProofs(ExportProofsRequest{
		SwarmID:         parentID,
		IncludeChildren: true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofs: %v", err)
	}
	if !exported.AllVerified {
		t.Fatalf("expected AllVerified=true, got %+v", exported)
	}
	if len(exported.TaskHandoffs) != 1 || !exported.TaskHandoffs[0].Verified {
		t.Fatalf("expected 1 verified TaskHandoff, got %+v", exported.TaskHandoffs)
	}
	if len(exported.AccordBundles) != 1 || !exported.AccordBundles[0].Verified || len(exported.AccordBundles[0].GuardStatuses) != 1 {
		t.Fatalf("expected 1 verified AccordBundle with guard statuses, got %+v", exported.AccordBundles)
	}
	if len(exported.EvidenceProtocolBundles) != 1 || !exported.EvidenceProtocolBundles[0].Verified || exported.EvidenceProtocolBundles[0].EvidenceID != "parent_proto" {
		t.Fatalf("expected 1 verified EvidenceProtocolBundle (parent_proto), got %+v", exported.EvidenceProtocolBundles)
	}
	if len(exported.ChildRollups) != 1 || !exported.ChildRollups[0].Verified || exported.ChildRollups[0].ChildProofs == nil || !exported.ChildRollups[0].ChildProofs.AllVerified {
		t.Fatalf("expected 1 verified ChildRollup with nested verified ChildProofs, got %+v", exported.ChildRollups)
	}
	if len(exported.ChildRollups[0].ChildProofs.TaskHandoffs) != 1 || exported.ChildRollups[0].ChildProofs.TaskHandoffs[0].TaskName != "t_child_leaf" {
		t.Fatalf("expected nested child TaskHandoff t_child_leaf, got %+v", exported.ChildRollups[0].ChildProofs.TaskHandoffs)
	}

	// Filtered export with include_children=false.
	filtered, err := mgr.ExportSwarmProofs(ExportProofsRequest{
		SwarmID:         parentID,
		TaskNames:       []string{"t_parent"},
		AccordGateIDs:   []string{"g-export"},
		IncludeChildren: false,
	})
	if err != nil || !filtered.AllVerified || len(filtered.ChildRollups) != 0 {
		t.Fatalf("filtered ExportSwarmProofs failed: err=%v out=%+v", err, filtered)
	}

	// Unknown task/gate fails cleanly.
	if _, err := mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: parentID, TaskNames: []string{"no_such_task"}}); err == nil {
		t.Fatal("expected error for unknown task_name filter")
	}
	if _, err := mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: parentID, AccordGateIDs: []string{"no_such_gate"}}); err == nil {
		t.Fatal("expected error for unknown accord_gate_id filter")
	}
}
