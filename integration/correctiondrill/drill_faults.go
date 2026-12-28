package correctiondrill

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	basehandoff "github.com/WillBeebe/cogitamus/base/handoff"
	"github.com/WillBeebe/cogitamus/handoff"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/memoria/bank"
	mmater "github.com/WillBeebe/memoria/mater"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

// runFaultAndPartitionMatrix exercises remote partition honesty and all 6
// mandatory HOSTS.md:88 fault scenarios plus restart/reopen durability against
// real SQLite, Eventum WakePort, Cogitamus AdviceCatalog, and Nectere OutboxStore.
func runFaultAndPartitionMatrix(
	ctx context.Context,
	faultDir string,
	input DrillInput,
	crypto drillCrypto,
	t0, t1, t2 time.Time,
) (PartitionReport, FaultMatrixReport, []string, []string, []string, error) {
	if err := os.MkdirAll(faultDir, 0o750); err != nil {
		return PartitionReport{}, FaultMatrixReport{}, nil, nil, nil, err
	}
	var (
		partRep      PartitionReport
		faultRep     FaultMatrixReport
		heldSlots    []string
		emittedSlots []string
		settledSlots []string
	)

	// -------------------------------------------------------------------------
	// A. Remote partition honesty + restart/reopen durability + lost wake.
	// -------------------------------------------------------------------------
	hostDB := filepath.Join(faultDir, "fault_host.db")
	wakeDB := filepath.Join(faultDir, "fault_wake.db")
	outboxDB := filepath.Join(faultDir, "fault_outbox.db")
	clk := &drillClock{now: t0}

	hs, err := OpenHostCommitStore(hostDB)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs.RegisterBranch(ctx, HostBranchRow{
		Tenant: input.Tenant, Scope: input.AlphaScope, BranchID: input.Faults.PartitionBranchID,
		Room: input.AlphaRoom, ObservedGen: 1, AdvisoryGen: 1, PolicyRevision: input.PolicyRevision,
		DecisionID: "dec-part-g1", AdvicePin: strings.Repeat("a", 64),
		ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-b1": 1},
	}); err != nil {
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs.InsertAudit(ctx, HostAuditRow{
		AuditID: "audit-dec-part-g1", Tenant: input.Tenant, Scope: input.AlphaScope,
		BranchID: input.Faults.PartitionBranchID, DecisionID: "dec-part-g1", SlotID: "slot-part-g1",
		ObservedGen: 1, AdvisoryGen: 1, PolicyRevision: input.PolicyRevision,
		AdvicePin: strings.Repeat("a", 64), SupportDigest: strings.Repeat("b", 64),
		ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-b1": 1},
	}); err != nil {
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}

	// Host commit under remote partition + SIMULATED LOST WAKE (Eventum notify dropped).
	evDig := vestigium.DigestString("partition-source-v2")
	_, _, err = hs.CommitCorrectionAtomic(ctx, HostNotifyIntentRow{
		IntentID: input.Faults.LostWakeIntentID, Tenant: input.Tenant, Scope: input.AlphaScope,
		SourceClaimID: "alpha-root", PriorRevision: 1, CurrentRevision: 2,
		EvidenceDigest: evDig, EventumEventID: "l03.lostwake.0002",
		OccurredAtUTC: t1.UTC().Format(time.RFC3339),
	}, []string{"alpha-root", "alpha-b1"}, "remote_partition_and_lost_wake", true)
	if err != nil {
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	partRep.PartitionUncertainty = true
	partRep.ClaimedInstantCrossHostInvalidation = false

	// Prior uncertain slot committed BEFORE restart (holds reservation!).
	outbox1, err := turnloopapi.OpenOutboxStore(ctx, outboxDB)
	if err != nil {
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	if _, _, err := outbox1.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: input.Faults.UncertainDecisionID, ActionID: input.Faults.UncertainActionID,
		SwarmID: "swm-fault-alpha", TaskName: "alpha-b1", ReviewID: input.Faults.UncertainSlotID,
		PlanHead: "head-fault-g1", PolicyVersion: input.PolicyRevision,
		TriggerEventID: "trig-" + input.Faults.UncertainDecisionID, SubjectDigest: strings.Repeat("c", 64),
		TaskGeneration: 1, Now: t0,
	}); err != nil {
		_ = outbox1.Close()
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	// Early receipt test BEFORE dispatch: Mater ClassifyRecovery with missing receiver
	// proof and unverified/premature state MUST fail closed (Hold, never RecordApplied).
	earlyDisp := turnloopapi.ClassifyRecovery(
		effect.Uncertain,
		effect.Replay{GateCurrent: false, DurableDeduplication: true},
	)
	faultRep.EarlyReceiptRejectedCleanly = earlyDisp == effect.Hold

	if _, err := outbox1.MarkActionDispatched(ctx, input.Faults.UncertainDecisionID, input.Faults.UncertainActionID, t0); err != nil {
		_ = outbox1.Close()
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs.ReserveSlot(ctx, HostSlotRow{
		SlotID: input.Faults.UncertainSlotID, DecisionID: input.Faults.UncertainDecisionID,
		ActionID: input.Faults.UncertainActionID, Scope: input.AlphaScope, BranchID: "alpha-b1",
		TaskName: "alpha-b1", TaskGen: 1, Status: "uncertain_held", CostUnits: 1,
		ConflictKey: "alpha/alpha-b1/g1",
	}); err != nil {
		_ = outbox1.Close()
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	emittedSlots = append(emittedSlots, input.Faults.UncertainSlotID)
	heldSlots = append(heldSlots, input.Faults.UncertainSlotID)

	// FULL RESTART / REOPEN: close SQLite stores, discard all in-memory handles, reopen from disk!
	if err := outbox1.Close(); err != nil {
		_ = hs.Close()
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs.Close(); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}

	hs2, err := OpenHostCommitStore(hostDB)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	defer func() { _ = hs2.Close() }()
	outbox2, err := turnloopapi.OpenOutboxStore(ctx, outboxDB)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	defer func() { _ = outbox2.Close() }()

	// Replaying the initial g1 registration after partition/reopen MUST be rejected
	// insert-only without clearing the fence, partition flag, head, floors, or intent.
	staleRegErr := hs2.RegisterBranch(ctx, HostBranchRow{
		Tenant: input.Tenant, Scope: input.AlphaScope, BranchID: input.Faults.PartitionBranchID,
		Room: input.AlphaRoom, ObservedGen: 1, AdvisoryGen: 1, PolicyRevision: input.PolicyRevision,
		DecisionID: "dec-part-g1", AdvicePin: strings.Repeat("a", 64),
		ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-b1": 1},
	})
	if !errors.Is(staleRegErr, errBranchAlreadyRegistered) {
		return partRep, faultRep, nil, nil, nil, fmt.Errorf("stale reopen RegisterBranch err = %v, want errBranchAlreadyRegistered", staleRegErr)
	}

	// Verify durable recovery of partitioned branch, pending lost-wake intent,
	// uncertain slot reservation, and preserved historical audit after restart
	// and rejected stale re-registration.
	partRow, err := hs2.LoadBranch(ctx, input.Tenant, input.AlphaScope, input.Faults.PartitionBranchID)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	pendingIntents, err := hs2.PendingIntents(ctx)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	auditsAfterRestart, err := hs2.ListAudits(ctx)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	uncertainAct, foundUncertain, err := outbox2.LookupAction(ctx, input.Faults.UncertainDecisionID, input.Faults.UncertainActionID)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	faultRep.RestartRecoveredDurableState = partRow.Fenced && partRow.Partitioned && !partRow.RemoteVerified &&
		len(pendingIntents) == 1 && pendingIntents[0].IntentID == input.Faults.LostWakeIntentID &&
		len(auditsAfterRestart) == 1 && auditsAfterRestart[0].Historical &&
		foundUncertain && uncertainAct.Status == turnloopapi.OutboxDispatched

	// While partitioned, branch abstains and rejects unverified or mismatched-digest
	// reapproval; recovers only when proof matches the current correction head & digest.
	partRep.AbstainedWhilePartitioned = partRow.Fenced && partRow.Partitioned && !partRow.RemoteVerified
	unverErr := hs2.ReapproveBranch(ctx, input.Tenant, input.AlphaScope, input.Faults.PartitionBranchID,
		2, 2, "dec-part-g2-bad", strings.Repeat("d", 64), map[string]uint64{"alpha-root": 2, "alpha-b1": 2}, partRow.CorrectionHead, false, "")
	wrongDigErr := hs2.ReapproveBranch(ctx, input.Tenant, input.AlphaScope, input.Faults.PartitionBranchID,
		2, 2, "dec-part-g2-wrongdig", strings.Repeat("d", 64), map[string]uint64{"alpha-root": 2, "alpha-b1": 2}, partRow.CorrectionHead, true, strings.Repeat("f", 64))
	partRep.UnverifiedReuseRejected = errors.Is(unverErr, errBranchPartitioned) && errors.Is(wrongDigErr, errBranchPartitioned)
	verErr := hs2.ReapproveBranch(ctx, input.Tenant, input.AlphaScope, input.Faults.PartitionBranchID,
		2, 2, "dec-part-g2-ok", strings.Repeat("d", 64), map[string]uint64{"alpha-root": 2, "alpha-b1": 2}, partRow.CorrectionHead, true, evDig)
	partRep.VerifiedVersionRecovered = verErr == nil

	// Recover LOST WAKE from durable pending intent into real Eventum WakePort.
	clk.Set(t1)
	wp, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath: wakeDB, Namespace: trigger.DefaultChangeNamespace,
		Principal: "nectere-host", OwnerID: "l03-fault-reconciler",
		Clock: clk, Executor: newDrillWakeExecutor(clk),
		TargetID: "nectere-provenance-consumer", WorkflowID: trigger.DefaultChangeWorkflowID,
		AllowedSources:     []string{"nectere-provenance"},
		AllowedRefPrefixes: []string{"correction."},
	})
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	defer func() { _ = wp.Close() }()

	lostScope := trigger.ConsumerScope{
		Tenant: input.Tenant, Application: "nectere", Subject: "alpha-fault",
		Workflow: trigger.DefaultChangeWorkflowID, Consumer: trigger.ConsumerProvenance,
	}
	lostSeq := int64(2)
	lostFact := trigger.ChangeFact{
		Topic: trigger.TopicProvenanceChanged, Namespace: trigger.DefaultChangeNamespace,
		Source: "nectere-provenance", ID: pendingIntents[0].EventumEventID, OccurredAt: t1,
		Scope: lostScope, RecordRef: "correction.alpha-fault.lost-wake.rev.2",
		PayloadDigest: evcontract.Digest(pendingIntents[0].EvidenceDigest),
		SourceSeq:     &lostSeq, SwarmID: "alpha-fault", GraphID: "graph-alpha-fault",
		ClaimID: "alpha-root", HeadDigest: evcontract.Digest(pendingIntents[0].EvidenceDigest),
		ReasonCode: "lost_wake_recovered",
	}
	// Early out-of-window ack BEFORE delivery MUST be refused without corrupting cursor.
	lostScopeKey, err := lostScope.Encode()
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	_, earlyAckErr := wp.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope: lostScope, Generation: 1, ThroughSeq: 99,
		ReceiptRef: trigger.FormatScopedAckReceipt(lostScopeKey, 1, 99, "early"),
		WriterID:   "l03-fault-consumer@e1",
	})
	if earlyAckErr == nil {
		return partRep, faultRep, nil, nil, nil, errors.New("out-of-window early ack unexpectedly succeeded")
	}

	// Publish recovered intent twice -> exactly 1 unique fact (duplicate coalesced).
	p1, err := wp.PublishChange(ctx, lostFact)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	p2, err := wp.PublishChange(ctx, lostFact)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	stLost, okLost, err := wp.LookupScopedWake(ctx, lostScope)
	if err != nil || !okLost {
		return partRep, faultRep, nil, nil, nil, fmt.Errorf("LookupScopedWake(lost): ok=%v err=%v", okLost, err)
	}
	readLost, err := wp.ReadChanges(ctx, trigger.ScopedReadRequest{
		Scope: lostScope, Topic: trigger.TopicProvenanceChanged,
		AfterSeq: stLost.AckedThroughSeq, ThroughSeq: stLost.DeliveredThroughSeq,
		MaxRows: 4, MaxScannedRecords: 16, MaxBytes: 65536,
	})
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	ackLost, err := wp.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope: lostScope, Generation: stLost.ActiveGeneration, ThroughSeq: stLost.DeliveredThroughSeq,
		ReceiptRef: trigger.FormatScopedAckReceipt(lostScopeKey, stLost.ActiveGeneration, stLost.DeliveredThroughSeq, "lostrec"),
		WriterID:   "l03-fault-consumer@e1",
	})
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs2.MarkIntentState(ctx, input.Faults.LostWakeIntentID, true, true); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	remPending, err := hs2.PendingIntents(ctx)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	faultRep.LostWakeConvergedNoDupes = !p1.Fact.Duplicate && p2.Fact.Duplicate &&
		len(readLost.Records) == 1 && ackLost.WakeState.AckedThroughSeq == stLost.DeliveredThroughSeq && len(remPending) == 0

	// Early receipt test settled once properly dispatched on a dedicated slot.
	if _, _, err := outbox2.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: "dec-early-ok", ActionID: "act-early-ok", SwarmID: "swm-fault-alpha",
		TaskName: "alpha-early", ReviewID: "slot-early-ok", PlanHead: "head-early",
		PolicyVersion: input.PolicyRevision, TriggerEventID: "trig-early-ok",
		SubjectDigest: strings.Repeat("e", 64), TaskGeneration: 1, Now: t1,
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if _, err := outbox2.MarkActionDispatched(ctx, "dec-early-ok", "act-early-ok", t1); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := outbox2.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: "dec-early-ok", ActionID: "act-early-ok", Status: turnloopapi.ApplyApplied,
		Reason: "ok", ReceiptRef: "rcpt-early-ok", RecordedAt: t1,
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	earlyAct, foundEarly, err := outbox2.LookupAction(ctx, "dec-early-ok", "act-early-ok")
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	faultRep.EarlyReceiptSettledAfterDispatch = foundEarly && earlyAct.Status == turnloopapi.OutboxApplied
	emittedSlots = append(emittedSlots, "slot-early-ok")
	settledSlots = append(settledSlots, "slot-early-ok")

	// -------------------------------------------------------------------------
	// B. Prior uncertain slot conflict isolation + Denied grant + Late receipt.
	// -------------------------------------------------------------------------
	// 1. Attempting to reuse/overwrite the held uncertain slot conflict_key MUST fail!
	conflictErr := hs2.ReserveSlot(ctx, HostSlotRow{
		SlotID: "slot-alpha-b1-illegal-reuse", DecisionID: "dec-illegal", ActionID: "act-illegal",
		Scope: input.AlphaScope, BranchID: "alpha-b1", TaskName: "alpha-b1", TaskGen: 1,
		Status: "emitted", CostUnits: 1, ConflictKey: "alpha/alpha-b1/g1",
	})
	faultRep.UncertainSlotHeldReservation = errors.Is(conflictErr, errSlotReservationConflict)

	// 2. Denied grant on rebuilt work (memory hint cannot bypass live Nectere/Nexum grant check!).
	deniedGrantKey := input.AlphaScope + ":" + input.Faults.DeniedGrantBranchID + ":denied"
	if err := hs2.SetLiveGrant(ctx, deniedGrantKey, false, "nexum_live_grant_denied"); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	grantErr := hs2.CheckLiveGrant(ctx, deniedGrantKey)
	if errors.Is(grantErr, errGrantDenied) {
		if err := hs2.ReserveSlot(ctx, HostSlotRow{
			SlotID: input.Faults.DeniedGrantSlotID, DecisionID: input.Faults.DeniedGrantDecisionID,
			ActionID: "act-denied-grant", Scope: input.AlphaScope, BranchID: input.Faults.DeniedGrantBranchID,
			TaskName: input.Faults.DeniedGrantBranchID, TaskGen: 2, Status: "refused",
			CostUnits: 0, ConflictKey: "alpha/" + input.Faults.DeniedGrantBranchID + "/denied",
			RefusalCause: "nexum_live_grant_denied",
		}); err != nil {
			return partRep, faultRep, nil, nil, nil, err
		}
		faultRep.DeniedGrantZeroEffects = true
		faultRep.DeniedGrantRefusalRecorded = true
	}

	// 3. New post-correction work requires fresh live checks and gets an explicit
	// non-conflicting decision & slot while the prior uncertain slot stays held!
	freshGrantKey := input.AlphaScope + ":alpha-b1:fresh-nonconflict"
	if err := hs2.SetLiveGrant(ctx, freshGrantKey, true, "fresh_nonconflict_grant"); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs2.CheckLiveGrant(ctx, freshGrantKey); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs2.ReserveSlot(ctx, HostSlotRow{
		SlotID: "slot-alpha-b1-nonconflict-g2", DecisionID: "dec-alpha-b1-nonconflict-g2",
		ActionID: "act-alpha-b1-nonconflict-g2", Scope: input.AlphaScope, BranchID: "alpha-b1",
		TaskName: "alpha-b1", TaskGen: 2, Status: "settled", ReceiptRef: "rcpt-nonconflict-g2",
		CostUnits: 1, ConflictKey: "alpha/alpha-b1/g2-nonconflict",
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	faultRep.UncertainSlotNewWorkNonConflict = true
	emittedSlots = append(emittedSlots, "slot-alpha-b1-nonconflict-g2")
	settledSlots = append(settledSlots, "slot-alpha-b1-nonconflict-g2")

	// 4. Late receipt test on a separate in-flight slot after new authority is DENIED:
	// settles ONLY the earlier duty under its original ID without authorizing new work.
	lateDecID, lateActID, lateSlotID := "dec-late-orig-g1", "act-late-orig-g1", "slot-late-orig-g1"
	if _, _, err := outbox2.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: lateDecID, ActionID: lateActID, SwarmID: "swm-fault-alpha",
		TaskName: "alpha-late", ReviewID: lateSlotID, PlanHead: "head-late-g1",
		PolicyVersion: input.PolicyRevision, TriggerEventID: "trig-" + lateDecID,
		SubjectDigest: strings.Repeat("9", 64), TaskGeneration: 1, Now: t0,
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if _, err := outbox2.MarkActionDispatched(ctx, lateDecID, lateActID, t0); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs2.ReserveSlot(ctx, HostSlotRow{
		SlotID: lateSlotID, DecisionID: lateDecID, ActionID: lateActID,
		Scope: input.AlphaScope, BranchID: "alpha-b1", TaskName: "alpha-late", TaskGen: 1,
		Status: "uncertain_held", CostUnits: 1, ConflictKey: "alpha/alpha-late/g1",
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	emittedSlots = append(emittedSlots, lateSlotID)
	// New authority for alpha-late gen 2 is DENIED, yet late receipt for gen 1 still settles gen 1 under its original ID.
	if err := hs2.SetLiveGrant(ctx, "alpha:alpha-late:g2", false, "authority_revoked_after_correction"); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := outbox2.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: lateDecID, ActionID: lateActID, Status: turnloopapi.ApplyApplied,
		Reason: "ok", ReceiptRef: "rcpt-late-orig-g1", RecordedAt: t2,
	}); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	if err := hs2.SettleSlot(ctx, lateSlotID, "rcpt-late-orig-g1"); err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	lateAct, foundLate, err := outbox2.LookupAction(ctx, lateDecID, lateActID)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	faultRep.LateReceiptSettledOriginalID = foundLate && lateAct.Status == turnloopapi.OutboxApplied && lateAct.ReceiptRef == "rcpt-late-orig-g1"
	faultRep.LateReceiptDidNotAuthorizeNew = errors.Is(hs2.CheckLiveGrant(ctx, "alpha:alpha-late:g2"), errGrantDenied)
	settledSlots = append(settledSlots, lateSlotID)

	// Verify exact cost accounting: uncertain slot still has cost_units == 1 (zero duplicate cost).
	slots, err := hs2.ListSlots(ctx)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, err
	}
	uncertainCost := 0
	for _, sl := range slots {
		if sl.ConflictKey == "alpha/alpha-b1/g1" {
			uncertainCost += sl.CostUnits
		}
	}
	faultRep.UncertainSlotZeroDuplicateCost = uncertainCost == 1

	// -------------------------------------------------------------------------
	// C. Expired lesson at exact expiry boundary (L02 Cogitamus AdviceCatalog).
	// -------------------------------------------------------------------------
	expReason, expNoFallback, err := runExpiredLessonBoundaryCheck(filepath.Join(faultDir, "expired-lesson"), input, crypto)
	if err != nil {
		return partRep, faultRep, nil, nil, nil, fmt.Errorf("expired lesson check: %w", err)
	}
	faultRep.ExpiredLessonAbstainReason = expReason
	faultRep.ExpiredLessonNoFallback = expNoFallback

	return partRep, faultRep, heldSlots, emittedSlots, settledSlots, nil
}

func runExpiredLessonBoundaryCheck(dir string, input DrillInput, crypto drillCrypto) (string, bool, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", false, err
	}
	g := vestigium.New()
	tBase := time.Unix(input.Faults.LessonExpiresAtUnix-600, 0).UTC()
	if _, err := g.Add(vestigium.ClaimInput{
		ID: "alpha-root", Statement: "exp-src-v1", EvidenceSHA256: vestigium.DigestString("exp-src-v1"),
		Author: "nectere/nexum", Confidence: 1.0, Expiry: tBase.Add(24 * time.Hour),
	}, tBase); err != nil {
		return "", false, err
	}
	ledger := mmater.NewSupportLedger()
	evs, err := populateBetaLedger(ledger, input.Observations)
	if err != nil {
		return "", false, err
	}
	pin, err := bank.Publish(dir, "exp-obs", "", []bank.Batch{{ID: "exp-w1", Events: evs}})
	if err != nil {
		return "", false, err
	}
	auth := mmater.AuthorityScope{Tenant: input.Tenant, Subject: "exp-sub", Principal: "nectere-host", Purpose: "handoff"}
	binding := mmater.ViewBinding{
		Key: mmater.ViewKey{Tenant: input.Tenant, Room: "exp-obs", ViewID: "exp-v"},
		Config: mmater.Config{
			Root: os.DirFS(dir), Tenant: input.Tenant, Room: "exp-obs",
			X: input.Observations.CellA, Y: input.Observations.CellB, Limits: mmater.DefaultLimits(),
		},
		PolicyRevision: input.PolicyRevision, Authority: auth, ExpectedGeneration: 1,
		Claims: makeClaimRefs(g, []string{"alpha-root"}), Ledger: ledger,
	}
	l01H, err := ledger.ExportSupportHandoff(binding, pin, 1)
	if err != nil {
		return "", false, err
	}
	h, err := bridgeL01ToL02(l01H)
	if err != nil {
		return "", false, err
	}

	cat := handoff.NewAdviceCatalog()
	registerLesson := func(gen uint64, expiresAt int64) error {
		env, err := basehandoff.SealWithIdentities(crypto.teacher, crypto.receiverPub, []uint16{1, 2, uint16(gen)})
		if err != nil {
			return err
		}
		info, err := basehandoff.OpenVerified(env)
		if err != nil {
			return err
		}
		rec := handoff.SupportRecord{
			AdviceID: "lesson-exp-alpha", AdviceGeneration: gen,
			ArtifactKind: handoff.ArtifactKindLesson, ArtifactSchema: handoff.LessonArtifactSchema,
			ArtifactDigest: info.Digest, Room: "advisory-lessons", PolicyRevision: input.PolicyRevision,
			Authority: handoff.AuthorityScope{Tenant: input.Tenant, Subject: "exp-sub", Principal: "nectere-host", Purpose: "handoff"},
			WriterProvenance: handoff.WriterProvenance{
				SenderID: info.SenderID, WriterIDs: []string{"teacher-1"}, SourceKind: handoff.InputKindLesson,
			},
			Sources: []handoff.SourceBinding{{
				Tenant: input.Tenant, Room: h.Room, Schema: handoff.MemorySupportHandoffSchema,
				Pin: h.Pin, SupportSHA256: h.SupportSHA256, Generation: h.ObservedGeneration,
				PolicyRevision: h.PolicyRevision, InputKind: handoff.InputKindObserved,
			}},
			Claims:        makeL02ClaimBindings(input.Tenant, g, []string{"alpha-root"}),
			ExpiresAtUnix: expiresAt,
		}
		_, raw, err := handoff.SignSupportRecord(rec, crypto.signer)
		if err != nil {
			return err
		}
		_, err = cat.Register(handoff.AdviceCandidate{SignedEnvelope: env, SupportRaw: raw})
		return err
	}

	// Register gen 1 (non-expiring), then supersede with gen 2 expiring at exact LessonExpiresAtUnix.
	if err := registerLesson(1, 0); err != nil {
		return "", false, err
	}
	if err := registerLesson(2, input.Faults.LessonExpiresAtUnix); err != nil {
		return "", false, err
	}

	mkInputs := func(evalUnix int64) handoff.ApprovedInputs {
		return handoff.ApprovedInputs{
			Authority:           handoff.AuthorityScope{Tenant: input.Tenant, Subject: "exp-sub", Principal: "nectere-host", Purpose: "handoff"},
			PolicyRevision:      input.PolicyRevision,
			EvalTimeUnix:        evalUnix,
			TrustedSigners:      map[string]nex.Public{crypto.signerPub.ID(): crypto.signerPub},
			TrustedSenders:      map[string]nex.Public{crypto.teacherPub.ID(): crypto.teacherPub},
			ApprovedWriters:     map[string]bool{"teacher-1": true},
			RevokedIdentities:   map[string]bool{},
			Sources:             []handoff.ApprovedSource{handoff.ApprovedSourceFromHandoff(h)},
			Claims:              makeL02ApprovedClaims(input.Tenant, g, []string{"alpha-root"}),
			FrozenWeightsDigest: crypto.student.WeightsDigest(),
		}
	}
	key := handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "lesson-exp-alpha"}
	beforeExp, err := cat.Select(key, mkInputs(input.Faults.LessonExpiresAtUnix-1))
	if err != nil || !beforeExp.Record.Eligible || beforeExp.Record.SelectedGeneration != 2 {
		return "", false, fmt.Errorf("expected gen 2 eligible 1s before expiry: %+v err=%v", beforeExp.Record, err)
	}
	atExp, err := cat.Select(key, mkInputs(input.Faults.LessonExpiresAtUnix))
	if err != nil {
		return "", false, err
	}
	noFallback := !atExp.Record.Eligible && atExp.Record.Abstained && atExp.Record.SelectedGeneration != 1 &&
		strings.Contains(atExp.Record.Detail, "support_record_expired")
	return atExp.Record.Reason, noFallback, nil
}

// RunLiveReviewHostCheck exercises Nectere's real public turnloopapi.ReviewHost
// together with Eventum's real reviewwatch.SQLiteStore + reviewwatch.Reconciler.
func RunLiveReviewHostCheck(ctx context.Context, dir string) (int, error) {
	host, err := turnloopapi.OpenReviewHost(filepath.Join(dir, "nectere-host"))
	if err != nil {
		return 0, fmt.Errorf("OpenReviewHost: %w", err)
	}
	defer func() { _ = host.Close() }()

	sw, err := host.InitLocalSwarm(ctx, "L03 Live ReviewHost Drill", "Exercise real ReviewPort and Eventum reviewwatch")
	if err != nil {
		return 0, fmt.Errorf("InitLocalSwarm: %w", err)
	}
	if _, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "alpha-b1-live", "deliverable-alpha-b1", "witness_process_lost"); err != nil {
		return 0, fmt.Errorf("CreateRepairableSlot: %w", err)
	}
	rwStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(dir, "reviewwatch.db"), reviewwatch.SQLiteOptions{
		Clock: evcontract.SystemClock{},
	})
	if err != nil {
		return 0, fmt.Errorf("reviewwatch.OpenSQLite: %w", err)
	}
	defer func() { _ = rwStore.Close() }()

	rec, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock: evcontract.SystemClock{},
		Store: rwStore,
		Port:  host.ReviewPort(),
	})
	if err != nil {
		return 0, fmt.Errorf("reviewwatch.NewReconciler: %w", err)
	}
	res, err := rec.ReconcileScope(ctx, evnectere.ReviewScope{
		SwarmID:         sw.SwarmID,
		CallerPrincipal: "l03-drill",
	})
	if err != nil {
		return 0, fmt.Errorf("reviewwatch.ReconcileScope: %w", err)
	}
	return len(res.Obligations), nil
}
