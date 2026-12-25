package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestExperimentFeed_DurableEveryJobAndNoRawUserContent(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	// 1. Ordinary, failed, cancelled, timed-out, and multi-experiment jobs all persist.
	inputs := []ExperimentCompletionEvent{
		{
			JobID:             "swm-1:ordinary-job",
			SwarmID:           "swm-1",
			TaskName:          "ordinary-job",
			SourceKind:        CompletionSourceProduct,
			TerminalStatus:    "accepted",
			TerminalGen:       1,
			Accepted:          true,
			FirstPassAccepted: true,
			CostUSD:           0.12,
			CostValid:         true,
			WTUConsumedEst:    4.5,
			WTUValid:          true,
			DurationMs:        1200,
			TelemetryComplete: true,
		},
		{
			JobID:             "swm-1:failed-job",
			SwarmID:           "swm-1",
			TaskName:          "failed-job",
			SourceKind:        CompletionSourceProduct,
			TerminalStatus:    "failed",
			TerminalGen:       2,
			ErrorCount:        1,
			ReworkCount:       1,
			CostUSD:           0.25,
			CostValid:         true,
			WTUValid:          false,
			TelemetryComplete: true,
		},
		{
			JobID:             "swm-1:cancelled-job",
			SwarmID:           "swm-1",
			TaskName:          "cancelled-job",
			SourceKind:        CompletionSourceCoding,
			TerminalStatus:    "cancelled",
			TerminalGen:       1,
			DurationMs:        450,
			TelemetryComplete: true,
		},
		{
			JobID:             "swm-1:timeout-job",
			SwarmID:           "swm-1",
			TaskName:          "timeout-job",
			SourceKind:        CompletionSourceEval,
			TerminalStatus:    "timed_out",
			TerminalGen:       1,
			ErrorCount:        1,
			DurationMs:        30000,
			TelemetryComplete: true,
		},
		{
			JobID:               "swm-1:multi-exp-job",
			SwarmID:             "swm-1",
			TaskName:            "multi-exp-job",
			SourceKind:          CompletionSourceProduct,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-a",
			PrimaryFlagKey:      "ada.voice.cadence",
			PrimaryArm:          ArmTreatment,
			ExperimentIDs:       []string{"exp-b", "exp-a"},
			ArmVector:           map[string]string{"exp-a": ArmTreatment, "exp-b": ArmControl},
			ExposurePct:         25,
			Accepted:            true,
			FirstPassAccepted:   true,
			CostUSD:             0.08,
			CostValid:           true,
			WTUConsumedEst:      2.0,
			WTUValid:            true,
			TelemetryComplete:   true,
		},
	}

	rawUserSecret := "TOP_SECRET_USER_AUDIO_TRANSCRIPT_DO_NOT_LOG"
	inputs[0].TraceDigest = rawUserSecret // must be hashed/redacted into sha256:<hex>, never raw

	var prevSeq int64
	savedIDs := make([]string, 0, len(inputs))
	for _, ev := range inputs {
		saved, err := st.RecordExperimentCompletion(ctx, ev)
		if err != nil {
			t.Fatalf("RecordExperimentCompletion(%s): %v", ev.JobID, err)
		}
		if saved.Seq <= prevSeq {
			t.Fatalf("non-monotonic seq: got %d after %d", saved.Seq, prevSeq)
		}
		prevSeq = saved.Seq
		if saved.EventID == "" || !saved.PlanningEvent {
			t.Fatalf("unexpected event metadata: %+v", saved)
		}
		savedIDs = append(savedIDs, saved.EventID)
	}

	// Idempotent duplicate write returns exact same seq and does not append a duplicate row.
	dup, err := st.RecordExperimentCompletion(ctx, inputs[4])
	if err != nil {
		t.Fatalf("duplicate RecordExperimentCompletion: %v", err)
	}
	if dup.EventID != savedIDs[4] {
		t.Fatalf("event ID changed on duplicate: %q vs %q", dup.EventID, savedIDs[4])
	}

	page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{SinceSeq: 0, Limit: 50})
	if err != nil {
		t.Fatalf("ListExperimentCompletions: %v", err)
	}
	if len(page.Events) != 5 {
		t.Fatalf("got %d completion events, want 5", len(page.Events))
	}
	if page.LatestSeq != prevSeq || page.NextSeq != prevSeq {
		t.Fatalf("unexpected seq bounds: next=%d latest=%d want=%d", page.NextSeq, page.LatestSeq, prevSeq)
	}

	// Zero raw user content in serialized feed.
	rawBytes, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawBytes), rawUserSecret) {
		t.Fatalf("raw user content leaked into completion feed JSON: %s", string(rawBytes))
	}
	if !strings.HasPrefix(page.Events[0].TraceDigest, "sha256:") {
		t.Fatalf("expected hashed trace digest, got %q", page.Events[0].TraceDigest)
	}

	// Multi-experiment job emitted exactly ONE planning event containing both experiment IDs.
	multi := page.Events[4]
	if len(multi.ExperimentIDs) != 2 || multi.ExperimentIDs[0] != "exp-a" || multi.ExperimentIDs[1] != "exp-b" {
		t.Fatalf("multi-exp IDs mismatch: %+v", multi.ExperimentIDs)
	}
	if !multi.HasExposure || multi.ExposurePct != 25 || multi.Cohort != ArmTreatment {
		t.Fatalf("multi-exp exposure/cohort mismatch: %+v", multi)
	}

	// Source kind isolation: product queries never include coding/eval/doc.
	prodPage, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{SourceKind: CompletionSourceProduct})
	if err != nil {
		t.Fatalf("ListExperimentCompletions product: %v", err)
	}
	if len(prodPage.Events) != 3 {
		t.Fatalf("product events got %d, want 3", len(prodPage.Events))
	}
	for _, ev := range prodPage.Events {
		if ev.SourceKind != CompletionSourceProduct {
			t.Fatalf("product isolation leaked source_kind=%q", ev.SourceKind)
		}
	}

	// Replay cursor progression from last committed sequence.
	committed, err := st.CommitExperimentFeedCursor(ctx, "tatrix", prodPage.Events[0].Seq)
	if err != nil || committed != prodPage.Events[0].Seq {
		t.Fatalf("CommitExperimentFeedCursor: committed=%d err=%v", committed, err)
	}
	// Monotonic cursor never regresses on smaller seq.
	committed2, err := st.CommitExperimentFeedCursor(ctx, "tatrix", 0)
	if err != nil || committed2 != committed {
		t.Fatalf("cursor regressed: %d -> %d (err=%v)", committed, committed2, err)
	}
	resumed, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{
		CursorName: "tatrix",
		UseCursor:  true,
		SourceKind: CompletionSourceProduct,
	})
	if err != nil {
		t.Fatalf("resumed ListExperimentCompletions: %v", err)
	}
	if len(resumed.Events) != 2 || resumed.Events[0].Seq <= committed {
		t.Fatalf("unexpected resumed page from cursor=%d: %+v", committed, resumed)
	}
}

func TestExperimentFeed_PartialWriteRetainsGapAndRetriesCleanly(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	// Empty TrialID / invalid trial missing ExperimentID forces PublishExperimentCompletionAtomic failure.
	badEv := ExperimentCompletionEvent{
		JobID:               "swm-gap:t-1",
		SwarmID:             "swm-gap",
		TaskName:            "t-1",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-gap",
		Accepted:            true,
		TelemetryComplete:   true,
	}
	// Missing Arm triggers ErrInvalidExperiment during trial write inside atomic publish.
	_, err := st.PublishExperimentCompletionAtomic(ctx, badEv, []ExperimentTrial{{
		TrialID:      "exp-gap:swm-gap:t-1",
		ExperimentID: "exp-gap",
		SwarmID:      "swm-gap",
		TaskName:     "t-1",
		Arm:          "", // invalid
	}})
	if !errors.Is(err, ErrInvalidExperiment) {
		t.Fatalf("expected ErrInvalidExperiment on bad trial, got %v", err)
	}

	// Publish must NOT leak partial completion event while write failed, and gap must be retained.
	page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 0 {
		t.Fatalf("completion event published despite failed trial write: %+v", page.Events)
	}
	hasGap, gapCount, err := st.HasOpenTelemetryGaps(ctx, "exp-gap")
	if err != nil || !hasGap || gapCount != 1 {
		t.Fatalf("expected 1 open telemetry gap, got has=%v count=%d err=%v", hasGap, gapCount, err)
	}

	// Record a recoverable SQL-failed gap with complete payload (e.g., transient DB write error)
	// and verify RetryOpenExperimentGaps persists trial + completion cleanly and resolves gap.
	if err := st.ResolveExperimentGap(ctx, "gap:swm-gap:t-1:g1:exp-gap", time.Now()); err != nil {
		t.Fatal(err)
	}
	trValid := ExperimentTrial{
		TrialID:      "exp-gap2:swm-gap:t-2",
		ExperimentID: "exp-gap2",
		Arm:          ArmTreatment,
		SwarmID:      "swm-gap",
		TaskName:     "t-2",
		Accepted:     true,
		Gen1Accepted: true,
		CostUSD:      0.05,
		CostValid:    true,
	}
	evValid := ExperimentCompletionEvent{
		JobID:               "swm-gap:t-2",
		SwarmID:             "swm-gap",
		TaskName:            "t-2",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-gap2",
		PrimaryArm:          ArmTreatment,
		Accepted:            true,
		FirstPassAccepted:   true,
		CostUSD:             0.05,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   true,
	}
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID:        "gap:swm-gap:t-2:g1:exp-gap2",
		JobID:        evValid.JobID,
		SwarmID:      evValid.SwarmID,
		TaskName:     evValid.TaskName,
		ExperimentID: "exp-gap2",
		Stage:        GapStageTrialWrite,
		TerminalGen:  1,
		LastError:    "simulated sqlite busy",
		PayloadJSON:  marshalGapRetryPayload(&trValid, &evValid),
	}); err != nil {
		t.Fatal(err)
	}

	resolved, rem, err := st.RetryOpenExperimentGaps(ctx, 10)
	if err != nil || resolved != 1 || rem != 0 {
		t.Fatalf("RetryOpenExperimentGaps = (%d, %d, %v), want (1, 0, nil)", resolved, rem, err)
	}
	hasGap2, _, err := st.HasOpenTelemetryGaps(ctx, "exp-gap2")
	if err != nil || hasGap2 {
		t.Fatalf("expected resolved gap for exp-gap2, got has=%v err=%v", hasGap2, err)
	}
	trials, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{ExperimentID: "exp-gap2"})
	if err != nil || len(trials) != 1 {
		t.Fatalf("expected retried trial persisted, got %+v err=%v", trials, err)
	}
	afterRetry, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-gap2"})
	if err != nil || len(afterRetry.Events) != 1 {
		t.Fatalf("expected retried completion persisted, got %+v err=%v", afterRetry.Events, err)
	}

	// Multi-trial gap invariant: if 2 trials for the same (job_id, terminal_gen) failed,
	// resolving the first gap MUST NOT publish the completion event while the second gap is still open.
	evMulti := ExperimentCompletionEvent{
		JobID:               "swm-gap:t-multi",
		SwarmID:             "swm-gap",
		TaskName:            "t-multi",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-m1",
		ExperimentIDs:       []string{"exp-m1", "exp-m2"},
		ArmVector:           map[string]string{"exp-m1": ArmTreatment, "exp-m2": ArmControl},
		Accepted:            true,
		FirstPassAccepted:   true,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   false, // incomplete until both trials commit
	}
	trM1 := ExperimentTrial{
		TrialID: "exp-m1:swm-gap:t-multi", ExperimentID: "exp-m1", Arm: ArmTreatment,
		SwarmID: "swm-gap", TaskName: "t-multi", Accepted: true, Gen1Accepted: true, CostValid: true,
	}
	trM2Bad := ExperimentTrial{
		TrialID: "exp-m2:swm-gap:t-multi", ExperimentID: "exp-m2", Arm: "", // fails first retry
		SwarmID: "swm-gap", TaskName: "t-multi", Accepted: true, Gen1Accepted: true, CostValid: true,
	}
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID: "gap:swm-gap:t-multi:g1:exp-m1", JobID: evMulti.JobID, SwarmID: evMulti.SwarmID,
		TaskName: evMulti.TaskName, ExperimentID: "exp-m1", Stage: GapStageTrialWrite, TerminalGen: 1,
		LastError: "busy-1", PayloadJSON: EncodeGapRetryPayload(&trM1, &evMulti),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID: "gap:swm-gap:t-multi:g1:exp-m2", JobID: evMulti.JobID, SwarmID: evMulti.SwarmID,
		TaskName: evMulti.TaskName, ExperimentID: "exp-m2", Stage: GapStageTrialWrite, TerminalGen: 1,
		LastError: "busy-2", PayloadJSON: EncodeGapRetryPayload(&trM2Bad, &evMulti),
	}); err != nil {
		t.Fatal(err)
	}
	res1, rem1, err := st.RetryOpenExperimentGaps(ctx, 10)
	if err != nil || res1 != 1 || rem1 != 1 {
		t.Fatalf("partial retry = (%d, %d, %v), want (1, 1, nil)", res1, rem1, err)
	}
	midPage, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-m1"})
	if err != nil || len(midPage.Events) != 0 {
		t.Fatalf("completion published while sibling gap still open: %+v err=%v", midPage.Events, err)
	}
	// Fix second trial payload and retry: now completion publishes cleanly with TelemetryComplete=true.
	trM2Good := trM2Bad
	trM2Good.Arm = ArmControl
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID: "gap:swm-gap:t-multi:g1:exp-m2", JobID: evMulti.JobID, SwarmID: evMulti.SwarmID,
		TaskName: evMulti.TaskName, ExperimentID: "exp-m2", Stage: GapStageTrialWrite, TerminalGen: 1,
		LastError: "recovered", PayloadJSON: EncodeGapRetryPayload(&trM2Good, &evMulti),
	}); err != nil {
		t.Fatal(err)
	}
	res2, rem2, err := st.RetryOpenExperimentGaps(ctx, 10)
	if err != nil || res2 != 1 || rem2 != 0 {
		t.Fatalf("final retry = (%d, %d, %v), want (1, 0, nil)", res2, rem2, err)
	}
	finalPage, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-m1"})
	if err != nil || len(finalPage.Events) != 1 || !finalPage.Events[0].TelemetryComplete {
		t.Fatalf("expected single complete event after all gaps resolved: %+v err=%v", finalPage.Events, err)
	}
}

func TestExperimentFeed_TatrixPolicyAndGlobalApprovalDefault(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	// Unrelated Nectere experiment keeps global require_approval_for_graduate=true.
	unrelated, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID:           "exp-unrelated",
		FlagKey:      "flag.unrelated",
		TreatmentPct: 25,
		State:        ExperimentStateRunning,
	})
	if err != nil {
		t.Fatal(err)
	}
	if unrelated.Config.RequireApprovalForGraduate == nil || !*unrelated.Config.RequireApprovalForGraduate {
		t.Fatalf("unrelated default RequireApprovalForGraduate = %v, want true", unrelated.Config.RequireApprovalForGraduate)
	}

	// managed_by=tatrix without creator/policy_rev must fail validation.
	if _, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-tatrix-bad", FlagKey: "ada.bad", TreatmentPct: 10, State: ExperimentStateRunning,
	}, ExperimentManagementPolicy{ManagedBy: ExperimentManagedByTatrix}); !errors.Is(err, ErrInvalidExperiment) {
		t.Fatalf("expected ErrInvalidExperiment missing audit fields, got %v", err)
	}

	// Valid Tatrix-managed experiment automatically gets require_approval_for_graduate=false + registration receipt.
	managed, pol, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:           "exp-tatrix-1",
		FlagKey:      "ada.vad.silence_ms",
		TreatmentPct: 10,
		State:        ExperimentStateRunning,
	}, ExperimentManagementPolicy{
		ManagedBy:      ExperimentManagedByTatrix,
		Creator:        "tatrix-supervisor",
		PolicyRev:      "rev-20261224",
		MaxTrials:      200,
		MaxCostUSD:     15.0,
		MaxDurationSec: 86400,
	})
	if err != nil {
		t.Fatalf("UpsertManagedExperiment: %v", err)
	}
	if managed.Config.RequireApprovalForGraduate == nil || *managed.Config.RequireApprovalForGraduate {
		t.Fatalf("Tatrix managed experiment should default require_approval_for_graduate=false, got %v", managed.Config.RequireApprovalForGraduate)
	}
	if pol.ManagedBy != ExperimentManagedByTatrix || pol.Creator != "tatrix-supervisor" || pol.PolicyRev != "rev-20261224" || !pol.AutoGraduateEnabled {
		t.Fatalf("unexpected Tatrix policy: %+v", pol)
	}
	if _, ok := pol.RolloutStages[ExperimentStageRegistration]; !ok {
		t.Fatalf("expected registration stage confirmed: %+v", pol.RolloutStages)
	}

	// Confirm subsequent stages separately (traffic_ramp, bake_graduation, code_fold, flag_cleanup).
	for _, stg := range []string{ExperimentStageTrafficRamp, ExperimentStageBakeGraduation, ExperimentStageCodeFold, ExperimentStageFlagCleanup} {
		updated, err := st.RecordExperimentRolloutStage(ctx, managed.ID, ExperimentRolloutReceipt{
			Stage:        stg,
			Status:       "confirmed",
			Actor:        "tatrix-supervisor",
			TreatmentPct: 100,
		})
		if err != nil {
			t.Fatalf("RecordExperimentRolloutStage(%s): %v", stg, err)
		}
		if _, ok := updated.RolloutStages[stg]; !ok {
			t.Fatalf("missing stage %q receipt", stg)
		}
	}

	// Re-upserting managed experiment (e.g. stage update omitting managed_by) must preserve
	// prior rollout stage receipts, audit fields, and require_approval_for_graduate=false.
	reSaved, rePol, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:           managed.ID,
		FlagKey:      managed.FlagKey,
		TreatmentPct: 100,
		State:        ExperimentStateGraduated,
	}, ExperimentManagementPolicy{
		RolloutStage: ExperimentStageFlagCleanup,
	})
	if err != nil {
		t.Fatalf("UpsertManagedExperiment update: %v", err)
	}
	if reSaved.Config.RequireApprovalForGraduate == nil || *reSaved.Config.RequireApprovalForGraduate {
		t.Fatalf("update lost require_approval_for_graduate=false: %v", reSaved.Config.RequireApprovalForGraduate)
	}
	if rePol.ManagedBy != ExperimentManagedByTatrix || rePol.Creator != "tatrix-supervisor" || rePol.PolicyRev != "rev-20261224" {
		t.Fatalf("update lost audit metadata: %+v", rePol)
	}
	for _, stg := range []string{ExperimentStageRegistration, ExperimentStageTrafficRamp, ExperimentStageBakeGraduation, ExperimentStageCodeFold, ExperimentStageFlagCleanup} {
		if _, ok := rePol.RolloutStages[stg]; !ok {
			t.Fatalf("update wiped rollout stage %q: %+v", stg, rePol.RolloutStages)
		}
	}
}

func TestExperimentFeed_SecondaryExperimentFilterAndAtomicIdempotency(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	// Seed unrelated events before and between target events, plus a secondary-experiment event.
	for i := 0; i < 4; i++ {
		if _, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
			JobID:               "swm-other:" + string(rune('a'+i)),
			SwarmID:             "swm-other",
			TaskName:            "other-" + string(rune('a'+i)),
			SourceKind:          CompletionSourceProduct,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-noise",
			Accepted:            true,
			CostValid:           true,
			WTUValid:            true,
			TelemetryComplete:   true,
		}); err != nil {
			t.Fatal(err)
		}
	}

	ev1 := ExperimentCompletionEvent{
		JobID:               "swm-sec:job-1",
		SwarmID:             "swm-sec",
		TaskName:            "job-1",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-primary-only",
		ExperimentIDs:       []string{"exp-primary-only", "exp-secondary-target"},
		ArmVector:           map[string]string{"exp-primary-only": ArmControl, "exp-secondary-target": ArmTreatment},
		Accepted:            true,
		FirstPassAccepted:   true,
		CostUSD:             0.04,
		CostValid:           true,
		WTUConsumedEst:      1.2,
		WTUValid:            true,
		TelemetryComplete:   true,
	}
	trials1 := []ExperimentTrial{
		{
			TrialID: "exp-primary-only:swm-sec:job-1", ExperimentID: "exp-primary-only", Arm: ArmControl,
			SwarmID: "swm-sec", TaskName: "job-1", Accepted: true, Gen1Accepted: true, CostUSD: 0.04, CostValid: true,
		},
		{
			TrialID: "exp-secondary-target:swm-sec:job-1", ExperimentID: "exp-secondary-target", Arm: ArmTreatment,
			SwarmID: "swm-sec", TaskName: "job-1", Accepted: true, Gen1Accepted: true, CostUSD: 0.04, CostValid: true,
		},
	}
	saved1, err := st.PublishExperimentCompletionAtomic(ctx, ev1, trials1)
	if err != nil {
		t.Fatalf("PublishExperimentCompletionAtomic #1: %v", err)
	}
	// Idempotent replay of the exact same atomic publish leaves identical seq, 1 event, and 1 trial per experiment.
	saved2, err := st.PublishExperimentCompletionAtomic(ctx, ev1, trials1)
	if err != nil {
		t.Fatalf("PublishExperimentCompletionAtomic #2: %v", err)
	}
	if saved2.Seq != saved1.Seq || saved2.EventID != saved1.EventID {
		t.Fatalf("atomic publish not idempotent: (%d,%s) vs (%d,%s)", saved1.Seq, saved1.EventID, saved2.Seq, saved2.EventID)
	}

	// Second matching event as primary experiment for pagination test.
	if _, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
		JobID:               "swm-sec:job-2",
		SwarmID:             "swm-sec",
		TaskName:            "job-2",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-secondary-target",
		Accepted:            true,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   true,
	}); err != nil {
		t.Fatal(err)
	}

	// Paginate with Limit: 1 by secondary ExperimentID (SQL pre-filter + exact Go match).
	p1, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{
		ExperimentID: "exp-secondary-target",
		Limit:        1,
	})
	if err != nil || len(p1.Events) != 1 || p1.Events[0].JobID != "swm-sec:job-1" {
		t.Fatalf("page 1 mismatch: %+v err=%v", p1, err)
	}
	p2, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{
		ExperimentID: "exp-secondary-target",
		SinceSeq:     p1.NextSeq,
		Limit:        1,
	})
	if err != nil || len(p2.Events) != 1 || p2.Events[0].JobID != "swm-sec:job-2" {
		t.Fatalf("page 2 mismatch: %+v err=%v", p2, err)
	}
	p3, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{
		ExperimentID: "exp-secondary-target",
		SinceSeq:     p2.NextSeq,
		Limit:        1,
	})
	if err != nil || len(p3.Events) != 0 {
		t.Fatalf("page 3 should be empty: %+v err=%v", p3, err)
	}
	// Exact-match safeguard: prefix-substring experiment ID must NOT match "exp-secondary-target".
	prefixPage, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{
		ExperimentID: "exp-secondary",
		Limit:        10,
	})
	if err != nil || len(prefixPage.Events) != 0 {
		t.Fatalf("substring experiment_id leaked events: %+v err=%v", prefixPage, err)
	}
}

func TestExperimentFeed_TerminalIntentIdempotencyAndAtomicPublishAck(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID:           "exp-intent",
		FlagKey:      "ada.intent",
		Layer:        "intent",
		LayerMode:    LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.EvalAllExperiments(ctx, "swm-i:job-1"); err != nil {
		t.Fatal(err)
	}

	// Recording a terminal intent with empty ExperimentIDs automatically resolves sticky assignments.
	intentKey := TerminalIntentKey("swm-i:job-1", 1)
	if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
		IntentKey:   intentKey,
		JobID:       "swm-i:job-1",
		SwarmID:     "swm-i",
		TaskName:    "job-1",
		TerminalGen: 1,
		Outcome:     "accept",
		PayloadJSON: `{"unit_key":"swm-i:job-1"}`,
	}); err != nil {
		t.Fatalf("RecordTerminalIntent: %v", err)
	}
	pending, err := st.HasPendingDurableWork(ctx)
	if err != nil || !pending {
		t.Fatalf("HasPendingDurableWork = (%v, %v), want (true, nil)", pending, err)
	}
	intents, err := st.ListPendingTerminalIntents(ctx, 10)
	if err != nil || len(intents) != 1 || len(intents[0].ExperimentIDs) != 1 || intents[0].ExperimentIDs[0] != "exp-intent" {
		t.Fatalf("ListPendingTerminalIntents = %+v err=%v", intents, err)
	}
	// Unacknowledged intent blocks premature evaluation for exact experiment ID only.
	hasGap, cnt, err := st.HasOpenTelemetryGaps(ctx, "exp-intent")
	if err != nil || !hasGap || cnt != 1 {
		t.Fatalf("HasOpenTelemetryGaps(exp-intent) = (%v,%d,%v), want (true,1,nil)", hasGap, cnt, err)
	}
	hasPrefix, _, err := st.HasOpenTelemetryGaps(ctx, "exp-in")
	if err != nil || hasPrefix {
		t.Fatalf("substring experiment ID falsely blocked: has=%v err=%v", hasPrefix, err)
	}

	// Open trial gap for the same (job_id, terminal_gen) must not double-count against the intent.
	gapID := "gap:swm-i:job-1:g1:exp-intent"
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID:        gapID,
		JobID:        "swm-i:job-1",
		SwarmID:      "swm-i",
		TaskName:     "job-1",
		ExperimentID: "exp-intent",
		Stage:        GapStageTrialWrite,
		TerminalGen:  1,
		LastError:    "sqlite busy",
	}); err != nil {
		t.Fatal(err)
	}
	hasGap, cnt, err = st.HasOpenTelemetryGaps(ctx, "exp-intent")
	if err != nil || !hasGap || cnt != 1 {
		t.Fatalf("expected deduplicated count=1 across gap+intent, got (%v,%d,%v)", hasGap, cnt, err)
	}

	// Failed PublishCompletionAndAckAtomic rolls back cleanly without resolving gaps or acking intent.
	if _, err := st.PublishCompletionAndAckAtomic(ctx, ExperimentCompletionEvent{
		JobID: "", // invalid
	}, []string{gapID}, intentKey, time.Now().UTC()); !errors.Is(err, ErrInvalidExperiment) {
		t.Fatalf("expected ErrInvalidExperiment, got %v", err)
	}
	openGaps, err := st.ListOpenExperimentGaps(ctx, "exp-intent", 10)
	if err != nil || len(openGaps) != 1 {
		t.Fatalf("failed publish prematurely resolved gap: %+v err=%v", openGaps, err)
	}
	stillPending, err := st.ListPendingTerminalIntents(ctx, 10)
	if err != nil || len(stillPending) != 1 {
		t.Fatalf("failed publish prematurely acked intent: %+v err=%v", stillPending, err)
	}

	// Successful PublishCompletionAndAckAtomic MUST first reject while the trial_write gap is unrepaired.
	ev := ExperimentCompletionEvent{
		JobID:               "swm-i:job-1",
		SwarmID:             "swm-i",
		TaskName:            "job-1",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-intent",
		ExperimentIDs:       []string{"exp-intent"},
		ArmVector:           map[string]string{"exp-intent": ArmTreatment},
		Accepted:            true,
		FirstPassAccepted:   true,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   true,
	}
	if _, err := st.PublishCompletionAndAckAtomic(ctx, ev, []string{gapID}, intentKey, time.Now().UTC()); !errors.Is(err, ErrUnrepairedTrialGap) {
		t.Fatalf("expected ErrUnrepairedTrialGap before trial repair, got %v", err)
	}
	if openGaps, err = st.ListOpenExperimentGaps(ctx, "exp-intent", 10); err != nil || len(openGaps) != 1 {
		t.Fatalf("rejected publish resolved unrepaired trial gap: %+v err=%v", openGaps, err)
	}

	// Repair the missing trial; now PublishCompletionAndAckAtomic commits completion, resolves gaps, and acks intent in one tx.
	if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
		TrialID:      "exp-intent:swm-i:job-1",
		UnitKey:      "swm-i:job-1",
		ExperimentID: "exp-intent",
		Arm:          ArmTreatment,
		SwarmID:      "swm-i",
		TaskName:     "job-1",
		Accepted:     true,
		Gen1Accepted: true,
		CostValid:    true,
	}); err != nil {
		t.Fatalf("RecordExperimentTrial repair: %v", err)
	}
	saved1, err := st.PublishCompletionAndAckAtomic(ctx, ev, []string{gapID}, intentKey, time.Now().UTC())
	if err != nil {
		t.Fatalf("PublishCompletionAndAckAtomic: %v", err)
	}
	if hasGap, cnt, err = st.HasOpenTelemetryGaps(ctx, "exp-intent"); err != nil || hasGap || cnt != 0 {
		t.Fatalf("expected 0 open gaps after atomic ack, got (%v,%d,%v)", hasGap, cnt, err)
	}
	if pending, err = st.HasPendingDurableWork(ctx); err != nil || pending {
		t.Fatalf("HasPendingDurableWork after ack = (%v, %v), want (false, nil)", pending, err)
	}

	// Duplicate RecordTerminalIntent after publication must NOT resurrect an acknowledged intent.
	if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
		IntentKey:   intentKey,
		JobID:       "swm-i:job-1",
		SwarmID:     "swm-i",
		TaskName:    "job-1",
		TerminalGen: 1,
		Outcome:     "incomplete",
		PayloadJSON: `{"unit_key":"swm-i:job-1","outcome":"incomplete"}`,
	}); err != nil {
		t.Fatalf("duplicate RecordTerminalIntent: %v", err)
	}
	if afterDup, err := st.ListPendingTerminalIntents(ctx, 10); err != nil || len(afterDup) != 0 {
		t.Fatalf("duplicate intent resurrected acknowledged job: %+v err=%v", afterDup, err)
	}
	saved2, err := st.PublishCompletionAndAckAtomic(ctx, ev, []string{gapID}, intentKey, time.Now().UTC())
	if err != nil || saved2.Seq != saved1.Seq || saved2.EventID != saved1.EventID {
		t.Fatalf("atomic publish replay not idempotent: (%+v) vs (%+v) err=%v", saved1, saved2, err)
	}
}

func TestExperimentFeed_ExpiredContextGapWritePreserved(t *testing.T) {
	st := openTestExperimentStore(t)
	liveCtx := context.Background()

	// Ensure schema is initialized before cancelling caller context.
	if _, err := st.HasPendingDurableWork(liveCtx); err != nil {
		t.Fatal(err)
	}

	expiredCtx, cancel := context.WithCancel(liveCtx)
	cancel()

	ev := ExperimentCompletionEvent{
		JobID:               "swm-exp:t-expired",
		SwarmID:             "swm-exp",
		TaskName:            "t-expired",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-expired",
		ExperimentIDs:       []string{"exp-expired"},
		Accepted:            true,
		TelemetryComplete:   true,
	}
	tr := ExperimentTrial{
		TrialID:      "exp-expired:swm-exp:t-expired",
		ExperimentID: "exp-expired",
		Arm:          ArmTreatment,
		SwarmID:      "swm-exp",
		TaskName:     "t-expired",
		Accepted:     true,
	}
	_, err := st.PublishExperimentCompletionAtomic(expiredCtx, ev, []ExperimentTrial{tr})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from expired ctx, got %v", err)
	}
	// Despite expired caller context, gap write MUST have succeeded using a fresh context.
	hasGap, cnt, gErr := st.HasOpenTelemetryGaps(liveCtx, "exp-expired")
	if gErr != nil || !hasGap || cnt != 1 {
		t.Fatalf("expected durable gap persisted on fresh context, got (%v,%d,%v)", hasGap, cnt, gErr)
	}
	gaps, lErr := st.ListOpenExperimentGaps(liveCtx, "exp-expired", 10)
	if lErr != nil || len(gaps) != 1 || gaps[0].Stage != GapStageTrialWrite {
		t.Fatalf("unexpected open gaps after expired ctx: %+v err=%v", gaps, lErr)
	}
}

func TestExperimentFeed_KeysetPaginationAndAtomicUnrepairedGapRejection(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()

	// 1. Keyset pagination across 257 pending intents with timestamp ties must visit every intent cleanly.
	baseNs := time.Now().UTC().UnixNano()
	for i := 0; i < 257; i++ {
		jobID := fmt.Sprintf("swm-ks:job-%03d", i)
		createdNs := baseNs + int64(i/4) // deliberate timestamp ties across 4-job groups
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey:   TerminalIntentKey(jobID, 1),
			JobID:       jobID,
			SwarmID:     "swm-ks",
			TaskName:    fmt.Sprintf("job-%03d", i),
			TerminalGen: 1,
			Outcome:     "accept",
			PayloadJSON: fmt.Sprintf(`{"unit_key":%q}`, jobID),
			CreatedAtNs: createdNs,
			UpdatedAtNs: createdNs,
		}); err != nil {
			t.Fatalf("RecordTerminalIntent %d: %v", i, err)
		}
	}
	seenIntents := make(map[string]struct{}, 257)
	var afterCreated int64 = -1
	var afterKey string
	pages := 0
	for {
		batch, err := st.ListPendingTerminalIntentsPage(ctx, afterCreated, afterKey, 64)
		if err != nil {
			t.Fatalf("ListPendingTerminalIntentsPage: %v", err)
		}
		if len(batch) == 0 {
			break
		}
		pages++
		for _, it := range batch {
			if _, dup := seenIntents[it.IntentKey]; dup {
				t.Fatalf("duplicate intent %s across keyset pages", it.IntentKey)
			}
			seenIntents[it.IntentKey] = struct{}{}
			afterCreated = it.CreatedAtNs
			afterKey = it.IntentKey
		}
	}
	if len(seenIntents) != 257 || pages < 5 {
		t.Fatalf("keyset intent pagination visited %d intents in %d pages, want 257 in >=5 pages", len(seenIntents), pages)
	}

	// 2. Atomic rejection when a split two-trial job has one repaired trial and one unrepaired trial gap.
	for _, eid := range []string{"exp-k-a", "exp-k-b"} {
		if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
			ID:           eid,
			FlagKey:      "ada." + eid,
			Layer:        eid,
			LayerMode:    LayerModeOrthogonal,
			TreatmentPct: 100,
			State:        ExperimentStateRunning,
		}); err != nil {
			t.Fatal(err)
		}
	}
	const splitJob = "swm-split:job-2"
	trA := ExperimentTrial{
		TrialID: "exp-k-a:swm-split:job-2", UnitKey: splitJob, ExperimentID: "exp-k-a",
		Arm: ArmTreatment, SwarmID: "swm-split", TaskName: "job-2", Accepted: true, Gen1Accepted: true, CostValid: true,
	}
	trB := ExperimentTrial{
		TrialID: "exp-k-b:swm-split:job-2", UnitKey: splitJob, ExperimentID: "exp-k-b",
		Arm: ArmTreatment, SwarmID: "swm-split", TaskName: "job-2", Accepted: true, Gen1Accepted: true, CostValid: true,
	}
	evSplit := ExperimentCompletionEvent{
		JobID:               splitJob,
		SwarmID:             "swm-split",
		TaskName:            "job-2",
		SourceKind:          CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: "exp-k-a",
		ExperimentIDs:       []string{"exp-k-a", "exp-k-b"},
		ArmVector:           map[string]string{"exp-k-a": ArmTreatment, "exp-k-b": ArmTreatment},
		Accepted:            true,
		FirstPassAccepted:   true,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   true,
	}
	gapA := "gap:" + splitJob + ":g1:exp-k-a"
	gapB := "gap:" + splitJob + ":g1:exp-k-b"
	for _, g := range []ExperimentFeedGap{
		{GapID: gapA, JobID: splitJob, SwarmID: "swm-split", TaskName: "job-2", ExperimentID: "exp-k-a", Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "err-a", PayloadJSON: EncodeGapRetryPayload(&trA, &evSplit)},
		{GapID: gapB, JobID: splitJob, SwarmID: "swm-split", TaskName: "job-2", ExperimentID: "exp-k-b", Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "err-b", PayloadJSON: EncodeGapRetryPayload(&trB, &evSplit)},
	} {
		if err := st.RecordExperimentGap(ctx, g); err != nil {
			t.Fatal(err)
		}
	}

	// Repair ONLY trial A, leave trial B missing.
	if err := st.RecordExperimentTrial(ctx, trA); err != nil {
		t.Fatal(err)
	}
	// Attempting atomic publish with partial gap list OR nil OR full gap list MUST fail atomically!
	for _, gapArg := range [][]string{{gapA}, nil, {gapA, gapB}} {
		if _, err := st.PublishCompletionAndAckAtomic(ctx, evSplit, gapArg, "", time.Now().UTC()); !errors.Is(err, ErrUnrepairedTrialGap) {
			t.Fatalf("PublishCompletionAndAckAtomic(gaps=%v) = %v, want ErrUnrepairedTrialGap", gapArg, err)
		}
	}
	// Verify BOTH gaps stayed unresolved and ZERO completion rows leaked.
	jobGaps, err := st.ListOpenExperimentGapsForJob(ctx, splitJob, 1)
	if err != nil || len(jobGaps) != 2 {
		t.Fatalf("expected both gaps to stay open after atomic rejection, got %+v err=%v", jobGaps, err)
	}
	page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-k-a"})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("completion leaked despite unrepaired trial gap: %+v err=%v", page.Events, err)
	}

	// Now repair trial B; passing only [gapA] STILL fails (uncovered open gapB), passing [gapA, gapB] commits atomically!
	if err := st.RecordExperimentTrial(ctx, trB); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PublishCompletionAndAckAtomic(ctx, evSplit, []string{gapA}, "", time.Now().UTC()); !errors.Is(err, ErrUnrepairedTrialGap) {
		t.Fatalf("expected ErrUnrepairedTrialGap when gapB omitted from resolvedGapIDs, got %v", err)
	}
	if _, err := st.PublishCompletionAndAckAtomic(ctx, evSplit, []string{gapA, gapB}, "", time.Now().UTC()); err != nil {
		t.Fatalf("PublishCompletionAndAckAtomic after both trials repaired: %v", err)
	}
	jobGapsAfter, err := st.ListOpenExperimentGapsForJob(ctx, splitJob, 1)
	if err != nil || len(jobGapsAfter) != 0 {
		t.Fatalf("expected 0 open gaps after atomic publish, got %+v err=%v", jobGapsAfter, err)
	}
	pageAfter, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-k-a"})
	if err != nil || len(pageAfter.Events) != 1 {
		t.Fatalf("expected 1 completion after both trials repaired, got %+v err=%v", pageAfter.Events, err)
	}
}

func TestExperimentFeed_CrossJobAndCrossGenerationAckRejected(t *testing.T) {
	ctx := context.Background()

	t.Run("two_distinct_jobs", func(t *testing.T) {
		st := openTestExperimentStore(t)
		for _, eid := range []string{"exp-a", "exp-b"} {
			if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
				ID:           eid,
				FlagKey:      "ada." + eid,
				Layer:        eid,
				LayerMode:    LayerModeOrthogonal,
				TreatmentPct: 100,
				State:        ExperimentStateRunning,
			}); err != nil {
				t.Fatal(err)
			}
		}

		// Seed Job A (trial repaired, gap A + intent A) and Job B (UNREPAIRED trial, gap B + intent B).
		const (
			jobA = "swm-cj:job-a"
			jobB = "swm-cj:job-b"
		)
		intentA := TerminalIntentKey(jobA, 1)
		intentB := TerminalIntentKey(jobB, 1)
		gapA := "gap:" + jobA + ":g1:exp-a"
		gapB := "gap:" + jobB + ":g1:exp-b"

		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: "exp-a:swm-cj:job-a", UnitKey: jobA, ExperimentID: "exp-a",
			Arm: ArmTreatment, SwarmID: "swm-cj", TaskName: "job-a", Accepted: true, Gen1Accepted: true, CostValid: true,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
			GapID: gapA, JobID: jobA, SwarmID: "swm-cj", TaskName: "job-a",
			ExperimentID: "exp-a", Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "err-a",
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey: intentA, JobID: jobA, SwarmID: "swm-cj", TaskName: "job-a",
			TerminalGen: 1, Outcome: "accept", ExperimentIDs: []string{"exp-a"}, PayloadJSON: `{"unit_key":"swm-cj:job-a"}`,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
			GapID: gapB, JobID: jobB, SwarmID: "swm-cj", TaskName: "job-b",
			ExperimentID: "exp-b", Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "err-b",
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey: intentB, JobID: jobB, SwarmID: "swm-cj", TaskName: "job-b",
			TerminalGen: 1, Outcome: "accept", ExperimentIDs: []string{"exp-b"}, PayloadJSON: `{"unit_key":"swm-cj:job-b"}`,
		}); err != nil {
			t.Fatal(err)
		}

		evA := ExperimentCompletionEvent{
			JobID: jobA, SwarmID: "swm-cj", TaskName: "job-a", SourceKind: CompletionSourceProduct,
			TerminalStatus: "accepted", TerminalGen: 1, PrimaryExperimentID: "exp-a",
			ExperimentIDs: []string{"exp-a"}, ArmVector: map[string]string{"exp-a": ArmTreatment},
			Accepted: true, FirstPassAccepted: true, CostValid: true, WTUValid: true, TelemetryComplete: true,
		}

		// Publishing Job A with Job B's gap ID and/or Job B's intent key MUST be rejected atomically!
		for _, bad := range []struct {
			name string
			gaps []string
			key  string
		}{
			{name: "foreign_gap", gaps: []string{gapA, gapB}, key: intentA},
			{name: "foreign_intent", gaps: []string{gapA}, key: intentB},
			{name: "foreign_both", gaps: []string{gapA, gapB}, key: intentB},
		} {
			if _, err := st.PublishCompletionAndAckAtomic(ctx, evA, bad.gaps, bad.key, time.Now().UTC()); !errors.Is(err, ErrInvalidExperiment) {
				t.Fatalf("%s: expected ErrInvalidExperiment, got %v", bad.name, err)
			}
		}

		// Job A must not have published during rejected attempts; Job B must stay pending & blocked.
		if pgA, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-a"}); err != nil || len(pgA.Events) != 0 {
			t.Fatalf("rejected cross-job publish leaked Job A completion: %+v err=%v", pgA.Events, err)
		}

		// Publishing Job A with its OWN keys succeeds, while Job B remains completely untouched!
		if _, err := st.PublishCompletionAndAckAtomic(ctx, evA, []string{gapA}, intentA, time.Now().UTC()); err != nil {
			t.Fatalf("valid PublishCompletionAndAckAtomic for Job A: %v", err)
		}

		// Duplicate RecordTerminalIntent for already-published Job A supplying Job B's intent key MUST also reject.
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey: intentB, JobID: jobA, SwarmID: "swm-cj", TaskName: "job-a",
			TerminalGen: 1, Outcome: "accept", PayloadJSON: `{"unit_key":"swm-cj:job-a"}`,
		}); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("RecordTerminalIntent with foreign intent_key = %v, want ErrInvalidExperiment", err)
		}

		// Assert Job B remains pending, blocked, and untouched.
		gapsB, err := st.ListOpenExperimentGapsForJob(ctx, jobB, 1)
		if err != nil || len(gapsB) != 1 || gapsB[0].GapID != gapB {
			t.Fatalf("Job B gap was prematurely resolved: %+v err=%v", gapsB, err)
		}
		intents, err := st.ListPendingTerminalIntents(ctx, 10)
		if err != nil || len(intents) != 1 || intents[0].IntentKey != intentB {
			t.Fatalf("Job B intent must remain pending: %+v err=%v", intents, err)
		}
		if hasGap, cnt, err := st.HasOpenTelemetryGaps(ctx, "exp-b"); err != nil || !hasGap || cnt != 1 {
			t.Fatalf("exp-b must remain blocked: (%v,%d,%v)", hasGap, cnt, err)
		}
		if pgB, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-b"}); err != nil || len(pgB.Events) != 0 {
			t.Fatalf("Job B must have 0 completions: %+v err=%v", pgB.Events, err)
		}
	})

	t.Run("same_job_different_generation", func(t *testing.T) {
		st := openTestExperimentStore(t)
		if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
			ID:           "exp-gen",
			FlagKey:      "ada.gen",
			Layer:        "gen",
			LayerMode:    LayerModeOrthogonal,
			TreatmentPct: 100,
			State:        ExperimentStateRunning,
		}); err != nil {
			t.Fatal(err)
		}

		const jobX = "swm-cg:job-x"
		intentG1 := TerminalIntentKey(jobX, 1)
		intentG2 := TerminalIntentKey(jobX, 2)
		gapG1 := "gap:" + jobX + ":g1:exp-gen"
		gapG2 := "gap:" + jobX + ":g2:exp-gen"

		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: "exp-gen:swm-cg:job-x", UnitKey: jobX, ExperimentID: "exp-gen",
			Arm: ArmTreatment, SwarmID: "swm-cg", TaskName: "job-x", Accepted: true, Gen1Accepted: true, CostValid: true,
		}); err != nil {
			t.Fatal(err)
		}
		for _, g := range []ExperimentFeedGap{
			{GapID: gapG1, JobID: jobX, SwarmID: "swm-cg", TaskName: "job-x", ExperimentID: "exp-gen", Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "err-g1"},
			{GapID: gapG2, JobID: jobX, SwarmID: "swm-cg", TaskName: "job-x", ExperimentID: "exp-gen", Stage: GapStageTrialWrite, TerminalGen: 2, LastError: "err-g2"},
		} {
			if err := st.RecordExperimentGap(ctx, g); err != nil {
				t.Fatal(err)
			}
		}
		for _, it := range []ExperimentTerminalIntent{
			{IntentKey: intentG1, JobID: jobX, SwarmID: "swm-cg", TaskName: "job-x", TerminalGen: 1, Outcome: "accept", ExperimentIDs: []string{"exp-gen"}, PayloadJSON: `{"unit_key":"swm-cg:job-x","generation":1}`},
			{IntentKey: intentG2, JobID: jobX, SwarmID: "swm-cg", TaskName: "job-x", TerminalGen: 2, Outcome: "accept", ExperimentIDs: []string{"exp-gen"}, PayloadJSON: `{"unit_key":"swm-cg:job-x","generation":2}`},
		} {
			if err := st.RecordTerminalIntent(ctx, it); err != nil {
				t.Fatal(err)
			}
		}

		evG1 := ExperimentCompletionEvent{
			JobID: jobX, SwarmID: "swm-cg", TaskName: "job-x", SourceKind: CompletionSourceProduct,
			TerminalStatus: "accepted", TerminalGen: 1, PrimaryExperimentID: "exp-gen",
			ExperimentIDs: []string{"exp-gen"}, ArmVector: map[string]string{"exp-gen": ArmTreatment},
			Accepted: true, FirstPassAccepted: true, CostValid: true, WTUValid: true, TelemetryComplete: true,
		}

		// Publishing gen 1 with gen 2's gap ID and/or intent key MUST be rejected atomically!
		for _, bad := range []struct {
			name string
			gaps []string
			key  string
		}{
			{name: "gen2_gap", gaps: []string{gapG1, gapG2}, key: intentG1},
			{name: "gen2_intent", gaps: []string{gapG1}, key: intentG2},
			{name: "gen2_both", gaps: []string{gapG1, gapG2}, key: intentG2},
		} {
			if _, err := st.PublishCompletionAndAckAtomic(ctx, evG1, bad.gaps, bad.key, time.Now().UTC()); !errors.Is(err, ErrInvalidExperiment) {
				t.Fatalf("%s: expected ErrInvalidExperiment, got %v", bad.name, err)
			}
		}

		// Publish gen 1 cleanly with its own keys; gen 2 MUST remain pending, blocked, and replayable.
		if _, err := st.PublishCompletionAndAckAtomic(ctx, evG1, []string{gapG1}, intentG1, time.Now().UTC()); err != nil {
			t.Fatalf("valid gen-1 publish: %v", err)
		}
		gapsG2, err := st.ListOpenExperimentGapsForJob(ctx, jobX, 2)
		if err != nil || len(gapsG2) != 1 || gapsG2[0].GapID != gapG2 {
			t.Fatalf("gen-2 gap was prematurely resolved: %+v err=%v", gapsG2, err)
		}
		intents, err := st.ListPendingTerminalIntents(ctx, 10)
		if err != nil || len(intents) != 1 || intents[0].IntentKey != intentG2 {
			t.Fatalf("gen-2 intent must remain pending: %+v err=%v", intents, err)
		}
		if hasGap, cnt, err := st.HasOpenTelemetryGaps(ctx, "exp-gen"); err != nil || !hasGap || cnt != 1 {
			t.Fatalf("exp-gen must remain blocked by open gen-2 gap: (%v,%d,%v)", hasGap, cnt, err)
		}
	})
}

func TestCompletionEventIDForeignCollisionAndAlternateIDReplay(t *testing.T) {
	ctx := context.Background()

	t.Run("foreign_event_id_collision_rolls_back_without_acking_job_b", func(t *testing.T) {
		st, err := OpenStore(t.TempDir())
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer st.Close()

		now := time.Now().UTC()
		evA := ExperimentCompletionEvent{
			JobID:               "swm-a:task-a",
			SwarmID:             "swm-a",
			TaskName:            "task-a",
			SourceKind:          CompletionSourceCoding,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-collision",
			PrimaryArm:          "control",
			Accepted:            true,
			PlanningEvent:       true,
			CompletedAtNs:       now.UnixNano(),
		}
		savedA, err := st.RecordExperimentCompletion(ctx, evA)
		if err != nil {
			t.Fatalf("publish job A: %v", err)
		}

		jobB := "swm-b:task-b"
		intentB := TerminalIntentKey(jobB, 1)
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey:   intentB,
			JobID:       jobB,
			SwarmID:     "swm-b",
			TaskName:    "task-b",
			TerminalGen: 1,
			CreatedAtNs: now.UnixNano(),
		}); err != nil {
			t.Fatalf("record job B intent: %v", err)
		}
		gapB := "gap-job-b-comp"
		if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
			GapID:        gapB,
			JobID:        jobB,
			SwarmID:      "swm-b",
			TaskName:     "task-b",
			ExperimentID: "exp-collision",
			Stage:        "completion_publish",
			TerminalGen:  1,
			LastError:    "transient",
			CreatedAtNs:  now.UnixNano(),
		}); err != nil {
			t.Fatalf("record job B gap: %v", err)
		}

		evBColliding := ExperimentCompletionEvent{
			EventID:             savedA.EventID, // foreign EventID belonging to job A
			JobID:               jobB,
			SwarmID:             "swm-b",
			TaskName:            "task-b",
			SourceKind:          CompletionSourceCoding,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-collision",
			PrimaryArm:          "treatment",
			Accepted:            true,
			PlanningEvent:       true,
			CompletedAtNs:       now.UnixNano(),
		}
		if _, err := st.PublishCompletionAndAckAtomic(ctx, evBColliding, []string{gapB}, intentB, now); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment on foreign EventID collision, got %v", err)
		}

		// Job B's gap and intent must remain open/pending and un-ACKed; job A must remain untouched.
		gapsB, err := st.ListOpenExperimentGapsForJob(ctx, jobB, 1)
		if err != nil || len(gapsB) != 1 || gapsB[0].GapID != gapB {
			t.Fatalf("job B gap must remain open after foreign EventID rejection: %+v err=%v", gapsB, err)
		}
		intents, err := st.ListPendingTerminalIntents(ctx, 10)
		if err != nil || len(intents) != 1 || intents[0].IntentKey != intentB {
			t.Fatalf("job B intent must remain pending after foreign EventID rejection: %+v err=%v", intents, err)
		}
		page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-collision", Limit: 10})
		if err != nil || len(page.Events) != 1 || page.Events[0].EventID != savedA.EventID || page.Events[0].JobID != evA.JobID {
			t.Fatalf("feed must contain only untouched job A: %+v err=%v", page.Events, err)
		}

		// Publishing job B with canonical (empty) EventID succeeds and ACKs B's intent/gap.
		evBColliding.EventID = ""
		savedB, err := st.PublishCompletionAndAckAtomic(ctx, evBColliding, []string{gapB}, intentB, now)
		if err != nil {
			t.Fatalf("valid job B publish: %v", err)
		}
		if savedB.EventID == savedA.EventID || savedB.JobID != jobB {
			t.Fatalf("unexpected job B completion: %+v", savedB)
		}
	})

	t.Run("same_tuple_alternate_event_id_rejected_and_canonical_idempotent", func(t *testing.T) {
		st, err := OpenStore(t.TempDir())
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer st.Close()

		now := time.Now().UTC()
		jobC := "swm-c:task-c"
		intentC := TerminalIntentKey(jobC, 1)
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey:   intentC,
			JobID:       jobC,
			SwarmID:     "swm-c",
			TaskName:    "task-c",
			TerminalGen: 1,
			CreatedAtNs: now.UnixNano(),
		}); err != nil {
			t.Fatalf("record job C intent: %v", err)
		}
		gapC := "gap-job-c-comp"
		if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
			GapID:        gapC,
			JobID:        jobC,
			SwarmID:      "swm-c",
			TaskName:     "task-c",
			ExperimentID: "exp-alt-id",
			Stage:        "completion_publish",
			TerminalGen:  1,
			LastError:    "transient",
			CreatedAtNs:  now.UnixNano(),
		}); err != nil {
			t.Fatalf("record job C gap: %v", err)
		}

		baseEv := ExperimentCompletionEvent{
			JobID:               jobC,
			SwarmID:             "swm-c",
			TaskName:            "task-c",
			SourceKind:          CompletionSourceCoding,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-alt-id",
			PrimaryArm:          "treatment",
			Accepted:            true,
			PlanningEvent:       true,
			CompletedAtNs:       now.UnixNano(),
		}

		// Non-canonical alternate EventID must be rejected before persisting or ACKing.
		altEv := baseEv
		altEv.EventID = "comp-non-canonical-alt-1"
		if _, err := st.PublishCompletionAndAckAtomic(ctx, altEv, []string{gapC}, intentC, now); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment for non-canonical EventID, got %v", err)
		}
		if gaps, err := st.ListOpenExperimentGapsForJob(ctx, jobC, 1); err != nil || len(gaps) != 1 {
			t.Fatalf("gap must remain open after non-canonical rejection: %+v err=%v", gaps, err)
		}
		if intents, err := st.ListPendingTerminalIntents(ctx, 10); err != nil || len(intents) != 1 {
			t.Fatalf("intent must remain pending after non-canonical rejection: %+v err=%v", intents, err)
		}

		// Canonical publish succeeds and ACKs gap + intent.
		saved1, err := st.PublishCompletionAndAckAtomic(ctx, baseEv, []string{gapC}, intentC, now)
		if err != nil {
			t.Fatalf("canonical publish: %v", err)
		}
		if gaps, err := st.ListOpenExperimentGapsForJob(ctx, jobC, 1); err != nil || len(gaps) != 0 {
			t.Fatalf("gap must be resolved after canonical publish: %+v err=%v", gaps, err)
		}
		if intents, err := st.ListPendingTerminalIntents(ctx, 10); err != nil || len(intents) != 0 {
			t.Fatalf("intent must be acked after canonical publish: %+v err=%v", intents, err)
		}

		// Replay with an alternate EventID for the same (job_id, terminal_gen) must be rejected without duplicate rows.
		altReplay := baseEv
		altReplay.EventID = "comp-non-canonical-alt-2"
		if _, err := st.RecordExperimentCompletion(ctx, altReplay); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment on alternate-ID replay, got %v", err)
		}

		// Replay with canonical EventID is idempotent and maps to the single completion row.
		canonReplay := baseEv
		canonReplay.EventID = NormalizeCompletionEventID(jobC, 1, CompletionSourceCoding)
		saved2, err := st.RecordExperimentCompletion(ctx, canonReplay)
		if err != nil {
			t.Fatalf("canonical replay: %v", err)
		}
		if saved2.Seq != saved1.Seq || saved2.EventID != saved1.EventID {
			t.Fatalf("canonical replay drifted: (%d,%s) vs (%d,%s)", saved2.Seq, saved2.EventID, saved1.Seq, saved1.EventID)
		}
		page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-alt-id", Limit: 10})
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("expected exactly 1 completion row for (%s, g1), got %d err=%v", jobC, len(page.Events), err)
		}

		// Verify SQLite schema enforces (job_id, terminal_gen) uniqueness directly.
		if err := st.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `
				INSERT INTO jev_experiment_completions (event_id, job_id, source_kind, terminal_status, terminal_gen, created_at_ns)
				VALUES ('comp-raw-dup-check', ?, 'coding', 'accepted', 1, ?)
			`, jobC, now.UnixNano())
			return err
		}); err == nil {
			t.Fatalf("expected SQLite UNIQUE(job_id, terminal_gen) constraint violation on duplicate tuple insert")
		}
	})

	legacyCompletionsDDL := `
CREATE TABLE jev_experiment_completions (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL UNIQUE,
	job_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	source_kind TEXT NOT NULL,
	terminal_status TEXT NOT NULL,
	terminal_gen INTEGER NOT NULL DEFAULT 0,
	runtime_epoch INTEGER NOT NULL DEFAULT 1,
	runtime_revision TEXT NOT NULL DEFAULT '',
	cohort TEXT NOT NULL DEFAULT 'ordinary',
	primary_experiment_id TEXT NOT NULL DEFAULT '',
	primary_flag_key TEXT NOT NULL DEFAULT '',
	primary_arm TEXT NOT NULL DEFAULT '',
	experiment_ids_json TEXT NOT NULL DEFAULT '[]',
	arm_vector_json TEXT NOT NULL DEFAULT '{}',
	bucket_id TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	cost_tier TEXT NOT NULL DEFAULT '',
	unit_key TEXT NOT NULL DEFAULT '',
	trace_digest TEXT NOT NULL DEFAULT '',
	has_exposure INTEGER NOT NULL DEFAULT 0,
	exposure_pct INTEGER NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	first_pass_accepted INTEGER NOT NULL DEFAULT 0,
	quality_score REAL NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	peak_ctx_tokens INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_valid INTEGER NOT NULL DEFAULT 0,
	wtu_consumed_est REAL NOT NULL DEFAULT 0,
	wtu_valid INTEGER NOT NULL DEFAULT 0,
	telemetry_complete INTEGER NOT NULL DEFAULT 1,
	planning_event INTEGER NOT NULL DEFAULT 1,
	missing_data_flags_json TEXT NOT NULL DEFAULT '[]',
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX idx_jev_exp_comp_source_seq ON jev_experiment_completions(source_kind, seq);
CREATE INDEX idx_jev_exp_comp_exp_seq ON jev_experiment_completions(primary_experiment_id, seq);
CREATE INDEX idx_jev_exp_comp_job ON jev_experiment_completions(job_id, terminal_gen);
`

	t.Run("legacy_schema_upgrade_enforces_uniqueness_and_blocks_legacy_replay_duplication_or_ack", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := ResolveShadowDBPath(dir)
		driver := detectSQLiteDriver()
		if driver == "" {
			t.Fatalf("no sqlite driver registered")
		}
		now := time.Now().UTC()
		jobL := "swm-legacy:task-legacy"
		legacyID := "legacy-alt-id-1"

		rawDB, err := sql.Open(driver, dbPath)
		if err != nil {
			t.Fatalf("open raw legacy db: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, legacyCompletionsDDL); err != nil {
			_ = rawDB.Close()
			t.Fatalf("create prior schema: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, `
			INSERT INTO jev_experiment_completions (
				event_id, job_id, swarm_id, task_name, source_kind, terminal_status, terminal_gen,
				primary_experiment_id, experiment_ids_json, accepted, planning_event, completed_at_ns, created_at_ns
			) VALUES (?, ?, 'swm-legacy', 'task-legacy', 'coding', 'accepted', 1, 'exp-legacy', '["exp-legacy"]', 1, 1, ?, ?)
		`, legacyID, jobL, now.UnixNano(), now.UnixNano()); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed legacy completion row: %v", err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("close raw legacy db: %v", err)
		}

		// Reopen the prior-schema database via OpenStore and trigger schema upgrade.
		st, err := OpenStore(dir)
		if err != nil {
			t.Fatalf("OpenStore on legacy db: %v", err)
		}
		defer st.Close()

		replayEv := ExperimentCompletionEvent{
			JobID:               jobL,
			SwarmID:             "swm-legacy",
			TaskName:            "task-legacy",
			SourceKind:          CompletionSourceCoding,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-legacy",
			PrimaryArm:          "treatment",
			Accepted:            true,
			PlanningEvent:       true,
			CompletedAtNs:       now.UnixNano(),
		}
		intentL := TerminalIntentKey(jobL, 1)
		if err := st.RecordTerminalIntent(ctx, ExperimentTerminalIntent{
			IntentKey:   intentL,
			JobID:       jobL,
			SwarmID:     "swm-legacy",
			TaskName:    "task-legacy",
			TerminalGen: 1,
			CreatedAtNs: now.UnixNano(),
		}); err != nil {
			t.Fatalf("record legacy intent: %v", err)
		}
		gapL := "gap-legacy-comp"
		if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
			GapID:        gapL,
			JobID:        jobL,
			SwarmID:      "swm-legacy",
			TaskName:     "task-legacy",
			ExperimentID: "exp-legacy",
			Stage:        GapStageFeedPublish,
			TerminalGen:  1,
			LastError:    "prior crash",
			PayloadJSON:  EncodeGapRetryPayload(nil, &replayEv),
			CreatedAtNs:  now.UnixNano(),
		}); err != nil {
			t.Fatalf("record legacy gap: %v", err)
		}

		// Verify the differently named unique index was installed alongside the legacy non-unique index.
		var sawLegacyNonUnique, sawNewUnique bool
		rows, err := st.writeDB.QueryContext(ctx, `PRAGMA index_list(jev_experiment_completions)`)
		if err != nil {
			t.Fatalf("PRAGMA index_list: %v", err)
		}
		for rows.Next() {
			var seq, unique, partial int
			var name, origin string
			if scanErr := rows.Scan(&seq, &name, &unique, &origin, &partial); scanErr != nil {
				_ = rows.Close()
				t.Fatalf("scan index_list: %v", scanErr)
			}
			if name == "idx_jev_exp_comp_job" && unique == 0 {
				sawLegacyNonUnique = true
			}
			if name == "idx_jev_exp_comp_job_unique" && unique == 1 {
				sawNewUnique = true
			}
		}
		_ = rows.Close()
		if !sawLegacyNonUnique || !sawNewUnique {
			t.Fatalf("expected both legacy non-unique idx_jev_exp_comp_job (%v) and new unique idx_jev_exp_comp_job_unique (%v)",
				sawLegacyNonUnique, sawNewUnique)
		}

		// Verify upgraded SQLite schema rejects a raw duplicate (job_id, terminal_gen) row.
		if err := st.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `
				INSERT INTO jev_experiment_completions (event_id, job_id, source_kind, terminal_status, terminal_gen, created_at_ns)
				VALUES (?, ?, 'coding', 'accepted', 1, ?)
			`, NormalizeCompletionEventID(jobL, 1, CompletionSourceCoding), jobL, now.UnixNano())
			return err
		}); err == nil {
			t.Fatalf("expected upgraded SQLite schema to reject duplicate (job_id, terminal_gen) insert")
		}

		// Canonical replay against the legacy non-canonical row must fail closed without duplicating or ACKing.
		if _, err := st.PublishCompletionAndAckAtomic(ctx, replayEv, []string{gapL}, intentL, now); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment on canonical replay over legacy row, got %v", err)
		}
		// Alternate-ID replay using the legacy ID must also fail closed without duplicating or ACKing.
		altLegacyEv := replayEv
		altLegacyEv.EventID = legacyID
		if _, err := st.PublishCompletionAndAckAtomic(ctx, altLegacyEv, []string{gapL}, intentL, now); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment on legacy alternate-ID replay, got %v", err)
		}
		// Direct RecordExperimentCompletion canonical replay must also fail closed without duplicating.
		if _, err := st.RecordExperimentCompletion(ctx, replayEv); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected ErrInvalidExperiment on RecordExperimentCompletion over legacy row, got %v", err)
		}
		// Gap retry loop must also fail closed without duplicating or ACKing the gap/intent.
		resolved, remaining, err := st.RetryOpenExperimentGaps(ctx, 10)
		if err != nil || resolved != 0 || remaining != 1 {
			t.Fatalf("expected RetryOpenExperimentGaps to leave legacy conflict unresolved: resolved=%d remaining=%d err=%v", resolved, remaining, err)
		}

		// Confirm single legacy row untouched and both gap + intent remain open/pending.
		page, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-legacy", Limit: 10})
		if err != nil || len(page.Events) != 1 || page.Events[0].EventID != legacyID {
			t.Fatalf("expected single untouched legacy row (%q), got %+v err=%v", legacyID, page.Events, err)
		}
		if gaps, err := st.ListOpenExperimentGapsForJob(ctx, jobL, 1); err != nil || len(gaps) != 1 || gaps[0].GapID != gapL {
			t.Fatalf("legacy gap must remain open (not incorrectly ACKed): %+v err=%v", gaps, err)
		}
		if intents, err := st.ListPendingTerminalIntents(ctx, 10); err != nil || len(intents) != 1 || intents[0].IntentKey != intentL {
			t.Fatalf("legacy intent must remain pending (not incorrectly ACKed): %+v err=%v", intents, err)
		}
	})

	t.Run("legacy_schema_upgrade_fails_closed_on_preexisting_duplicate_tuples_without_dropping_receipts", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := ResolveShadowDBPath(dir)
		driver := detectSQLiteDriver()
		if driver == "" {
			t.Fatalf("no sqlite driver registered")
		}
		now := time.Now().UTC()
		jobDup := "swm-dup:task-dup"

		rawDB, err := sql.Open(driver, dbPath)
		if err != nil {
			t.Fatalf("open raw dup legacy db: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, legacyCompletionsDDL); err != nil {
			_ = rawDB.Close()
			t.Fatalf("create prior schema: %v", err)
		}
		for _, id := range []string{"legacy-dup-a", "legacy-dup-b"} {
			if _, err := rawDB.ExecContext(ctx, `
				INSERT INTO jev_experiment_completions (
					event_id, job_id, swarm_id, task_name, source_kind, terminal_status, terminal_gen,
					primary_experiment_id, experiment_ids_json, accepted, planning_event, completed_at_ns, created_at_ns
				) VALUES (?, ?, 'swm-dup', 'task-dup', 'coding', 'accepted', 1, 'exp-dup', '["exp-dup"]', 1, 1, ?, ?)
			`, id, jobDup, now.UnixNano(), now.UnixNano()); err != nil {
				_ = rawDB.Close()
				t.Fatalf("seed legacy duplicate %s: %v", id, err)
			}
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("close raw dup legacy db: %v", err)
		}

		st, err := OpenStore(dir)
		if err != nil {
			t.Fatalf("OpenStore on duplicate legacy db: %v", err)
		}
		defer st.Close()

		// Both reads and writes must fail closed with ErrInvalidExperiment (never caching ready or dropping rows).
		if _, err := st.ListExperimentCompletions(ctx, ExperimentCompletionFilter{ExperimentID: "exp-dup", Limit: 10}); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected fail-closed ErrInvalidExperiment on legacy duplicate read, got %v", err)
		}
		if _, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
			JobID:               "swm-other:task-other",
			SwarmID:             "swm-other",
			TaskName:            "task-other",
			SourceKind:          CompletionSourceCoding,
			TerminalStatus:      "accepted",
			TerminalGen:         1,
			PrimaryExperimentID: "exp-dup",
			Accepted:            true,
			PlanningEvent:       true,
			CompletedAtNs:       now.UnixNano(),
		}); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("expected continued fail-closed ErrInvalidExperiment on subsequent write, got %v", err)
		}

		// Verify neither legacy receipt was silently dropped.
		var rowCount int
		if err := st.writeDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM jev_experiment_completions WHERE job_id = ? AND terminal_gen = 1
		`, jobDup).Scan(&rowCount); err != nil {
			t.Fatalf("count legacy receipts: %v", err)
		}
		if rowCount != 2 {
			t.Fatalf("legacy duplicate receipts must not be dropped: got count=%d, want 2", rowCount)
		}
	})
}
