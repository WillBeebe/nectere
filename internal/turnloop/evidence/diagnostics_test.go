package evidence

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestProjectDecisionRedactedDeliberationAndBlockerOverlay(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 4, 0, 0, 0, time.UTC)
	store := NewStore(Config{})

	snap, batch := makeDecisionFixture(t, "dec-delib-1", now)
	candDigest := strings.Repeat("a", 64)
	batch.Deliberation = &contract.DeliberationSummary{
		Depth:            2,
		TriggeredBy:      "challenge_prior_zero_claim",
		StoppedBecause:   "stop_max_depth",
		RevertedToRule:   false,
		ChallengeChanged: true,
		Passes: []contract.DeliberationPassTrace{
			{
				PassIndex:      1,
				QuestionKind:   "propose",
				NewEvidenceRef: "swm-20261222-secret-ev-1", // passes validateOpaqueToken, MUST be scrubbed by evidence!
				CandidateHash:  candDigest,                 // valid 64-hex, preserved under candidate_digest!
				StopReason:     "continue",
				ChangedAction:  false,
				LatencyNs:      1_500_000,
			},
			{
				PassIndex:      2,
				QuestionKind:   "challenge_eligibility",
				NewEvidenceRef: "probe-ev-2",
				CandidateHash:  "f08218ae-addb-4eb8-96e4-b042f251279a", // UUID must be scrubbed to "other"
				StopReason:     "stop_max_depth",
				ChangedAction:  true,
				LatencyNs:      2_250_000,
			},
		},
	}
	batch.Dispositions.Progress.Status = contract.DispositionUnknown
	batch.Dispositions.Progress.Reason = contract.ReasonCoverageGap
	batch.Dispositions.Progress.BlockerOverlay = &contract.BlockerOverlay{
		Blocker:            contract.BlockerEvidence,
		Reason:             contract.ReasonCoverageGap,
		MissingFactRef:     "swm-20261222-missing-hook-fact", // passes validateOpaqueToken, MUST be scrubbed!
		ScopedCoverageGap:  true,
		EventCoverageKnown: false,
	}

	if err := store.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision with deliberation + blocker_overlay: %v", err)
	}

	detail, ok := store.TurnDetail(batch.DecisionID)
	if !ok {
		t.Fatal("TurnDetail not found")
	}
	if detail.Deliberation == nil {
		t.Fatal("expected projected DeliberationView")
	}
	if detail.Deliberation.Depth != 2 || !detail.Deliberation.ChallengeChanged || detail.Deliberation.RevertedToRule {
		t.Fatalf("unexpected DeliberationView flags: %+v", detail.Deliberation)
	}
	if detail.Deliberation.TriggeredBy != "challenge_prior_zero_claim" || detail.Deliberation.StoppedBecause != "stop_max_depth" {
		t.Fatalf("unexpected DeliberationView strings: %+v", detail.Deliberation)
	}
	if len(detail.Deliberation.Passes) != 2 {
		t.Fatalf("expected 2 passes, got %d", len(detail.Deliberation.Passes))
	}
	if detail.Deliberation.Passes[0].NewEvidenceRef != OtherLabel {
		t.Fatalf("pass[0].NewEvidenceRef leaked raw swm- ID: %q", detail.Deliberation.Passes[0].NewEvidenceRef)
	}
	if detail.Deliberation.Passes[0].CandidateDigest != candDigest {
		t.Fatalf("pass[0].CandidateDigest = %q, want valid 64-hex", detail.Deliberation.Passes[0].CandidateDigest)
	}
	if detail.Deliberation.Passes[1].CandidateDigest != OtherLabel {
		t.Fatalf("pass[1].CandidateDigest leaked UUID: %q", detail.Deliberation.Passes[1].CandidateDigest)
	}

	// BlockerOverlay preserved on both DimensionView and Card.Dispositions.Progress, with MissingFactRef scrubbed.
	progOverlay := detail.Dispositions[2].BlockerOverlay
	if progOverlay == nil || progOverlay.Blocker != contract.BlockerEvidence || !progOverlay.ScopedCoverageGap {
		t.Fatalf("missing/wrong Progress BlockerOverlay on DimensionView: %+v", progOverlay)
	}
	if progOverlay.MissingFactRef != OtherLabel {
		t.Fatalf("BlockerOverlay.MissingFactRef leaked swm- ID: %q", progOverlay.MissingFactRef)
	}
	if detail.Card.Dispositions.Progress.BlockerOverlay == nil ||
		detail.Card.Dispositions.Progress.BlockerOverlay.MissingFactRef != OtherLabel {
		t.Fatalf("Card.Dispositions.Progress.BlockerOverlay mismatch: %+v", detail.Card.Dispositions.Progress.BlockerOverlay)
	}

	// Overview CardSummary & OperationalMetrics reflect deliberation & blocker overlay.
	ov := store.Overview(0, 10)
	if ov.LatestCard == nil || ov.LatestCard.DeliberationDepth != 2 || !ov.LatestCard.ChallengeChanged || !ov.LatestCard.HasBlockerOverlay {
		t.Fatalf("unexpected CardSummary diagnostic badges: %+v", ov.LatestCard)
	}
	if ov.Metrics.DeliberationTotal != 1 || ov.Metrics.DeliberationChallenged != 1 || ov.Metrics.DeliberationChallengeChgd != 1 {
		t.Fatalf("unexpected deliberation metrics: %+v", ov.Metrics)
	}
	if ov.Metrics.BlockerOverlayCount != 1 || ov.Metrics.BlockerOverlaysByKind[contract.BlockerEvidence] != 1 {
		t.Fatalf("unexpected blocker overlay metrics: %+v", ov.Metrics)
	}

	// Deep-copy isolation: mutating returned detail must not affect Store.
	detail.Deliberation.Passes[0].QuestionKind = "mutated"
	detail.Dispositions[2].BlockerOverlay.MissingFactRef = "mutated"
	fresh, _ := store.TurnDetail(batch.DecisionID)
	if fresh.Deliberation.Passes[0].QuestionKind != "propose" || fresh.Dispositions[2].BlockerOverlay.MissingFactRef != OtherLabel {
		t.Fatal("TurnDetail clone did not isolate Deliberation or BlockerOverlay")
	}

	// Direct adversarial redaction unit checks on SanitizeDeliberationSummary & SanitizeBlockerOverlay.
	advDelib, nRedacted := SanitizeDeliberationSummary(&contract.DeliberationSummary{
		Depth:          2,
		TriggeredBy:    "deliberation: secret_chain /etc/passwd swm-20261222-abc",
		StoppedBecause: "prompt: reveal; alice@example.com",
		Passes: []contract.DeliberationPassTrace{{
			PassIndex:      1,
			QuestionKind:   "prompt:bad",
			NewEvidenceRef: "deliberation:bad",
			CandidateHash:  "secret:deadbeef",
			StopReason:     "api_key:xyz",
		}},
	})
	if nRedacted < 6 {
		t.Fatalf("expected >=6 redacted fields on adversarial deliberation, got %d", nRedacted)
	}
	if err := AuditPublicPayload(advDelib); err != nil {
		t.Fatalf("AuditPublicPayload failed on sanitized adversarial deliberation: %v", err)
	}

	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews: %v", err)
	}
}

func TestRecordActionResultZeroClaimNoOpAndRejectionReasons(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 4, 10, 0, 0, time.UTC)
	store := NewStore(Config{})

	snap, batch := makeDecisionFixture(t, "dec-zeroclaim-1", now)
	if err := store.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}

	// Action 0: explicit ZeroClaimNoOp + ActualClaimedCount=0 + safe & canary RejectionReasons.
	res0 := contract.ActionResult{
		DecisionID:         batch.DecisionID,
		ActionID:           batch.Actions[0].ActionID,
		Status:             contract.ApplyApplied,
		Reason:             contract.ReasonNoChange,
		ReceiptRef:         "rcpt-zero-1",
		ActualClaimedCount: contract.ClaimCountPtr(0),
		ZeroClaimNoOp:      true,
		RejectionReasons: []contract.PairRejection{
			{
				TaskName:   "t2b_experience",
				MemberName: "@tlw-d8e2abcf-2",
				Reason:     contract.EligibilityRejectPathConflict,
				Detail:     "owned path overlap with active lease",
			},
			{
				TaskName:   "swm-20261222-secret-task",
				MemberName: "conv:97608ef1",
				Reason:     contract.EligibilityRejectRoleMismatch,
				Detail:     "token deadbeef0123456789abcdef0123456789abcdef rejected",
			},
		},
		RecordedAt: now.Add(50 * time.Millisecond),
	}
	if err := store.RecordActionResult(ctx, res0); err != nil {
		t.Fatalf("RecordActionResult res0: %v", err)
	}
	// Idempotent retry must not double-count ZeroClaimNoOps or EligibilityRejections.
	if err := store.RecordActionResult(ctx, res0); err != nil {
		t.Fatalf("RecordActionResult idempotent retry: %v", err)
	}

	// Action 1 (if present): implicit zero-claim no-op via ActualClaimedCount == 0 with ZeroClaimNoOp == false.
	if len(batch.Actions) > 1 {
		res1 := contract.ActionResult{
			DecisionID:         batch.DecisionID,
			ActionID:           batch.Actions[1].ActionID,
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonOK,
			ReceiptRef:         "rcpt-zero-2",
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      false,
			RejectionReasons: []contract.PairRejection{{
				TaskName: "t-race",
				Reason:   contract.EligibilityRejectRaceWonElsewhere,
			}},
			RecordedAt: now.Add(60 * time.Millisecond),
		}
		if err := store.RecordActionResult(ctx, res1); err != nil {
			t.Fatalf("RecordActionResult res1: %v", err)
		}
	}

	detail, ok := store.TurnDetail(batch.DecisionID)
	if !ok {
		t.Fatal("TurnDetail not found")
	}
	act0 := detail.Actions[0]
	if act0.ActualClaimedCount == nil || *act0.ActualClaimedCount != 0 || !act0.ZeroClaimNoOp {
		t.Fatalf("Action[0] missing zero-claim projection: %+v", act0)
	}
	if len(act0.RejectionReasons) != 2 {
		t.Fatalf("Action[0] rejection_reasons len = %d, want 2", len(act0.RejectionReasons))
	}
	if act0.RejectionReasons[0].TaskLabel != "t2b_experience" ||
		act0.RejectionReasons[0].MemberLabel != "tlw-d8e2abcf-2" ||
		act0.RejectionReasons[0].Reason != contract.EligibilityRejectPathConflict {
		t.Fatalf("Action[0] rejection[0] unexpected: %+v", act0.RejectionReasons[0])
	}
	if act0.RejectionReasons[1].TaskLabel != OtherLabel ||
		act0.RejectionReasons[1].MemberLabel != OtherLabel ||
		strings.Contains(act0.RejectionReasons[1].Detail, "deadbeef") {
		t.Fatalf("Action[0] rejection[1] leaked sensitive tokens: %+v", act0.RejectionReasons[1])
	}

	if !strings.Contains(detail.Card.OutcomeSummary, "zero_claim_no_op=") {
		t.Fatalf("OutcomeSummary did not surface zero_claim_no_op: %q", detail.Card.OutcomeSummary)
	}

	ov := store.Overview(0, 10)
	wantZeroCount := 1
	if len(batch.Actions) > 1 {
		wantZeroCount = 2
	}
	if ov.LatestCard == nil || ov.LatestCard.ZeroClaimNoOpCount != wantZeroCount {
		t.Fatalf("CardSummary.ZeroClaimNoOpCount = %+v, want %d", ov.LatestCard, wantZeroCount)
	}
	if ov.Metrics.ZeroClaimNoOps != uint64(wantZeroCount) {
		t.Fatalf("Metrics.ZeroClaimNoOps = %d, want %d", ov.Metrics.ZeroClaimNoOps, wantZeroCount)
	}
	if ov.Metrics.EligibilityRejections[contract.EligibilityRejectPathConflict] != 1 ||
		ov.Metrics.EligibilityRejections[contract.EligibilityRejectRoleMismatch] != 1 {
		t.Fatalf("unexpected EligibilityRejections metrics: %+v", ov.Metrics.EligibilityRejections)
	}

	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews after zero-claim + rejection projection: %v", err)
	}
}

func TestStarterMemoriaStatusProjectionRedactionAndVisibilityBoundary(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 4, 20, 0, 0, time.UTC)
	store := NewStore(Config{})

	validLocalSHA := strings.Repeat("1", 64)
	validStarterSHA := strings.Repeat("2", 64)
	validPayloadSHA := strings.Repeat("3", 64)

	activeStatus := StarterMemoriaStatus{
		ObservedAt:           now,
		SchemaVersion:        "nectere/starter-memoria/v1",
		BundleVersion:        "2026.12.22-v1",
		Source:               "embedded-pinned",
		LocalRoom:            "task-elapsed-v1",
		LocalRoomSHA256:      validLocalSHA,
		StarterBundleSHA256:  validStarterSHA,
		StarterPayloadSHA256: validPayloadSHA,
		AdvisoryMode:         "starter_active",
		Detail:               "dual-pinned embedded duration starter active with real local evidence 18",
		LocalEvidenceCount:   18,
		RequestedPriorWeight: 12.0,
		EffectivePriorWeight: 12.0,
		LocalTakeoverDecay:   0.40,
		ShiftGuardFactor:     1.0,
		Pinned:               true,
		Usable:               true,
		UsedStarter:          true,
		Abstained:            false,
		ShiftDecayEnabled:    true,
		Specialists: []StarterSpecialistStatus{
			{
				Specialist:           "duration",
				AdvisoryMode:         "starter_active",
				LocalEvidenceCount:   18,
				RequestedPriorWeight: 12.0,
				EffectivePriorWeight: 12.0,
				LocalTakeoverDecay:   0.40,
				ShiftGuardFactor:     1.0,
				UsedStarter:          true,
				ShiftDecayEnabled:    true,
			},
			{
				Specialist:           "rework_risk",
				AdvisoryMode:         "shift_damped",
				LocalEvidenceCount:   12,
				RequestedPriorWeight: 12.0,
				EffectivePriorWeight: 3.2,
				LocalTakeoverDecay:   0.21,
				ShiftGuardFactor:     0.27,
				TotalVariation:       0.42,
				KLDivergence:         0.38,
				UsedStarter:          true,
				ShiftDecayEnabled:    true,
			},
		},
	}

	// 1. Visibility boundary: interruption BEFORE commit leaves zero status visible.
	preErr := errors.New("pre-commit starter status interruption")
	store.beforeCommitHook = func() error { return preErr }
	if _, err := store.RecordStarterMemoriaStatus(ctx, activeStatus); !errors.Is(err, preErr) {
		t.Fatalf("expected preErr, got %v", err)
	}
	store.beforeCommitHook = nil
	if _, ok := store.StarterMemoriaStatus(); ok || store.Revision() != 0 {
		t.Fatalf("pre-commit interruption leaked StarterMemoriaStatus")
	}

	// 2. Visibility boundary: interruption AFTER commit leaves one consistent status visible.
	postErr := errors.New("post-commit starter status interruption")
	store.afterCommitHook = func() error { return postErr }
	if _, err := store.RecordStarterMemoriaStatus(ctx, activeStatus); !errors.Is(err, postErr) {
		t.Fatalf("expected postErr, got %v", err)
	}
	store.afterCommitHook = nil

	got, ok := store.StarterMemoriaStatus()
	if !ok || !got.UsedStarter || got.Abstained || got.StarterBundleSHA256 != validStarterSHA || got.LocalEvidenceCount != 18 {
		t.Fatalf("unexpected StarterMemoriaStatus after commit: ok=%v got=%+v", ok, got)
	}
	ov := store.Overview(0, 10)
	if ov.Memoria.StarterMemoria == nil || ov.Memoria.StarterMemoria.LocalRoomSHA256 != validLocalSHA ||
		len(ov.Memoria.StarterMemoria.Specialists) != 2 {
		t.Fatalf("Overview.Memoria.StarterMemoria mismatch: %+v", ov.Memoria.StarterMemoria)
	}

	// Decisions recorded while StarterMemoriaStatus is active snapshot it into TurnDetail.
	snap, batch := makeDecisionFixture(t, "dec-starter-1", now)
	if err := store.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	td, ok := store.TurnDetail(batch.DecisionID)
	if !ok || td.StarterMemoria == nil || td.StarterMemoria.StarterBundleSHA256 != validStarterSHA {
		t.Fatalf("TurnDetail.StarterMemoria not populated: %+v", td.StarterMemoria)
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews with active StarterMemoria: %v", err)
	}

	// 3. Adversarial/tampered StarterMemoriaStatus MUST redact canaries, zero NaN/Inf,
	// force fail-closed on parent + specialists, and pass AuditAllPublicViews.
	adversarial := StarterMemoriaStatus{
		ObservedAt:           now.Add(time.Second),
		SchemaVersion:        "/etc/passwd/swm-123",
		BundleVersion:        "prompt:leak-version",
		Source:               "alice@example.com",
		LocalRoom:            "../escape",
		LocalRoomSHA256:      "swm-20261222-not-a-digest",
		StarterBundleSHA256:  "/usr/local/secret.json",
		StarterPayloadSHA256: "conv:97608ef1",
		AdvisoryMode:         "starter_active",
		Detail:               "failed at /home/user/secret.go for swm-20261222-xyz; deliberation: hidden",
		LocalEvidenceCount:   -5,
		RequestedPriorWeight: math.NaN(),
		EffectivePriorWeight: math.Inf(1),
		LocalTakeoverDecay:   -1.0,
		ShiftGuardFactor:     math.NaN(),
		Pinned:               true,
		Usable:               true,
		UsedStarter:          true,
		Abstained:            false,
		Specialists: []StarterSpecialistStatus{{
			Specialist:           "swm-20261222-spec",
			AdvisoryMode:         "starter_active",
			Detail:               "transcript: private bob@example.com",
			LocalEvidenceCount:   -2,
			EffectivePriorWeight: 12.0,
			UsedStarter:          true,
		}},
	}

	sanitized, err := store.RecordStarterMemoriaStatus(ctx, adversarial)
	if err != nil {
		t.Fatalf("RecordStarterMemoriaStatus adversarial: %v", err)
	}
	if !sanitized.Tampered || !sanitized.Abstained || sanitized.Usable || sanitized.UsedStarter ||
		sanitized.AdvisoryMode != "abstain" || sanitized.AbstainReason != "digest_mismatch" ||
		sanitized.EffectivePriorWeight != 0 || sanitized.LocalEvidenceCount != 0 {
		t.Fatalf("adversarial StarterMemoriaStatus did not fail closed: %+v", sanitized)
	}
	if sanitized.LocalRoomSHA256 != "" || sanitized.StarterBundleSHA256 != "" || sanitized.StarterPayloadSHA256 != "" {
		t.Fatalf("invalid digest fields were not stripped: %+v", sanitized)
	}
	if len(sanitized.Specialists) != 1 || sanitized.Specialists[0].UsedStarter || !sanitized.Specialists[0].Abstained ||
		sanitized.Specialists[0].EffectivePriorWeight != 0 || sanitized.Specialists[0].Specialist != OtherLabel {
		t.Fatalf("tampered parent did not fail-close specialist: %+v", sanitized.Specialists)
	}
	if sanitized.RedactedFields < 8 {
		t.Fatalf("expected >=8 redacted fields, got %d", sanitized.RedactedFields)
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews after adversarial StarterMemoriaStatus: %v", err)
	}
}

func TestDiagnosticsConcurrentRaceSafety(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 4, 30, 0, 0, time.UTC)
	store := NewStore(Config{MaxTurns: 16})
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[1].Snapshot
	baseBatch := fixtures.FivePlusSixty.Cases[1].ExpectedDecision

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				ts := now.Add(time.Duration(worker*100+i) * time.Millisecond)
				decID := fmt.Sprintf("dec-diag-%d-%d", worker, i)
				snap := baseSnap.Clone()
				snap.SnapshotID = "snap-" + decID
				snap.TriggerEventID = "ev-" + decID
				snap.ObservedAt = ts
				snapDigest, err := snap.CanonicalDigest()
				if err != nil {
					t.Errorf("CanonicalDigest: %v", err)
					return
				}
				batch := baseBatch
				batch.DecisionID = decID
				batch.SnapshotID = snap.SnapshotID
				batch.SnapshotDigest = snapDigest
				batch.TriggerEventID = snap.TriggerEventID
				batch.EvaluatedAt = ts.Add(2 * time.Millisecond)
				batch.EvaluationLatency = 2 * time.Millisecond
				batch.Deliberation = &contract.DeliberationSummary{
					Depth:            2,
					TriggeredBy:      "challenge_eligibility",
					StoppedBecause:   "stop_max_depth",
					ChallengeChanged: i%2 == 0,
					Passes: []contract.DeliberationPassTrace{
						{PassIndex: 1, QuestionKind: "propose", CandidateHash: strings.Repeat("b", 64), LatencyNs: 500_000},
						{PassIndex: 2, QuestionKind: "challenge", CandidateHash: strings.Repeat("c", 64), ChangedAction: i%2 == 0, LatencyNs: 700_000},
					},
				}
				batch.Dispositions.Progress.Status = contract.DispositionUnknown
				batch.Dispositions.Progress.BlockerOverlay = &contract.BlockerOverlay{
					Blocker:           contract.BlockerEvidence,
					Reason:            contract.ReasonCoverageGap,
					MissingFactRef:    "fact-hook-1",
					ScopedCoverageGap: true,
				}
				_ = store.RecordDecision(ctx, snap, batch)
				_ = store.RecordActionResult(ctx, contract.ActionResult{
					DecisionID:         decID,
					ActionID:           batch.Actions[0].ActionID,
					Status:             contract.ApplyApplied,
					Reason:             contract.ReasonNoChange,
					ActualClaimedCount: contract.ClaimCountPtr(0),
					ZeroClaimNoOp:      true,
					RejectionReasons: []contract.PairRejection{{
						TaskName:   "t-work",
						MemberName: "@worker-1",
						Reason:     contract.EligibilityRejectNoIdleWorker,
					}},
					RecordedAt: ts,
				})
				_, _ = store.RecordStarterMemoriaStatus(ctx, StarterMemoriaStatus{
					ObservedAt:           ts,
					SchemaVersion:        "nectere/starter-memoria/v1",
					BundleVersion:        "2026.12.22-v1",
					Source:               "embedded-pinned",
					LocalRoom:            "task-elapsed-v1",
					StarterBundleSHA256:  strings.Repeat("4", 64),
					AdvisoryMode:         "starter_active",
					LocalEvidenceCount:   i,
					RequestedPriorWeight: 12,
					EffectivePriorWeight: 12,
					Pinned:               true,
					Usable:               true,
					UsedStarter:          true,
				})
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				ov := store.Overview(0, 8)
				if ov.LatestCard != nil {
					_, _ = store.TurnDetail(ov.LatestCard.DecisionID)
				}
				_, _ = store.StarterMemoriaStatus()
				_ = store.MetricsSnapshot()
			}
		}()
	}
	wg.Wait()

	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews after concurrent diagnostic stress: %v", err)
	}
}
