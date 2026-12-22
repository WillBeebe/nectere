package contract

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

const frozenV1PolicySHA256 = "fc98ca470c9f0e1a0ef1fc43ae2062f0104d1984b5d68faa2b2057df67dd4c6b"

func TestDeliberationFariPolicyDigestMatchesSourceAndV1Frozen(t *testing.T) {
	targets, err := faribuild.LoadManifest("fari.deliberation.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest(fari.deliberation.gen.json): %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 manifest target, got %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest(deliberation.fari) failed: %v", err)
	}
	delibSHA := DeliberationPolicySourceSHA256()
	if !isLowerHex64(delibSHA) {
		t.Fatalf("invalid DeliberationPolicySourceSHA256 %q", delibSHA)
	}
	if got := PolicySourceSHA256(); got != frozenV1PolicySHA256 {
		t.Fatalf("frozen v1 PolicySourceSHA256 drifted: got %q, want %q", got, frozenV1PolicySHA256)
	}
	if delibSHA == PolicySourceSHA256() {
		t.Fatal("deliberation.fari digest unexpectedly collided with policy.fari digest")
	}

	loaded, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if len(loaded.FivePlusSixty.Cases) == 0 {
		t.Fatal("expected golden cases")
	}
	if got, want := VocabularyDigest(), loaded.FivePlusSixty.Cases[0].Snapshot.VocabularyDigest; got != want {
		t.Fatalf("frozen v1 VocabularyDigest drifted: got %q, want %q", got, want)
	}
}

func TestEligibilityRejectionReasonFariParityAndAdversarial(t *testing.T) {
	reasons := AllEligibilityRejectionReasons()
	want := []EligibilityRejectionReason{
		"race_won_elsewhere",
		"no_idle_worker",
		"role_mismatch",
		"prefix_mismatch",
		"agent_mismatch",
		"path_conflict",
		"quota_blocked",
		"pin_protected",
		"dependency_unmet",
		"capability_mismatch",
		"unknown",
	}
	if len(reasons) != len(want) {
		t.Fatalf("got %d reasons, want %d", len(reasons), len(want))
	}
	seen := make(map[EligibilityRejectionReason]bool, len(reasons))
	for i, r := range reasons {
		if r != want[i] {
			t.Errorf("reason[%d] = %q, want %q", i, r, want[i])
		}
		if seen[r] {
			t.Errorf("duplicate reason %q", r)
		}
		seen[r] = true
		if !r.Valid() {
			t.Errorf("canonical EligibilityRejectionReason %q rejected by Fari", r)
		}
	}
	for _, bad := range adversarialStrings() {
		if EligibilityRejectionReason(bad).Valid() {
			t.Errorf("adversarial EligibilityRejectionReason %q accepted", bad)
		}
	}
}

func refDeliberationTrigger(in DeliberationPolicyDeliberationTriggerInput) DeliberationTriggerAction {
	if !in.Enabled {
		return DeliberationTriggerSkipDisabled
	}
	if in.Fallback {
		return DeliberationTriggerSkipFallback
	}
	if in.IsEmptyCapacityRelease {
		return DeliberationTriggerSkipEmptyRelease
	}
	if in.HasSuspectWakeOrAssign && in.PriorZeroClaimSameHead && in.HasEligibilityProbe {
		return DeliberationTriggerChallengePriorZeroClaim
	}
	if in.HasSuspectWakeOrAssign && !in.PriorZeroClaimSameHead && in.HasEligibilityProbe {
		return DeliberationTriggerChallengeEligibility
	}
	if in.HasBlockerConflict {
		return DeliberationTriggerChallengeBlocker
	}
	if in.HasCompetingCandidates {
		return DeliberationTriggerChallengeAlternatives
	}
	if in.HasSuspectWakeOrAssign && in.PriorZeroClaimSameHead && !in.HasEligibilityProbe {
		return DeliberationTriggerSkipNoProbe
	}
	return DeliberationTriggerSinglePass
}

func TestFariDeliberationTriggerExhaustiveParity(t *testing.T) {
	for mask := 0; mask < (1 << 8); mask++ {
		in := DeliberationPolicyDeliberationTriggerInput{
			Enabled:                mask&(1<<0) != 0,
			Fallback:               mask&(1<<1) != 0,
			IsEmptyCapacityRelease: mask&(1<<2) != 0,
			HasSuspectWakeOrAssign: mask&(1<<3) != 0,
			PriorZeroClaimSameHead: mask&(1<<4) != 0,
			HasEligibilityProbe:    mask&(1<<5) != 0,
			HasBlockerConflict:     mask&(1<<6) != 0,
			HasCompetingCandidates: mask&(1<<7) != 0,
		}
		got, err := EvaluateDeliberationTrigger(in)
		if err != nil {
			t.Fatalf("mask=%#x unexpected error: %v", mask, err)
		}
		want := refDeliberationTrigger(in)
		if got.Action != want {
			t.Fatalf("mask=%#x (%+v): got %q, want %q", mask, in, got.Action, want)
		}
		if got.PolicySHA256 != DeliberationPolicySourceSHA256() {
			t.Fatalf("mask=%#x digest mismatch: got %q", mask, got.PolicySHA256)
		}
		if got.Reason == "" {
			t.Fatalf("mask=%#x empty reason", mask)
		}
	}

	// Explicit domain invariants:
	// 1) Empty capacity release never triggers a second pass.
	emptyRel, err := EvaluateDeliberationTrigger(DeliberationPolicyDeliberationTriggerInput{
		Enabled:                true,
		IsEmptyCapacityRelease: true,
		HasSuspectWakeOrAssign: true,
		PriorZeroClaimSameHead: true,
		HasEligibilityProbe:    true,
	})
	if err != nil || emptyRel.Action.ShouldChallenge() || emptyRel.Action != DeliberationTriggerSkipEmptyRelease {
		t.Fatalf("empty capacity release must skip second pass: got %+v err=%v", emptyRel, err)
	}
	// 2) Prior zero-claim receipt triggers challenge (ask why), never veto.
	priorZero, err := EvaluateDeliberationTrigger(DeliberationPolicyDeliberationTriggerInput{
		Enabled:                true,
		HasSuspectWakeOrAssign: true,
		PriorZeroClaimSameHead: true,
		HasEligibilityProbe:    true,
	})
	if err != nil || !priorZero.Action.ShouldChallenge() || priorZero.Action != DeliberationTriggerChallengePriorZeroClaim {
		t.Fatalf("prior zero-claim with probe must challenge: got %+v err=%v", priorZero, err)
	}
	// 3) Ordinary clean turn stays single pass.
	clean, err := EvaluateDeliberationTrigger(DeliberationPolicyDeliberationTriggerInput{Enabled: true})
	if err != nil || clean.Action.ShouldChallenge() || clean.Action != DeliberationTriggerSinglePass {
		t.Fatalf("clean turn must stay single pass: got %+v err=%v", clean, err)
	}
}

func refDeliberationStop(in DeliberationPolicyDeliberationStopInput) DeliberationStopAction {
	switch {
	case in.DeadlineExceeded:
		return DeliberationStopDeadline
	case in.BudgetExhausted:
		return DeliberationStopBudget
	case in.MaxDepthReached:
		return DeliberationStopMaxDepth
	case in.RaceWonElsewhere:
		return DeliberationStopRaceWonElsewhere
	case in.RepeatedCandidate:
		return DeliberationStopRepeatedCandidate
	case in.NoAdmissibleAlternative:
		return DeliberationStopNoAlternative
	case in.UnchangedEvidence && !in.HasDistinctAlternative:
		return DeliberationStopUnchangedEvidence
	case !in.UnchangedEvidence && in.HasNewEvidence:
		return DeliberationContinue
	case in.HasDistinctAlternative:
		return DeliberationContinue
	default:
		return DeliberationStopUnchangedEvidence
	}
}

func TestFariDeliberationStopExhaustiveParity(t *testing.T) {
	for mask := 0; mask < (1 << 9); mask++ {
		in := DeliberationPolicyDeliberationStopInput{
			DeadlineExceeded:        mask&(1<<0) != 0,
			BudgetExhausted:         mask&(1<<1) != 0,
			MaxDepthReached:         mask&(1<<2) != 0,
			RaceWonElsewhere:        mask&(1<<3) != 0,
			UnchangedEvidence:       mask&(1<<4) != 0,
			RepeatedCandidate:       mask&(1<<5) != 0,
			NoAdmissibleAlternative: mask&(1<<6) != 0,
			HasNewEvidence:          mask&(1<<7) != 0,
			HasDistinctAlternative:  mask&(1<<8) != 0,
		}
		got, err := EvaluateDeliberationStop(in)
		if err != nil {
			t.Fatalf("mask=%#x unexpected error: %v", mask, err)
		}
		want := refDeliberationStop(in)
		if got.Action != want {
			t.Fatalf("mask=%#x (%+v): got %q, want %q", mask, in, got.Action, want)
		}
		if got.Action.ShouldStop() != (want != DeliberationContinue) {
			t.Fatalf("mask=%#x ShouldStop mismatch", mask)
		}
	}

	// Offline distinct candidate search continues even on unchanged snapshot evidence.
	offline, err := EvaluateDeliberationStop(DeliberationPolicyDeliberationStopInput{
		UnchangedEvidence:      true,
		HasDistinctAlternative: true,
	})
	if err != nil || offline.Action.ShouldStop() {
		t.Fatalf("offline distinct alternative search must continue: got %+v err=%v", offline, err)
	}
	// Repeating unchanged evidence with no distinct alternative stops immediately.
	repeat, err := EvaluateDeliberationStop(DeliberationPolicyDeliberationStopInput{
		UnchangedEvidence:      true,
		HasDistinctAlternative: false,
	})
	if err != nil || !repeat.Action.ShouldStop() || repeat.Action != DeliberationStopUnchangedEvidence {
		t.Fatalf("unchanged evidence without alternatives must stop: got %+v err=%v", repeat, err)
	}
}

func refScopedProgressStatus(in DeliberationPolicyScopedProgressStatusInput) ScopedProgressOutcome {
	if in.ScopedCoverageGap && !in.HasVerifiedProgress {
		if in.BlockerPresent {
			return ScopedProgressUnknownWithBlocker
		}
		return ScopedProgressUnknown
	}
	if (in.ScopedCoverageGap || in.GlobalCoverageGap) && in.ProposedSpeculativeOrSettlement {
		if in.BlockerPresent {
			return ScopedProgressUnknownWithBlocker
		}
		return ScopedProgressUnknown
	}
	if !in.IsNonTurnTrigger && !in.EventCoverageKnown && !in.ScopedCoverageGap && in.GlobalCoverageGap && !in.HasVerifiedProgress {
		if in.BlockerPresent {
			return ScopedProgressUnknownWithBlocker
		}
		return ScopedProgressUnknown
	}
	if in.BlockerPresent {
		return ScopedProgressBlocked
	}
	if !in.HasVerifiedProgress && in.FailedOrInterrupted {
		return ScopedProgressBlocked
	}
	if !in.HasVerifiedProgress && in.StalledChatter {
		return ScopedProgressBlocked
	}
	return ScopedProgressKeep
}

func TestFariScopedProgressStatusExhaustiveParity(t *testing.T) {
	for mask := 0; mask < (1 << 9); mask++ {
		in := DeliberationPolicyScopedProgressStatusInput{
			IsNonTurnTrigger:                mask&(1<<0) != 0,
			EventCoverageKnown:              mask&(1<<1) != 0,
			ScopedCoverageGap:               mask&(1<<2) != 0,
			GlobalCoverageGap:               mask&(1<<3) != 0,
			ProposedSpeculativeOrSettlement: mask&(1<<4) != 0,
			HasVerifiedProgress:             mask&(1<<5) != 0,
			BlockerPresent:                  mask&(1<<6) != 0,
			FailedOrInterrupted:             mask&(1<<7) != 0,
			StalledChatter:                  mask&(1<<8) != 0,
		}
		got, err := EvaluateScopedProgressStatus(in)
		if err != nil {
			t.Fatalf("mask=%#x unexpected error: %v", mask, err)
		}
		want := refScopedProgressStatus(in)
		if got.Outcome != want {
			t.Fatalf("mask=%#x (%+v): got %q, want %q", mask, in, got.Outcome, want)
		}
		if got.Status != want.DispositionStatus() {
			t.Fatalf("mask=%#x status mismatch: got %q, want %q", mask, got.Status, want.DispositionStatus())
		}
	}

	// Non-turn capacity release under unrelated host gap is NOT masked as unknown.
	nonTurn, err := EvaluateScopedProgressStatus(DeliberationPolicyScopedProgressStatusInput{
		IsNonTurnTrigger:  true,
		GlobalCoverageGap: true,
	})
	if err != nil || nonTurn.Outcome != ScopedProgressKeep || nonTurn.Status != DispositionKeep {
		t.Fatalf("non-turn trigger under unrelated gap should be keep: got %+v err=%v", nonTurn, err)
	}

	// Covered runtime+role under unrelated host gap reports explicit local blocker.
	coveredBlocker, err := EvaluateScopedProgressStatus(DeliberationPolicyScopedProgressStatusInput{
		EventCoverageKnown: true,
		ScopedCoverageGap:  false,
		GlobalCoverageGap:  true,
		BlockerPresent:     true,
	})
	if err != nil || coveredBlocker.Outcome != ScopedProgressBlocked || coveredBlocker.Status != DispositionBlocked {
		t.Fatalf("covered runtime+role blocker must not be masked by unrelated gap: got %+v err=%v", coveredBlocker, err)
	}

	// Scoped gap + local blocker preserves unknown AND flags BlockerOverlay.
	gapBlocker, err := EvaluateScopedProgressStatus(DeliberationPolicyScopedProgressStatusInput{
		EventCoverageKnown: true,
		ScopedCoverageGap:  true,
		GlobalCoverageGap:  true,
		BlockerPresent:     true,
	})
	if err != nil || gapBlocker.Outcome != ScopedProgressUnknownWithBlocker ||
		gapBlocker.Status != DispositionUnknown || !gapBlocker.Outcome.PreserveBlockerOverlay() {
		t.Fatalf("scoped gap + blocker must preserve unknown + overlay: got %+v err=%v", gapBlocker, err)
	}

	// Missing failure hook alone is NOT proof of failure (unknown, never blocked).
	missingHook, err := EvaluateScopedProgressStatus(DeliberationPolicyScopedProgressStatusInput{
		EventCoverageKnown: true,
		ScopedCoverageGap:  true,
		GlobalCoverageGap:  true,
	})
	if err != nil || missingHook.Outcome != ScopedProgressUnknown || missingHook.Status != DispositionUnknown {
		t.Fatalf("missing hook alone must yield unknown, not blocked: got %+v err=%v", missingHook, err)
	}

	// Speculative/settlement proposals stay unknown under any host coverage gap, even with verified progress.
	specGap, err := EvaluateScopedProgressStatus(DeliberationPolicyScopedProgressStatusInput{
		EventCoverageKnown:              true,
		ScopedCoverageGap:               false,
		GlobalCoverageGap:               true,
		ProposedSpeculativeOrSettlement: true,
		HasVerifiedProgress:             true,
	})
	if err != nil || specGap.Status != DispositionUnknown {
		t.Fatalf("speculative/settlement with incomplete swarm coverage must stay unknown: got %+v err=%v", specGap, err)
	}
}

func TestAssessScopedCoverageAndCogitoBlockerOverlay(t *testing.T) {
	coverage := []DriverCoverageStatus{
		{
			Runtime:          RuntimeCodex,
			MemberRole:       RoleWorker,
			SupportsPreTurn:  true,
			SupportsPostTurn: false,
			SupportsFailure:  false,
			SupportsCancel:   false,
			CoverageGap:      true,
			GapReason:        ReasonCoverageGap,
		},
		{
			Runtime:          RuntimeAntigravity,
			MemberRole:       RoleWorker,
			SupportsPreTurn:  true,
			SupportsPostTurn: true,
			SupportsFailure:  true,
			SupportsCancel:   true,
			CoverageGap:      false,
		},
		{
			Runtime:          RuntimeClaude,
			MemberRole:       RoleWorker,
			SupportsPreTurn:  true,
			SupportsPostTurn: true,
			SupportsFailure:  false,
			SupportsCancel:   false,
			CoverageGap:      false, // intentionally false to test phase-specific check
		},
	}

	// 1. Covered Antigravity worker event is not masked by Codex gap.
	agEv := &TurnEvent{
		Runtime:    RuntimeAntigravity,
		MemberRole: RoleWorker,
		Phase:      PhasePostTurn,
	}
	a1 := AssessScopedCoverage(PhasePostTurn, agEv, coverage)
	if !a1.EventCoverageKnown || a1.ScopedCoverageGap || !a1.GlobalCoverageGap || a1.IsNonTurnTrigger {
		t.Fatalf("unexpected assessment for covered Antigravity worker: %+v", a1)
	}

	// 2. Codex worker event hits its own scoped coverage gap.
	cxEv := &TurnEvent{
		Runtime:    RuntimeCodex,
		MemberRole: RoleWorker,
		Phase:      PhasePostTurn,
	}
	a2 := AssessScopedCoverage(PhasePostTurn, cxEv, coverage)
	if !a2.EventCoverageKnown || !a2.ScopedCoverageGap || !a2.GlobalCoverageGap || a2.GapReason != ReasonCoverageGap {
		t.Fatalf("unexpected assessment for gapped Codex worker: %+v", a2)
	}

	// 3. Claude worker on PhaseFailed fails closed because SupportsFailure == false.
	clEv := &TurnEvent{
		Runtime:    RuntimeClaude,
		MemberRole: RoleWorker,
		Phase:      PhaseFailed,
	}
	a3 := AssessScopedCoverage(PhaseFailed, clEv, coverage)
	if !a3.EventCoverageKnown || !a3.ScopedCoverageGap {
		t.Fatalf("expected scoped gap for unsupported failure hook: %+v", a3)
	}

	// 4. Non-turn capacity release without MissingHook has no scoped gap.
	a4 := AssessScopedCoverage(PhaseCapacityRelease, nil, coverage)
	if !a4.IsNonTurnTrigger || a4.ScopedCoverageGap || !a4.GlobalCoverageGap {
		t.Fatalf("unexpected assessment for non-turn capacity release: %+v", a4)
	}

	// 5. MissingHook on an event forces ScopedCoverageGap even for non-turn trigger.
	mhEv := &TurnEvent{
		Runtime:           RuntimeAntigravity,
		MemberRole:        RoleWorker,
		Phase:             PhaseCapacityRelease,
		MissingHook:       true,
		CoverageGapReason: ReasonMissingEvidence,
	}
	a5 := AssessScopedCoverage(PhaseCapacityRelease, mhEv, coverage)
	if !a5.ScopedCoverageGap || a5.GapReason != ReasonMissingEvidence {
		t.Fatalf("MissingHook must force scoped coverage gap: %+v", a5)
	}

	// 6. CogitoObservation blocker overlay projection.
	obsNone := CogitoObservation{Blocker: BlockerNone}
	if obsNone.HasBlocker() || obsNone.ToBlockerOverlay(ReasonWaitingCapacity, true, true) != nil {
		t.Fatal("BlockerNone must not produce a BlockerOverlay")
	}
	obsBlocked := CogitoObservation{
		Blocker:        BlockerEvidence,
		BlockerReason:  ReasonMissingEvidence,
		MissingFactRef: "fact-missing-01",
	}
	if !obsBlocked.HasBlocker() {
		t.Fatal("expected HasBlocker() == true")
	}
	ov := obsBlocked.ToBlockerOverlay(ReasonCoverageGap, true, true)
	if ov == nil || ov.Blocker != BlockerEvidence || ov.Reason != ReasonMissingEvidence ||
		ov.MissingFactRef != "fact-missing-01" || !ov.ScopedCoverageGap || !ov.EventCoverageKnown {
		t.Fatalf("unexpected ToBlockerOverlay result: %+v", ov)
	}
	if err := ov.Validate(); err != nil {
		t.Fatalf("projected BlockerOverlay failed validation: %v", err)
	}
}

func TestDeliberationTypesValidationAndPublicSafety(t *testing.T) {
	// PairRejection validation
	goodPR := PairRejection{
		TaskName:   "t1_parse",
		MemberName: "worker-1",
		Reason:     EligibilityRejectRoleMismatch,
		Detail:     "worker role verifier does not match required worker",
	}
	if err := goodPR.Validate(); err != nil {
		t.Fatalf("valid PairRejection rejected: %v", err)
	}
	if err := (PairRejection{Reason: EligibilityRejectNoIdleWorker}).Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("empty task_name should fail with ErrInvalidDecision, got %v", err)
	}
	if err := (PairRejection{TaskName: "t1", Reason: "bogus"}).Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("invalid reason should fail with ErrInvalidDecision, got %v", err)
	}
	if err := (PairRejection{TaskName: "t1", Reason: EligibilityRejectPathConflict, Detail: "conflict in /usr/local/secret"}).Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("raw host path in PairRejection.Detail must fail with ErrPublicSafetyViolation, got %v", err)
	}

	// CandidateEligibility validation and Clone
	ce := CandidateEligibility{
		TaskName:        "t1_parse",
		TaskGen:         1,
		EligibleWorkers: []string{"worker-2"},
		RejectedPairs:   []PairRejection{goodPR},
	}
	if err := ce.Validate(); err != nil || !ce.HasEligibleWorker() {
		t.Fatalf("valid CandidateEligibility failed: err=%v hasEligible=%v", err, ce.HasEligibleWorker())
	}
	ceClone := ce.Clone()
	ceClone.EligibleWorkers[0] = "mutated"
	if ce.EligibleWorkers[0] != "worker-2" {
		t.Fatal("CandidateEligibility.Clone did not deep-copy EligibleWorkers")
	}
	badRace := CandidateEligibility{
		TaskName:         "t1_parse",
		TaskGen:          1,
		EligibleWorkers:  []string{"worker-2"},
		RaceWonElsewhere: true,
	}
	if err := badRace.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("race_won_elsewhere + eligible_workers must fail, got %v", err)
	}
	wonElsewhere := CandidateEligibility{TaskName: "t1_parse", TaskGen: 1, RaceWonElsewhere: true}
	if err := wonElsewhere.Validate(); err != nil || wonElsewhere.HasEligibleWorker() {
		t.Fatalf("valid race_won_elsewhere failed: err=%v hasEligible=%v", err, wonElsewhere.HasEligibleWorker())
	}

	// DeliberationPassTrace & DeliberationSummary validation
	validSummary := DeliberationSummary{
		Depth:            2,
		TriggeredBy:      string(DeliberationTriggerChallengePriorZeroClaim),
		StoppedBecause:   string(DeliberationStopMaxDepth),
		ChallengeChanged: true,
		Passes: []DeliberationPassTrace{
			{
				PassIndex:     1,
				QuestionKind:  "propose_batch",
				CandidateHash: "a1b2c3d4",
				LatencyNs:     250000,
			},
			{
				PassIndex:      2,
				QuestionKind:   "ask_eligibility",
				NewEvidenceRef: "elig-probe-01",
				CandidateHash:  "e5f6a7b8",
				StopReason:     string(DeliberationStopMaxDepth),
				ChangedAction:  true,
				LatencyNs:      180000,
			},
		},
	}
	if err := validSummary.Validate(); err != nil {
		t.Fatalf("valid DeliberationSummary rejected: %v", err)
	}
	sClone := validSummary.Clone()
	sClone.Passes[0].QuestionKind = "mutated"
	if validSummary.Passes[0].QuestionKind != "propose_batch" {
		t.Fatal("DeliberationSummary.Clone did not deep-copy Passes")
	}

	badSummaries := []struct {
		name string
		s    DeliberationSummary
		want error
	}{
		{"negative depth", DeliberationSummary{Depth: -1}, ErrInvalidDecision},
		{"depth smaller than passes", DeliberationSummary{Depth: 1, Passes: validSummary.Passes}, ErrInvalidDecision},
		{"challenge_changed with depth 1", DeliberationSummary{Depth: 1, ChallengeChanged: true}, ErrInvalidDecision},
		{"non-increasing pass index", DeliberationSummary{Depth: 2, Passes: []DeliberationPassTrace{{PassIndex: 1, QuestionKind: "a"}, {PassIndex: 1, QuestionKind: "b"}}}, ErrInvalidDecision},
		{"pass index exceeds depth", DeliberationSummary{Depth: 2, Passes: []DeliberationPassTrace{{PassIndex: 3, QuestionKind: "a"}}}, ErrInvalidDecision},
		{"negative pass latency", DeliberationSummary{Depth: 1, Passes: []DeliberationPassTrace{{PassIndex: 1, QuestionKind: "a", LatencyNs: -1}}}, ErrInvalidDecision},
		{"unsafe path in evidence ref", DeliberationSummary{Depth: 1, Passes: []DeliberationPassTrace{{PassIndex: 1, QuestionKind: "a", NewEvidenceRef: "/tmp/leak"}}}, ErrPublicSafetyViolation},
		{"unsafe swarm id in triggered_by", DeliberationSummary{Depth: 1, TriggeredBy: "swm-12345"}, ErrPublicSafetyViolation},
		{"unsafe email in stopped_because", DeliberationSummary{Depth: 1, StoppedBecause: "user@example.com"}, ErrPublicSafetyViolation},
	}
	for _, tc := range badSummaries {
		if err := tc.s.Validate(); !errors.Is(err, tc.want) {
			t.Errorf("%s: got err=%v, want %v", tc.name, err, tc.want)
		}
	}

	// BlockerOverlay validation
	goodOverlay := BlockerOverlay{
		Blocker:            BlockerCompute,
		Reason:             ReasonWaitingCapacity,
		MissingFactRef:     "cap-fact-01",
		ScopedCoverageGap:  true,
		EventCoverageKnown: true,
	}
	if err := goodOverlay.Validate(); err != nil {
		t.Fatalf("valid BlockerOverlay rejected: %v", err)
	}
	if err := (BlockerOverlay{Blocker: BlockerNone, Reason: ReasonOK}).Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("BlockerNone overlay must fail, got %v", err)
	}
	if err := (BlockerOverlay{Blocker: BlockerCompute, Reason: "bad_reason"}).Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("invalid overlay reason must fail, got %v", err)
	}
	if err := (BlockerOverlay{Blocker: BlockerEvidence, Reason: ReasonMissingEvidence, MissingFactRef: "../etc/passwd"}).Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("unsafe MissingFactRef must fail with ErrPublicSafetyViolation, got %v", err)
	}
}

func TestAdditiveOmitemptyFieldsJSONRoundTripAndBackwardCompat(t *testing.T) {
	now := time.Date(2026, 12, 22, 3, 0, 0, 0, time.UTC)

	// 1. Omitted new fields produce zero new JSON keys (v1 wire compatibility).
	baseDisp := DimensionDisposition{
		Dimension: DimProgress,
		Status:    DispositionKeep,
		Reason:    ReasonOK,
		Summary:   "healthy",
	}
	rawDisp, err := json.Marshal(baseDisp)
	if err != nil {
		t.Fatalf("marshal baseDisp: %v", err)
	}
	if strings.Contains(string(rawDisp), "blocker_overlay") {
		t.Fatalf("omitted blocker_overlay leaked into JSON: %s", rawDisp)
	}

	baseRes := ActionResult{
		DecisionID: "dec-1",
		ActionID:   "act-1",
		Status:     ApplyApplied,
		Reason:     ReasonOK,
		RecordedAt: now,
	}
	if err := baseRes.Validate(); err != nil || baseRes.IsZeroClaimNoOp() {
		t.Fatalf("base ActionResult unexpected: err=%v zeroNoOp=%v", err, baseRes.IsZeroClaimNoOp())
	}
	rawRes, err := json.Marshal(baseRes)
	if err != nil {
		t.Fatalf("marshal baseRes: %v", err)
	}
	for _, key := range []string{"actual_claimed_count", "zero_claim_no_op", "rejection_reasons"} {
		if strings.Contains(string(rawRes), key) {
			t.Fatalf("omitted %s leaked into ActionResult JSON: %s", key, rawRes)
		}
	}

	// 2. Populated additive fields round-trip accurately, including explicit *int(0).
	zeroClaimRes := ActionResult{
		DecisionID:         "dec-2",
		ActionID:           "act-wake-1",
		Status:             ApplyApplied,
		Reason:             ReasonNoChange,
		ActualClaimedCount: ClaimCountPtr(0),
		ZeroClaimNoOp:      true,
		RejectionReasons: []PairRejection{
			{
				TaskName:   "t_ready",
				MemberName: "worker-1",
				Reason:     EligibilityRejectPrefixMismatch,
				Detail:     "task prefix does not match worker filter",
			},
		},
		RecordedAt: now,
	}
	if err := zeroClaimRes.Validate(); err != nil || !zeroClaimRes.IsZeroClaimNoOp() {
		t.Fatalf("zeroClaimRes invalid: err=%v zeroNoOp=%v", err, zeroClaimRes.IsZeroClaimNoOp())
	}
	rawZero, err := json.Marshal(zeroClaimRes)
	if err != nil {
		t.Fatalf("marshal zeroClaimRes: %v", err)
	}
	if !strings.Contains(string(rawZero), `"actual_claimed_count":0`) {
		t.Fatalf("explicit zero actual_claimed_count missing from JSON: %s", rawZero)
	}
	var rtZero ActionResult
	if err := json.Unmarshal(rawZero, &rtZero); err != nil {
		t.Fatalf("unmarshal zeroClaimRes: %v", err)
	}
	if rtZero.ActualClaimedCount == nil || *rtZero.ActualClaimedCount != 0 || !rtZero.ZeroClaimNoOp || len(rtZero.RejectionReasons) != 1 {
		t.Fatalf("zeroClaimRes round-trip mismatch: %+v", rtZero)
	}

	// Validation catches negative claim counts and contradictory zero_claim_no_op.
	negRes := zeroClaimRes
	negRes.ActualClaimedCount = ClaimCountPtr(-1)
	if err := negRes.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("negative actual_claimed_count must fail, got %v", err)
	}
	contraRes := zeroClaimRes
	contraRes.ActualClaimedCount = ClaimCountPtr(2)
	contraRes.ZeroClaimNoOp = true
	if err := contraRes.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("contradictory zero_claim_no_op with count=2 must fail, got %v", err)
	}

	// 3. DecisionBatch round-trip with DeliberationSummary and Progress.BlockerOverlay.
	loaded, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	batch := loaded.FivePlusSixty.Cases[0].ExpectedDecision
	batch.Dispositions.Progress = DimensionDisposition{
		Dimension: DimProgress,
		Status:    DispositionUnknown,
		Reason:    ReasonCoverageGap,
		Summary:   "scoped coverage gap; local compute blocker preserved in overlay",
		BlockerOverlay: &BlockerOverlay{
			Blocker:            BlockerCompute,
			Reason:             ReasonWaitingCapacity,
			MissingFactRef:     "pool-cap-01",
			ScopedCoverageGap:  true,
			EventCoverageKnown: true,
		},
	}
	batch.Deliberation = &DeliberationSummary{
		Depth:            2,
		TriggeredBy:      string(DeliberationTriggerChallengeEligibility),
		StoppedBecause:   string(DeliberationStopMaxDepth),
		ChallengeChanged: true,
		Passes: []DeliberationPassTrace{
			{PassIndex: 1, QuestionKind: "propose_batch", CandidateHash: "1111aaaa", LatencyNs: 120000},
			{PassIndex: 2, QuestionKind: "ask_eligibility", NewEvidenceRef: "elig-01", CandidateHash: "2222bbbb", StopReason: string(DeliberationStopMaxDepth), ChangedAction: true, LatencyNs: 90000},
		},
	}
	if err := batch.Validate(); err != nil {
		t.Fatalf("augmented DecisionBatch rejected: %v", err)
	}
	rawBatch, err := json.Marshal(batch)
	if err != nil {
		t.Fatalf("marshal augmented DecisionBatch: %v", err)
	}
	var rtBatch DecisionBatch
	if err := json.Unmarshal(rawBatch, &rtBatch); err != nil {
		t.Fatalf("unmarshal augmented DecisionBatch: %v", err)
	}
	if err := rtBatch.Validate(); err != nil {
		t.Fatalf("round-tripped DecisionBatch invalid: %v", err)
	}
	if rtBatch.Deliberation == nil || rtBatch.Deliberation.Depth != 2 || len(rtBatch.Deliberation.Passes) != 2 {
		t.Fatalf("round-tripped Deliberation mismatch: %+v", rtBatch.Deliberation)
	}
	if rtBatch.Dispositions.Progress.BlockerOverlay == nil || rtBatch.Dispositions.Progress.BlockerOverlay.Blocker != BlockerCompute {
		t.Fatalf("round-tripped BlockerOverlay mismatch: %+v", rtBatch.Dispositions.Progress.BlockerOverlay)
	}

	// 4. Safety invariant: DispositionUnknown + BlockerOverlay STILL blocks speculative/settlement actions!
	specBatch := batch
	specBatch.Actions = []Action{
		{
			ActionID:      "act-settle-1",
			Kind:          ActionProposeSettlement,
			Dimension:     DimCompletion,
			Subject:       ActionSubject{GroupID: "swarm"},
			AuthorityMode: AuthorityProposalOnly,
			Reason:        ReasonOK,
		},
	}
	if err := specBatch.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("propose_settlement must remain forbidden under DispositionUnknown even with BlockerOverlay, got %v", err)
	}

	// 5. Public safety on DecisionCard propagates into BlockerOverlay.
	card := DecisionCard{
		DecisionID:     batch.DecisionID,
		TurnSequence:   1,
		Phase:          PhasePostTurn,
		PolicyVersion:  batch.PolicyVersion,
		Dispositions:   batch.Dispositions,
		OutcomeSummary: "progress unknown with explicit local blocker overlay",
	}
	card.Dispositions.Progress.BlockerOverlay = &BlockerOverlay{
		Blocker:        BlockerEvidence,
		Reason:         ReasonMissingEvidence,
		MissingFactRef: "/usr/local/private/fact",
	}
	if err := card.ValidatePublicSafe(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("DecisionCard.ValidatePublicSafe must reject raw host path in BlockerOverlay, got %v", err)
	}
}
