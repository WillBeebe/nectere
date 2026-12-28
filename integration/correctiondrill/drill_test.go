package correctiondrill

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	basehandoff "github.com/WillBeebe/cogitamus/base/handoff"
	"github.com/WillBeebe/cogitamus/handoff"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

func TestL03EndToEndCorrectionDrillAndFixtureReplay(t *testing.T) {
	ctx := context.Background()
	inputPath := filepath.Join("testdata", "drill_input.json")
	expectedPath := filepath.Join("testdata", "drill_expected.json")

	input, err := LoadDrillInput(inputPath)
	if err != nil {
		t.Fatalf("LoadDrillInput: %v", err)
	}

	// Execute TWO independent cold replays in completely separate directories.
	got1, err := RunDrill(ctx, t.TempDir(), input)
	if err != nil {
		t.Fatalf("RunDrill(cold #1): %v", err)
	}
	got2, err := RunDrill(ctx, t.TempDir(), input)
	if err != nil {
		t.Fatalf("RunDrill(cold #2): %v", err)
	}
	if err := CompareDrillReports(got1, got2); err != nil {
		t.Fatalf("cold replay #1 vs #2 diverged: %v", err)
	}
	b1, err := json.MarshalIndent(got1, "", "  ")
	if err != nil {
		t.Fatalf("marshal got1: %v", err)
	}
	b2, err := json.MarshalIndent(got2, "", "  ")
	if err != nil {
		t.Fatalf("marshal got2: %v", err)
	}
	if string(b1) != string(b2) {
		t.Fatal("two cold replays produced non-identical canonical JSON bytes")
	}

	// Compare cold replay against the checked-in expected output fixture bit-for-bit.
	wantRaw, err := os.ReadFile(expectedPath)
	if err != nil {
		t.Fatalf("read expected fixture %s: %v", expectedPath, err)
	}
	want, err := LoadDrillExpected(expectedPath)
	if err != nil {
		t.Fatalf("LoadDrillExpected: %v", err)
	}
	if err := CompareDrillReports(want, got1); err != nil {
		t.Fatalf("cold replay diverged from expected fixture: %v", err)
	}
	if strings.TrimSpace(string(wantRaw)) != strings.TrimSpace(string(b1)) {
		t.Fatalf("cold replay JSON bytes differ from checked-in %s", expectedPath)
	}

	// Assert key L03 HOSTS.md:81-91 invariants explicitly.
	wantInvalidated := []string{"alpha-b1", "alpha-b2"}
	if !slices.Equal(got1.Sets.InvalidatedViews, wantInvalidated) {
		t.Fatalf("invalidated_views = %v, want %v", got1.Sets.InvalidatedViews, wantInvalidated)
	}
	wantUnchanged := []string{"beta-b1"}
	if !slices.Equal(got1.Sets.UnchangedBranches, wantUnchanged) {
		t.Fatalf("unchanged_branches = %v, want %v", got1.Sets.UnchangedBranches, wantUnchanged)
	}
	if got1.L01.BetaRefreshCount != 0 || got1.E01.BetaFactsRecorded != 0 || got1.E01.BetaWakesEmitted != 0 {
		t.Fatalf("beta must receive zero refreshes/facts/wakes: l01=%+v e01=%+v", got1.L01, got1.E01)
	}
	if got1.L01.RetainedSubscriptionsOnClose != 0 {
		t.Fatalf("expected 0 retained L01 subscriptions on shutdown, got %d", got1.L01.RetainedSubscriptionsOnClose)
	}
	if !got1.L01.StalePrePinRejected || !got1.L01.GenerationRollbackRejected {
		t.Fatalf("expected stale pre-correction pin and gen rollback rejected: %+v", got1.L01)
	}
	if !got1.L02.NoSilentLastKnownGood || !got1.L02.HistoricalReplayMarked || !got1.L02.FrozenWeightsUnchanged || !got1.L02.VoteBankIsolationVerified || !got1.L02.ZeroObservedCountMutation {
		t.Fatalf("L02 invariant failure: %+v", got1.L02)
	}
	if got1.Partition.ClaimedInstantCrossHostInvalidation || !got1.Partition.PartitionUncertainty || !got1.Partition.AbstainedWhilePartitioned || !got1.Partition.UnverifiedReuseRejected || !got1.Partition.VerifiedVersionRecovered {
		t.Fatalf("partition honesty failure: %+v", got1.Partition)
	}
	if !got1.Faults.LostWakeConvergedNoDupes ||
		got1.Faults.ExpiredLessonAbstainReason != handoff.ReasonStaleRevision ||
		!got1.Faults.ExpiredLessonNoFallback ||
		!got1.Faults.EarlyReceiptRejectedCleanly ||
		!got1.Faults.EarlyReceiptSettledAfterDispatch ||
		!got1.Faults.LateReceiptSettledOriginalID ||
		!got1.Faults.LateReceiptDidNotAuthorizeNew ||
		!got1.Faults.DeniedGrantZeroEffects ||
		!got1.Faults.DeniedGrantRefusalRecorded ||
		!got1.Faults.UncertainSlotHeldReservation ||
		!got1.Faults.UncertainSlotNewWorkNonConflict ||
		!got1.Faults.UncertainSlotZeroDuplicateCost ||
		!got1.Faults.RestartRecoveredDurableState {
		t.Fatalf("fault matrix failure: %+v", got1.Faults)
	}
	if !got1.CleanRebuild.EvidenceHeadMatches || !got1.CleanRebuild.ClaimDigestsMatch ||
		!got1.CleanRebuild.L01CountsMatch || !got1.CleanRebuild.L01PinMatches ||
		!got1.CleanRebuild.L02ActiveMatches || !got1.CleanRebuild.BranchStatesMatch ||
		!got1.CleanRebuild.NoTrainingLeakage || !got1.CleanRebuild.NoDuplicateCost ||
		!got1.CleanRebuild.NoSilentLastKnownGood || got1.CleanRebuild.FirstMismatchIfAny != "" {
		t.Fatalf("clean rebuild equivalence failure: %+v", got1.CleanRebuild)
	}

	// Verify V01 shared diamond visits alpha-join ONCE with BOTH causes [alpha-left, alpha-right]
	// and distinguishes updated_current alpha-root from stale_descendant nodes.
	if got1.V01PagesRead < 3 {
		t.Fatalf("expected multi-page V01 diff (page_size=2 over 6 claims), got %d pages", got1.V01PagesRead)
	}
	if got1.V01Changes[0].ClaimID != "alpha-root" || !got1.V01Changes[0].Current || got1.V01Changes[0].Kind != "updated_current" {
		t.Fatalf("expected alpha-root updated_current first, got %+v", got1.V01Changes[0])
	}
	joinSeen := 0
	for _, ch := range got1.V01Changes {
		if strings.HasPrefix(ch.ClaimID, "beta-") {
			t.Fatalf("unrelated beta claim %q appeared in alpha V01 diff", ch.ClaimID)
		}
		if ch.ClaimID == "alpha-join" {
			joinSeen++
			if !slices.Equal(ch.ImmediateCauses, []string{"alpha-left", "alpha-right"}) {
				t.Fatalf("alpha-join immediate causes = %v, want [alpha-left alpha-right]", ch.ImmediateCauses)
			}
		}
	}
	if joinSeen != 1 {
		t.Fatalf("expected alpha-join visited exactly once in V01 diff, got %d", joinSeen)
	}

	t.Logf("L03 EXACT SETS:\n  invalidated_views=%v\n  revisited_decisions=%v\n  emitted_slots=%v\n  settled_effects=%v\n  held_uncertain_slots=%v\n  unchanged_branches=%v",
		got1.Sets.InvalidatedViews, got1.Sets.RevisitedDecisions, got1.Sets.EmittedSlots,
		got1.Sets.SettledEffects, got1.Sets.HeldUncertainSlots, got1.Sets.UnchangedBranches)
	t.Logf("L03 CLEAN REBUILD EQUIVALENCE: %+v", got1.CleanRebuild)
}

func TestL03NegativeControls(t *testing.T) {
	expected, err := LoadDrillExpected(filepath.Join("testdata", "drill_expected.json"))
	if err != nil {
		t.Fatalf("LoadDrillExpected: %v", err)
	}

	// 1. Comparator MUST catch a single tampered field across views, V01 causes, counts, and slots.
	t.Run("tampered_invalidated_view", func(t *testing.T) {
		bad := cloneReport(t, expected)
		bad.Sets.InvalidatedViews = append(bad.Sets.InvalidatedViews, "beta-b1")
		if err := CompareDrillReports(expected, bad); err == nil {
			t.Fatal("comparator failed to detect tampered invalidated_views")
		}
	})
	t.Run("tampered_v01_diamond_cause", func(t *testing.T) {
		bad := cloneReport(t, expected)
		for i := range bad.V01Changes {
			if bad.V01Changes[i].ClaimID == "alpha-join" {
				bad.V01Changes[i].ImmediateCauses = []string{"alpha-left"}
			}
		}
		if err := CompareDrillReports(expected, bad); err == nil {
			t.Fatal("comparator failed to detect missing diamond cause on alpha-join")
		}
	})
	t.Run("tampered_l01_count", func(t *testing.T) {
		bad := cloneReport(t, expected)
		bad.L01.ExcludedForecasts++
		if err := CompareDrillReports(expected, bad); err == nil {
			t.Fatal("comparator failed to detect tampered L01 counter")
		}
	})
	t.Run("tampered_held_uncertain_moved_to_settled", func(t *testing.T) {
		bad := cloneReport(t, expected)
		bad.Sets.HeldUncertainSlots = nil
		if err := CompareDrillReports(expected, bad); err == nil {
			t.Fatal("comparator failed to detect missing held_uncertain_slots")
		}
	})

	// 2. V01 pagination MUST fail closed with ErrGraphHeadChanged if graph head mutates mid-pagination.
	t.Run("v01_pagination_head_mutation_rejected", func(t *testing.T) {
		t0 := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
		t1 := t0.Add(time.Minute)
		gBefore := vestigium.New()
		for _, spec := range []struct {
			id   string
			deps []string
		}{
			{"alpha-root", nil},
			{"alpha-left", []string{"alpha-root"}},
			{"alpha-right", []string{"alpha-root"}},
			{"alpha-join", []string{"alpha-left", "alpha-right"}},
		} {
			if _, err := gBefore.Add(vestigium.ClaimInput{
				ID: spec.id, Statement: spec.id + "-v1", EvidenceSHA256: vestigium.DigestString(spec.id + "-v1"),
				Author: "nectere/nexum", Dependencies: spec.deps, Confidence: 1, Expiry: t0.Add(24 * time.Hour),
			}, t0); err != nil {
				t.Fatalf("add %s: %v", spec.id, err)
			}
		}
		gAfter := gBefore.Clone()
		s2 := "alpha-root-v2"
		d2 := vestigium.DigestString(s2)
		if _, err := gAfter.Revise(vestigium.ClaimRevision{ID: "alpha-root", Statement: &s2, EvidenceSHA256: &d2}, t1); err != nil {
			t.Fatalf("revise v2: %v", err)
		}
		page1, err := vestigium.DiffEvidence(gBefore, gAfter, t1, vestigium.EvidenceDiffOptions{
			BeforeEvaluatedAt: t0, PageSize: 2,
		})
		if err != nil || !page1.Page.HasMore {
			t.Fatalf("expected page1 with HasMore=true, got err=%v page=%+v", err, page1.Page)
		}
		// Mutate gAfter head before fetching page 2 -> MUST fail with ErrGraphHeadChanged!
		s3 := "alpha-root-v3"
		d3 := vestigium.DigestString(s3)
		if _, err := gAfter.Revise(vestigium.ClaimRevision{ID: "alpha-root", Statement: &s3, EvidenceSHA256: &d3}, t1.Add(time.Second)); err != nil {
			t.Fatalf("revise v3: %v", err)
		}
		if _, err := vestigium.DiffEvidence(gBefore, gAfter, t1, vestigium.EvidenceDiffOptions{
			BeforeEvaluatedAt: t0, PageSize: 2, Cursor: page1.Page.NextCursor,
		}); !errors.Is(err, vestigium.ErrGraphHeadChanged) {
			t.Fatalf("expected ErrGraphHeadChanged on mid-pagination mutation, got %v", err)
		}
	})

	// 3. L02 schema/training isolation negative control.
	t.Run("l02_schema_and_training_isolation", func(t *testing.T) {
		if err := handoff.CheckObservedIsolation("adv-room", "obs-room", handoff.VoteBankSchema, handoff.InputKindObserved); !errors.Is(err, handoff.ErrSchemaIsolation) {
			t.Fatalf("vote-bank schema used as observed err = %v, want ErrSchemaIsolation", err)
		}
		if err := handoff.CheckObservedIsolation("adv-room", "obs-room", handoff.MemorySupportHandoffSchema, handoff.InputKindForecast); !errors.Is(err, handoff.ErrSchemaIsolation) {
			t.Fatalf("forecast used as observed err = %v, want ErrSchemaIsolation", err)
		}
		if err := handoff.CheckObservedIsolation("adv-room", "obs-room", handoff.MemorySupportHandoffSchema, handoff.InputKindHeldOut); !errors.Is(err, handoff.ErrSchemaIsolation) {
			t.Fatalf("held-out used as observed err = %v, want ErrSchemaIsolation", err)
		}
		if err := handoff.CheckObservedIsolation("same-room", "same-room", handoff.MemorySupportHandoffSchema, handoff.InputKindObserved); !errors.Is(err, handoff.ErrSchemaIsolation) {
			t.Fatalf("room aliasing err = %v, want ErrSchemaIsolation", err)
		}
	})

	// 4. Clean rebuild comparator negative controls (mutating one claim digest, L01 pin, L01 count, or L02 decision).
	t.Run("clean_rebuild_comparator_catches_single_field_mutation", func(t *testing.T) {
		base := drillStateSnapshot{
			graphHead:    strings.Repeat("a", 64),
			claimDigests: map[string]string{"alpha-root": strings.Repeat("b", 64), "beta-b1": strings.Repeat("c", 64)},
			claimStale:   map[string]bool{"alpha-root": false, "beta-b1": false},
			l01AlphaPin:  strings.Repeat("d", 64),
			l01BetaPin:   strings.Repeat("e", 64),
			l01AlphaCnt:  [27]int{0: 7, 2: 5},
			l01BetaCnt:   [27]int{1: 12},
			l02Decisions: map[string]int{"alpha-b1": 0, "beta-b1": 1},
			branchPreds:  map[string]string{"alpha-b1": "A", "beta-b1": "B"},
		}
		if res := compareIncrementalVsClean(base, base); res.FirstMismatchIfAny != "" {
			t.Fatalf("identical snapshots reported mismatch: %+v", res)
		}
		badDigest := base
		badDigest.claimDigests = map[string]string{"alpha-root": strings.Repeat("0", 64), "beta-b1": strings.Repeat("c", 64)}
		if res := compareIncrementalVsClean(base, badDigest); res.ClaimDigestsMatch || res.FirstMismatchIfAny == "" {
			t.Fatalf("expected claim digest mismatch, got %+v", res)
		}
		badCount := base
		badCount.l01AlphaCnt[0] = 6
		if res := compareIncrementalVsClean(base, badCount); res.L01CountsMatch || res.FirstMismatchIfAny == "" {
			t.Fatalf("expected L01 counts mismatch, got %+v", res)
		}
		badPin := base
		badPin.l01AlphaPin = strings.Repeat("9", 64)
		if res := compareIncrementalVsClean(base, badPin); res.L01PinMatches || res.FirstMismatchIfAny == "" {
			t.Fatalf("expected L01 pin mismatch, got %+v", res)
		}
		badL02 := base
		badL02.l02Decisions = map[string]int{"alpha-b1": 2, "beta-b1": 1}
		if res := compareIncrementalVsClean(base, badL02); res.L02ActiveMatches || res.FirstMismatchIfAny == "" {
			t.Fatalf("expected L02 decision mismatch, got %+v", res)
		}
	})

	// 5. L02 self-signed authority and missing support negative controls.
	t.Run("l02_missing_support_and_untrusted_self_signed_rejected", func(t *testing.T) {
		crypto, err := newDrillCrypto()
		if err != nil {
			t.Fatalf("newDrillCrypto: %v", err)
		}
		rogue, err := nex.NewIdentity()
		if err != nil {
			t.Fatalf("rogue identity: %v", err)
		}
		env, err := basehandoff.SealWithIdentities(crypto.teacher, crypto.receiverPub, []uint16{1, 2, 3})
		if err != nil {
			t.Fatalf("SealWithIdentities: %v", err)
		}
		info, err := basehandoff.OpenVerified(env)
		if err != nil {
			t.Fatalf("OpenVerified: %v", err)
		}
		inputs := handoff.ApprovedInputs{
			Authority:           handoff.AuthorityScope{Tenant: "t1", Subject: "alpha-sub", Principal: "nectere-host", Purpose: "handoff"},
			PolicyRevision:      "l03-policy-v1",
			EvalTimeUnix:        1798449600,
			TrustedSigners:      map[string]nex.Public{crypto.signerPub.ID(): crypto.signerPub},
			TrustedSenders:      map[string]nex.Public{crypto.teacherPub.ID(): crypto.teacherPub},
			ApprovedWriters:     map[string]bool{"teacher-1": true},
			FrozenWeightsDigest: crypto.student.WeightsDigest(),
		}
		// Missing SupportRecord MUST fail closed with absent_support.
		miss := handoff.VerifyAdvice(handoff.AdviceCandidate{SignedEnvelope: env}, inputs)
		if miss.Eligible || miss.Reason != handoff.ReasonAbsentSupport {
			t.Fatalf("missing support = %+v, want absent_support", miss)
		}
		// Self-signed by rogue untrusted signer MUST fail closed with untrusted_authority.
		rec := handoff.SupportRecord{
			AdviceID: "rogue-lesson", AdviceGeneration: 1,
			ArtifactKind: handoff.ArtifactKindLesson, ArtifactSchema: handoff.LessonArtifactSchema,
			ArtifactDigest: info.Digest, Room: "advisory-lessons", PolicyRevision: "l03-policy-v1",
			Authority: inputs.Authority,
			WriterProvenance: handoff.WriterProvenance{
				SenderID: info.SenderID, WriterIDs: []string{"teacher-1"}, SourceKind: handoff.InputKindLesson,
			},
			Sources: []handoff.SourceBinding{{
				Tenant: "t1", Room: "alpha-obs-room", Schema: handoff.MemorySupportHandoffSchema,
				Pin: strings.Repeat("a", 64), Generation: 1, PolicyRevision: "l03-policy-v1", InputKind: handoff.InputKindObserved,
			}},
			Claims: []handoff.ClaimBinding{{Tenant: "t1", ClaimID: "alpha-root", Revision: 1}},
		}
		_, rawRogue, err := handoff.SignSupportRecord(rec, rogue)
		if err != nil {
			t.Fatalf("SignSupportRecord(rogue): %v", err)
		}
		untrusted := handoff.VerifyAdvice(handoff.AdviceCandidate{SignedEnvelope: env, SupportRaw: rawRogue}, inputs)
		if untrusted.Eligible || untrusted.Reason != handoff.ReasonUntrustedAuthority {
			t.Fatalf("rogue self-signed advice = %+v, want untrusted_authority", untrusted)
		}
	})
}

func TestL03FaultLifecycleMatrixSubtests(t *testing.T) {
	ctx := context.Background()
	input, err := LoadDrillInput(filepath.Join("testdata", "drill_input.json"))
	if err != nil {
		t.Fatalf("LoadDrillInput: %v", err)
	}
	t0, _ := time.Parse(time.RFC3339, input.InitialTimeUTC)
	t1, _ := time.Parse(time.RFC3339, input.CorrectTimeUTC)
	t2, _ := time.Parse(time.RFC3339, input.RebuildTimeUTC)
	crypto, err := newDrillCrypto()
	if err != nil {
		t.Fatalf("newDrillCrypto: %v", err)
	}
	partRep, faultRep, heldSlots, _, _, err := runFaultAndPartitionMatrix(ctx, t.TempDir(), input, crypto, t0, t1, t2)
	if err != nil {
		t.Fatalf("runFaultAndPartitionMatrix: %v", err)
	}
	t.Run("remote_partition_honesty", func(t *testing.T) {
		if partRep.ClaimedInstantCrossHostInvalidation || !partRep.PartitionUncertainty || !partRep.AbstainedWhilePartitioned || !partRep.UnverifiedReuseRejected || !partRep.VerifiedVersionRecovered {
			t.Fatalf("partition honesty failed: %+v", partRep)
		}
	})
	t.Run("lost_wake", func(t *testing.T) {
		if !faultRep.LostWakeConvergedNoDupes {
			t.Fatalf("lost wake failed: %+v", faultRep)
		}
	})
	t.Run("expired_lesson_exact_boundary", func(t *testing.T) {
		if faultRep.ExpiredLessonAbstainReason != handoff.ReasonStaleRevision || !faultRep.ExpiredLessonNoFallback {
			t.Fatalf("expired lesson failed: %+v", faultRep)
		}
	})
	t.Run("early_receipt", func(t *testing.T) {
		if !faultRep.EarlyReceiptRejectedCleanly || !faultRep.EarlyReceiptSettledAfterDispatch {
			t.Fatalf("early receipt failed: %+v", faultRep)
		}
	})
	t.Run("late_receipt", func(t *testing.T) {
		if !faultRep.LateReceiptSettledOriginalID || !faultRep.LateReceiptDidNotAuthorizeNew {
			t.Fatalf("late receipt failed: %+v", faultRep)
		}
	})
	t.Run("denied_grant", func(t *testing.T) {
		if !faultRep.DeniedGrantZeroEffects || !faultRep.DeniedGrantRefusalRecorded {
			t.Fatalf("denied grant failed: %+v", faultRep)
		}
	})
	t.Run("prior_uncertain_slot", func(t *testing.T) {
		if !faultRep.UncertainSlotHeldReservation || !faultRep.UncertainSlotNewWorkNonConflict || !faultRep.UncertainSlotZeroDuplicateCost || !slices.Equal(heldSlots, []string{input.Faults.UncertainSlotID}) {
			t.Fatalf("prior uncertain slot failed: %+v held=%v", faultRep, heldSlots)
		}
	})
	t.Run("restart_reopen_durability", func(t *testing.T) {
		if !faultRep.RestartRecoveredDurableState {
			t.Fatalf("restart durability failed: %+v", faultRep)
		}
	})
}

func TestL03LiveReviewHostAndEventumReviewWatch(t *testing.T) {
	ctx := context.Background()
	obsCount, err := RunLiveReviewHostCheck(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("RunLiveReviewHostCheck: %v", err)
	}
	if obsCount < 1 {
		t.Fatalf("expected >= 1 real review obligation reconciled via turnloopapi.ReviewHost, got %d", obsCount)
	}
}

func TestL03HostCommitStoreStaleProofAndClaimFloorsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "host_commit_reopen.db")
	hs, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("OpenHostCommitStore: %v", err)
	}
	dig1 := vestigium.DigestString("host-src-v2")
	dig2 := vestigium.DigestString("host-src-v3")

	// Register branch {A:1, B:9} with non-nil empty MinClaimRevisions.
	if err := hs.RegisterBranch(ctx, HostBranchRow{
		Tenant: "t1", Scope: "alpha", BranchID: "alpha-b1", Room: "alpha-room",
		ObservedGen: 1, AdvisoryGen: 1, PolicyRevision: "pol-v1", DecisionID: "dec-g1",
		AdvicePin: strings.Repeat("1", 64), ClaimRevisions: map[string]uint64{"A": 1, "B": 9},
		MinClaimRevisions: map[string]uint64{},
	}); err != nil {
		_ = hs.Close()
		t.Fatalf("RegisterBranch: %v", err)
	}

	// Correction #1 under partition: A 1->2, dig1.
	if _, _, err := hs.CommitCorrectionAtomic(ctx, HostNotifyIntentRow{
		IntentID: "h-int-1", Tenant: "t1", Scope: "alpha", SourceClaimID: "A",
		PriorRevision: 1, CurrentRevision: 2, EvidenceDigest: dig1, EventumEventID: "h.ev.2",
		OccurredAtUTC: "2026-12-28T10:01:00Z",
	}, []string{"A"}, "corr_1", true); err != nil {
		_ = hs.Close()
		t.Fatalf("CommitCorrectionAtomic #1: %v", err)
	}
	b1, err := hs.LoadBranch(ctx, "t1", "alpha", "alpha-b1")
	if err != nil {
		_ = hs.Close()
		t.Fatalf("LoadBranch #1: %v", err)
	}
	head1 := b1.CorrectionHead

	// Reopen SQLite store, apply Correction #2 for same source A: 2->3, dig2.
	if err := hs.Close(); err != nil {
		t.Fatalf("close #1: %v", err)
	}
	hs2, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("reopen #1: %v", err)
	}
	if _, _, err := hs2.CommitCorrectionAtomic(ctx, HostNotifyIntentRow{
		IntentID: "h-int-2", Tenant: "t1", Scope: "alpha", SourceClaimID: "A",
		PriorRevision: 2, CurrentRevision: 3, EvidenceDigest: dig2, EventumEventID: "h.ev.3",
		OccurredAtUTC: "2026-12-28T10:02:00Z",
	}, []string{"A"}, "corr_2", true); err != nil {
		_ = hs2.Close()
		t.Fatalf("CommitCorrectionAtomic #2: %v", err)
	}
	if err := hs2.Close(); err != nil {
		t.Fatalf("close #2: %v", err)
	}

	hs3, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("reopen #2: %v", err)
	}
	defer func() { _ = hs3.Close() }()
	b2, err := hs3.LoadBranch(ctx, "t1", "alpha", "alpha-b1")
	if err != nil {
		t.Fatalf("LoadBranch #2: %v", err)
	}
	head2 := b2.CorrectionHead
	if head2 == "" || head2 == head1 {
		t.Fatalf("expected distinct head2 != head1, got head1=%q head2=%q", head1, head2)
	}

	// Stale proofs (head1+dig1, head2+dig1, head1+dig2) MUST fail with errBranchPartitioned.
	for _, tc := range []struct {
		name, head, dig string
	}{
		{"stale_head1_dig1", head1, dig1},
		{"head2_stale_dig1", head2, dig1},
		{"stale_head1_dig2", head1, dig2},
	} {
		err := hs3.ReapproveBranch(ctx, "t1", "alpha", "alpha-b1", 2, 2, "dec-bad-"+tc.name, strings.Repeat("2", 64),
			map[string]uint64{"A": 3, "B": 9}, tc.head, true, tc.dig)
		if !errors.Is(err, errBranchPartitioned) {
			t.Fatalf("%s err = %v, want errBranchPartitioned", tc.name, err)
		}
	}

	// Omitted B and regressing B MUST fail with errClaimRevisionRollback even with valid head2+dig2.
	for _, tc := range []struct {
		name   string
		claims map[string]uint64
	}{
		{"regressing_B", map[string]uint64{"A": 3, "B": 1}},
		{"omitted_B", map[string]uint64{"A": 3}},
		{"stale_A", map[string]uint64{"A": 2, "B": 9}},
	} {
		err := hs3.ReapproveBranch(ctx, "t1", "alpha", "alpha-b1", 2, 2, "dec-bad-"+tc.name, strings.Repeat("2", 64),
			tc.claims, head2, true, dig2)
		if !errors.Is(err, errClaimRevisionRollback) {
			t.Fatalf("%s err = %v, want errClaimRevisionRollback", tc.name, err)
		}
	}

	// Valid head2 + dig2 + {A:3, B:9} succeeds!
	if err := hs3.ReapproveBranch(ctx, "t1", "alpha", "alpha-b1", 2, 2, "dec-g2-ok", strings.Repeat("2", 64),
		map[string]uint64{"A": 3, "B": 9}, head2, true, dig2); err != nil {
		t.Fatalf("valid ReapproveBranch failed: %v", err)
	}
}

func TestL03HostCommitStoreStaleReRegistrationAfterPartitionReopenPreservesFenceHeadAndIntent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "host_commit_insert_only.db")
	hs, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("OpenHostCommitStore: %v", err)
	}

	initRow := HostBranchRow{
		Tenant:         "tenant-l03",
		Scope:          "alpha",
		BranchID:       "alpha-part-b1",
		Room:           "alpha-obs-room",
		ObservedGen:    1,
		AdvisoryGen:    1,
		PolicyRevision: "l03-policy-v1",
		DecisionID:     "dec-part-g1",
		AdvicePin:      strings.Repeat("a", 64),
		ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-b1": 1, "alpha-extra": 7},
	}

	// Reject dirty/invalid initial registrations before inserting anything.
	for _, tc := range []struct {
		name string
		mod  func(r *HostBranchRow)
	}{
		{"fenced_true", func(r *HostBranchRow) { r.Fenced = true }},
		{"partitioned_true", func(r *HostBranchRow) { r.Partitioned = true }},
		{"nonzero_correction_seq", func(r *HostBranchRow) { r.CorrectionSeq = 1 }},
		{"nonempty_correction_head", func(r *HostBranchRow) { r.CorrectionHead = strings.Repeat("c", 64) }},
		{"zero_advisory_gen", func(r *HostBranchRow) { r.AdvisoryGen = 0 }},
		{"bad_advice_pin", func(r *HostBranchRow) { r.AdvicePin = "not-hex" }},
		{"zero_claim_rev", func(r *HostBranchRow) { r.ClaimRevisions = map[string]uint64{"alpha-root": 0} }},
	} {
		bad := initRow
		bad.ClaimRevisions = map[string]uint64{"alpha-root": 1, "alpha-b1": 1, "alpha-extra": 7}
		tc.mod(&bad)
		if err := hs.RegisterBranch(ctx, bad); !errors.Is(err, errInvalidHostBranchInput) {
			_ = hs.Close()
			t.Fatalf("invalid initial registration %s err = %v, want errInvalidHostBranchInput", tc.name, err)
		}
	}

	// Initial registration succeeds once.
	if err := hs.RegisterBranch(ctx, initRow); err != nil {
		_ = hs.Close()
		t.Fatalf("initial RegisterBranch: %v", err)
	}

	// Duplicate registration on unfenced branch (identical or mutated) MUST fail insert-only.
	if err := hs.RegisterBranch(ctx, initRow); !errors.Is(err, errBranchAlreadyRegistered) {
		_ = hs.Close()
		t.Fatalf("duplicate RegisterBranch err = %v, want errBranchAlreadyRegistered", err)
	}
	mutRow := initRow
	mutRow.ClaimRevisions = map[string]uint64{"alpha-root": 1, "alpha-b1": 1, "alpha-extra": 1}
	mutRow.AdvicePin = strings.Repeat("b", 64)
	if err := hs.RegisterBranch(ctx, mutRow); !errors.Is(err, errBranchAlreadyRegistered) {
		_ = hs.Close()
		t.Fatalf("mutated duplicate RegisterBranch err = %v, want errBranchAlreadyRegistered", err)
	}

	// Commit partitioned correction + durable pending intent (mirrors drill_faults.go:81-86).
	evDig := vestigium.DigestString("partition-source-v2")
	const intentID = "intent-lost-wake-reopen"
	if _, _, err := hs.CommitCorrectionAtomic(ctx, HostNotifyIntentRow{
		IntentID:        intentID,
		Tenant:          initRow.Tenant,
		Scope:           initRow.Scope,
		SourceClaimID:   "alpha-root",
		PriorRevision:   1,
		CurrentRevision: 2,
		EvidenceDigest:  evDig,
		EventumEventID:  "l03.lostwake.0002",
		OccurredAtUTC:   "2026-12-28T10:05:00Z",
	}, []string{"alpha-root", "alpha-b1"}, "remote_partition_and_lost_wake", true); err != nil {
		_ = hs.Close()
		t.Fatalf("CommitCorrectionAtomic: %v", err)
	}
	beforeReopen, err := hs.LoadBranch(ctx, initRow.Tenant, initRow.Scope, initRow.BranchID)
	if err != nil {
		_ = hs.Close()
		t.Fatalf("LoadBranch before reopen: %v", err)
	}
	if !beforeReopen.Fenced || !beforeReopen.Partitioned || beforeReopen.CorrectionSeq != 1 || beforeReopen.CorrectionHead == "" {
		_ = hs.Close()
		t.Fatalf("expected fenced/partitioned branch with head before reopen, got %+v", beforeReopen)
	}
	if err := hs.Close(); err != nil {
		t.Fatalf("close #1: %v", err)
	}

	// Reopen SQLite store and replay exact initial g1 registration + forged g2 registration.
	hs2, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("reopen #1: %v", err)
	}
	if err := hs2.RegisterBranch(ctx, initRow); !errors.Is(err, errBranchAlreadyRegistered) {
		_ = hs2.Close()
		t.Fatalf("stale g1 re-registration after partition/reopen err = %v, want errBranchAlreadyRegistered", err)
	}
	forgedG2 := initRow
	forgedG2.ObservedGen = 2
	forgedG2.AdvisoryGen = 2
	forgedG2.DecisionID = "dec-forged-unfenced-g2"
	forgedG2.AdvicePin = strings.Repeat("d", 64)
	forgedG2.ClaimRevisions = map[string]uint64{"alpha-root": 1, "alpha-b1": 1}
	if err := hs2.RegisterBranch(ctx, forgedG2); !errors.Is(err, errBranchAlreadyRegistered) {
		_ = hs2.Close()
		t.Fatalf("forged g2 re-registration after partition/reopen err = %v, want errBranchAlreadyRegistered", err)
	}
	if err := hs2.Close(); err != nil {
		t.Fatalf("close #2: %v", err)
	}

	// Reopen a third time and verify fence, partition, head, floors, source head, and intent are all preserved!
	hs3, err := OpenHostCommitStore(dbPath)
	if err != nil {
		t.Fatalf("reopen #2: %v", err)
	}
	defer func() { _ = hs3.Close() }()

	afterRow, err := hs3.LoadBranch(ctx, initRow.Tenant, initRow.Scope, initRow.BranchID)
	if err != nil {
		t.Fatalf("LoadBranch after stale re-registration: %v", err)
	}
	if !afterRow.Fenced || afterRow.FencedGen != 1 || afterRow.FencedReason != "remote_partition_and_lost_wake" ||
		!afterRow.Partitioned || afterRow.RemoteVerified || afterRow.RemoteVersionDigest != "" ||
		afterRow.CorrectionSeq != 1 || afterRow.CorrectionHead != beforeReopen.CorrectionHead ||
		afterRow.VerifiedCorrectionHead != "" || afterRow.PendingCorrectionDigest != evDig ||
		afterRow.ObservedGen != 1 || afterRow.AdvisoryGen != 1 || afterRow.DecisionID != "dec-part-g1" ||
		afterRow.AdvicePin != initRow.AdvicePin {
		t.Fatalf("stale re-registration mutated branch state: before=%+v after=%+v", beforeReopen, afterRow)
	}
	if afterRow.MinClaimRevisions["alpha-root"] != 2 || afterRow.MinClaimRevisions["alpha-b1"] != 1 || afterRow.MinClaimRevisions["alpha-extra"] != 7 {
		t.Fatalf("claim revision floors mutated: got %+v, want {alpha-root:2 alpha-b1:1 alpha-extra:7}", afterRow.MinClaimRevisions)
	}
	sh, ok := afterRow.SourceHeads["alpha-root"]
	if !ok || sh.Revision != 2 || sh.EvidenceDigest != evDig || sh.IntentID != intentID || !sh.Partitioned {
		t.Fatalf("source head mutated: got ok=%v sh=%+v", ok, sh)
	}
	intents, err := hs3.PendingIntents(ctx)
	if err != nil {
		t.Fatalf("PendingIntents: %v", err)
	}
	if len(intents) != 1 || intents[0].IntentID != intentID || intents[0].EvidenceDigest != evDig || intents[0].Delivered || intents[0].Acknowledged {
		t.Fatalf("pending intent not preserved: got %+v", intents)
	}

	// Unverified or stale-floor reapproval MUST still fail; only verified current-head reapproval clears the fence.
	if err := hs3.ReapproveBranch(ctx, initRow.Tenant, initRow.Scope, initRow.BranchID,
		2, 2, "dec-unverified", strings.Repeat("e", 64),
		map[string]uint64{"alpha-root": 2, "alpha-b1": 2, "alpha-extra": 7}, afterRow.CorrectionHead, false, ""); !errors.Is(err, errBranchPartitioned) {
		t.Fatalf("unverified ReapproveBranch err = %v, want errBranchPartitioned", err)
	}
	if err := hs3.ReapproveBranch(ctx, initRow.Tenant, initRow.Scope, initRow.BranchID,
		2, 2, "dec-regressed-extra", strings.Repeat("e", 64),
		map[string]uint64{"alpha-root": 2, "alpha-b1": 2, "alpha-extra": 1}, afterRow.CorrectionHead, true, evDig); !errors.Is(err, errClaimRevisionRollback) {
		t.Fatalf("regressed floor ReapproveBranch err = %v, want errClaimRevisionRollback", err)
	}
	if err := hs3.ReapproveBranch(ctx, initRow.Tenant, initRow.Scope, initRow.BranchID,
		2, 2, "dec-part-g2-verified", strings.Repeat("e", 64),
		map[string]uint64{"alpha-root": 2, "alpha-b1": 2, "alpha-extra": 7}, afterRow.CorrectionHead, true, evDig); err != nil {
		t.Fatalf("valid verified ReapproveBranch failed: %v", err)
	}
}

func cloneReport(t *testing.T, r DrillReport) DrillReport {
	t.Helper()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal clone: %v", err)
	}
	var cp DrillReport
	if err := json.Unmarshal(raw, &cp); err != nil {
		t.Fatalf("unmarshal clone: %v", err)
	}
	return cp
}
