package correctiondrill

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
)

const (
	// DrillInputSchema identifies the independently replayable L03 input fixture.
	DrillInputSchema = "nectere/l03-correction-drill-input/v1"
	// DrillExpectedSchema identifies the independently replayable L03 output record.
	DrillExpectedSchema = "nectere/l03-correction-drill-output/v1"
)

// DrillInput defines the complete, deterministic, path-free input record for
// replaying the end-to-end L03 correction drill.
type DrillInput struct {
	Schema         string               `json:"schema"`
	Tenant         string               `json:"tenant"`
	PolicyRevision string               `json:"policy_revision"`
	InitialTimeUTC string               `json:"initial_time_utc"`
	CorrectTimeUTC string               `json:"correct_time_utc"`
	RebuildTimeUTC string               `json:"rebuild_time_utc"`
	AlphaScope     string               `json:"alpha_scope"`
	BetaScope      string               `json:"beta_scope"`
	AlphaRoom      string               `json:"alpha_room"`
	BetaRoom       string               `json:"beta_room"`
	AdviceRoom     string               `json:"advice_room"`
	AlphaBranches  []string             `json:"alpha_branches"`
	BetaBranches   []string             `json:"beta_branches"`
	Claims         []ClaimFixtureSpec   `json:"claims"`
	Correction     CorrectionInputSpec  `json:"correction"`
	Observations   ObservationInputSpec `json:"observations"`
	Faults         FaultInputSpec       `json:"faults"`
}

// ClaimFixtureSpec defines one synthetic Vestigium claim in the topology.
type ClaimFixtureSpec struct {
	ClaimID         string   `json:"claim_id"`
	Scope           string   `json:"scope"`
	InitialPayload  string   `json:"initial_payload"`
	RebuiltPayload  string   `json:"rebuilt_payload,omitempty"`
	Dependencies    []string `json:"dependencies,omitempty"`
	TTLHours        int      `json:"ttl_hours"`
	BoundToBranches []string `json:"bound_to_branches,omitempty"`
}

// CorrectionInputSpec identifies the single source correction in alpha.
type CorrectionInputSpec struct {
	IntentID          string `json:"intent_id"`
	SourceClaimID     string `json:"source_claim_id"`
	CorrectedPayload  string `json:"corrected_payload"`
	Reason            string `json:"reason"`
	V01PageSize       int    `json:"v01_page_size"`
	InitialVoteChoice int    `json:"initial_vote_choice"`
	RebuiltVoteChoice int    `json:"rebuilt_vote_choice"`
}

// ObservationInputSpec specifies deterministic Memoria observation events,
// single-shot corrections, source duplicates, excluded forecasts, and held-out records.
type ObservationInputSpec struct {
	CellA             int `json:"cell_a"`
	CellB             int `json:"cell_b"`
	AlphaInitialA     int `json:"alpha_initial_a"`
	AlphaInitialC     int `json:"alpha_initial_c"`
	AlphaCorrectCToA  int `json:"alpha_correct_c_to_a"`
	AlphaDuplicates   int `json:"alpha_duplicates"`
	AlphaForecasts    int `json:"alpha_forecasts"`
	AlphaHeldOut      int `json:"alpha_held_out"`
	BetaInitialB      int `json:"beta_initial_b"`
	RebuildExtraDupes int `json:"rebuild_extra_dupes"`
}

// FaultInputSpec parameterizes the fault & lifecycle matrix deterministically.
type FaultInputSpec struct {
	LessonExpiresAtUnix   int64  `json:"lesson_expires_at_unix"`
	LostWakeIntentID      string `json:"lost_wake_intent_id"`
	UncertainSlotID       string `json:"uncertain_slot_id"`
	UncertainDecisionID   string `json:"uncertain_decision_id"`
	UncertainActionID     string `json:"uncertain_action_id"`
	DeniedGrantBranchID   string `json:"denied_grant_branch_id"`
	DeniedGrantDecisionID string `json:"denied_grant_decision_id"`
	DeniedGrantSlotID     string `json:"denied_grant_slot_id"`
	PartitionBranchID     string `json:"partition_branch_id"`
	PartitionIntentID     string `json:"partition_intent_id"`
}

// ExactSets reports the exact sorted sets mandated by HOSTS.md:90.
type ExactSets struct {
	InvalidatedViews   []string `json:"invalidated_views"`
	RevisitedDecisions []string `json:"revisited_decisions"`
	EmittedSlots       []string `json:"emitted_slots"`
	SettledEffects     []string `json:"settled_effects"`
	HeldUncertainSlots []string `json:"held_uncertain_slots"`
	UnchangedBranches  []string `json:"unchanged_branches"`
}

// V01ChangeSummary records one dependency-ordered Vestigium V01 change item.
type V01ChangeSummary struct {
	ClaimID               string   `json:"claim_id"`
	Kind                  string   `json:"kind"`
	Current               bool     `json:"current"`
	Stale                 bool     `json:"stale"`
	PriorRevision         uint64   `json:"prior_revision"`
	CurrentRevision       uint64   `json:"current_revision"`
	ImmediateCauses       []string `json:"immediate_causes,omitempty"`
	RootClaimIDs          []string `json:"root_claim_ids,omitempty"`
	ReasonKinds           []string `json:"reason_kinds,omitempty"`
	PriorEvidenceSHA256   string   `json:"prior_evidence_sha256"`
	CurrentEvidenceSHA256 string   `json:"current_evidence_sha256"`
}

// BranchStateSummary pins observed/advisory generations, claim revisions, policy,
// decision, and refresh count for one review branch.
type BranchStateSummary struct {
	Scope              string            `json:"scope"`
	BranchID           string            `json:"branch_id"`
	ObservedGeneration uint64            `json:"observed_generation"`
	AdvisoryGeneration uint64            `json:"advisory_generation"`
	PolicyRevision     string            `json:"policy_revision"`
	DecisionID         string            `json:"decision_id"`
	ClaimRevisions     map[string]uint64 `json:"claim_revisions"`
	Prediction         string            `json:"prediction"`
	RefreshCount       uint64            `json:"refresh_count"`
}

// L01Summary captures Memoria/Mater projection, ledger, and isolation counters.
type L01Summary struct {
	PreCorrectionPrediction      string `json:"pre_correction_prediction"`
	PostCorrectionPrediction     string `json:"post_correction_prediction"`
	BetaPrediction               string `json:"beta_prediction"`
	PreCountsCell                [3]int `json:"pre_counts_cell"`
	PostCountsCell               [3]int `json:"post_counts_cell"`
	BetaCountsCell               [3]int `json:"beta_counts_cell"`
	AcceptedObserved             uint64 `json:"accepted_observed"`
	SupersededEvents             uint64 `json:"superseded_events"`
	SourceDuplicates             uint64 `json:"source_duplicates"`
	ExcludedForecasts            uint64 `json:"excluded_forecasts"`
	ExcludedHeldOut              uint64 `json:"excluded_held_out"`
	ContestedInputs              uint64 `json:"contested_inputs"`
	ActiveObserved               uint64 `json:"active_observed"`
	StalePrePinRejected          bool   `json:"stale_pre_pin_rejected"`
	GenerationRollbackRejected   bool   `json:"generation_rollback_rejected"`
	BetaRefreshCount             uint64 `json:"beta_refresh_count"`
	RetainedSubscriptionsOnClose int    `json:"retained_subscriptions_on_close"`
}

// L02Summary captures Cogitamus advisory selection, quarantine, replay, and isolation.
type L02Summary struct {
	QuarantinedAdviceIDs         []string `json:"quarantined_advice_ids"`
	RebuiltAdviceIDs             []string `json:"rebuilt_advice_ids"`
	UntouchedAdviceIDs           []string `json:"untouched_advice_ids"`
	NoSilentLastKnownGood        bool     `json:"no_silent_last_known_good"`
	HistoricalReplayMarked       bool     `json:"historical_replay_marked"`
	HistoricalDecisionsPreserved int      `json:"historical_decisions_preserved"`
	FrozenWeightsUnchanged       bool     `json:"frozen_weights_unchanged"`
	VoteBankIsolationVerified    bool     `json:"vote_bank_isolation_verified"`
	ZeroObservedCountMutation    bool     `json:"zero_observed_count_mutation"`
}

// E01Summary captures real Eventum WakePort delivery and bounded read evidence.
type E01Summary struct {
	AlphaFactsRecorded   int    `json:"alpha_facts_recorded"`
	AlphaPagesRead       int    `json:"alpha_pages_read"`
	AlphaAckedSeq        uint64 `json:"alpha_acked_seq"`
	BetaFactsRecorded    int    `json:"beta_facts_recorded"`
	BetaWakesEmitted     int    `json:"beta_wakes_emitted"`
	DuplicateFactCoalesc bool   `json:"duplicate_fact_coalesced"`
}

// PartitionReport records honest partition behavior when a remote source is unavailable.
type PartitionReport struct {
	PartitionUncertainty                bool `json:"partition_uncertainty"`
	ClaimedInstantCrossHostInvalidation bool `json:"claimed_instant_cross_host_invalidation"`
	AbstainedWhilePartitioned           bool `json:"abstained_while_partitioned"`
	UnverifiedReuseRejected             bool `json:"unverified_reuse_rejected"`
	VerifiedVersionRecovered            bool `json:"verified_version_recovered"`
}

// FaultMatrixReport summarizes outcomes of all 6 mandatory HOSTS.md:88 faults + restart.
type FaultMatrixReport struct {
	LostWakeConvergedNoDupes         bool   `json:"lost_wake_converged_no_dupes"`
	ExpiredLessonAbstainReason       string `json:"expired_lesson_abstain_reason"`
	ExpiredLessonNoFallback          bool   `json:"expired_lesson_no_fallback"`
	EarlyReceiptRejectedCleanly      bool   `json:"early_receipt_rejected_cleanly"`
	EarlyReceiptSettledAfterDispatch bool   `json:"early_receipt_settled_after_dispatch"`
	LateReceiptSettledOriginalID     bool   `json:"late_receipt_settled_original_id"`
	LateReceiptDidNotAuthorizeNew    bool   `json:"late_receipt_did_not_authorize_new"`
	DeniedGrantZeroEffects           bool   `json:"denied_grant_zero_effects"`
	DeniedGrantRefusalRecorded       bool   `json:"denied_grant_refusal_recorded"`
	UncertainSlotHeldReservation     bool   `json:"uncertain_slot_held_reservation"`
	UncertainSlotNewWorkNonConflict  bool   `json:"uncertain_slot_new_work_non_conflict"`
	UncertainSlotZeroDuplicateCost   bool   `json:"uncertain_slot_zero_duplicate_cost"`
	RestartRecoveredDurableState     bool   `json:"restart_recovered_durable_state"`
}

// CleanRebuildSummary proves incremental correction equals a clean rebuild at the
// exact same evidence head with zero shared caches.
type CleanRebuildSummary struct {
	EvidenceHeadMatches   bool   `json:"evidence_head_matches"`
	ClaimDigestsMatch     bool   `json:"claim_digests_match"`
	L01CountsMatch        bool   `json:"l01_counts_match"`
	L01PinMatches         bool   `json:"l01_pin_matches"`
	L02ActiveMatches      bool   `json:"l02_active_matches"`
	BranchStatesMatch     bool   `json:"branch_states_match"`
	FirstMismatchIfAny    string `json:"first_mismatch_if_any,omitempty"`
	NoTrainingLeakage     bool   `json:"no_training_leakage"`
	NoDuplicateCost       bool   `json:"no_duplicate_cost"`
	NoSilentLastKnownGood bool   `json:"no_silent_last_known_good"`
}

// DrillReport is the deterministic, replayable expected-output record for L03.
type DrillReport struct {
	Schema       string               `json:"schema"`
	Tenant       string               `json:"tenant"`
	Sets         ExactSets            `json:"exact_sets"`
	V01PagesRead int                  `json:"v01_pages_read"`
	V01Changes   []V01ChangeSummary   `json:"v01_changes"`
	PreBranches  []BranchStateSummary `json:"pre_branches"`
	PostBranches []BranchStateSummary `json:"post_branches"`
	L01          L01Summary           `json:"l01"`
	L02          L02Summary           `json:"l02"`
	E01          E01Summary           `json:"e01"`
	Partition    PartitionReport      `json:"partition"`
	Faults       FaultMatrixReport    `json:"faults"`
	CleanRebuild CleanRebuildSummary  `json:"clean_rebuild"`
}

// LoadDrillInput strictly decodes a replayable DrillInput JSON fixture.
func LoadDrillInput(path string) (DrillInput, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return DrillInput{}, err
	}
	var in DrillInput
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return DrillInput{}, fmt.Errorf("decode drill input: %w", err)
	}
	if in.Schema != DrillInputSchema {
		return DrillInput{}, fmt.Errorf("unsupported drill input schema %q", in.Schema)
	}
	return in, nil
}

// LoadDrillExpected strictly decodes a replayable expected DrillReport JSON fixture.
func LoadDrillExpected(path string) (DrillReport, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return DrillReport{}, err
	}
	var exp DrillReport
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&exp); err != nil {
		return DrillReport{}, fmt.Errorf("decode drill expected: %w", err)
	}
	if exp.Schema != DrillExpectedSchema {
		return DrillReport{}, fmt.Errorf("unsupported drill expected schema %q", exp.Schema)
	}
	return exp, nil
}

// NormalizeReport sorts every slice inside r deterministically so cold replays
// compare identically.
func NormalizeReport(r *DrillReport) {
	slices.Sort(r.Sets.InvalidatedViews)
	slices.Sort(r.Sets.RevisitedDecisions)
	slices.Sort(r.Sets.EmittedSlots)
	slices.Sort(r.Sets.SettledEffects)
	slices.Sort(r.Sets.HeldUncertainSlots)
	slices.Sort(r.Sets.UnchangedBranches)
	slices.Sort(r.L02.QuarantinedAdviceIDs)
	slices.Sort(r.L02.RebuiltAdviceIDs)
	slices.Sort(r.L02.UntouchedAdviceIDs)
	for i := range r.V01Changes {
		slices.Sort(r.V01Changes[i].ImmediateCauses)
		slices.Sort(r.V01Changes[i].RootClaimIDs)
		slices.Sort(r.V01Changes[i].ReasonKinds)
	}
	sortBranches := func(bs []BranchStateSummary) {
		slices.SortFunc(bs, func(a, b BranchStateSummary) int {
			if a.Scope != b.Scope {
				return strings.Compare(a.Scope, b.Scope)
			}
			return strings.Compare(a.BranchID, b.BranchID)
		})
	}
	sortBranches(r.PreBranches)
	sortBranches(r.PostBranches)
}

// CompareDrillReports compares every semantic field of want and got, returning
// the first concrete mismatch so negative controls fail immediately with context.
func CompareDrillReports(want, got DrillReport) error {
	if want.Schema != got.Schema {
		return fmt.Errorf("schema mismatch: want %q got %q", want.Schema, got.Schema)
	}
	if want.Tenant != got.Tenant {
		return fmt.Errorf("tenant mismatch: want %q got %q", want.Tenant, got.Tenant)
	}
	if !slices.Equal(want.Sets.InvalidatedViews, got.Sets.InvalidatedViews) {
		return fmt.Errorf("exact_sets.invalidated_views mismatch: want %v got %v", want.Sets.InvalidatedViews, got.Sets.InvalidatedViews)
	}
	if !slices.Equal(want.Sets.RevisitedDecisions, got.Sets.RevisitedDecisions) {
		return fmt.Errorf("exact_sets.revisited_decisions mismatch: want %v got %v", want.Sets.RevisitedDecisions, got.Sets.RevisitedDecisions)
	}
	if !slices.Equal(want.Sets.EmittedSlots, got.Sets.EmittedSlots) {
		return fmt.Errorf("exact_sets.emitted_slots mismatch: want %v got %v", want.Sets.EmittedSlots, got.Sets.EmittedSlots)
	}
	if !slices.Equal(want.Sets.SettledEffects, got.Sets.SettledEffects) {
		return fmt.Errorf("exact_sets.settled_effects mismatch: want %v got %v", want.Sets.SettledEffects, got.Sets.SettledEffects)
	}
	if !slices.Equal(want.Sets.HeldUncertainSlots, got.Sets.HeldUncertainSlots) {
		return fmt.Errorf("exact_sets.held_uncertain_slots mismatch: want %v got %v", want.Sets.HeldUncertainSlots, got.Sets.HeldUncertainSlots)
	}
	if !slices.Equal(want.Sets.UnchangedBranches, got.Sets.UnchangedBranches) {
		return fmt.Errorf("exact_sets.unchanged_branches mismatch: want %v got %v", want.Sets.UnchangedBranches, got.Sets.UnchangedBranches)
	}
	if want.V01PagesRead != got.V01PagesRead {
		return fmt.Errorf("v01_pages_read mismatch: want %d got %d", want.V01PagesRead, got.V01PagesRead)
	}
	if len(want.V01Changes) != len(got.V01Changes) {
		return fmt.Errorf("v01_changes length mismatch: want %d got %d", len(want.V01Changes), len(got.V01Changes))
	}
	for i := range want.V01Changes {
		wc, gc := want.V01Changes[i], got.V01Changes[i]
		if wc.ClaimID != gc.ClaimID || wc.Kind != gc.Kind || wc.Current != gc.Current || wc.Stale != gc.Stale ||
			wc.PriorRevision != gc.PriorRevision || wc.CurrentRevision != gc.CurrentRevision ||
			wc.PriorEvidenceSHA256 != gc.PriorEvidenceSHA256 || wc.CurrentEvidenceSHA256 != gc.CurrentEvidenceSHA256 ||
			!slices.Equal(wc.ImmediateCauses, gc.ImmediateCauses) ||
			!slices.Equal(wc.RootClaimIDs, gc.RootClaimIDs) ||
			!slices.Equal(wc.ReasonKinds, gc.ReasonKinds) {
			return fmt.Errorf("v01_changes[%d] (%s) mismatch: want %+v got %+v", i, wc.ClaimID, wc, gc)
		}
	}
	if err := compareBranchSlices("pre_branches", want.PreBranches, got.PreBranches); err != nil {
		return err
	}
	if err := compareBranchSlices("post_branches", want.PostBranches, got.PostBranches); err != nil {
		return err
	}
	if want.L01 != got.L01 {
		return fmt.Errorf("l01 mismatch: want %+v got %+v", want.L01, got.L01)
	}
	if !slices.Equal(want.L02.QuarantinedAdviceIDs, got.L02.QuarantinedAdviceIDs) ||
		!slices.Equal(want.L02.RebuiltAdviceIDs, got.L02.RebuiltAdviceIDs) ||
		!slices.Equal(want.L02.UntouchedAdviceIDs, got.L02.UntouchedAdviceIDs) ||
		want.L02.NoSilentLastKnownGood != got.L02.NoSilentLastKnownGood ||
		want.L02.HistoricalReplayMarked != got.L02.HistoricalReplayMarked ||
		want.L02.HistoricalDecisionsPreserved != got.L02.HistoricalDecisionsPreserved ||
		want.L02.FrozenWeightsUnchanged != got.L02.FrozenWeightsUnchanged ||
		want.L02.VoteBankIsolationVerified != got.L02.VoteBankIsolationVerified ||
		want.L02.ZeroObservedCountMutation != got.L02.ZeroObservedCountMutation {
		return fmt.Errorf("l02 mismatch: want %+v got %+v", want.L02, got.L02)
	}
	if want.E01 != got.E01 {
		return fmt.Errorf("e01 mismatch: want %+v got %+v", want.E01, got.E01)
	}
	if want.Partition != got.Partition {
		return fmt.Errorf("partition mismatch: want %+v got %+v", want.Partition, got.Partition)
	}
	if want.Faults != got.Faults {
		return fmt.Errorf("faults mismatch: want %+v got %+v", want.Faults, got.Faults)
	}
	if want.CleanRebuild != got.CleanRebuild {
		return fmt.Errorf("clean_rebuild mismatch: want %+v got %+v", want.CleanRebuild, got.CleanRebuild)
	}
	return nil
}

func compareBranchSlices(label string, want, got []BranchStateSummary) error {
	if len(want) != len(got) {
		return fmt.Errorf("%s count mismatch: want %d got %d", label, len(want), len(got))
	}
	for i := range want {
		wb, gb := want[i], got[i]
		if wb.Scope != gb.Scope || wb.BranchID != gb.BranchID ||
			wb.ObservedGeneration != gb.ObservedGeneration || wb.AdvisoryGeneration != gb.AdvisoryGeneration ||
			wb.PolicyRevision != gb.PolicyRevision || wb.DecisionID != gb.DecisionID ||
			wb.Prediction != gb.Prediction || wb.RefreshCount != gb.RefreshCount ||
			!equalUint64Maps(wb.ClaimRevisions, gb.ClaimRevisions) {
			return fmt.Errorf("%s[%d] (%s/%s) mismatch: want %+v got %+v", label, i, wb.Scope, wb.BranchID, wb, gb)
		}
	}
	return nil
}

func equalUint64Maps(a, b map[string]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		if vb, ok := b[k]; !ok || vb != va {
			return false
		}
	}
	return true
}
