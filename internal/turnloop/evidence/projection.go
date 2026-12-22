package evidence

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// DimensionView is the privacy-safe operator presentation of one of the eight
// mandatory evaluation dimensions (Revision 5 §§1.2, 8.2).
type DimensionView struct {
	Dimension            contract.Dimension         `json:"dimension"`
	Status               contract.DispositionStatus `json:"status"`
	Reason               contract.ReasonCode        `json:"reason"`
	LimitingDimension    string                     `json:"limiting_dimension,omitempty"`
	Summary              string                     `json:"summary"`
	ReusedFromSnapshotID string                     `json:"reused_from_snapshot_id,omitempty"`
	EvidenceRefs         []contract.EvidenceRef     `json:"evidence_refs,omitempty"`
	BlockerOverlay       *contract.BlockerOverlay   `json:"blocker_overlay,omitempty"`
}

// ActionView is the privacy-safe operator presentation of one ordered action in
// a DecisionBatch along with its latest apply status and receipt reference.
type ActionView struct {
	ActionID           string                     `json:"action_id"`
	Kind               contract.ActionKind        `json:"kind"`
	Dimension          contract.Dimension         `json:"dimension"`
	AuthorityMode      contract.AuthorityMode     `json:"authority_mode"`
	Reason             contract.ReasonCode        `json:"reason"`
	Summary            string                     `json:"summary"`
	Status             contract.ActionApplyStatus `json:"status"`
	StatusReason       contract.ReasonCode        `json:"status_reason,omitempty"`
	ReceiptRef         string                     `json:"receipt_ref,omitempty"`
	PendingLaunchCount int                        `json:"pending_launch_count,omitempty"`
	ActualClaimedCount *int                       `json:"actual_claimed_count,omitempty"`
	ZeroClaimNoOp      bool                       `json:"zero_claim_no_op,omitempty"`
	RejectionReasons   []PairRejectionView        `json:"rejection_reasons,omitempty"`
	EvidenceRefs       []contract.EvidenceRef     `json:"evidence_refs,omitempty"`
}

// OutcomeView is the privacy-safe observed outcome linked to a decision.
// Forecasts and unchosen alternatives are strictly excluded from observed
// outcomes (Revision 5 §8.3).
type OutcomeView struct {
	OutcomeID         string                          `json:"outcome_id"`
	Status            contract.OutcomeStatus          `json:"status"`
	PolicyVersion     string                          `json:"policy_version"`
	WorkloadClass     contract.WorkClass              `json:"workload_class,omitempty"`
	ProfileID         string                          `json:"profile_id,omitempty"`
	VerifiedProgress  contract.ProgressDelta          `json:"verified_progress"`
	ObservedUsage     *contract.ObservedResourceUsage `json:"observed_usage,omitempty"`
	EvidenceRefs      []contract.EvidenceRef          `json:"evidence_refs,omitempty"`
	RecordedAt        time.Time                       `json:"recorded_at"`
	ForecastSeparated bool                            `json:"forecast_separated"`
}

// CardSummary is the compact list item returned by UI delta endpoints so
// AuxPane can render a turn list without hydrating every turn detail eagerly.
type CardSummary struct {
	Seq               uint64                `json:"seq"`
	DecisionID        string                `json:"decision_id"`
	TurnSequence      uint64                `json:"turn_sequence"`
	Phase             contract.TurnPhase    `json:"phase"`
	PolicyVersion     string                `json:"policy_version"`
	Fallback          bool                  `json:"fallback,omitempty"`
	Active            int                   `json:"active"`
	PendingLaunches   int                   `json:"pending_launches"`
	Draining          int                   `json:"draining"`
	AdditionalOpening int                   `json:"additional_openings"`
	ReadyWorkCount    int                   `json:"ready_work_count"`
	EligibleReviews   int                   `json:"eligible_review_count"`
	TargetActive      int                   `json:"target_active"`
	ActionCount       int                   `json:"action_count"`
	NoChangeReason     contract.ReasonCode   `json:"no_change_reason,omitempty"`
	OutcomeSummary     string                `json:"outcome_summary"`
	EvaluatedAt        time.Time             `json:"evaluated_at"`
	Card               contract.DecisionCard `json:"card"`
	DeliberationDepth  int                   `json:"deliberation_depth,omitempty"`
	ChallengeChanged   bool                  `json:"challenge_changed,omitempty"`
	RevertedToRule     bool                  `json:"reverted_to_rule,omitempty"`
	HasBlockerOverlay  bool                  `json:"has_blocker_overlay,omitempty"`
	ZeroClaimNoOpCount int                   `json:"zero_claim_no_op_count,omitempty"`
}

// TurnDetail is the full lazy-hydrated operator view returned when selecting a
// turn in AuxPane (Revision 5 §8.2). It answers both "Why did we spawn N?" and
// "Why didn't we expand?" with grounded facts and zero private deliberation.
type TurnDetail struct {
	Seq                 uint64                `json:"seq"`
	EvaluatedAt         time.Time             `json:"evaluated_at"`
	EvaluationLatencyMs float64               `json:"evaluation_latency_ms"`
	Card                contract.DecisionCard `json:"card"`
	Dispositions        [8]DimensionView      `json:"dispositions"`
	Actions             []ActionView          `json:"actions,omitempty"`
	Outcomes            []OutcomeView         `json:"outcomes,omitempty"`
	Deliberation        *DeliberationView     `json:"deliberation,omitempty"`
	StarterMemoria      *StarterMemoriaStatus `json:"starter_memoria,omitempty"`
	NoChangeReason      contract.ReasonCode   `json:"no_change_reason,omitempty"`
	NoChangeExplanation string                `json:"no_change_explanation,omitempty"`
	WhyNotExpanded      string                `json:"why_not_expanded,omitempty"`
	RenderedText        string                `json:"rendered_text"`
	RedactedFields      int                   `json:"redacted_fields,omitempty"`
	SwarmCohort         string                `json:"swarm_cohort"`
	SnapshotDigest      string                `json:"snapshot_digest"`
	PendingReceipts     int                   `json:"pending_receipts"`
	ObservedOutcomes    int                   `json:"observed_outcomes"`
	ForecastsExcluded   int                   `json:"forecasts_excluded,omitempty"`
}

// ProjectOptions controls optional metadata when projecting a decision into a
// DecisionCard and TurnDetail.
type ProjectOptions struct {
	StarterMemoria *StarterMemoriaStatus
	TurnSequence   uint64
	Seq            uint64
}

// ProjectDecision projects a validated DecisionSnapshot + DecisionBatch into a
// privacy-safe contract.DecisionCard and rich TurnDetail. It strictly enforces
// all eight dispositions, redacts any unsafe strings before projection, and
// verifies card.ValidatePublicSafe() before returning.
func ProjectDecision(snap contract.DecisionSnapshot, batch contract.DecisionBatch, opts ProjectOptions) (TurnDetail, error) {
	if err := snap.Validate(); err != nil {
		return TurnDetail{}, fmt.Errorf("invalid snapshot: %w", err)
	}
	if err := batch.Validate(); err != nil {
		return TurnDetail{}, fmt.Errorf("invalid decision batch: %w", err)
	}

	redactedCount := 0
	dispSlice := batch.Dispositions.Slice()
	var dispViews [8]DimensionView
	var cleanDisps [8]contract.DimensionDisposition

	for i, d := range dispSlice {
		cleanSummary, wasRedacted := SanitizePublicText(d.Summary, defaultDispositionSummary(d))
		if wasRedacted {
			redactedCount++
		}
		cleanRefs, droppedRefs := SanitizeEvidenceRefs(d.EvidenceRefs)
		redactedCount += droppedRefs

		cleanLimit := ""
		if d.LimitingDimension != "" {
			cleanLimit = SanitizeMetricLabel(d.LimitingDimension)
			if cleanLimit == OtherLabel && d.LimitingDimension != OtherLabel {
				redactedCount++
			}
		}
		cleanReuse := ""
		if d.ReusedFromSnapshotID != "" {
			cleanReuse = SanitizeMetricLabel(d.ReusedFromSnapshotID)
			if cleanReuse == OtherLabel && d.ReusedFromSnapshotID != OtherLabel {
				redactedCount++
			}
		}

		cleanOverlay, overlayRedacted := SanitizeBlockerOverlay(d.BlockerOverlay)
		redactedCount += overlayRedacted

		cleanDisps[i] = contract.DimensionDisposition{
			Dimension:            d.Dimension,
			Status:               d.Status,
			Reason:               d.Reason,
			LimitingDimension:    cleanLimit,
			EvidenceRefs:         cleanRefs,
			ReusedFromSnapshotID: cleanReuse,
			Summary:              cleanSummary,
			BlockerOverlay:       cleanOverlay,
		}
		dispViews[i] = DimensionView{
			Dimension:            d.Dimension,
			Status:               d.Status,
			Reason:               d.Reason,
			LimitingDimension:    cleanLimit,
			Summary:              cleanSummary,
			ReusedFromSnapshotID: cleanReuse,
			EvidenceRefs:         cleanRefs,
			BlockerOverlay:       cleanOverlay.Clone(),
		}
	}

	cleanEight := contract.EightDispositions{
		Workforce:    cleanDisps[0],
		Graph:        cleanDisps[1],
		Progress:     cleanDisps[2],
		Resources:    cleanDisps[3],
		Models:       cleanDisps[4],
		Verification: cleanDisps[5],
		Cooperation:  cleanDisps[6],
		Completion:   cleanDisps[7],
	}

	blockerCounts := make(map[contract.ReasonCode]int)
	for _, bt := range snap.Frontier.BlockedTasks {
		if bt.Reason.Valid() {
			blockerCounts[bt.Reason]++
		}
	}
	if len(blockerCounts) == 0 {
		blockerCounts = nil
	}

	sortedActions, err := contract.SortActionsForExecution(batch.Actions)
	if err != nil {
		return TurnDetail{}, fmt.Errorf("sort actions: %w", err)
	}

	actionViews := make([]ActionView, 0, len(sortedActions))
	actionSummaries := make([]string, 0, len(sortedActions)+1)
	pendingCount := 0
	for _, a := range sortedActions {
		rawLine := summarizeAction(a)
		cleanLine, wasRedacted := SanitizePublicText(rawLine, fmt.Sprintf("%s (%s)", a.Kind, a.Reason))
		if wasRedacted {
			redactedCount++
		}
		cleanRefs, droppedRefs := SanitizeEvidenceRefs(a.EvidenceRefs)
		redactedCount += droppedRefs

		actionID := SanitizeMetricLabel(a.ActionID)
		if actionID == OtherLabel && a.ActionID != OtherLabel {
			actionID = fmt.Sprintf("act-%d", len(actionViews)+1)
			redactedCount++
		}

		actionViews = append(actionViews, ActionView{
			ActionID:      actionID,
			Kind:          a.Kind,
			Dimension:     a.Dimension,
			AuthorityMode: a.AuthorityMode,
			Reason:        a.Reason,
			Summary:       cleanLine,
			Status:        contract.ApplyPending,
			StatusReason:  a.Reason,
			EvidenceRefs:  cleanRefs,
		})
		actionSummaries = append(actionSummaries, cleanLine)
		pendingCount++
	}

	if len(snap.Frontier.SplitCandidates) > 0 && !hasSplitAction(sortedActions) {
		splitLine := fmt.Sprintf("graph: %d split candidates; no children counted before approval", len(snap.Frontier.SplitCandidates))
		actionSummaries = append(actionSummaries, splitLine)
	}

	unusedExpl, unusedRedacted := SanitizePublicText(batch.UnusedSlotsExplanation, "")
	if unusedRedacted {
		redactedCount++
	}
	noChangeExpl, noChangeRedacted := SanitizePublicText(batch.NoChangeExplanation, "")
	if noChangeRedacted {
		redactedCount++
	}

	whyNotExpanded := deriveWhyNotExpanded(snap, batch, unusedExpl, noChangeExpl, blockerCounts)
	if unusedExpl == "" && whyNotExpanded != "" {
		unusedExpl = whyNotExpanded
	}

	outcomeSummary := buildInitialOutcomeSummary(batch)
	decisionID := SanitizeMetricLabel(batch.DecisionID)
	if decisionID == OtherLabel && batch.DecisionID != OtherLabel {
		decisionID = OpaqueDecisionKey(batch.DecisionID)
		redactedCount++
	}
	policyVersion := SanitizeMetricLabel(batch.PolicyVersion)
	if policyVersion == OtherLabel && batch.PolicyVersion != OtherLabel {
		redactedCount++
	}

	// ReadyWorkCount reflects total independent work items (ready unassigned +
	// active worker leases), matching Revision 5 §8.2 & Package B golden fixture 1b
	// ("24 independent work items (5 running)").
	readyWorkCount := len(snap.Frontier.ReadyTasks) + len(snap.Frontier.ActiveLeases)
	if readyWorkCount < len(snap.Frontier.ReadyTasks) {
		readyWorkCount = len(snap.Frontier.ReadyTasks)
	}

	wf := snap.Workforce
	if snap.Frontier.PendingLaunches > wf.Starting {
		// Preserve Starting semantics cleanly while respecting MaxMemberSlots validation.
		if wf.MaxMemberSlots == 0 || wf.Active+snap.Frontier.PendingLaunches <= wf.MaxMemberSlots {
			wf.Starting = snap.Frontier.PendingLaunches
		}
	}

	card := contract.DecisionCard{
		DecisionID:             decisionID,
		TurnSequence:           opts.TurnSequence,
		Phase:                  snap.TriggerPhase,
		PolicyVersion:          policyVersion,
		Fallback:               batch.Fallback,
		Workforce:              wf,
		ReadyWorkCount:         readyWorkCount,
		EligibleReviewCount:    len(snap.Frontier.EligibleReviews),
		SplitCandidateCount:    len(snap.Frontier.SplitCandidates),
		TargetActive:           batch.TargetActive,
		Dispositions:           cleanEight,
		BlockerCounts:          blockerCounts,
		ActionSummary:          actionSummaries,
		OutcomeSummary:         outcomeSummary,
		UnusedSlotsExplanation: unusedExpl,
	}

	if err := card.ValidatePublicSafe(); err != nil {
		return TurnDetail{}, fmt.Errorf("projected decision card failed public safety validation: %w", err)
	}

	delibView, delibRedacted := SanitizeDeliberationSummary(batch.Deliberation)
	redactedCount += delibRedacted

	var starterView *StarterMemoriaStatus
	if opts.StarterMemoria != nil {
		cleanStarter := SanitizeStarterMemoriaStatus(*opts.StarterMemoria)
		redactedCount += cleanStarter.RedactedFields
		starterView = &cleanStarter
	}

	detail := TurnDetail{
		Seq:                 opts.Seq,
		EvaluatedAt:         batch.EvaluatedAt,
		EvaluationLatencyMs: float64(batch.EvaluationLatency) / float64(time.Millisecond),
		Card:                card,
		Dispositions:        dispViews,
		Actions:             actionViews,
		Deliberation:        delibView,
		StarterMemoria:      starterView,
		NoChangeReason:      batch.NoChangeReason,
		NoChangeExplanation: noChangeExpl,
		WhyNotExpanded:      whyNotExpanded,
		RenderedText:        RenderCardText(card),
		RedactedFields:      redactedCount,
		SwarmCohort:         OpaqueSwarmKey(snap.SwarmID),
		SnapshotDigest:      batch.SnapshotDigest,
		PendingReceipts:     pendingCount,
	}
	return detail, nil
}

// RenderCardText formats a privacy-safe DecisionCard into the Revision 5 §8.2
// compact operator display format.
func RenderCardText(card contract.DecisionCard) string {
	var b strings.Builder

	headerLabel := "COGITAMUS"
	if card.Fallback {
		headerLabel = "COGITAMUS [FALLBACK]"
	}
	statusNote := "all 8 checks complete"
	if card.Dispositions.HasUnknown() {
		statusNote = "8 checks complete (unknown inputs present)"
	}
	fmt.Fprintf(&b, "%-11s Turn %d · %s · %s\n", headerLabel, card.TurnSequence, card.Phase, statusNote)
	fmt.Fprintf(&b, "%d active    %d additional member openings    %d starts pending\n",
		card.Workforce.Active, card.Workforce.AdditionalOpenings, card.Workforce.Starting)
	fmt.Fprintf(&b, "%d independent work items (%d running) · %d eligible reviews\n\n",
		card.ReadyWorkCount, card.Workforce.Active, card.EligibleReviewCount)

	if len(card.ActionSummary) > 0 {
		for _, line := range card.ActionSummary {
			tag, body := splitTagLine(line)
			fmt.Fprintf(&b, "%-11s %s\n", strings.ToUpper(tag), body)
		}
	} else {
		fmt.Fprintf(&b, "%-11s %s (%s)\n", "NO CHANGE", card.Dispositions.Workforce.Reason, card.Dispositions.Workforce.Summary)
	}

	if len(card.BlockerCounts) > 0 {
		reasons := make([]contract.ReasonCode, 0, len(card.BlockerCounts))
		for rc := range card.BlockerCounts {
			reasons = append(reasons, rc)
		}
		slices.Sort(reasons)
		parts := make([]string, 0, len(reasons))
		for _, rc := range reasons {
			parts = append(parts, fmt.Sprintf("%d %s", card.BlockerCounts[rc], rc))
		}
		fmt.Fprintf(&b, "%-11s %s\n", "WAIT", strings.Join(parts, " · "))
	}

	if card.UnusedSlotsExplanation != "" {
		fmt.Fprintf(&b, "%-11s %d active · %s\n", "TARGET", card.TargetActive, card.UnusedSlotsExplanation)
	} else {
		fmt.Fprintf(&b, "%-11s %d active\n", "TARGET", card.TargetActive)
	}
	fmt.Fprintf(&b, "%-11s %s", "OUTCOME", card.OutcomeSummary)
	return b.String()
}

func summarizeAction(a contract.Action) string {
	switch a.Kind {
	case contract.ActionExpand:
		parts := make([]string, 0, 3)
		if a.Params.ReuseIdleCount > 0 {
			parts = append(parts, fmt.Sprintf("reuse %d idle", a.Params.ReuseIdleCount))
		}
		if a.Params.SpawnBatchCount > 0 {
			parts = append(parts, fmt.Sprintf("spawn %d", a.Params.SpawnBatchCount))
		}
		if a.Params.DeltaSlots > 0 && len(parts) == 0 {
			parts = append(parts, fmt.Sprintf("+%d slots", a.Params.DeltaSlots))
		}
		if a.Params.TargetSlots > 0 {
			parts = append(parts, fmt.Sprintf("target %d", a.Params.TargetSlots))
		}
		if len(parts) == 0 {
			return fmt.Sprintf("expand: %s", a.Reason)
		}
		return "expand: " + strings.Join(parts, ", ")
	case contract.ActionStartVerification:
		cnt := a.Params.SpawnBatchCount
		if cnt == 0 {
			cnt = len(a.Params.ReviewTaskNames)
		}
		if cnt > 0 {
			return fmt.Sprintf("verify: start %d independent reviews", cnt)
		}
		return "verify: start eligible reviews"
	case contract.ActionWakeMember:
		if a.Params.ReuseIdleCount > 0 {
			return fmt.Sprintf("wake: reuse %d parked members", a.Params.ReuseIdleCount)
		}
		return "wake: resume parked member"
	case contract.ActionContract:
		if a.Params.TargetSlots > 0 {
			return fmt.Sprintf("contract: target %d active (%s)", a.Params.TargetSlots, a.Reason)
		}
		return fmt.Sprintf("contract: reduce active demand (%s)", a.Reason)
	case contract.ActionConsolidate:
		return fmt.Sprintf("consolidate: merge compatible pending work (%s)", a.Reason)
	case contract.ActionYield:
		return fmt.Sprintf("yield: voluntarily defer refill (%s)", a.Reason)
	case contract.ActionSplitTask:
		if a.Params.Split != nil {
			return fmt.Sprintf("graph: split into %d isolated children (%s)", len(a.Params.Split.Children), a.AuthorityMode)
		}
		return fmt.Sprintf("graph: split task (%s)", a.AuthorityMode)
	case contract.ActionMergeTasks:
		if a.Params.Merge != nil {
			return fmt.Sprintf("graph: merge %d tasks preserving checks", len(a.Params.Merge.SourceTaskNames))
		}
		return "graph: merge compatible tasks"
	case contract.ActionProposeSettlement:
		return fmt.Sprintf("settle: emit settlement proposal (%s)", a.AuthorityMode)
	case contract.ActionEmitProposal:
		return fmt.Sprintf("proposal: request approval (%s)", a.Reason)
	default:
		return fmt.Sprintf("%s: %s (%s)", a.Kind, a.Reason, a.AuthorityMode)
	}
}

func hasSplitAction(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Kind == contract.ActionSplitTask {
			return true
		}
	}
	return false
}

func defaultDispositionSummary(d contract.DimensionDisposition) string {
	if d.LimitingDimension != "" {
		return fmt.Sprintf("%s (%s; limit=%s)", d.Status, d.Reason, SanitizeMetricLabel(d.LimitingDimension))
	}
	return fmt.Sprintf("%s (%s)", d.Status, d.Reason)
}

func buildInitialOutcomeSummary(batch contract.DecisionBatch) string {
	if len(batch.Actions) == 0 {
		return fmt.Sprintf("no action required (%s); target %d active", batch.NoChangeReason, batch.TargetActive)
	}
	return fmt.Sprintf("pending dispatch receipts (%d actions); not yet %d active", len(batch.Actions), batch.TargetActive)
}

func refreshOutcomeSummary(detail *TurnDetail) {
	if detail == nil {
		return
	}
	applied, pending, rejected, stale, unknown, zeroClaimNoOps := 0, 0, 0, 0, 0, 0
	for _, a := range detail.Actions {
		if a.ZeroClaimNoOp {
			zeroClaimNoOps++
		}
		switch a.Status {
		case contract.ApplyApplied:
			applied++
		case contract.ApplyPending:
			pending++
		case contract.ApplyRejected:
			rejected++
		case contract.ApplyStale:
			stale++
		default:
			unknown++
		}
	}
	detail.PendingReceipts = pending

	verified, failedOrTimeout, rolledBack := 0, 0, 0
	for _, o := range detail.Outcomes {
		switch o.Status {
		case contract.OutcomeVerifiedProgress:
			verified++
		case contract.OutcomeRejected, contract.OutcomeTimeout:
			failedOrTimeout++
		case contract.OutcomeRolledBack:
			rolledBack++
		}
	}
	detail.ObservedOutcomes = len(detail.Outcomes)

	var summary string
	switch {
	case len(detail.Actions) == 0:
		summary = fmt.Sprintf("no action required (%s); target %d active", detail.NoChangeReason, detail.Card.TargetActive)
	case verified > 0:
		summary = fmt.Sprintf("observed %d verified progress outcome(s); applied=%d pending=%d rejected=%d stale=%d",
			verified, applied, pending, rejected, stale)
	case rolledBack > 0:
		summary = fmt.Sprintf("rolled back %d outcome(s); applied=%d pending=%d rejected=%d stale=%d",
			rolledBack, applied, pending, rejected, stale)
	case failedOrTimeout > 0:
		summary = fmt.Sprintf("observed %d failed/timeout outcome(s); applied=%d pending=%d rejected=%d stale=%d",
			failedOrTimeout, applied, pending, rejected, stale)
	case pending > 0:
		summary = fmt.Sprintf("pending dispatch receipts (%d/%d pending, %d applied); not yet %d active",
			pending, len(detail.Actions), applied, detail.Card.TargetActive)
	case zeroClaimNoOps > 0:
		summary = fmt.Sprintf("dispatch settled: applied=%d rejected=%d stale=%d unknown=%d zero_claim_no_op=%d; target %d active",
			applied, rejected, stale, unknown, zeroClaimNoOps, detail.Card.TargetActive)
	default:
		summary = fmt.Sprintf("dispatch settled: applied=%d rejected=%d stale=%d unknown=%d; target %d active",
			applied, rejected, stale, unknown, detail.Card.TargetActive)
	}

	clean, _ := SanitizePublicText(summary, "dispatch status recorded")
	detail.Card.OutcomeSummary = clean
	detail.RenderedText = RenderCardText(detail.Card)
}

func deriveWhyNotExpanded(
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	unusedExpl, noChangeExpl string,
	blockers map[contract.ReasonCode]int,
) string {
	maxPossible := snap.Workforce.Active + snap.Workforce.AdditionalOpenings
	if len(batch.Actions) > 0 && batch.TargetActive >= maxPossible {
		return ""
	}
	if unusedExpl != "" {
		return unusedExpl
	}
	if noChangeExpl != "" {
		return noChangeExpl
	}
	parts := make([]string, 0, 4)
	unused := maxPossible - batch.TargetActive
	if unused > 0 {
		parts = append(parts, fmt.Sprintf("%d openings unused", unused))
	}
	if batch.Dispositions.Resources.Status == contract.DispositionBlocked {
		if lim := SanitizeMetricLabel(batch.Dispositions.Resources.LimitingDimension); lim != "" && lim != OtherLabel {
			parts = append(parts, fmt.Sprintf("limited by %s (%s)", lim, batch.Dispositions.Resources.Reason))
		} else {
			parts = append(parts, fmt.Sprintf("resources blocked (%s)", batch.Dispositions.Resources.Reason))
		}
	}
	if batch.Dispositions.Workforce.Status != contract.DispositionAct {
		parts = append(parts, fmt.Sprintf("workforce %s (%s)", batch.Dispositions.Workforce.Status, batch.Dispositions.Workforce.Reason))
	}
	if len(blockers) > 0 {
		reasons := make([]contract.ReasonCode, 0, len(blockers))
		for rc := range blockers {
			reasons = append(reasons, rc)
		}
		slices.Sort(reasons)
		bParts := make([]string, 0, len(reasons))
		for _, rc := range reasons {
			bParts = append(bParts, fmt.Sprintf("%d %s", blockers[rc], rc))
		}
		parts = append(parts, "blockers: "+strings.Join(bParts, ", "))
	}
	if len(parts) == 0 {
		return ""
	}
	clean, _ := SanitizePublicText(strings.Join(parts, "; "), "expansion constrained by current frontier or pool capacity")
	return clean
}

func splitTagLine(line string) (string, string) {
	if idx := strings.IndexByte(line, ':'); idx > 0 && idx <= 16 {
		return strings.TrimSpace(line[:idx]), strings.TrimSpace(line[idx+1:])
	}
	return "ACTION", line
}

func cloneTurnDetail(d TurnDetail) TurnDetail {
	out := d
	out.Card.Dispositions = cloneEightDispositions(d.Card.Dispositions)
	out.Card.BlockerCounts = maps.Clone(d.Card.BlockerCounts)
	out.Card.ActionSummary = slices.Clone(d.Card.ActionSummary)
	for i := range out.Dispositions {
		out.Dispositions[i].EvidenceRefs = slices.Clone(d.Dispositions[i].EvidenceRefs)
		if d.Dispositions[i].BlockerOverlay != nil {
			out.Dispositions[i].BlockerOverlay = d.Dispositions[i].BlockerOverlay.Clone()
		}
	}
	out.Actions = slices.Clone(d.Actions)
	for i := range out.Actions {
		out.Actions[i].EvidenceRefs = slices.Clone(d.Actions[i].EvidenceRefs)
		if d.Actions[i].ActualClaimedCount != nil {
			v := *d.Actions[i].ActualClaimedCount
			out.Actions[i].ActualClaimedCount = &v
		}
		out.Actions[i].RejectionReasons = clonePairRejectionViews(d.Actions[i].RejectionReasons)
	}
	out.Outcomes = slices.Clone(d.Outcomes)
	for i := range out.Outcomes {
		out.Outcomes[i].EvidenceRefs = slices.Clone(d.Outcomes[i].EvidenceRefs)
		if d.Outcomes[i].ObservedUsage != nil {
			u := *d.Outcomes[i].ObservedUsage
			out.Outcomes[i].ObservedUsage = &u
		}
	}
	out.Deliberation = cloneDeliberationView(d.Deliberation)
	out.StarterMemoria = cloneStarterMemoriaStatus(d.StarterMemoria)
	return out
}
