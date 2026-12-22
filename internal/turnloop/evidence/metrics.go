package evidence

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// DefaultMaxLatencySamples bounds the sliding window retained per latency
	// metric for percentile computation (p50/p95/p99).
	DefaultMaxLatencySamples = 1024

	// DefaultMaxPolicyLabels caps distinct sanitized policy_version labels in
	// operational metrics before folding overflow into "other".
	DefaultMaxPolicyLabels = 32
)

// DefaultLatencyBoundsMs mirrors nectere/internal/telemetry/hist.go bounds in ms.
var DefaultLatencyBoundsMs = []float64{
	1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 15000, 60000,
}

// HistogramBucket is one cumulative upper-bound histogram bucket.
type HistogramBucket struct {
	UpperBoundMs float64 `json:"upper_bound_ms"`
	Count        uint64  `json:"count"`
}

// LatencyStats summarizes a bounded latency distribution with fixed histogram
// buckets and sliding-window percentiles.
type LatencyStats struct {
	Count         uint64            `json:"count"`
	SumMs         float64           `json:"sum_ms"`
	MaxMs         float64           `json:"max_ms"`
	P50Ms         float64           `json:"p50_ms"`
	P95Ms         float64           `json:"p95_ms"`
	P99Ms         float64           `json:"p99_ms"`
	OverflowCount uint64            `json:"overflow_count,omitempty"`
	Buckets       []HistogramBucket `json:"buckets,omitempty"`
}

type boundedLatency struct {
	bounds  []float64
	buckets []uint64
	inf     uint64
	count   uint64
	sumMs   float64
	maxMs   float64

	window   []float64
	maxWin   int
	writeIdx int
	filled   bool
}

func newBoundedLatency(maxWindow int) *boundedLatency {
	if maxWindow <= 0 {
		maxWindow = DefaultMaxLatencySamples
	}
	b := slices.Clone(DefaultLatencyBoundsMs)
	return &boundedLatency{
		bounds:  b,
		buckets: make([]uint64, len(b)),
		window:  make([]float64, 0, maxWindow),
		maxWin:  maxWindow,
	}
}

func (l *boundedLatency) observe(d time.Duration) {
	if d < 0 {
		return
	}
	ms := float64(d) / float64(time.Millisecond)
	l.count++
	l.sumMs += ms
	if ms > l.maxMs {
		l.maxMs = ms
	}
	placed := false
	for i, bound := range l.bounds {
		if ms <= bound {
			l.buckets[i]++
			placed = true
			break
		}
	}
	if !placed {
		l.inf++
	}
	if len(l.window) < l.maxWin {
		l.window = append(l.window, ms)
	} else {
		l.window[l.writeIdx] = ms
		l.writeIdx = (l.writeIdx + 1) % l.maxWin
		l.filled = true
	}
}

func (l *boundedLatency) snapshot() LatencyStats {
	if l == nil || l.count == 0 {
		return LatencyStats{}
	}
	out := LatencyStats{
		Count:         l.count,
		SumMs:         l.sumMs,
		MaxMs:         l.maxMs,
		OverflowCount: l.inf,
		Buckets:       make([]HistogramBucket, len(l.bounds)),
	}
	var cum uint64
	for i, b := range l.bounds {
		cum += l.buckets[i]
		out.Buckets[i] = HistogramBucket{
			UpperBoundMs: b,
			Count:        cum,
		}
	}
	sorted := slices.Clone(l.window)
	slices.Sort(sorted)
	out.P50Ms = quantile(sorted, 0.50)
	out.P95Ms = quantile(sorted, 0.95)
	out.P99Ms = quantile(sorted, 0.99)
	return out
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// PhaseLatencyMetrics separates decision, launch, execution, contraction,
// admission, queue, and local evaluation latencies (Revision 5 §§8.1, 8.5).
type PhaseLatencyMetrics struct {
	EvaluationLatency   LatencyStats `json:"evaluation_latency"`
	FitToDecision       LatencyStats `json:"fit_to_decision"`
	DecisionToStart     LatencyStats `json:"decision_to_start"`
	StartToUsefulResult LatencyStats `json:"start_to_useful_result"`
	ContractToRelease   LatencyStats `json:"contract_to_release"`
	AdmissionLatency    LatencyStats `json:"admission_latency"`
	QueueDelay          LatencyStats `json:"queue_delay"`
}

// RuntimeCoverageStats reports per-runtime turn-loop hook coverage and event
// stream integrity without exposing entity IDs (Revision 5 §§8.5, 8.6).
type RuntimeCoverageStats struct {
	Runtime            contract.RuntimeKind `json:"runtime"`
	MemberRole         contract.MemberRole  `json:"member_role"`
	SupportsPreTurn    bool                 `json:"supports_pre_turn"`
	SupportsPostTurn   bool                 `json:"supports_post_turn"`
	SupportsFailure    bool                 `json:"supports_failure"`
	SupportsCancel     bool                 `json:"supports_cancel"`
	CoverageGap        bool                 `json:"coverage_gap,omitempty"`
	GapReason          contract.ReasonCode  `json:"gap_reason,omitempty"`
	ObservedTurns      uint64               `json:"observed_turns"`
	EvaluatedAllEight  uint64               `json:"evaluated_all_eight"`
	MissingHooks       uint64               `json:"missing_hooks,omitempty"`
	SequenceGaps       uint64               `json:"sequence_gaps,omitempty"`
	MissingEvents      uint64               `json:"missing_events,omitempty"`
	DuplicateEvents    uint64               `json:"duplicate_events,omitempty"`
	OutOfOrderEvents   uint64               `json:"out_of_order_events,omitempty"`
	ExtraBillableCalls uint64               `json:"extra_billable_calls,omitempty"`
	FallbackCount      uint64               `json:"fallback_count,omitempty"`
}

// QualityCounters keeps rework, failures, timeouts, abandoned runs, dissent,
// reversals, and settlement counts explicitly separate (Revision 5 §8.5:400).
type QualityCounters struct {
	ReworkCount            uint64 `json:"rework_count"`
	FailedAttempts         uint64 `json:"failed_attempts"`
	Timeouts               uint64 `json:"timeouts"`
	AbandonedRuns          uint64 `json:"abandoned_runs"`
	DuplicateWork          uint64 `json:"duplicate_work"`
	FailedHandoffs         uint64 `json:"failed_handoffs"`
	DissentCount           uint64 `json:"dissent_count"`
	Reversals              uint64 `json:"reversals"`
	LaunchFailures         uint64 `json:"launch_failures"`
	QuarantinedHolds       uint64 `json:"quarantined_holds"`
	Revocations            uint64 `json:"revocations"`
	Cancellations          uint64 `json:"cancellations"`
	UnknownResults         uint64 `json:"unknown_results"`
	ReservationCostTotal   int64  `json:"reservation_cost_total"`
	ReservationRefundTotal int64  `json:"reservation_refund_total"`
}

// OperationalEventKind classifies explicit quality/reliability operational
// signals reported by Package I or orchestration layers.
type OperationalEventKind string

const (
	OpEventRework        OperationalEventKind = "rework"
	OpEventAbandonedRun  OperationalEventKind = "abandoned_run"
	OpEventDuplicateWork OperationalEventKind = "duplicate_work"
	OpEventFailedHandoff OperationalEventKind = "failed_handoff"
	OpEventDissent       OperationalEventKind = "dissent"
	OpEventReversal      OperationalEventKind = "reversal"
	OpEventLaunchFailure OperationalEventKind = "launch_failure"
	OpEventExtraBillable OperationalEventKind = "extra_billable_call"
)

// Valid reports whether k is a supported operational event kind.
func (k OperationalEventKind) Valid() bool {
	switch k {
	case OpEventRework, OpEventAbandonedRun, OpEventDuplicateWork,
		OpEventFailedHandoff, OpEventDissent, OpEventReversal,
		OpEventLaunchFailure, OpEventExtraBillable:
		return true
	default:
		return false
	}
}

// GoalLifecycleSample records primary end-to-end goal progress/completion times
// (Revision 5 §8.5:400).
type GoalLifecycleSample struct {
	TimeToFirstUsefulProgress time.Duration `json:"time_to_first_useful_progress_ns,omitempty"`
	TimeToVerifiedCompletion  time.Duration `json:"time_to_verified_completion_ns,omitempty"`
	VerifiedCompleted         bool          `json:"verified_completed,omitempty"`
}

// OperatorPoolView is the privacy-safe local pool status projection for UI and
// operator CLI views (Revision 5 §8.5:402). Reading it never authorizes work.
type OperatorPoolView struct {
	PoolLabel          string                    `json:"pool_label"`
	IncarnationLabel   string                    `json:"incarnation_label"`
	OwnerEpoch         uint64                    `json:"owner_epoch"`
	PoolRev            uint64                    `json:"pool_rev"`
	Envelope           contract.ResourceVector   `json:"envelope"`
	Used               contract.ResourceVector   `json:"used"`
	HeldUnsettled      contract.ResourceVector   `json:"held_unsettled"`
	Free               contract.ResourceVector   `json:"free"`
	QueuedCount        int                       `json:"queued_count"`
	HeldCount          int                       `json:"held_count"`
	StartingCount      int                       `json:"starting_count"`
	RunningCount       int                       `json:"running_count"`
	DrainingCount      int                       `json:"draining_count"`
	QuarantinedCount   int                       `json:"quarantined_count"`
	OldestWaitMs       float64                   `json:"oldest_wait_ms"`
	WaitingSwarmCount  int                       `json:"waiting_swarm_count"`
	BlockedSwarmCount  int                       `json:"blocked_swarm_count"`
	HighestWaitingBand contract.PriorityBand     `json:"highest_waiting_band,omitempty"`
	Cordoned           bool                      `json:"cordoned,omitempty"`
	CordonReason       contract.ReasonCode       `json:"cordon_reason,omitempty"`
	Pressure           contract.ResourcePressure `json:"pressure"`
	LaunchFailures     uint64                    `json:"launch_failures"`
	LastReconcileAt    time.Time                 `json:"last_reconcile_at"`
}

// ProjectPoolStatus converts a contract.PoolStatusSnapshot into an ID-free,
// path-free OperatorPoolView.
func ProjectPoolStatus(snap contract.PoolStatusSnapshot, launchFailures uint64) (OperatorPoolView, error) {
	if err := snap.Capacity.Validate(); err != nil {
		return OperatorPoolView{}, fmt.Errorf("invalid pool status capacity: %w", err)
	}
	if snap.QueuedCount < 0 || snap.HeldCount < 0 || snap.StartingCount < 0 ||
		snap.RunningCount < 0 || snap.DrainingCount < 0 || snap.QuarantinedCount < 0 ||
		snap.OldestWait < 0 {
		return OperatorPoolView{}, fmt.Errorf("%w: negative pool status counts", contract.ErrInvalidSnapshot)
	}
	return OperatorPoolView{
		PoolLabel:          SanitizeMetricLabel(snap.PoolID),
		IncarnationLabel:   SanitizeMetricLabel(snap.PoolIncarnation),
		OwnerEpoch:         snap.OwnerEpoch,
		PoolRev:            snap.PoolRev,
		Envelope:           snap.Capacity.Envelope.Clone(),
		Used:               snap.Capacity.Used.Clone(),
		HeldUnsettled:      snap.Capacity.HeldUnsettled.Clone(),
		Free:               snap.Capacity.Free.Clone(),
		QueuedCount:        snap.QueuedCount,
		HeldCount:          snap.HeldCount,
		StartingCount:      snap.StartingCount,
		RunningCount:       snap.RunningCount,
		DrainingCount:      snap.DrainingCount,
		QuarantinedCount:   snap.QuarantinedCount,
		OldestWaitMs:       float64(snap.OldestWait) / float64(time.Millisecond),
		WaitingSwarmCount:  snap.Capacity.Contention.WaitingSwarmCount,
		BlockedSwarmCount:  snap.Capacity.Contention.BlockedSwarmCount,
		HighestWaitingBand: snap.Capacity.Contention.HighestWaitingBand,
		Cordoned:           snap.Capacity.Cordoned,
		CordonReason:       snap.Capacity.CordonReason,
		Pressure:           snap.Capacity.Pressure,
		LaunchFailures:     launchFailures,
		LastReconcileAt:    snap.LastReconcileAt,
	}, nil
}

// OperationalMetricsSnapshot is the read-only, privacy-safe operational
// telemetry bundle surfaced to AuxPane, status commands, and Package I
// (Revision 5 §§8.1, 8.5, 8.6). Every label is sanitized; entity IDs never appear.
type OperationalMetricsSnapshot struct {
	TotalDecisions             uint64                                                       `json:"total_decisions"`
	FallbackDecisions          uint64                                                       `json:"fallback_decisions"`
	NoChangeDecisions          uint64                                                       `json:"no_change_decisions"`
	Latencies                  PhaseLatencyMetrics                                          `json:"latencies"`
	GoalFirstUsefulProgress    LatencyStats                                                 `json:"goal_first_useful_progress"`
	GoalVerifiedCompletion     LatencyStats                                                 `json:"goal_verified_completion"`
	VerifiedCompletions        uint64                                                       `json:"verified_completions"`
	ObservedCPUHours           float64                                                      `json:"observed_cpu_hours"`
	ObservedCPUSamples         uint64                                                       `json:"observed_cpu_samples"`
	UnknownUsageSamples        uint64                                                       `json:"unknown_usage_samples"`
	CompletionsPerCPUHour      float64                                                      `json:"completions_per_cpu_hour"`
	CompletionsPerCPUHourKnown bool                                                         `json:"completions_per_cpu_hour_known"`
	PeakObservedCPUMilli       int64                                                        `json:"peak_observed_cpu_milli"`
	PeakObservedMemoryMiB      int64                                                        `json:"peak_observed_memory_mib"`
	Quality                    QualityCounters                                              `json:"quality"`
	RuntimeCoverage            []RuntimeCoverageStats                                       `json:"runtime_coverage,omitempty"`
	DispositionsByDimension    map[contract.Dimension]map[contract.DispositionStatus]uint64 `json:"dispositions_by_dimension,omitempty"`
	ReasonCounts               map[contract.ReasonCode]uint64                               `json:"reason_counts,omitempty"`
	ActionCountsByKind         map[contract.ActionKind]uint64                               `json:"action_counts_by_kind,omitempty"`
	ActionResultsByStatus      map[contract.ActionApplyStatus]uint64                        `json:"action_results_by_status,omitempty"`
	OutcomesByStatus           map[contract.OutcomeStatus]uint64                            `json:"outcomes_by_status,omitempty"`
	OutcomesByWorkClass        map[contract.WorkClass]uint64                                `json:"outcomes_by_work_class,omitempty"`
	OutcomesByPolicyVersion    map[string]uint64                                            `json:"outcomes_by_policy_version,omitempty"`
	ForecastsRejected          uint64                                                       `json:"forecasts_rejected,omitempty"`
	HeldOutExcluded            uint64                                                       `json:"held_out_excluded,omitempty"`
	DeliberationTotal          uint64                                                       `json:"deliberation_total,omitempty"`
	DeliberationChallenged     uint64                                                       `json:"deliberation_challenged,omitempty"`
	DeliberationChallengeChgd  uint64                                                       `json:"deliberation_challenge_changed,omitempty"`
	DeliberationRevertedToRule uint64                                                       `json:"deliberation_reverted_to_rule,omitempty"`
	BlockerOverlayCount        uint64                                                       `json:"blocker_overlay_count,omitempty"`
	BlockerOverlaysByKind      map[contract.BlockerKind]uint64                              `json:"blocker_overlays_by_kind,omitempty"`
	ZeroClaimNoOps             uint64                                                       `json:"zero_claim_no_ops,omitempty"`
	EligibilityRejections      map[contract.EligibilityRejectionReason]uint64               `json:"eligibility_rejections,omitempty"`
}

type coverageKey struct {
	runtime contract.RuntimeKind
	role    contract.MemberRole
}

type metricsCollector struct {
	maxPolicyLabels int

	totalDecisions    uint64
	fallbackDecisions uint64
	noChangeDecisions uint64

	evalLatency         *boundedLatency
	fitToDecision       *boundedLatency
	decisionToStart     *boundedLatency
	startToUsefulResult *boundedLatency
	contractToRelease   *boundedLatency
	admissionLatency    *boundedLatency
	queueDelay          *boundedLatency
	goalFirstProgress   *boundedLatency
	goalCompletion      *boundedLatency

	verifiedCompletions   uint64
	observedCPUDur        time.Duration
	observedCPUSamples    uint64
	unknownUsageSamples   uint64
	peakObservedCPUMilli  int64
	peakObservedMemoryMiB int64

	quality  QualityCounters
	coverage map[coverageKey]*RuntimeCoverageStats

	dispositions  map[contract.Dimension]map[contract.DispositionStatus]uint64
	reasons       map[contract.ReasonCode]uint64
	actionKinds   map[contract.ActionKind]uint64
	actionResults map[contract.ActionApplyStatus]uint64
	outcomeStatus map[contract.OutcomeStatus]uint64
	outcomeClass  map[contract.WorkClass]uint64
	outcomePolicy map[string]uint64

	blockerOverlays       map[contract.BlockerKind]uint64
	eligibilityRejections map[contract.EligibilityRejectionReason]uint64

	forecastsRejected          uint64
	heldOutExcluded            uint64
	deliberationTotal          uint64
	deliberationChallenged     uint64
	deliberationChallengeChgd  uint64
	deliberationRevertedToRule uint64
	blockerOverlayCount        uint64
	zeroClaimNoOps             uint64
}

func newMetricsCollector(maxLatencySamples, maxPolicyLabels int) *metricsCollector {
	if maxLatencySamples <= 0 {
		maxLatencySamples = DefaultMaxLatencySamples
	}
	if maxPolicyLabels <= 0 {
		maxPolicyLabels = DefaultMaxPolicyLabels
	}
	return &metricsCollector{
		maxPolicyLabels:     maxPolicyLabels,
		evalLatency:         newBoundedLatency(maxLatencySamples),
		fitToDecision:       newBoundedLatency(maxLatencySamples),
		decisionToStart:     newBoundedLatency(maxLatencySamples),
		startToUsefulResult: newBoundedLatency(maxLatencySamples),
		contractToRelease:   newBoundedLatency(maxLatencySamples),
		admissionLatency:    newBoundedLatency(maxLatencySamples),
		queueDelay:          newBoundedLatency(maxLatencySamples),
		goalFirstProgress:   newBoundedLatency(maxLatencySamples),
		goalCompletion:      newBoundedLatency(maxLatencySamples),
		coverage:            make(map[coverageKey]*RuntimeCoverageStats),
		dispositions:        make(map[contract.Dimension]map[contract.DispositionStatus]uint64),
		reasons:             make(map[contract.ReasonCode]uint64),
		actionKinds:         make(map[contract.ActionKind]uint64),
		actionResults:       make(map[contract.ActionApplyStatus]uint64),
		outcomeStatus:       make(map[contract.OutcomeStatus]uint64),
		outcomeClass:          make(map[contract.WorkClass]uint64),
		outcomePolicy:         make(map[string]uint64),
		blockerOverlays:       make(map[contract.BlockerKind]uint64),
		eligibilityRejections: make(map[contract.EligibilityRejectionReason]uint64),
	}
}

func (m *metricsCollector) ensureCoverage(rt contract.RuntimeKind, role contract.MemberRole) *RuntimeCoverageStats {
	k := coverageKey{runtime: rt, role: role}
	st, ok := m.coverage[k]
	if !ok {
		st = &RuntimeCoverageStats{
			Runtime:    rt,
			MemberRole: role,
		}
		m.coverage[k] = st
	}
	return st
}

func (m *metricsCollector) recordDriverCoverage(statuses []contract.DriverCoverageStatus) {
	for _, s := range statuses {
		if !s.Runtime.Valid() {
			continue
		}
		role := s.MemberRole
		if role != "" && !role.Valid() {
			continue
		}
		st := m.ensureCoverage(s.Runtime, role)
		st.SupportsPreTurn = s.SupportsPreTurn
		st.SupportsPostTurn = s.SupportsPostTurn
		st.SupportsFailure = s.SupportsFailure
		st.SupportsCancel = s.SupportsCancel
		st.CoverageGap = s.CoverageGap || !(s.SupportsPreTurn && s.SupportsPostTurn && s.SupportsFailure && s.SupportsCancel)
		if s.GapReason != "" && s.GapReason.Valid() {
			st.GapReason = s.GapReason
		} else if st.CoverageGap && st.GapReason == "" {
			st.GapReason = contract.ReasonCoverageGap
		}
	}
}

func (m *metricsCollector) recordTurnEvent(ev contract.TurnEvent, seqRes contract.SequenceObserveResult) {
	st := m.ensureCoverage(ev.Runtime, ev.MemberRole)
	if seqRes.Duplicate {
		st.DuplicateEvents++
		return
	}
	if seqRes.OutOfOrder {
		st.OutOfOrderEvents++
	}
	if seqRes.GapDetected {
		st.SequenceGaps++
		st.MissingEvents += seqRes.MissingCount
	}
	st.ObservedTurns++
	if ev.MissingHook {
		st.MissingHooks++
		st.CoverageGap = true
		if ev.CoverageGapReason != "" && ev.CoverageGapReason.Valid() {
			st.GapReason = ev.CoverageGapReason
		} else if st.GapReason == "" {
			st.GapReason = contract.ReasonCoverageGap
		}
	}
}

func (m *metricsCollector) recordDecision(snap contract.DecisionSnapshot, batch contract.DecisionBatch) {
	m.totalDecisions++
	if batch.Fallback {
		m.fallbackDecisions++
	}
	if len(batch.Actions) == 0 {
		m.noChangeDecisions++
		if batch.NoChangeReason.Valid() {
			m.reasons[batch.NoChangeReason]++
		}
	}
	m.evalLatency.observe(batch.EvaluationLatency)

	for _, d := range batch.Dispositions.Slice() {
		byStatus, ok := m.dispositions[d.Dimension]
		if !ok {
			byStatus = make(map[contract.DispositionStatus]uint64)
			m.dispositions[d.Dimension] = byStatus
		}
		byStatus[d.Status]++
		if d.Reason.Valid() {
			m.reasons[d.Reason]++
		}
		if d.BlockerOverlay != nil && d.BlockerOverlay.Blocker.Valid() && d.BlockerOverlay.Blocker != contract.BlockerNone {
			m.blockerOverlayCount++
			m.blockerOverlays[d.BlockerOverlay.Blocker]++
		}
	}
	if batch.Deliberation != nil && batch.Deliberation.Depth > 0 {
		m.deliberationTotal++
		if batch.Deliberation.Depth >= 2 {
			m.deliberationChallenged++
		}
		if batch.Deliberation.ChallengeChanged {
			m.deliberationChallengeChgd++
		}
		if batch.Deliberation.RevertedToRule {
			m.deliberationRevertedToRule++
		}
	}
	for _, a := range batch.Actions {
		m.actionKinds[a.Kind]++
		if a.Reason.Valid() {
			m.reasons[a.Reason]++
		}
	}
	m.recordDriverCoverage(snap.DriverCoverage)
	for _, dc := range snap.DriverCoverage {
		if dc.Runtime.Valid() {
			st := m.ensureCoverage(dc.Runtime, dc.MemberRole)
			st.EvaluatedAllEight++
			if batch.Fallback {
				st.FallbackCount++
			}
		}
	}
}

func (m *metricsCollector) recordActionResult(res contract.ActionResult) {
	m.actionResults[res.Status]++
	if res.Reason.Valid() {
		m.reasons[res.Reason]++
	}
	if res.IsZeroClaimNoOp() {
		m.zeroClaimNoOps++
	}
	for _, pr := range res.RejectionReasons {
		if pr.Reason.Valid() {
			m.eligibilityRejections[pr.Reason]++
		}
	}
}

func (m *metricsCollector) recordOutcome(o contract.Outcome) {
	m.outcomeStatus[o.Status]++
	if o.WorkloadClass != "" && o.WorkloadClass.Valid() {
		m.outcomeClass[o.WorkloadClass]++
	}
	pLabel := SanitizeMetricLabel(o.PolicyVersion)
	if _, exists := m.outcomePolicy[pLabel]; !exists && len(m.outcomePolicy) >= m.maxPolicyLabels {
		pLabel = OtherLabel
	}
	m.outcomePolicy[pLabel]++

	switch o.Status {
	case contract.OutcomeVerifiedProgress:
		m.verifiedCompletions += uint64(o.VerifiedProgress.AcceptedOutputs)
		if o.VerifiedProgress.AcceptedOutputs == 0 && o.VerifiedProgress.HasVerifiedProgress() {
			m.verifiedCompletions++
		}
	case contract.OutcomeRejected:
		m.quality.FailedAttempts++
		m.quality.ReworkCount++
	case contract.OutcomeTimeout:
		m.quality.Timeouts++
		m.quality.FailedAttempts++
	case contract.OutcomeRolledBack:
		m.quality.Reversals++
		m.quality.ReworkCount++
	}
	if o.ObservedUsage != nil {
		m.recordUsage(*o.ObservedUsage)
	}
}

func (m *metricsCollector) recordTerminalReceipt(r contract.TerminalReceipt) {
	m.quality.ReservationCostTotal += r.ReservationCost
	m.quality.ReservationRefundTotal += r.ReservationRefund
	if r.Disposition.Valid() {
		m.reasons[r.Disposition]++
	}
	if r.FinalState == contract.ExecQuarantined {
		m.quality.QuarantinedHolds++
	}
	switch r.TerminationReason {
	case contract.TerminationNoStart:
		m.quality.LaunchFailures++
	case contract.TerminationFailed:
		m.quality.FailedAttempts++
	case contract.TerminationTimeout:
		m.quality.Timeouts++
	case contract.TerminationRevoked:
		m.quality.Revocations++
	case contract.TerminationCancelled:
		m.quality.Cancellations++
	case contract.TerminationResultUnknown:
		m.quality.UnknownResults++
	case contract.TerminationQuarantined:
		if r.FinalState != contract.ExecQuarantined {
			m.quality.QuarantinedHolds++
		}
	}
	// Derive queue and admission latencies from lifecycle timestamps when present.
	if r.Lifecycle.HeldAtUTC != nil && !r.Lifecycle.HeldAtUTC.Before(r.Lifecycle.QueuedAtUTC) {
		m.queueDelay.observe(r.Lifecycle.HeldAtUTC.Sub(r.Lifecycle.QueuedAtUTC))
	}
	if r.Lifecycle.StartedAtUTC != nil && !r.Lifecycle.StartedAtUTC.Before(r.Lifecycle.QueuedAtUTC) {
		m.admissionLatency.observe(r.Lifecycle.StartedAtUTC.Sub(r.Lifecycle.QueuedAtUTC))
	}
	m.recordUsage(r.Usage)
}

func (m *metricsCollector) recordUsage(u contract.ObservedResourceUsage) {
	if !u.Known {
		m.unknownUsageSamples++
		return
	}
	m.observedCPUSamples++
	m.observedCPUDur += u.CPUDuration
	if u.PeakCPUMilli > m.peakObservedCPUMilli {
		m.peakObservedCPUMilli = u.PeakCPUMilli
	}
	if u.PeakMemoryMiB > m.peakObservedMemoryMiB {
		m.peakObservedMemoryMiB = u.PeakMemoryMiB
	}
}

func (m *metricsCollector) recordPhaseLatency(s contract.PhaseLatencySample) error {
	if s.FitToDecision < 0 || s.DecisionToStart < 0 || s.StartToUsefulResult < 0 ||
		s.ContractToRelease < 0 || s.AdmissionLatency < 0 || s.QueueDelay < 0 {
		return fmt.Errorf("%w: negative phase latency duration", contract.ErrInvalidEvent)
	}
	if s.FitToDecision > 0 {
		m.fitToDecision.observe(s.FitToDecision)
	}
	if s.DecisionToStart > 0 {
		m.decisionToStart.observe(s.DecisionToStart)
	}
	if s.StartToUsefulResult > 0 {
		m.startToUsefulResult.observe(s.StartToUsefulResult)
	}
	if s.ContractToRelease > 0 {
		m.contractToRelease.observe(s.ContractToRelease)
	}
	if s.AdmissionLatency > 0 {
		m.admissionLatency.observe(s.AdmissionLatency)
	}
	if s.QueueDelay > 0 {
		m.queueDelay.observe(s.QueueDelay)
	}
	return nil
}

func (m *metricsCollector) recordGoalLifecycle(s GoalLifecycleSample) error {
	if s.TimeToFirstUsefulProgress < 0 || s.TimeToVerifiedCompletion < 0 {
		return fmt.Errorf("%w: negative goal lifecycle duration", contract.ErrInvalidEvent)
	}
	if s.TimeToFirstUsefulProgress > 0 {
		m.goalFirstProgress.observe(s.TimeToFirstUsefulProgress)
	}
	if s.TimeToVerifiedCompletion > 0 {
		m.goalCompletion.observe(s.TimeToVerifiedCompletion)
	}
	if s.VerifiedCompleted {
		m.verifiedCompletions++
	}
	return nil
}

func (m *metricsCollector) recordOperationalEvent(kind OperationalEventKind, rt contract.RuntimeKind, role contract.MemberRole, count uint64) error {
	if !kind.Valid() {
		return fmt.Errorf("%w: unknown operational event kind %q", contract.ErrInvalidEvent, kind)
	}
	if count == 0 {
		count = 1
	}
	switch kind {
	case OpEventRework:
		m.quality.ReworkCount += count
	case OpEventAbandonedRun:
		m.quality.AbandonedRuns += count
	case OpEventDuplicateWork:
		m.quality.DuplicateWork += count
	case OpEventFailedHandoff:
		m.quality.FailedHandoffs += count
	case OpEventDissent:
		m.quality.DissentCount += count
	case OpEventReversal:
		m.quality.Reversals += count
	case OpEventLaunchFailure:
		m.quality.LaunchFailures += count
	case OpEventExtraBillable:
		if rt.Valid() {
			st := m.ensureCoverage(rt, role)
			st.ExtraBillableCalls += count
		}
	}
	return nil
}

func (m *metricsCollector) snapshot() OperationalMetricsSnapshot {
	cpuHours := m.observedCPUDur.Hours()
	var compPerCPUHr float64
	compKnown := cpuHours > 0
	if compKnown {
		compPerCPUHr = float64(m.verifiedCompletions) / cpuHours
	}

	out := OperationalMetricsSnapshot{
		TotalDecisions:    m.totalDecisions,
		FallbackDecisions: m.fallbackDecisions,
		NoChangeDecisions: m.noChangeDecisions,
		Latencies: PhaseLatencyMetrics{
			EvaluationLatency:   m.evalLatency.snapshot(),
			FitToDecision:       m.fitToDecision.snapshot(),
			DecisionToStart:     m.decisionToStart.snapshot(),
			StartToUsefulResult: m.startToUsefulResult.snapshot(),
			ContractToRelease:   m.contractToRelease.snapshot(),
			AdmissionLatency:    m.admissionLatency.snapshot(),
			QueueDelay:          m.queueDelay.snapshot(),
		},
		GoalFirstUsefulProgress:    m.goalFirstProgress.snapshot(),
		GoalVerifiedCompletion:     m.goalCompletion.snapshot(),
		VerifiedCompletions:        m.verifiedCompletions,
		ObservedCPUHours:           cpuHours,
		ObservedCPUSamples:         m.observedCPUSamples,
		UnknownUsageSamples:        m.unknownUsageSamples,
		CompletionsPerCPUHour:      compPerCPUHr,
		CompletionsPerCPUHourKnown: compKnown,
		PeakObservedCPUMilli:       m.peakObservedCPUMilli,
		PeakObservedMemoryMiB:      m.peakObservedMemoryMiB,
		Quality:                    m.quality,
		ForecastsRejected:          m.forecastsRejected,
		HeldOutExcluded:            m.heldOutExcluded,
		DeliberationTotal:          m.deliberationTotal,
		DeliberationChallenged:     m.deliberationChallenged,
		DeliberationChallengeChgd:  m.deliberationChallengeChgd,
		DeliberationRevertedToRule: m.deliberationRevertedToRule,
		BlockerOverlayCount:        m.blockerOverlayCount,
		ZeroClaimNoOps:             m.zeroClaimNoOps,
	}

	if len(m.coverage) > 0 {
		out.RuntimeCoverage = make([]RuntimeCoverageStats, 0, len(m.coverage))
		for _, st := range m.coverage {
			out.RuntimeCoverage = append(out.RuntimeCoverage, *st)
		}
		slices.SortFunc(out.RuntimeCoverage, func(a, b RuntimeCoverageStats) int {
			if a.Runtime != b.Runtime {
				return strings.Compare(string(a.Runtime), string(b.Runtime))
			}
			return strings.Compare(string(a.MemberRole), string(b.MemberRole))
		})
	}
	if len(m.dispositions) > 0 {
		out.DispositionsByDimension = make(map[contract.Dimension]map[contract.DispositionStatus]uint64, len(m.dispositions))
		for dim, inner := range m.dispositions {
			out.DispositionsByDimension[dim] = maps.Clone(inner)
		}
	}
	if len(m.reasons) > 0 {
		out.ReasonCounts = maps.Clone(m.reasons)
	}
	if len(m.actionKinds) > 0 {
		out.ActionCountsByKind = maps.Clone(m.actionKinds)
	}
	if len(m.actionResults) > 0 {
		out.ActionResultsByStatus = maps.Clone(m.actionResults)
	}
	if len(m.outcomeStatus) > 0 {
		out.OutcomesByStatus = maps.Clone(m.outcomeStatus)
	}
	if len(m.outcomeClass) > 0 {
		out.OutcomesByWorkClass = maps.Clone(m.outcomeClass)
	}
	if len(m.outcomePolicy) > 0 {
		out.OutcomesByPolicyVersion = maps.Clone(m.outcomePolicy)
	}
	if len(m.blockerOverlays) > 0 {
		out.BlockerOverlaysByKind = maps.Clone(m.blockerOverlays)
	}
	if len(m.eligibilityRejections) > 0 {
		out.EligibilityRejections = maps.Clone(m.eligibilityRejections)
	}
	return out
}
