package contextelastic

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

// FakeClock provides a deterministic virtual clock for offline replay tests.
type FakeClock struct {
	now time.Time
}

// NewFakeClock returns a FakeClock initialized at start (or a canonical UTC
// baseline timestamp when start is zero).
func NewFakeClock(start time.Time) *FakeClock {
	if start.IsZero() {
		start = time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	}
	return &FakeClock{now: start.UTC()}
}

// Now returns the current virtual clock time.
func (c *FakeClock) Now() time.Time {
	if c == nil {
		return time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	}
	return c.now
}

// Advance moves the virtual clock forward by d (clamped to >= 0).
func (c *FakeClock) Advance(d time.Duration) time.Time {
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return c.now
}

// Set resets the virtual clock to t.
func (c *FakeClock) Set(t time.Time) {
	if !t.IsZero() {
		c.now = t.UTC()
	}
}

// ReplayEvent captures one observed runtime event in an offline replay stream.
type ReplayEvent struct {
	EventID                string        `json:"event_id"`
	Source                 string        `json:"source"`
	StreamSeq              uint64        `json:"stream_seq"`
	SessionIncarnation     string        `json:"session_incarnation"`
	RestartFromSession     string        `json:"restart_from_session,omitempty"`
	ScopeID                string        `json:"scope_id"`
	TaskID                 string        `json:"task_id"`
	TaskGeneration         uint64        `json:"task_generation"`
	LogicalTurn            uint64        `json:"logical_turn"`
	ToolRound              uint64        `json:"tool_round"`
	NodePhase              string        `json:"node_phase"`
	PlanHead               string        `json:"plan_head"`
	AuthorityEpoch         uint64        `json:"authority_epoch"`
	PolicyRevision         string        `json:"policy_revision"`
	ModelRevision          string        `json:"model_revision"`
	PriceRevision          string        `json:"price_revision"`
	WorkingSetRevision     uint64        `json:"working_set_revision"`
	BudgetRevision         uint64        `json:"budget_revision"`
	Trigger                TriggerPoint  `json:"trigger_point"`
	Host                   HostSurface   `json:"host_surface"`
	Role                   string        `json:"role"`
	Metering               MeteringClass `json:"metering_class"`
	IsBoundary             bool          `json:"is_boundary"`
	ObservedAt             time.Time     `json:"observed_at"`
	RequestPayload         []byte        `json:"request_payload,omitempty"`
	RequestModel           string        `json:"request_model,omitempty"`
	LeaseToken             string        `json:"lease_token,omitempty"`
	DeliveryCursor         uint64        `json:"delivery_cursor"`
	Usage                  *UsageCounter `json:"usage,omitempty"`
	ActiveBlocks           []BlockMeta   `json:"active_blocks,omitempty"`
	HardWindowTokens       int64         `json:"hard_window_tokens"`
	ElasticTargetTokens    int64         `json:"elastic_target_tokens"`
	UnknownSignals         []string      `json:"unknown_signals,omitempty"`
	TurnDecisionSnapshotID string        `json:"turn_decision_snapshot_id,omitempty"`
	TurnDecisionDigest     string        `json:"turn_decision_digest,omitempty"`
	Streaming              bool          `json:"streaming,omitempty"`
	PendingReview          bool          `json:"pending_review,omitempty"`
	IncompleteGroup        bool          `json:"incomplete_group,omitempty"`
	RestoreAvailable       bool          `json:"restore_available,omitempty"`
}

// StreamGap records a missing sequence range observed in a session stream.
type StreamGap struct {
	ScopeID            string `json:"scope_id"`
	SessionIncarnation string `json:"session_incarnation"`
	ExpectedSeq        uint64 `json:"expected_seq"`
	ObservedSeq        uint64 `json:"observed_seq"`
	MissingCount       uint64 `json:"missing_count"`
}

// EventReadMeta describes deduplication, sequence gap, and restart state for one read event.
type EventReadMeta struct {
	Duplicate bool       `json:"duplicate"`
	Gap       *StreamGap `json:"gap,omitempty"`
	Restart   bool       `json:"restart"`
}

// EventReader reads an ordered sequence of ReplayEvents with deduplication by
// (Source, EventID), monotonic stream-sequence gap detection, and restart tracking.
type EventReader struct {
	events       []ReplayEvent
	pos          int
	seenEvents   map[string]struct{}
	lastSeq      map[string]uint64
	seenSessions map[string]struct{}
	Gaps         []StreamGap
	Duplicates   int
	Restarts     int
}

// NewEventReader constructs a deterministic EventReader over events.
func NewEventReader(events []ReplayEvent) *EventReader {
	copied := make([]ReplayEvent, len(events))
	for i, ev := range events {
		ev.RequestPayload = bytes.Clone(ev.RequestPayload)
		ev.UnknownSignals = slices.Clone(ev.UnknownSignals)
		if ev.ActiveBlocks != nil {
			blocks := make([]BlockMeta, len(ev.ActiveBlocks))
			for j, b := range ev.ActiveBlocks {
				blocks[j] = b.Clone()
			}
			ev.ActiveBlocks = blocks
		}
		copied[i] = ev
	}
	return &EventReader{
		events:       copied,
		seenEvents:   make(map[string]struct{}),
		lastSeq:      make(map[string]uint64),
		seenSessions: make(map[string]struct{}),
	}
}

// NewEventReaderFromJSONL parses line-delimited JSON ReplayEvents from r.
func NewEventReaderFromJSONL(r io.Reader) (*EventReader, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil JSONL reader", ErrInvalidRecord)
	}
	var events []ReplayEvent
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	line := 0
	for sc.Scan() {
		line++
		raw := strings.TrimSpace(sc.Text())
		if raw == "" {
			continue
		}
		var ev ReplayEvent
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return nil, fmt.Errorf("%w: replay JSONL line %d: %v", ErrInvalidRecord, line, err)
		}
		events = append(events, ev)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%w: scan JSONL: %v", ErrInvalidRecord, err)
	}
	return NewEventReader(events), nil
}

// Next returns the next ReplayEvent and its stream metadata, or io.EOF at end.
func (er *EventReader) Next() (ReplayEvent, EventReadMeta, error) {
	if er == nil || er.pos >= len(er.events) {
		return ReplayEvent{}, EventReadMeta{}, io.EOF
	}
	ev := er.events[er.pos]
	er.pos++

	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"replay_event.event_id", ev.EventID},
		{"replay_event.source", ev.Source},
		{"replay_event.scope_id", ev.ScopeID},
		{"replay_event.session_incarnation", ev.SessionIncarnation},
	}); err != nil {
		return ReplayEvent{}, EventReadMeta{}, err
	}

	dedupKey := ev.Source + "\x00" + ev.EventID
	if _, dup := er.seenEvents[dedupKey]; dup {
		er.Duplicates++
		return ev, EventReadMeta{Duplicate: true}, nil
	}
	er.seenEvents[dedupKey] = struct{}{}

	var meta EventReadMeta
	sessKey := ev.ScopeID + "\x00" + ev.SessionIncarnation
	if ev.RestartFromSession != "" {
		if _, seen := er.seenSessions[sessKey]; !seen {
			meta.Restart = true
			er.Restarts++
		}
	}
	er.seenSessions[sessKey] = struct{}{}

	if ev.StreamSeq > 0 {
		prev := er.lastSeq[sessKey]
		if prev > 0 && ev.StreamSeq > prev+1 {
			gap := StreamGap{
				ScopeID:            ev.ScopeID,
				SessionIncarnation: ev.SessionIncarnation,
				ExpectedSeq:        prev + 1,
				ObservedSeq:        ev.StreamSeq,
				MissingCount:       ev.StreamSeq - (prev + 1),
			}
			er.Gaps = append(er.Gaps, gap)
			meta.Gap = &gap
		}
		if ev.StreamSeq > prev {
			er.lastSeq[sessKey] = ev.StreamSeq
		}
	}
	return ev, meta, nil
}

// DriverSnapshot freezes observable outbound driver state for zero-interference checks.
type DriverSnapshot struct {
	RequestDigests    []string `json:"request_digests"`
	TotalRequestBytes int64    `json:"total_request_bytes"`
	CallCount         int      `json:"call_count"`
	Model             string   `json:"model"`
	LeaseToken        string   `json:"lease_token"`
	DeliveryCursor    uint64   `json:"delivery_cursor"`
}

// Equal reports whether s and other match identically on every request byte
// digest, call count, model, lease, and delivery cursor.
func (s DriverSnapshot) Equal(other DriverSnapshot) bool {
	return s.TotalRequestBytes == other.TotalRequestBytes &&
		s.CallCount == other.CallCount &&
		s.Model == other.Model &&
		s.LeaseToken == other.LeaseToken &&
		s.DeliveryCursor == other.DeliveryCursor &&
		slices.Equal(s.RequestDigests, other.RequestDigests)
}

// FakeDriver records deterministic outbound requests, model/lease/cursor state,
// and Context Elasticity receipts without performing external network calls.
type FakeDriver struct {
	Capabilities     HostCapabilities
	Model            string
	LeaseToken       string
	DeliveryCursor   uint64
	Requests         [][]byte
	AppliedDecisions []Decision
	Receipts         []EffectReceipt
}

// NewFakeDriver creates a FakeDriver initialized with caps and starting model/lease.
func NewFakeDriver(caps HostCapabilities, model, leaseToken string, cursor uint64) *FakeDriver {
	return &FakeDriver{
		Capabilities:   caps.Clone(),
		Model:          model,
		LeaseToken:     leaseToken,
		DeliveryCursor: cursor,
	}
}

// Dispatch records one driver request execution (preserving payload verbatim
// unless mutated under an explicitly authorized mode/decision).
func (d *FakeDriver) Dispatch(payload []byte, model, leaseToken string, cursor uint64) {
	if len(payload) > 0 {
		d.Requests = append(d.Requests, bytes.Clone(payload))
	}
	if model != "" {
		d.Model = model
	}
	if leaseToken != "" {
		d.LeaseToken = leaseToken
	}
	if cursor > d.DeliveryCursor {
		d.DeliveryCursor = cursor
	}
}

// Snapshot returns a deterministic DriverSnapshot over all observed requests and state.
func (d *FakeDriver) Snapshot() DriverSnapshot {
	digests := make([]string, 0, len(d.Requests))
	var totalBytes int64
	for _, req := range d.Requests {
		sum := sha256.Sum256(req)
		digests = append(digests, hex.EncodeToString(sum[:]))
		totalBytes += int64(len(req))
	}
	return DriverSnapshot{
		RequestDigests:    digests,
		TotalRequestBytes: totalBytes,
		CallCount:         len(d.Requests),
		Model:             d.Model,
		LeaseToken:        d.LeaseToken,
		DeliveryCursor:    d.DeliveryCursor,
	}
}

// AssertZeroInterference verifies that the driver's observed state matches baseline
// identically (request bytes, call count, model, lease token, and cursor).
func (d *FakeDriver) AssertZeroInterference(baseline DriverSnapshot) error {
	if d == nil {
		return fmt.Errorf("%w: nil FakeDriver", ErrInvalidRecord)
	}
	got := d.Snapshot()
	if !got.Equal(baseline) {
		return fmt.Errorf("%w: driver diverged from baseline (calls %d vs %d, bytes %d vs %d, model %q vs %q, lease %q vs %q, cursor %d vs %d)",
			ErrPolicyDenied, got.CallCount, baseline.CallCount, got.TotalRequestBytes, baseline.TotalRequestBytes,
			got.Model, baseline.Model, got.LeaseToken, baseline.LeaseToken, got.DeliveryCursor, baseline.DeliveryCursor)
	}
	return nil
}

// CandidateScorer scores a single ContextSnapshot during offline replay.
type CandidateScorer interface {
	Score(snap ContextSnapshot, ev ReplayEvent) (Candidate, []ReasonCode, ObservedEstimateSplit, error)
}

// BaselineDeterministicScorer is the pure-Go zero-RPC reference scorer used for
// P0c offline replay and shadow baseline verification.
type BaselineDeterministicScorer struct{}

// Score evaluates snap deterministically without live provider calls.
func (BaselineDeterministicScorer) Score(snap ContextSnapshot, ev ReplayEvent) (Candidate, []ReasonCode, ObservedEstimateSplit, error) {
	action := ActionKeep
	reasons := []ReasonCode{ReasonNoChange}
	if snap.Mode == ModeOff {
		reasons = []ReasonCode{ReasonModeOff}
	} else if len(snap.CoverageGaps) > 0 || len(snap.UnknownFields) > 0 {
		reasons = []ReasonCode{ReasonCoverageGap}
	} else if snap.Mode == ModeShadow {
		reasons = []ReasonCode{ReasonShadowOnly}
	}

	pre := SafetyPreconditions{
		ExpectedPlanHead:           snap.PlanHead,
		ExpectedAuthorityEpoch:     snap.AuthorityEpoch,
		ExpectedTaskGeneration:     snap.TaskGeneration,
		ExpectedWorkingSetRevision: snap.WorkingSetRevision,
		ExpectedBudgetRevision:     snap.BudgetRevision,
		RequiresNonStreaming:       true,
		RequiresCompleteToolGroups: true,
	}
	cand := Candidate{
		CandidateID:          "cand_" + ev.EventID,
		Action:               action,
		TargetModel:          ev.RequestModel,
		RetainedPrefix:       Int64Range{Min: 0, Max: snap.ActiveTokensEstimate},
		PredictedFutureCalls: Int64Range{Min: 1, Max: 4},
		PredictedReuse:       Int64Range{Min: 0, Max: snap.ActiveTokensEstimate},
		EstimatedCost: CostEstimate{
			UnknownPricing: ev.Usage == nil,
		},
		Confidence:     1.0,
		Preconditions:  pre,
		FallbackAction: ActionKeep,
		IsUnchanged:    true,
	}
	split := ObservedEstimateSplit{}
	if ev.Usage != nil {
		if ev.Usage.PromptTokens != nil {
			split.ObservedInputTokens = *ev.Usage.PromptTokens
			split.ObservedFields = append(split.ObservedFields, "input_tokens")
		}
		if ev.Usage.CacheReadTokens != nil {
			split.ObservedCachedTokens = *ev.Usage.CacheReadTokens
			split.ObservedFields = append(split.ObservedFields, "cache_read_tokens")
		}
		if ev.Usage.CompletionTokens != nil {
			split.ObservedOutputTokens = *ev.Usage.CompletionTokens
			split.ObservedFields = append(split.ObservedFields, "output_tokens")
		}
	}
	return cand, reasons, split, nil
}

// CoverageDenominator summarizes observation completeness across boundary events.
type CoverageDenominator struct {
	ObservedBoundaries  int     `json:"observed_boundaries"`
	ExpectedBoundaries  int     `json:"expected_boundaries"`
	StreamGapMissing    int     `json:"stream_gap_missing"`
	UnknownSignalEvents int     `json:"unknown_signal_events"`
	CoverageRatio       float64 `json:"coverage_ratio"`
	CoveragePct         int     `json:"coverage_pct"`
}

// ReplayConfig configures an offline ReplayEngine run.
type ReplayConfig struct {
	Mode           Mode
	Arm            ArmMask
	PolicyRevision string
	Pricing        *PriceSchedule
	Clock          *FakeClock
	Scorer         CandidateScorer
}

// ReplayReport contains the deterministic outputs, decisions, receipts, normalized
// usage ledger, amplification metrics, and coverage report from a replay run.
type ReplayReport struct {
	Mode                  Mode                  `json:"mode"`
	Arm                   ArmID                 `json:"arm"`
	PolicyRevision        string                `json:"policy_revision"`
	TotalEvents           int                   `json:"total_events"`
	UniqueEvents          int                   `json:"unique_events"`
	DuplicateEvents       int                   `json:"duplicate_events"`
	SkippedNonBoundary    int                   `json:"skipped_non_boundary"`
	Restarts              int                   `json:"restarts"`
	StreamGaps            []StreamGap           `json:"stream_gaps,omitempty"`
	Coverage              CoverageDenominator   `json:"coverage"`
	Decisions             []Decision            `json:"decisions"`
	Receipts              []EffectReceipt       `json:"receipts"`
	NormalizedUsages      []NormalizedUsage     `json:"normalized_usages,omitempty"`
	AggregatedUsage       NormalizedUsage       `json:"aggregated_usage"`
	AmplificationRatio    float64               `json:"amplification_ratio"`
	AmplificationDefined  bool                  `json:"amplification_defined"`
	PeakResidentTokens    int64                 `json:"peak_resident_tokens"`
	UniqueIncludedTokens  int64                 `json:"unique_included_tokens"`
	FinalDriverSnapshot   DriverSnapshot        `json:"final_driver_snapshot"`
	ZeroInterferenceCheck bool                  `json:"zero_interference_check"`
	ReportDigest          string                `json:"report_digest"`
}

// VerifyZeroInterference checks whether r's FinalDriverSnapshot matches baseline
// identically on every outbound request, call count, model, lease, and cursor.
func (r ReplayReport) VerifyZeroInterference(baseline DriverSnapshot) error {
	if !r.FinalDriverSnapshot.Equal(baseline) {
		return fmt.Errorf("%w: replay final driver snapshot differs from baseline", ErrPolicyDenied)
	}
	return nil
}

// ReplayEngine executes deterministic offline replay of ReplayEvents over a FakeDriver.
type ReplayEngine struct {
	cfg ReplayConfig
}

// NewReplayEngine constructs a ReplayEngine defaulting unset mode to ModeOff,
// unset arm to ArmA, unset clock to NewFakeClock, and unset scorer to BaselineDeterministicScorer.
func NewReplayEngine(cfg ReplayConfig) (*ReplayEngine, error) {
	cfg.Mode = cfg.Mode.OrDefault()
	if !cfg.Mode.Valid() {
		return nil, fmt.Errorf("%w: invalid replay mode %q", ErrInvalidRecord, cfg.Mode)
	}
	if cfg.Arm.Arm == "" {
		arm, err := ArmMaskFor(ArmA)
		if err != nil {
			return nil, err
		}
		cfg.Arm = arm
	}
	if err := cfg.Arm.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.PolicyRevision) == "" {
		cfg.PolicyRevision = "pol_baseline_v1"
	}
	if err := ValidateOpaqueToken("replay.policy_revision", cfg.PolicyRevision, true); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = NewFakeClock(time.Time{})
	}
	if cfg.Scorer == nil {
		cfg.Scorer = BaselineDeterministicScorer{}
	}
	return &ReplayEngine{cfg: cfg}, nil
}

// Replay consumes all events from reader deterministically, updating driver,
// normalizer, and amplification ledger, and returns a ReplayReport with a canonical digest.
func (re *ReplayEngine) Replay(reader *EventReader, driver *FakeDriver) (ReplayReport, error) {
	if re == nil || reader == nil || driver == nil {
		return ReplayReport{}, fmt.Errorf("%w: nil replay engine, reader, or driver", ErrInvalidRecord)
	}
	if err := driver.Capabilities.Validate(); err != nil {
		return ReplayReport{}, err
	}

	normalizer := NewUsageNormalizer(re.cfg.Pricing)
	vocabDigest := VocabularyDigest()
	var ledgers = make(map[string]*AmplificationLedger)

	report := ReplayReport{
		Mode:           re.cfg.Mode,
		Arm:            re.cfg.Arm.Arm,
		PolicyRevision: re.cfg.PolicyRevision,
	}
	decisionCache := make(map[string]Decision)
	sessionHasGap := make(map[string]bool)
	var streamGapMissing int
	var unknownSigEvents int

	for {
		ev, meta, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return ReplayReport{}, err
		}
		report.TotalEvents++
		if meta.Duplicate {
			report.DuplicateEvents++
			continue
		}
		report.UniqueEvents++
		if meta.Restart {
			report.Restarts++
		}
		if meta.Gap != nil {
			report.StreamGaps = append(report.StreamGaps, *meta.Gap)
			streamGapMissing += int(meta.Gap.MissingCount)
			sessionHasGap[ev.ScopeID+"\x00"+ev.SessionIncarnation] = true
		}

		// Dispatch any outbound provider request onto the FakeDriver.
		// In off and shadow modes, payloads/model/lease/cursor pass through untouched.
		if len(ev.RequestPayload) > 0 {
			driver.Dispatch(ev.RequestPayload, ev.RequestModel, ev.LeaseToken, ev.DeliveryCursor)
		} else if ev.DeliveryCursor > driver.DeliveryCursor || ev.LeaseToken != "" || ev.RequestModel != "" {
			driver.Dispatch(nil, ev.RequestModel, ev.LeaseToken, ev.DeliveryCursor)
		}

		// Normalize observed usage (at most once per unique event).
		if ev.Usage != nil {
			norm, nErr := normalizer.Normalize(*ev.Usage)
			if nErr != nil {
				return ReplayReport{}, nErr
			}
			report.NormalizedUsages = append(report.NormalizedUsages, norm)
			ledger := ledgers[ev.ScopeID]
			if ledger == nil {
				ledger = NewAmplificationLedger(ev.ScopeID)
				ledgers[ev.ScopeID] = ledger
			}
			var residentTok int64
			for _, b := range ev.ActiveBlocks {
				residentTok += b.TokenEstimate
			}
			for _, b := range ev.ActiveBlocks {
				if err := ledger.RecordFirstIncluded(b.BlockID, b.SourceVersion, b.TokenEstimate, residentTok); err != nil {
					return ReplayReport{}, err
				}
			}
			if err := ledger.RecordRequest(norm); err != nil {
				return ReplayReport{}, err
			}
		}

		// Non-boundary noise (token deltas, heartbeats, policy echoes) never mints learning decisions.
		if !ev.IsBoundary {
			report.SkippedNonBoundary++
			continue
		}

		now := ev.ObservedAt
		if now.IsZero() {
			now = re.cfg.Clock.Now()
		} else {
			re.cfg.Clock.Set(now)
		}

		var covGaps []string
		var unknowns []string
		addGap := func(g string) {
			if !slices.Contains(covGaps, g) {
				covGaps = append(covGaps, g)
			}
		}
		addUnknown := func(u string) {
			if !slices.Contains(unknowns, u) {
				unknowns = append(unknowns, u)
			}
		}
		if meta.Gap != nil || sessionHasGap[ev.ScopeID+"\x00"+ev.SessionIncarnation] {
			addGap("stream_seq_gap")
		}
		if !driver.Capabilities.Has(CapObserveTurn) {
			addGap("observe_turn")
			addUnknown("observe_turn")
		}
		if !driver.Capabilities.Has(CapObserveUsage) {
			addUnknown("observe_usage")
		}
		if ev.Usage == nil {
			addUnknown("usage")
		}
		if ev.TurnDecisionDigest == "" {
			addUnknown("turn_decision_digest")
		}
		for _, us := range ev.UnknownSignals {
			addUnknown(us)
		}
		if len(unknowns) > 0 {
			unknownSigEvents++
		}
		slices.Sort(covGaps)
		slices.Sort(unknowns)

		var activeTok int64
		for _, b := range ev.ActiveBlocks {
			activeTok += b.TokenEstimate
		}
		obsCov := 100
		if len(covGaps) > 0 {
			obsCov = max(0, 100-10*len(covGaps))
		}

		metering := ev.Metering
		if metering == "" {
			metering = MeteringUnknown
		}
		snap := ContextSnapshot{
			SchemaVersion:          SchemaVersion,
			VocabularyVersion:      VocabularyVersion,
			VocabularyDigest:       vocabDigest,
			SnapshotID:             "snap_" + ev.EventID,
			TriggerPoint:           ev.Trigger,
			EventID:                ev.EventID,
			StreamSeq:              ev.StreamSeq,
			SessionIncarnation:     ev.SessionIncarnation,
			ScopeID:                ev.ScopeID,
			TaskID:                 ev.TaskID,
			TaskGeneration:         ev.TaskGeneration,
			LogicalTurn:            ev.LogicalTurn,
			ToolRound:              ev.ToolRound,
			NodePhase:              ev.NodePhase,
			PlanHead:               ev.PlanHead,
			AuthorityEpoch:         ev.AuthorityEpoch,
			PolicyRevision:         re.cfg.PolicyRevision,
			ModelRevision:          ev.ModelRevision,
			PriceRevision:          ev.PriceRevision,
			CapabilityRevision:     driver.Capabilities.CapabilityRev,
			WorkingSetRevision:     ev.WorkingSetRevision,
			BudgetRevision:         ev.BudgetRevision,
			Mode:                   re.cfg.Mode,
			Arm:                    re.cfg.Arm,
			Metering:               metering,
			HostSurface:            ev.Host,
			Role:                   ev.Role,
			TurnDecisionSnapshotID: ev.TurnDecisionSnapshotID,
			TurnDecisionDigest:     ev.TurnDecisionDigest,
			ObservedCoveragePct:    obsCov,
			CoverageGaps:           covGaps,
			UnknownFields:          unknowns,
			ActiveBlockCount:       len(ev.ActiveBlocks),
			ActiveTokensEstimate:   activeTok,
			HardWindowTokens:       ev.HardWindowTokens,
			ElasticTargetTokens:    ev.ElasticTargetTokens,
			ObservedAt:             now,
			TrustedSource:          true,
		}
		snapDigest, err := snap.CanonicalDigest()
		if err != nil {
			return ReplayReport{}, fmt.Errorf("snapshot for %s: %w", ev.EventID, err)
		}

		decID, err := ComputeDecisionID(snap.ScopeID, snap.EventID, snapDigest, re.cfg.PolicyRevision, re.cfg.Arm.Arm)
		if err != nil {
			return ReplayReport{}, err
		}
		if _, cached := decisionCache[decID]; cached {
			continue
		}

		cand, reasons, split, err := re.cfg.Scorer.Score(snap, ev)
		if err != nil {
			return ReplayReport{}, err
		}
		if len(reasons) == 0 {
			reasons = []ReasonCode{ReasonOK}
		}

		// Off and shadow modes strictly forbid live mutations.
		shadowOnly := !re.cfg.Mode.CanMutate()
		if !shadowOnly && (len(covGaps) > 0 || ev.Streaming || ev.PendingReview || ev.IncompleteGroup) {
			cand.Action = ActionKeep
			cand.IsUnchanged = true
			reasons = []ReasonCode{ReasonCoverageGap}
		}
		if !re.cfg.Arm.AllowsAction(cand.Action) {
			cand.Action = ActionKeep
			cand.IsUnchanged = true
			reasons = []ReasonCode{ReasonArmDisallowed}
		}

		dec := Decision{
			SchemaVersion:       SchemaVersion,
			VocabularyVersion:   VocabularyVersion,
			VocabularyDigest:    vocabDigest,
			DecisionID:          decID,
			ScopeID:             snap.ScopeID,
			EventID:             snap.EventID,
			SnapshotID:          snap.SnapshotID,
			SnapshotDigest:      snapDigest,
			TriggerPoint:        snap.TriggerPoint,
			Mode:                re.cfg.Mode,
			Arm:                 re.cfg.Arm,
			PolicyRevision:      re.cfg.PolicyRevision,
			SelectedCandidate:   cand,
			ReasonCodes:         reasons,
			Telemetry:           split,
			TargetWorkingSetRev: snap.WorkingSetRevision,
			Deadline:            now.Add(5 * time.Second),
			RequiredCaps:        RequiredCapabilitiesForAction(cand.Action),
			ShadowOnly:          shadowOnly,
			Summary:             RedactSummary(fmt.Sprintf("%s_%s_%s", snap.Mode, snap.TriggerPoint, cand.Action), 160),
			CreatedAt:           now,
		}
		if err := dec.Validate(); err != nil {
			return ReplayReport{}, fmt.Errorf("decision %s: %w", decID, err)
		}
		decisionCache[decID] = dec
		report.Decisions = append(report.Decisions, dec)

		effState := EffectUnchanged
		effReason := reasons[0]
		if re.cfg.Mode == ModeOff {
			effReason = ReasonModeOff
		} else if shadowOnly {
			effReason = ReasonShadowOnly
		}
		receipt := EffectReceipt{
			SchemaVersion:      SchemaVersion,
			ReceiptID:          "rcpt_" + ev.EventID,
			DecisionID:         dec.DecisionID,
			ScopeID:            snap.ScopeID,
			Action:             cand.Action,
			State:              effState,
			Reason:             effReason,
			Mode:               re.cfg.Mode,
			Arm:                re.cfg.Arm.Arm,
			HostSurface:        snap.HostSurface,
			BeforeTokens:       activeTok,
			AfterTokens:        activeTok,
			BeforeBytes:        int64(len(ev.RequestPayload)),
			AfterBytes:         int64(len(ev.RequestPayload)),
			LocalProjected:     false,
			Metering:           metering,
			Model:              ev.RequestModel,
			Source:             ev.Source,
			ObservationHorizon: "next_request",
			Summary:            dec.Summary,
			RecordedAt:         now,
		}
		if len(report.NormalizedUsages) > 0 && ev.Usage != nil {
			u := report.NormalizedUsages[len(report.NormalizedUsages)-1].ToUsageCounters()
			receipt.ActualUsage = &u
		}
		if err := receipt.Validate(); err != nil {
			return ReplayReport{}, fmt.Errorf("receipt %s: %w", receipt.ReceiptID, err)
		}
		report.Receipts = append(report.Receipts, receipt)
		driver.AppliedDecisions = append(driver.AppliedDecisions, dec)
		driver.Receipts = append(driver.Receipts, receipt)
	}

	report.AggregatedUsage = AggregateNormalizedUsage(report.NormalizedUsages)

	expectedBoundaries := len(report.Decisions) + streamGapMissing
	covRatio := 1.0
	covPct := 100
	if expectedBoundaries > 0 {
		covRatio = float64(len(report.Decisions)) / float64(expectedBoundaries)
		covPct = int(covRatio*100.0 + 0.5)
	}
	report.Coverage = CoverageDenominator{
		ObservedBoundaries:  len(report.Decisions),
		ExpectedBoundaries:  expectedBoundaries,
		StreamGapMissing:    streamGapMissing,
		UnknownSignalEvents: unknownSigEvents,
		CoverageRatio:       covRatio,
		CoveragePct:         covPct,
	}

	var sumVisInput, sumUniqueFirst, peakRes int64
	for _, lg := range ledgers {
		sumVisInput += lg.VisibleInputSum
		sumUniqueFirst += lg.UniqueFirstIncluded
		if lg.PeakResidentTokens > peakRes {
			peakRes = lg.PeakResidentTokens
		}
	}
	report.PeakResidentTokens = peakRes
	report.UniqueIncludedTokens = sumUniqueFirst
	if sumUniqueFirst > 0 {
		report.AmplificationRatio = float64(sumVisInput) / float64(sumUniqueFirst)
		report.AmplificationDefined = true
	}

	report.FinalDriverSnapshot = driver.Snapshot()
	report.ZeroInterferenceCheck = re.cfg.Mode == ModeOff || re.cfg.Mode == ModeShadow

	digest, err := canonicalSHA256(report)
	if err != nil {
		return ReplayReport{}, err
	}
	report.ReportDigest = digest
	return report, nil
}
