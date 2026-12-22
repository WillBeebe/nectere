package context

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// CompanionSchemaVersion identifies non-mutating v1 companion records.
	CompanionSchemaVersion = "nectere/turnloop-companion/v1"
)

var (
	// ErrRecursiveCompanionEvent is returned when a downstream callback
	// re-enters CompanionObserver or synthetic telemetry/deltas attempt to mint a turn.
	ErrRecursiveCompanionEvent = errors.New("turnloop/context: recursive or synthetic companion event rejected")

	// ErrNonShadowCompanion is returned when a v1 companion attempts to emit a
	// non-shadow mutating decision.
	ErrNonShadowCompanion = errors.New("turnloop/context: v1 companion records must remain shadow-only")
)

type companionInFlightKey struct{}

// IgnoreReason documents why a raw runtime signal was suppressed by the
// companion observer without advancing sequence numbers or minting turns.
type IgnoreReason string

const (
	IgnoreNone         IgnoreReason = ""
	IgnoreTokenDelta   IgnoreReason = "token_delta"
	IgnoreHeartbeat    IgnoreReason = "heartbeat"
	IgnorePing         IgnoreReason = "ping"
	IgnoreTelemetry    IgnoreReason = "telemetry"
	IgnoreReceipt      IgnoreReason = "receipt"
	IgnoreDecisionEcho IgnoreReason = "decision_echo"
)

// CoverageDenominator tracks observed vs expected logical turns and missing
// hooks per (Runtime, Role). Any gap forbids context-mutating intervention.
type CoverageDenominator struct {
	Runtime           contract.RuntimeKind `json:"runtime"`
	Role              contract.MemberRole    `json:"role"`
	SupportsPreTurn   bool                 `json:"supports_pre_turn"`
	SupportsPostTurn  bool                 `json:"supports_post_turn"`
	SupportsFailure   bool                 `json:"supports_failure"`
	SupportsCancel    bool                 `json:"supports_cancel"`
	ExpectedTurns     uint64               `json:"expected_turns"`
	ObservedTurns     uint64               `json:"observed_turns"`
	GapEvents         uint64               `json:"gap_events"`
	MissingHookEvents uint64               `json:"missing_hook_events"`
	CoverageGap       bool                 `json:"coverage_gap"`
	GapReason         contract.ReasonCode  `json:"gap_reason,omitempty"`
}

// CoverageRatio returns ObservedTurns / ExpectedTurns in [0,1].
func (c CoverageDenominator) CoverageRatio() float64 {
	if c.ExpectedTurns == 0 {
		return 0
	}
	if c.ObservedTurns >= c.ExpectedTurns {
		return 1
	}
	return float64(c.ObservedTurns) / float64(c.ExpectedTurns)
}

// ForbidsIntervention reports whether missing hooks, sequence gaps, or
// incomplete turn denominators forbid context-mutating intervention.
func (c CoverageDenominator) ForbidsIntervention() bool {
	return c.CoverageGap || c.ObservedTurns == 0 || c.ObservedTurns < c.ExpectedTurns ||
		c.GapEvents > 0 || c.MissingHookEvents > 0
}

// CompanionRecord is the non-mutating v1 companion record keyed to a committed
// contract.TurnEvent and contract.DecisionSnapshot without altering v1 digests.
type CompanionRecord struct {
	SchemaVersion             string                          `json:"schema_version"`
	CompanionID               string                          `json:"companion_id"`
	TurnEventID               string                          `json:"turn_event_id"`
	EventSource               contract.EventSource            `json:"event_source"`
	Runtime                   contract.RuntimeKind            `json:"runtime"`
	MemberRole                contract.MemberRole             `json:"member_role"`
	SessionIncarnation        string                          `json:"session_incarnation"`
	SwarmID                   string                          `json:"swarm_id"`
	RootSwarmID               string                          `json:"root_swarm_id"`
	LogicalTurnID             string                          `json:"logical_turn_id"`
	MonotonicSeq              uint64                          `json:"monotonic_seq"`
	TaskName                  string                          `json:"task_name,omitempty"`
	TaskGeneration            uint64                          `json:"task_generation,omitempty"`
	V1SnapshotID              string                          `json:"v1_snapshot_id"`
	V1SnapshotDigest          string                          `json:"v1_snapshot_digest"`
	ContextSnapshot           *contextelastic.ContextSnapshot `json:"context_snapshot,omitempty"`
	AdvisoryDecision          *contextelastic.Decision        `json:"advisory_decision,omitempty"`
	Coverage                  CoverageDenominator             `json:"coverage"`
	InterventionAllowed       bool                            `json:"intervention_allowed"`
	InterventionBlockedReason contextelastic.ReasonCode       `json:"intervention_blocked_reason"`
	ObservedAt                time.Time                       `json:"observed_at"`
}

// Validate checks companion schema, v1 snapshot digest binding, shadow-only
// restriction, and embedded contextelastic privacy/validity.
func (r CompanionRecord) Validate() error {
	if r.SchemaVersion != CompanionSchemaVersion {
		return fmt.Errorf("%w: companion schema %q", contextelastic.ErrIncompatibleVersion, r.SchemaVersion)
	}
	if err := contextelastic.ValidateOpaqueToken("companion.companion_id", r.CompanionID, true); err != nil {
		return err
	}
	if err := contextelastic.ValidateOpaqueToken("companion.turn_event_id", r.TurnEventID, false); err != nil {
		return err
	}
	if !r.EventSource.Valid() || !r.Runtime.Valid() {
		return fmt.Errorf("%w: invalid companion event_source or runtime", contextelastic.ErrInvalidRecord)
	}
	if r.MemberRole != "" && !r.MemberRole.Valid() {
		return fmt.Errorf("%w: invalid companion member_role %q", contextelastic.ErrInvalidRecord, r.MemberRole)
	}
	if err := contextelastic.ValidateOpaqueToken("companion.v1_snapshot_id", r.V1SnapshotID, false); err != nil {
		return err
	}
	if len(r.V1SnapshotDigest) != 64 {
		return fmt.Errorf("%w: companion.v1_snapshot_digest must be 64 hex chars", contextelastic.ErrInvalidRecord)
	}
	if r.MonotonicSeq == 0 {
		return fmt.Errorf("%w: companion.monotonic_seq must be >= 1", contextelastic.ErrInvalidRecord)
	}
	if r.InterventionAllowed {
		return ErrNonShadowCompanion
	}
	if !r.InterventionBlockedReason.Valid() {
		return fmt.Errorf("%w: invalid companion blocked reason %q", contextelastic.ErrInvalidRecord, r.InterventionBlockedReason)
	}
	if r.ContextSnapshot != nil {
		if err := r.ContextSnapshot.Validate(); err != nil {
			return err
		}
	}
	if r.AdvisoryDecision != nil {
		if !r.AdvisoryDecision.ShadowOnly {
			return ErrNonShadowCompanion
		}
		if err := r.AdvisoryDecision.Validate(); err != nil {
			return err
		}
	}
	if r.ObservedAt.IsZero() {
		return fmt.Errorf("%w: companion.observed_at is required", contextelastic.ErrInvalidRecord)
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of r.
func (r CompanionRecord) CanonicalDigest() (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Clone returns a deep copy of r.
func (r CompanionRecord) Clone() CompanionRecord {
	out := r
	if r.ContextSnapshot != nil {
		cs := r.ContextSnapshot.Clone()
		out.ContextSnapshot = &cs
	}
	if r.AdvisoryDecision != nil {
		ad := r.AdvisoryDecision.Clone()
		out.AdvisoryDecision = &ad
	}
	return out
}

// CompanionObserverStats tracks deterministic companion diagnostics.
// ExtraLLMCalls is structurally invariant at 0.
type CompanionObserverStats struct {
	CommittedCompanions  uint64
	DuplicatesSuppressed uint64
	GapsDetected         uint64
	TotalMissingSeqs     uint64
	SyntheticSuppressed  uint64
	RecursiveBlocked     uint64
	ExtraLLMCalls        uint64
}

// CompanionObserveResult reports the outcome of one ObserveCommitted call.
type CompanionObserveResult struct {
	Record       CompanionRecord
	Duplicate    bool
	IgnoredNoise bool
	IgnoreReason IgnoreReason
	GapDetected  bool
	MissingCount uint64
}

type coverageKey struct {
	runtime contract.RuntimeKind
	role    contract.MemberRole
}

// CompanionObserver observes committed v1 TurnEvent + DecisionSnapshot pairs
// non-mutatingly, maintains per-runtime/role coverage denominators, suppresses
// synthetic chatter/re-entry, and gates intervention on coverage completeness.
type CompanionObserver struct {
	mu       sync.Mutex
	seen     map[contract.TurnDedupeKey]CompanionRecord
	streams  map[contract.TurnStreamKey]uint64
	coverage map[coverageKey]*CoverageDenominator
	records  []CompanionRecord
	stats    CompanionObserverStats
}

// NewCompanionObserver creates a new non-mutating P2b CompanionObserver.
func NewCompanionObserver() *CompanionObserver {
	return &CompanionObserver{
		seen:     make(map[contract.TurnDedupeKey]CompanionRecord),
		streams:  make(map[contract.TurnStreamKey]uint64),
		coverage: make(map[coverageKey]*CoverageDenominator),
	}
}

// RegisterDriverCoverage configures baseline hook/driver capability expectations
// for a (RuntimeKind, MemberRole) pair.
func (o *CompanionObserver) RegisterDriverCoverage(status contract.DriverCoverageStatus) {
	o.mu.Lock()
	defer o.mu.Unlock()
	key := coverageKey{runtime: status.Runtime, role: status.MemberRole}
	den := o.ensureCoverageLocked(key)
	den.SupportsPreTurn = status.SupportsPreTurn
	den.SupportsPostTurn = status.SupportsPostTurn
	den.SupportsFailure = status.SupportsFailure
	den.SupportsCancel = status.SupportsCancel
	if status.CoverageGap {
		den.CoverageGap = true
		if status.GapReason != "" {
			den.GapReason = status.GapReason
		} else {
			den.GapReason = contract.ReasonCoverageGap
		}
	}
}

// ForbidsIntervention reports whether (runtime, role) has a coverage gap or
// incomplete denominator that forbids context-mutating intervention.
func (o *CompanionObserver) ForbidsIntervention(rt contract.RuntimeKind, role contract.MemberRole) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	den, ok := o.coverage[coverageKey{runtime: rt, role: role}]
	if !ok {
		return true
	}
	return den.ForbidsIntervention()
}

// CoverageFor returns a snapshot of the coverage denominator for (rt, role).
func (o *CompanionObserver) CoverageFor(rt contract.RuntimeKind, role contract.MemberRole) (CoverageDenominator, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	den, ok := o.coverage[coverageKey{runtime: rt, role: role}]
	if !ok {
		return CoverageDenominator{}, false
	}
	return *den, true
}

// AllCoverage returns all tracked coverage denominators in deterministic order.
func (o *CompanionObserver) AllCoverage() []CoverageDenominator {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]CoverageDenominator, 0, len(o.coverage))
	for _, den := range o.coverage {
		out = append(out, *den)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Runtime != out[j].Runtime {
			return out[i].Runtime < out[j].Runtime
		}
		return out[i].Role < out[j].Role
	})
	return out
}

// Stats returns diagnostic counters (ExtraLLMCalls is always 0).
func (o *CompanionObserver) Stats() CompanionObserverStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stats
}

// Records returns a cloned slice of all committed CompanionRecords.
func (o *CompanionObserver) Records() []CompanionRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]CompanionRecord, len(o.records))
	for i, rec := range o.records {
		out[i] = rec.Clone()
	}
	return out
}

// ObserveSynthetic records suppressed token deltas, heartbeats, pings,
// telemetry, receipts, or decision echoes without advancing sequences or minting
// companion turns.
func (o *CompanionObserver) ObserveSynthetic(ctx context.Context, reason IgnoreReason) (CompanionObserveResult, error) {
	if ctx != nil && ctx.Value(companionInFlightKey{}) != nil {
		o.mu.Lock()
		o.stats.RecursiveBlocked++
		o.mu.Unlock()
		return CompanionObserveResult{}, ErrRecursiveCompanionEvent
	}
	o.mu.Lock()
	o.stats.SyntheticSuppressed++
	o.mu.Unlock()
	return CompanionObserveResult{
		IgnoredNoise: true,
		IgnoreReason: reason,
	}, nil
}

// ObserveCommitted attaches a non-mutating CompanionRecord to a committed v1
// TurnEvent and DecisionSnapshot. Neither ev nor v1Snap is ever modified.
func (o *CompanionObserver) ObserveCommitted(
	ctx context.Context,
	ev contract.TurnEvent,
	v1Snap contract.DecisionSnapshot,
	ctxSnap *contextelastic.ContextSnapshot,
	advisory *contextelastic.Decision,
) (CompanionObserveResult, error) {
	if ctx != nil && ctx.Value(companionInFlightKey{}) != nil {
		o.mu.Lock()
		o.stats.RecursiveBlocked++
		o.mu.Unlock()
		return CompanionObserveResult{}, ErrRecursiveCompanionEvent
	}
	if reason := detectSyntheticTurnEvent(ev); reason != IgnoreNone {
		o.mu.Lock()
		o.stats.SyntheticSuppressed++
		o.mu.Unlock()
		return CompanionObserveResult{
			IgnoredNoise: true,
			IgnoreReason: reason,
		}, nil
	}
	if err := ev.Validate(); err != nil {
		return CompanionObserveResult{}, err
	}
	v1Digest, err := v1Snap.CanonicalDigest()
	if err != nil {
		return CompanionObserveResult{}, err
	}
	if ctxSnap != nil {
		if err := ctxSnap.Validate(); err != nil {
			return CompanionObserveResult{}, err
		}
	}
	if advisory != nil {
		if !advisory.ShadowOnly {
			return CompanionObserveResult{}, ErrNonShadowCompanion
		}
		if err := advisory.Validate(); err != nil {
			return CompanionObserveResult{}, err
		}
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	dedupeKey := ev.DedupeKey()
	if existing, dup := o.seen[dedupeKey]; dup {
		o.stats.DuplicatesSuppressed++
		return CompanionObserveResult{
			Record:    existing.Clone(),
			Duplicate: true,
		}, nil
	}

	// Sequence gap accounting per stream.
	streamKey := ev.StreamKey()
	lastSeq := o.streams[streamKey]
	var gapDetected bool
	var missingCount uint64
	if ev.MonotonicSeq > lastSeq+1 {
		gapDetected = true
		missingCount = ev.MonotonicSeq - (lastSeq + 1)
		o.stats.GapsDetected++
		o.stats.TotalMissingSeqs += missingCount
	}
	if ev.MonotonicSeq > lastSeq {
		o.streams[streamKey] = ev.MonotonicSeq
	}

	role := ev.MemberRole
	if role == "" {
		role = contract.RoleCoordinator
	}
	covKey := coverageKey{runtime: ev.Runtime, role: role}
	den := o.ensureCoverageLocked(covKey)
	if !ev.Phase.IsNonTurnTrigger() {
		den.ExpectedTurns += 1 + missingCount
		if ev.MissingHook {
			den.MissingHookEvents++
			den.CoverageGap = true
			if ev.CoverageGapReason != "" {
				den.GapReason = ev.CoverageGapReason
			} else {
				den.GapReason = contract.ReasonCoverageGap
			}
		} else {
			den.ObservedTurns++
		}
	}
	if gapDetected {
		den.GapEvents++
		den.CoverageGap = true
		den.GapReason = contract.ReasonCoverageGap
	}

	blockedReason := contextelastic.ReasonShadowOnly
	if den.ForbidsIntervention() {
		blockedReason = contextelastic.ReasonCoverageGap
	}

	compID := "cmp_" + v1Digest[:12] + "_" + fmt.Sprintf("%d", ev.MonotonicSeq)
	rec := CompanionRecord{
		SchemaVersion:             CompanionSchemaVersion,
		CompanionID:               compID,
		TurnEventID:               ev.EventID,
		EventSource:               ev.Source,
		Runtime:                   ev.Runtime,
		MemberRole:                role,
		SessionIncarnation:        ev.SessionIncarnation,
		SwarmID:                   ev.SwarmID,
		RootSwarmID:               ev.RootSwarmID,
		LogicalTurnID:             ev.LogicalTurnID,
		MonotonicSeq:              ev.MonotonicSeq,
		TaskName:                  ev.TaskName,
		TaskGeneration:            ev.TaskGeneration,
		V1SnapshotID:              v1Snap.SnapshotID,
		V1SnapshotDigest:          v1Digest,
		Coverage:                  *den,
		InterventionAllowed:       false,
		InterventionBlockedReason: blockedReason,
		ObservedAt:                ev.ObservedAt,
	}
	if ctxSnap != nil {
		cs := ctxSnap.Clone()
		rec.ContextSnapshot = &cs
	}
	if advisory != nil {
		ad := advisory.Clone()
		rec.AdvisoryDecision = &ad
	}
	if err := rec.Validate(); err != nil {
		return CompanionObserveResult{}, err
	}
	o.seen[dedupeKey] = rec.Clone()
	o.records = append(o.records, rec.Clone())
	o.stats.CommittedCompanions++

	return CompanionObserveResult{
		Record:       rec,
		GapDetected:  gapDetected,
		MissingCount: missingCount,
	}, nil
}

// WithInFlightGuard returns a child context carrying the companion observer
// re-entrancy guard for downstream callbacks.
func WithInFlightGuard(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, companionInFlightKey{}, struct{}{})
}

func (o *CompanionObserver) ensureCoverageLocked(key coverageKey) *CoverageDenominator {
	den, ok := o.coverage[key]
	if !ok {
		den = &CoverageDenominator{
			Runtime: key.runtime,
			Role:    key.role,
		}
		o.coverage[key] = den
	}
	return den
}

func detectSyntheticTurnEvent(ev contract.TurnEvent) IgnoreReason {
	if ev.Phase.IsNonTurnTrigger() {
		return IgnoreNone
	}
	for _, ref := range ev.EvidenceRefs {
		switch strings.ToLower(ref.Kind) {
		case "token_delta":
			return IgnoreTokenDelta
		case "heartbeat", "heartbeat_echo":
			return IgnoreHeartbeat
		case "ping":
			return IgnorePing
		case "telemetry", "telemetry_echo":
			return IgnoreTelemetry
		case "receipt", "receipt_echo":
			return IgnoreReceipt
		case "decision_echo", "cogito_echo":
			return IgnoreDecisionEcho
		}
	}
	lowerID := strings.ToLower(ev.EventID)
	switch {
	case strings.HasPrefix(lowerID, "token_delta:"):
		return IgnoreTokenDelta
	case strings.HasPrefix(lowerID, "heartbeat:"):
		return IgnoreHeartbeat
	case strings.HasPrefix(lowerID, "ping:"):
		return IgnorePing
	case strings.HasPrefix(lowerID, "telemetry:"):
		return IgnoreTelemetry
	case strings.HasPrefix(lowerID, "receipt:"):
		return IgnoreReceipt
	case strings.HasPrefix(lowerID, "echo:") || strings.HasPrefix(lowerID, "decision_echo:"):
		return IgnoreDecisionEcho
	default:
		return IgnoreNone
	}
}

var _ = slices.Clone[[]CompanionRecord]
