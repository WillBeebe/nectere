package server

// Revision 5 §8.2 Read-Only Decision Card Server Projection
//
// This file is strictly scoped to its dedicated handler/projection surface.
// Route and static-asset registration live in sibling server files (owned
// separately by Package I) and MUST be wired as follows during final integration:
//
// 1. Asset Manifest (`nectere/internal/server/assets.go`):
//    - In `appJSManifest` ("swarm" family), insert `"assets/js/05_decision_cards.js"`
//      BEFORE `"assets/js/05_swarm_events.js"` (required by `expectedFamilyOrderRules["05"]`
//      in `assets_test.go`, which asserts the 05 family ends with `05_swarm_events.js`).
//    - In `appJSChunkManifest` (recommended: `"app-panels.js"`, or `"app-core.js"`),
//      add `"assets/js/05_decision_cards.js"` so `appJSChunkManifest` remains an exact
//      disjoint partition of `appJSModules`.
//
// 2. HTTP Routes (`nectere/internal/server/server.go` in `(*Server).routes()`):
//    - `{"GET /api/swarms/{id}/decision-cards", s.handleSwarmDecisionCards}`
//    - `{"GET /api/swarms/{id}/decision-cards/{decision_id}", s.handleSwarmDecisionCardDetail}`
//
// 3. UI Mount & SSE Refresh (`index.html`, `05_swarm_overview.js`, `05_swarm_events.js`, `02_api.js`):
//    - Add read-only container `<section id="sw-decision-cards" class="hidden" aria-label="Turn decision cards"></section>`
//      in AuxPane (`#subtab-overview` or `#swarm-workspace`).
//    - Add API helpers on `N.api`:
//        `getSwarmDecisionCards(id, { sinceSeq, limit })` -> `GET /api/swarms/{id}/decision-cards?...`
//        `getSwarmDecisionCardDetail(id, decisionId)` -> `GET /api/swarms/{id}/decision-cards/{decisionId}`
//    - Invoke `window.__nectere.decisionCards.attach(container, { swarmId, ... })` when
//      viewing a local swarm, and refresh via SSE (`since_seq`) when `TurnLoopConfig.OnDecision`
//      publishes a decision event.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

const (
	// DecisionCardsSchemaVersion identifies the public-safe UI payload emitted by
	// GET /api/swarms/{id}/decision-cards and .../decision-cards/{decision_id}.
	DecisionCardsSchemaVersion = "nectere/turnloop-decision-cards/v1"

	defaultDecisionCardsLimit    = 50
	maxDecisionCardsLimit        = 200
	defaultDecisionTimelineLimit = 64
	maxDecisionTimelineLimit     = 128
	maxDecisionDetailActions     = 64
	maxDecisionDetailOutcomes    = 32
	maxDecisionEvidenceRefs      = 16
	maxDecisionCoverageEntries   = 16
)

var (
	errDecisionCardNotFound = errors.New("server/decision_cards: decision card not found")
	errDecisionInvalidID    = errors.New("server/decision_cards: invalid decision_id")
)

// TurnLoopReader is the narrow read-only interface consumed from *swarm.Manager
// (documented in Package I bb-12-ad024666 and swarm/turnloop.go:473-561).
// All methods return redacted deep copies, perform zero model calls, and grant
// zero compute capacity.
type TurnLoopReader interface {
	TurnLoopRevision() uint64
	TurnLoopOverview(sinceSeq uint64, maxCards int) (evidence.UIOverview, bool)
	TurnLoopCards(sinceSeq uint64, limit int) ([]evidence.CardSummary, uint64, bool, bool)
	TurnLoopDecisionDetail(decisionID string) (evidence.TurnDetail, bool)
	TurnLoopTimeline(sinceSeq uint64, limit int) ([]evidence.TimelinePoint, uint64, bool, bool)
}

type coverageMatrixReader interface {
	TurnLoopCoverageMatrix() []swarm.RuntimeCoverageEntry
}

var _ TurnLoopReader = (*swarm.Manager)(nil)

type evidenceStoreTurnLoopReader struct {
	store *evidence.Store
}

// NewEvidenceTurnLoopReader wraps a Package H *evidence.Store as a TurnLoopReader
// for decoupled projection testing and modular integration.
func NewEvidenceTurnLoopReader(store *evidence.Store) TurnLoopReader {
	return &evidenceStoreTurnLoopReader{store: store}
}

func (r *evidenceStoreTurnLoopReader) TurnLoopRevision() uint64 {
	if r == nil || r.store == nil {
		return 0
	}
	return r.store.Revision()
}

func (r *evidenceStoreTurnLoopReader) TurnLoopOverview(sinceSeq uint64, maxCards int) (evidence.UIOverview, bool) {
	if r == nil || r.store == nil {
		return evidence.UIOverview{}, false
	}
	return r.store.Overview(sinceSeq, maxCards), true
}

func (r *evidenceStoreTurnLoopReader) TurnLoopCards(sinceSeq uint64, limit int) ([]evidence.CardSummary, uint64, bool, bool) {
	if r == nil || r.store == nil {
		return nil, 0, false, false
	}
	cards, latest, trunc := r.store.ListCards(sinceSeq, limit)
	return cards, latest, trunc, true
}

func (r *evidenceStoreTurnLoopReader) TurnLoopDecisionDetail(decisionID string) (evidence.TurnDetail, bool) {
	if r == nil || r.store == nil {
		return evidence.TurnDetail{}, false
	}
	return r.store.TurnDetail(decisionID)
}

func (r *evidenceStoreTurnLoopReader) TurnLoopTimeline(sinceSeq uint64, limit int) ([]evidence.TimelinePoint, uint64, bool, bool) {
	if r == nil || r.store == nil {
		return nil, 0, false, false
	}
	pts, latest, trunc := r.store.Timeline(sinceSeq, limit)
	return pts, latest, trunc, true
}

// DecisionCardListItem extends evidence.CardSummary with explicit UI badges so
// AuxPane can render unknown vs zero states, blocker totals, "why not expanded"
// answers, redacted adaptive deliberation traces, explicit blocker overlays,
// and the Revision 5 §8.2 card text without eager extra round-trips.
type DecisionCardListItem struct {
	evidence.CardSummary
	HasUnknownChecks  bool                                            `json:"has_unknown_checks,omitempty"`
	UnknownDimensions []contract.Dimension                            `json:"unknown_dimensions,omitempty"`
	BlockedDimensions []contract.Dimension                            `json:"blocked_dimensions,omitempty"`
	TotalBlockers     int                                             `json:"total_blockers"`
	WhyNotExpanded    string                                          `json:"why_not_expanded,omitempty"`
	RenderedText      string                                          `json:"rendered_text,omitempty"`
	Deliberation      *evidence.DeliberationView                      `json:"deliberation,omitempty"`
	BlockerOverlays   map[contract.Dimension]*contract.BlockerOverlay `json:"blocker_overlays,omitempty"`
}

// DecisionDeliberationMetricsView surfaces redacted adaptive reasoning depth,
// blocker-overlay, and zero-claim wake telemetry without leaking raw IDs,
// paths, or cross-swarm data. Pointer-containing fields precede scalar fields.
type DecisionDeliberationMetricsView struct {
	BlockerOverlaysByKind      map[contract.BlockerKind]uint64                `json:"blocker_overlays_by_kind,omitempty"`
	EligibilityRejections      map[contract.EligibilityRejectionReason]uint64 `json:"eligibility_rejections,omitempty"`
	DeliberationTotal          uint64                                         `json:"deliberation_total"`
	DeliberationChallenged     uint64                                         `json:"deliberation_challenged"`
	DeliberationChallengeChgd  uint64                                         `json:"deliberation_challenge_changed"`
	DeliberationRevertedToRule uint64                                         `json:"deliberation_reverted_to_rule"`
	BlockerOverlayCount        uint64                                         `json:"blocker_overlay_count"`
	ZeroClaimNoOps             uint64                                         `json:"zero_claim_no_ops"`
}

// DecisionMissedParallelismView separates exact missed task-seconds, bounded
// lower bounds, unknown measurement gaps, and unapproved latent splits.
// TotalMissedTaskSeconds is nil when no known intervals have been observed so
// UI never mistakes an unknown gap for 0.
type DecisionMissedParallelismView struct {
	TotalMissedTaskSeconds      *float64                    `json:"total_missed_task_seconds"`
	ExactMissedTaskSeconds      float64                     `json:"exact_missed_task_seconds"`
	LowerBoundMissedTaskSeconds float64                     `json:"lower_bound_missed_task_seconds"`
	ContainsLowerBound          bool                        `json:"contains_lower_bound,omitempty"`
	KnownIntervalCount          int                         `json:"known_interval_count"`
	KnownIntervalSeconds        float64                     `json:"known_interval_seconds"`
	UnknownIntervalCount        int                         `json:"unknown_interval_count"`
	UnknownIntervalSeconds      float64                     `json:"unknown_interval_seconds"`
	HasUnknownGaps              bool                        `json:"has_unknown_gaps,omitempty"`
	CurrentLatentSplitCount     int                         `json:"current_latent_split_count,omitempty"`
	MaxLatentSplitCount         int                         `json:"max_latent_split_count,omitempty"`
	BlockersByReason            map[contract.ReasonCode]int `json:"blockers_by_reason,omitempty"`
}

// DecisionPoolSummaryView is the sanitized local pool capacity view surfaced in
// AuxPane alongside turn cards (without granting capacity or exposing raw paths).
type DecisionPoolSummaryView struct {
	Known            bool                      `json:"known"`
	PoolLabel        string                    `json:"pool_label"`
	OwnerEpoch       uint64                    `json:"owner_epoch"`
	PoolRev          uint64                    `json:"pool_rev"`
	RunningCount     int                       `json:"running_count"`
	StartingCount    int                       `json:"starting_count"`
	DrainingCount    int                       `json:"draining_count"`
	QueuedCount      int                       `json:"queued_count"`
	QuarantinedCount int                       `json:"quarantined_count"`
	FreeCPUMilli     int64                     `json:"free_cpu_milli"`
	FreeMemoryMiB    int64                     `json:"free_memory_mib"`
	Cordoned         bool                      `json:"cordoned,omitempty"`
	CordonReason     contract.ReasonCode       `json:"cordon_reason,omitempty"`
	Pressure         contract.ResourcePressure `json:"pressure"`
}

// DecisionRuntimeGapView reports per-runtime coverage gaps cleanly without
// leaking entity IDs or host paths.
type DecisionRuntimeGapView struct {
	Runtime           contract.RuntimeKind `json:"runtime"`
	Role              contract.MemberRole  `json:"role"`
	AdapterMode       string               `json:"adapter_mode,omitempty"`
	CoverageGap       bool                 `json:"coverage_gap,omitempty"`
	GapReason         contract.ReasonCode  `json:"gap_reason,omitempty"`
	MissingBoundaries []string             `json:"missing_boundaries,omitempty"`
	ObservedTurns     uint64               `json:"observed_turns"`
	EvaluatedAllEight uint64               `json:"evaluated_all_eight"`
	MissingHooks      uint64               `json:"missing_hooks,omitempty"`
	SequenceGaps      uint64               `json:"sequence_gaps,omitempty"`
}

// DecisionCardsResponse is the read-only bounded AuxPane list/overview payload.
type DecisionCardsResponse struct {
	SchemaVersion       string                           `json:"schema_version"`
	Available           bool                             `json:"available"`
	UnavailableReason   string                           `json:"unavailable_reason,omitempty"`
	ReadOnly            bool                             `json:"read_only"`
	SwarmCohort         string                           `json:"swarm_cohort"`
	Revision            uint64                           `json:"revision"`
	SinceSeq            uint64                           `json:"since_seq,omitempty"`
	DeltaTruncated      bool                             `json:"delta_truncated,omitempty"`
	TimelineTruncated   bool                             `json:"timeline_truncated,omitempty"`
	HistoryBounded      bool                             `json:"history_bounded"`
	HistoryLimit        int                              `json:"history_limit"`
	RetainedTurnCount   int                              `json:"retained_turn_count"`
	RetainedTurnCap     int                              `json:"retained_turn_cap"`
	EvictedTurnCount    uint64                           `json:"evicted_turn_count,omitempty"`
	LatestCard          *DecisionCardListItem            `json:"latest_card,omitempty"`
	Cards               []DecisionCardListItem           `json:"cards"`
	Timeline            []evidence.TimelinePoint         `json:"timeline"`
	MissedParallelism   *DecisionMissedParallelismView   `json:"missed_parallelism,omitempty"`
	Pool                *DecisionPoolSummaryView         `json:"pool,omitempty"`
	StarterMemoria      *evidence.StarterMemoriaStatus   `json:"starter_memoria,omitempty"`
	CogitoOverlay       *CogitoOverlayView               `json:"cogito_overlay,omitempty"`
	DeliberationMetrics *DecisionDeliberationMetricsView `json:"deliberation_metrics,omitempty"`
	CoverageGaps        []DecisionRuntimeGapView         `json:"coverage_gaps,omitempty"`
	ForecastsExcluded   uint64                           `json:"forecasts_excluded,omitempty"`
	HeldOutExcluded     uint64                           `json:"held_out_excluded,omitempty"`
}

// DecisionCardDetailResponse is the lazy-hydrated detail payload for one turn.
type DecisionCardDetailResponse struct {
	SchemaVersion     string              `json:"schema_version"`
	ReadOnly          bool                `json:"read_only"`
	SwarmCohort       string              `json:"swarm_cohort"`
	Revision          uint64              `json:"revision"`
	HasUnknownChecks  bool                `json:"has_unknown_checks,omitempty"`
	ActionsTruncated  bool                `json:"actions_truncated,omitempty"`
	OutcomesTruncated bool                `json:"outcomes_truncated,omitempty"`
	Detail            evidence.TurnDetail `json:"detail"`
}

// DecisionCardsQueryOpts parameterizes read-only bounded list queries.
type DecisionCardsQueryOpts struct {
	SwarmID       string
	SinceSeq      uint64
	Limit         int
	TimelineLimit int
}

// decisionCardsHooks allows deterministic tests on both sides of the server
// projection/serialization visibility boundary. Zero in production.
type decisionCardsHooks struct {
	beforeVisibility       func() error
	afterAuditBeforeEncode func() error
}

// ProjectDecisionCardsResponse builds, bounds, sanitizes, and audits a
// read-only DecisionCardsResponse from reader. When reader is nil or native
// turn-loop is disabled on Manager, it returns an explicit Available=false
// zero-state payload (distinguishing unavailable from 0 turns).
func ProjectDecisionCardsResponse(ctx context.Context, reader TurnLoopReader, opts DecisionCardsQueryOpts) (DecisionCardsResponse, error) {
	return projectDecisionCardsWithHooks(ctx, reader, opts, nil)
}

func projectDecisionCardsWithHooks(ctx context.Context, reader TurnLoopReader, opts DecisionCardsQueryOpts, hooks *decisionCardsHooks) (DecisionCardsResponse, error) {
	if ctx != nil && ctx.Err() != nil {
		return DecisionCardsResponse{}, ctx.Err()
	}

	limit := clampPositiveLimit(opts.Limit, defaultDecisionCardsLimit, maxDecisionCardsLimit)
	tlLimit := clampPositiveLimit(opts.TimelineLimit, defaultDecisionTimelineLimit, maxDecisionTimelineLimit)
	cohort := evidence.OpaqueSwarmKey(opts.SwarmID)

	resp := DecisionCardsResponse{
		SchemaVersion:  DecisionCardsSchemaVersion,
		Available:      false,
		ReadOnly:       true,
		SwarmCohort:    cohort,
		SinceSeq:       opts.SinceSeq,
		HistoryBounded: true,
		HistoryLimit:   limit,
		Cards:          []DecisionCardListItem{},
		Timeline:       []evidence.TimelinePoint{},
		CogitoOverlay:  buildRedactedCogitoOverlayView(),
	}

	if reader == nil {
		resp.UnavailableReason = "turnloop_disabled"
		if hooks != nil && hooks.beforeVisibility != nil {
			if err := hooks.beforeVisibility(); err != nil {
				return DecisionCardsResponse{}, err
			}
		}
		if err := evidence.AuditPublicPayload(resp); err != nil {
			return DecisionCardsResponse{}, err
		}
		return resp, nil
	}

	overview, ok := reader.TurnLoopOverview(opts.SinceSeq, limit)
	if !ok {
		resp.UnavailableReason = "turnloop_disabled"
		if cmr, hasCov := reader.(coverageMatrixReader); hasCov {
			resp.CoverageGaps = sanitizeCoverageMatrix(cmr.TurnLoopCoverageMatrix(), overview.Metrics.RuntimeCoverage)
		}
		if hooks != nil && hooks.beforeVisibility != nil {
			if err := hooks.beforeVisibility(); err != nil {
				return DecisionCardsResponse{}, err
			}
		}
		if err := evidence.AuditPublicPayload(resp); err != nil {
			return DecisionCardsResponse{}, err
		}
		return resp, nil
	}

	if hooks != nil && hooks.beforeVisibility != nil {
		if err := hooks.beforeVisibility(); err != nil {
			return DecisionCardsResponse{}, err
		}
	}

	// Build cohort-isolated cards and timeline from all retained turns BEFORE
	// applying limit so a noisy sibling swarm cannot starve this swarm's cards
	// or inject foreign points into this swarm's timeline.
	allRetainedRaw, _, _, allOK := reader.TurnLoopCards(0, 0)
	if !allOK {
		allRetainedRaw = overview.Cards
	}
	var (
		hasForeignTurns         bool
		cohortRetainedCount     int
		cohortForecastsExcluded uint64
		latestCohortStarter     *evidence.StarterMemoriaStatus
		cohortAllCards          = make([]DecisionCardListItem, 0, len(allRetainedRaw))
		filteredCards           = make([]DecisionCardListItem, 0, len(allRetainedRaw))
		timelinePts             = make([]evidence.TimelinePoint, 0, len(allRetainedRaw))
	)
	for _, cs := range allRetainedRaw {
		det, detOK := reader.TurnLoopDecisionDetail(cs.DecisionID)
		if detOK && det.SwarmCohort != "" && det.SwarmCohort != cohort {
			hasForeignTurns = true
			continue
		}
		item, err := sanitizeCardListItemFromDetail(cs, det, detOK)
		if err != nil {
			return DecisionCardsResponse{}, err
		}
		cohortRetainedCount++
		cohortAllCards = append(cohortAllCards, item)
		if detOK && det.StarterMemoria != nil {
			cleanSt := evidence.SanitizeStarterMemoriaStatus(*det.StarterMemoria)
			latestCohortStarter = &cleanSt
		}
		if detOK && det.ForecastsExcluded > 0 {
			cohortForecastsExcluded += uint64(det.ForecastsExcluded)
		}
		if opts.SinceSeq == 0 || cs.Seq > opts.SinceSeq {
			filteredCards = append(filteredCards, item)
			evalMs := 0.0
			if detOK {
				evalMs = det.EvaluationLatencyMs
			}
			timelinePts = append(timelinePts, evidence.TimelinePoint{
				Seq:                 item.Seq,
				ObservedAt:          item.EvaluatedAt,
				Phase:               item.Phase,
				Active:              item.Active,
				Starting:            item.PendingLaunches,
				Draining:            item.Draining,
				AdditionalOpenings:  item.AdditionalOpening,
				TargetActive:        item.TargetActive,
				ReadyWorkCount:      item.ReadyWorkCount,
				EligibleReviewCount: item.EligibleReviews,
				EvaluationLatencyMs: evalMs,
				Fallback:            item.Fallback,
			})
		}
	}

	sortCardListAscending(cohortAllCards)
	sortCardListAscending(filteredCards)
	slices.SortFunc(timelinePts, func(a, b evidence.TimelinePoint) int {
		if a.Seq < b.Seq {
			return -1
		}
		if a.Seq > b.Seq {
			return 1
		}
		return 0
	})

	deltaTruncated := false
	if opts.SinceSeq > 0 {
		if _, _, sinceTrunc, sinceOK := reader.TurnLoopCards(opts.SinceSeq, 0); sinceOK {
			deltaTruncated = sinceTrunc
		} else {
			deltaTruncated = overview.DeltaTruncated
		}
	} else if !allOK {
		deltaTruncated = overview.DeltaTruncated
	}
	if len(filteredCards) > limit {
		filteredCards = filteredCards[len(filteredCards)-limit:]
		deltaTruncated = true
	}

	tlTrunc := false
	if len(timelinePts) > tlLimit {
		timelinePts = timelinePts[len(timelinePts)-tlLimit:]
		tlTrunc = true
	}

	var latestItem *DecisionCardListItem
	if len(filteredCards) > 0 {
		cp := cloneCardListItem(filteredCards[len(filteredCards)-1])
		latestItem = &cp
	} else if len(cohortAllCards) > 0 {
		cp := cloneCardListItem(cohortAllCards[len(cohortAllCards)-1])
		latestItem = &cp
	} else if overview.LatestCard != nil && !hasForeignTurns {
		item, keep, err := sanitizeCardListItem(reader, cohort, *overview.LatestCard)
		if err != nil {
			return DecisionCardsResponse{}, err
		}
		if keep {
			latestItem = &item
		}
	}

	var covMatrix []swarm.RuntimeCoverageEntry
	if cmr, hasCov := reader.(coverageMatrixReader); hasCov {
		covMatrix = cmr.TurnLoopCoverageMatrix()
	}

	resp.Available = true
	resp.UnavailableReason = ""
	resp.Revision = overview.Revision
	resp.DeltaTruncated = deltaTruncated
	resp.TimelineTruncated = tlTrunc
	resp.RetainedTurnCount = cohortRetainedCount
	resp.RetainedTurnCap = overview.RetainedTurnCap
	resp.LatestCard = latestItem
	resp.Cards = nonNilSlice(filteredCards)
	resp.Timeline = nonNilSlice(timelinePts)
	resp.Pool = projectPoolSummaryView(overview.Pool)
	resp.CoverageGaps = sanitizeCoverageMatrix(covMatrix, overview.Metrics.RuntimeCoverage)
	if latestCohortStarter != nil {
		resp.StarterMemoria = latestCohortStarter
	} else if overview.Memoria.StarterMemoria != nil {
		cleanSt := evidence.SanitizeStarterMemoriaStatus(*overview.Memoria.StarterMemoria)
		resp.StarterMemoria = &cleanSt
	}
	if hasForeignTurns && cohortRetainedCount == 0 {
		resp.DeltaTruncated = false
		resp.TimelineTruncated = false
		resp.EvictedTurnCount = 0
		resp.ForecastsExcluded = 0
		resp.HeldOutExcluded = 0
		resp.MissedParallelism = projectMissedParallelismViewForCohort(overview.MissedParallelism, cohort, true, false)
	} else if hasForeignTurns {
		resp.EvictedTurnCount = 0
		resp.ForecastsExcluded = cohortForecastsExcluded
		resp.HeldOutExcluded = 0
		resp.MissedParallelism = projectMissedParallelismViewForCohort(overview.MissedParallelism, cohort, true, true)
		resp.DeliberationMetrics = deriveCohortDeliberationMetrics(cohortAllCards)
	} else {
		resp.EvictedTurnCount = overview.EvictedTurnCount
		resp.ForecastsExcluded = max(cohortForecastsExcluded, overview.Memoria.ForecastsRejected)
		resp.HeldOutExcluded = overview.Memoria.HeldOutExcluded
		resp.MissedParallelism = projectMissedParallelismView(overview.MissedParallelism)
		resp.DeliberationMetrics = projectDeliberationMetricsView(overview.Metrics, cohortAllCards)
	}

	// === VISIBILITY BOUNDARY GATE ===
	// Verify every DecisionCard and deep-inspect full JSON payload for leaks
	// BEFORE returning or caching/writing to HTTP callers.
	if resp.LatestCard != nil {
		if err := resp.LatestCard.Card.ValidatePublicSafe(); err != nil {
			return DecisionCardsResponse{}, fmt.Errorf("latest card public safety check: %w", err)
		}
	}
	for i := range resp.Cards {
		if err := resp.Cards[i].Card.ValidatePublicSafe(); err != nil {
			return DecisionCardsResponse{}, fmt.Errorf("card[%d] public safety check: %w", i, err)
		}
	}
	if err := evidence.AuditPublicPayload(resp); err != nil {
		return DecisionCardsResponse{}, fmt.Errorf("decision cards response audit failed: %w", err)
	}
	if hooks != nil && hooks.afterAuditBeforeEncode != nil {
		if err := hooks.afterAuditBeforeEncode(); err != nil {
			return DecisionCardsResponse{}, err
		}
	}
	return resp, nil
}

// ProjectDecisionCardDetailResponse builds, bounds, sanitizes, and audits a
// single lazy-hydrated TurnDetail for decisionID.
func ProjectDecisionCardDetailResponse(ctx context.Context, reader TurnLoopReader, swarmID, decisionID string) (DecisionCardDetailResponse, error) {
	if ctx != nil && ctx.Err() != nil {
		return DecisionCardDetailResponse{}, ctx.Err()
	}
	cleanReqID := strings.TrimSpace(decisionID)
	if cleanReqID == "" || len(cleanReqID) > 128 || strings.ContainsAny(cleanReqID, "/\\ \t\r\n\x00") || strings.Contains(cleanReqID, "..") {
		return DecisionCardDetailResponse{}, errDecisionInvalidID
	}
	if reader == nil {
		return DecisionCardDetailResponse{}, swarm.ErrTurnLoopDisabled
	}
	if rev := reader.TurnLoopRevision(); rev == 0 {
		if _, ok := reader.TurnLoopOverview(0, 1); !ok {
			return DecisionCardDetailResponse{}, swarm.ErrTurnLoopDisabled
		}
	}

	raw, ok := reader.TurnLoopDecisionDetail(cleanReqID)
	if !ok {
		return DecisionCardDetailResponse{}, errDecisionCardNotFound
	}
	cohort := evidence.OpaqueSwarmKey(swarmID)
	if raw.SwarmCohort != "" && raw.SwarmCohort != cohort {
		// Prevent cross-swarm peeking through a foreign decision ID.
		return DecisionCardDetailResponse{}, errDecisionCardNotFound
	}

	cleanDetail, actionsTrunc, outcomesTrunc, err := sanitizeTurnDetail(raw, cohort)
	if err != nil {
		return DecisionCardDetailResponse{}, err
	}

	resp := DecisionCardDetailResponse{
		SchemaVersion:     DecisionCardsSchemaVersion,
		ReadOnly:          true,
		SwarmCohort:       cohort,
		Revision:          reader.TurnLoopRevision(),
		HasUnknownChecks:  cleanDetail.Card.Dispositions.HasUnknown(),
		ActionsTruncated:  actionsTrunc,
		OutcomesTruncated: outcomesTrunc,
		Detail:            cleanDetail,
	}
	if err := resp.Detail.Card.ValidatePublicSafe(); err != nil {
		return DecisionCardDetailResponse{}, fmt.Errorf("detail card public safety check: %w", err)
	}
	if err := evidence.AuditPublicPayload(resp); err != nil {
		return DecisionCardDetailResponse{}, fmt.Errorf("decision card detail audit failed: %w", err)
	}
	return resp, nil
}

// handleSwarmDecisionCards serves GET /api/swarms/{id}/decision-cards once wired
// into (*Server).routes(). Supports ?since_seq=N&limit=M and ETag / 304.
// Read-only: zero LLM calls, zero wakes, zero capacity grants.
func (s *Server) handleSwarmDecisionCards(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if _, restricted := execContextFromRequest(r); restricted {
		writeErr(w, http.StatusForbidden, "decision cards require operator access")
		return
	}
	m, snap, ok := s.requireSwarmReadOnly(w, r.PathValue("id"))
	if !ok {
		return
	}
	q := r.URL.Query()
	sinceSeq, _ := parseSinceSeq(q)
	limit := defaultDecisionCardsLimit
	if rawLim := strings.TrimSpace(q.Get("limit")); rawLim != "" {
		parsed, okLim := parseOptPosInt(rawLim)
		if !okLim {
			writeErr(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = min(parsed, maxDecisionCardsLimit)
	}

	resp, err := ProjectDecisionCardsResponse(r.Context(), m, DecisionCardsQueryOpts{
		SwarmID:  snap.SwarmID,
		SinceSeq: sinceSeq,
		Limit:    limit,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to project decision cards")
		return
	}
	writeAuditProtectedJSON(w, r, resp)
}

// handleSwarmDecisionCardDetail serves GET /api/swarms/{id}/decision-cards/{decision_id}
// once wired into (*Server).routes(). Supports ETag / 304.
func (s *Server) handleSwarmDecisionCardDetail(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if _, restricted := execContextFromRequest(r); restricted {
		writeErr(w, http.StatusForbidden, "decision cards require operator access")
		return
	}
	m, snap, ok := s.requireSwarmReadOnly(w, r.PathValue("id"))
	if !ok {
		return
	}

	resp, err := ProjectDecisionCardDetailResponse(r.Context(), m, snap.SwarmID, r.PathValue("decision_id"))
	switch {
	case errors.Is(err, errDecisionInvalidID):
		writeErr(w, http.StatusBadRequest, "invalid decision_id")
	case errors.Is(err, swarm.ErrTurnLoopDisabled):
		writeErr(w, http.StatusServiceUnavailable, "turn loop decision cards unavailable")
	case errors.Is(err, errDecisionCardNotFound):
		writeErr(w, http.StatusNotFound, "decision card not found")
	case err != nil:
		writeErr(w, http.StatusInternalServerError, "failed to project decision card detail")
	default:
		writeAuditProtectedJSON(w, r, resp)
	}
}

func writeAuditProtectedJSON(w http.ResponseWriter, r *http.Request, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to encode decision cards")
		return
	}
	etag := computeETag(raw)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if r != nil && r.Method == http.MethodHead {
		w.Header().Set("X-Uncompressed-Bytes", fmt.Sprintf("%d", len(raw)))
		w.WriteHeader(http.StatusOK)
		return
	}
	writeEncodedJSONBytes(w, r, http.StatusOK, raw, func() []byte { return gzipJSONBytes(raw) })
}

func sanitizeCardListItem(reader TurnLoopReader, cohort string, raw evidence.CardSummary) (DecisionCardListItem, bool, error) {
	var (
		det   evidence.TurnDetail
		detOK bool
	)
	if reader != nil {
		det, detOK = reader.TurnLoopDecisionDetail(raw.DecisionID)
		if detOK && det.SwarmCohort != "" && det.SwarmCohort != cohort {
			return DecisionCardListItem{}, false, nil
		}
	}
	item, err := sanitizeCardListItemFromDetail(raw, det, detOK)
	if err != nil {
		return DecisionCardListItem{}, false, err
	}
	return item, true, nil
}

func sanitizeCardListItemFromDetail(raw evidence.CardSummary, det evidence.TurnDetail, detOK bool) (DecisionCardListItem, error) {
	cleanCard, unknownDims, blockedDims := sanitizeDecisionCard(raw.Card)
	if err := cleanCard.ValidatePublicSafe(); err != nil {
		return DecisionCardListItem{}, err
	}

	var (
		whyNotExpanded string
		renderedText   string
		cleanDelib     *evidence.DeliberationView
		detZeroNoOps   int
	)
	if detOK {
		if det.WhyNotExpanded != "" {
			whyNotExpanded, _ = evidence.SanitizePublicText(det.WhyNotExpanded, "")
		}
		if det.RenderedText != "" {
			renderedText = sanitizeMultiLineCardText(det.RenderedText)
		}
		if det.Deliberation != nil {
			cleanDelib = sanitizeDeliberationView(det.Deliberation)
		}
		for _, a := range det.Actions {
			if a.ZeroClaimNoOp || (a.ActualClaimedCount != nil && *a.ActualClaimedCount == 0) {
				detZeroNoOps++
			}
		}
	}
	if renderedText == "" {
		renderedText = sanitizeMultiLineCardText(evidence.RenderCardText(cleanCard))
	}

	overlays := extractBlockerOverlays(cleanCard.Dispositions)
	if detOK {
		for _, dv := range det.Dispositions {
			if dv.BlockerOverlay != nil {
				if cleanOv, _ := evidence.SanitizeBlockerOverlay(dv.BlockerOverlay); cleanOv != nil {
					if overlays == nil {
						overlays = make(map[contract.Dimension]*contract.BlockerOverlay)
					}
					if _, exists := overlays[dv.Dimension]; !exists {
						overlays[dv.Dimension] = cleanOv
					}
				}
			}
		}
	}

	delibDepth := raw.DeliberationDepth
	challengeChanged := raw.ChallengeChanged
	revertedToRule := raw.RevertedToRule
	if cleanDelib != nil {
		if cleanDelib.Depth > delibDepth {
			delibDepth = cleanDelib.Depth
		}
		challengeChanged = challengeChanged || cleanDelib.ChallengeChanged
		revertedToRule = revertedToRule || cleanDelib.RevertedToRule
	}
	hasOverlay := raw.HasBlockerOverlay || len(overlays) > 0
	zeroNoOps := max(raw.ZeroClaimNoOpCount, detZeroNoOps)

	totalBlockers := 0
	for _, cnt := range cleanCard.BlockerCounts {
		if cnt > 0 {
			totalBlockers += cnt
		}
	}

	outcomeSum, _ := evidence.SanitizePublicText(raw.OutcomeSummary, cleanCard.OutcomeSummary)
	summary := evidence.CardSummary{
		Seq:                raw.Seq,
		DecisionID:         cleanCard.DecisionID,
		TurnSequence:       raw.TurnSequence,
		Phase:              raw.Phase,
		PolicyVersion:      cleanCard.PolicyVersion,
		Fallback:           raw.Fallback,
		Active:             cleanCard.Workforce.Active,
		PendingLaunches:    cleanCard.Workforce.Starting,
		Draining:           cleanCard.Workforce.Draining,
		AdditionalOpening:  cleanCard.Workforce.AdditionalOpenings,
		ReadyWorkCount:     cleanCard.ReadyWorkCount,
		EligibleReviews:    cleanCard.EligibleReviewCount,
		TargetActive:       cleanCard.TargetActive,
		ActionCount:        raw.ActionCount,
		NoChangeReason:     raw.NoChangeReason,
		OutcomeSummary:     outcomeSum,
		EvaluatedAt:        raw.EvaluatedAt,
		Card:               cleanCard,
		DeliberationDepth:  delibDepth,
		ChallengeChanged:   challengeChanged,
		RevertedToRule:     revertedToRule,
		HasBlockerOverlay:  hasOverlay,
		ZeroClaimNoOpCount: zeroNoOps,
	}

	return DecisionCardListItem{
		CardSummary:       summary,
		HasUnknownChecks:  len(unknownDims) > 0,
		UnknownDimensions: unknownDims,
		BlockedDimensions: blockedDims,
		TotalBlockers:     totalBlockers,
		WhyNotExpanded:    whyNotExpanded,
		RenderedText:      renderedText,
		Deliberation:      cleanDelib,
		BlockerOverlays:   overlays,
	}, nil
}

func sortCardListAscending(cards []DecisionCardListItem) {
	slices.SortFunc(cards, func(a, b DecisionCardListItem) int {
		if a.Seq < b.Seq {
			return -1
		}
		if a.Seq > b.Seq {
			return 1
		}
		return 0
	})
}

func sanitizeTurnDetail(raw evidence.TurnDetail, cohort string) (evidence.TurnDetail, bool, bool, error) {
	cleanCard, _, _ := sanitizeDecisionCard(raw.Card)
	if err := cleanCard.ValidatePublicSafe(); err != nil {
		return evidence.TurnDetail{}, false, false, err
	}

	var disps [8]evidence.DimensionView
	for i, dv := range raw.Dispositions {
		cleanSum, _ := evidence.SanitizePublicText(dv.Summary, cleanCard.Dispositions.Slice()[i].Summary)
		refs, _ := evidence.SanitizeEvidenceRefs(dv.EvidenceRefs)
		if len(refs) > maxDecisionEvidenceRefs {
			refs = refs[:maxDecisionEvidenceRefs]
		}
		lim := ""
		if dv.LimitingDimension != "" {
			lim = evidence.SanitizeMetricLabel(dv.LimitingDimension)
		}
		reuse := ""
		if dv.ReusedFromSnapshotID != "" {
			reuse = evidence.SanitizeMetricLabel(dv.ReusedFromSnapshotID)
		}
		cleanOverlay, _ := evidence.SanitizeBlockerOverlay(dv.BlockerOverlay)
		if cleanOverlay == nil {
			cleanOverlay = cleanCard.Dispositions.Slice()[i].BlockerOverlay.Clone()
		}
		disps[i] = evidence.DimensionView{
			Dimension:            dv.Dimension,
			Status:               dv.Status,
			Reason:               dv.Reason,
			LimitingDimension:    lim,
			Summary:              cleanSum,
			ReusedFromSnapshotID: reuse,
			EvidenceRefs:         refs,
			BlockerOverlay:       cleanOverlay,
		}
	}

	actionsTrunc := len(raw.Actions) > maxDecisionDetailActions
	srcActions := raw.Actions
	if actionsTrunc {
		srcActions = srcActions[:maxDecisionDetailActions]
	}
	actions := make([]evidence.ActionView, 0, len(srcActions))
	for i, a := range srcActions {
		actID := evidence.SanitizeMetricLabel(a.ActionID)
		if actID == evidence.OtherLabel && a.ActionID != evidence.OtherLabel {
			actID = fmt.Sprintf("act-%d", i+1)
		}
		cleanSum, _ := evidence.SanitizePublicText(a.Summary, fmt.Sprintf("%s (%s)", a.Kind, a.Reason))
		refs, _ := evidence.SanitizeEvidenceRefs(a.EvidenceRefs)
		if len(refs) > maxDecisionEvidenceRefs {
			refs = refs[:maxDecisionEvidenceRefs]
		}
		recRef := ""
		if a.ReceiptRef != "" {
			recRef = evidence.SanitizeMetricLabel(a.ReceiptRef)
		}
		var claimedPtr *int
		if a.ActualClaimedCount != nil {
			v := max(0, *a.ActualClaimedCount)
			claimedPtr = &v
		}
		cleanRejs := sanitizePairRejectionViews(a.RejectionReasons)
		actions = append(actions, evidence.ActionView{
			ActionID:           actID,
			Kind:               a.Kind,
			Dimension:          a.Dimension,
			AuthorityMode:      a.AuthorityMode,
			Reason:             a.Reason,
			Summary:            cleanSum,
			Status:             a.Status,
			StatusReason:       a.StatusReason,
			ReceiptRef:         recRef,
			PendingLaunchCount: a.PendingLaunchCount,
			ActualClaimedCount: claimedPtr,
			ZeroClaimNoOp:      a.ZeroClaimNoOp,
			RejectionReasons:   cleanRejs,
			EvidenceRefs:       refs,
		})
	}

	outcomesTrunc := len(raw.Outcomes) > maxDecisionDetailOutcomes
	srcOutcomes := raw.Outcomes
	if outcomesTrunc {
		srcOutcomes = srcOutcomes[:maxDecisionDetailOutcomes]
	}
	outcomes := make([]evidence.OutcomeView, 0, len(srcOutcomes))
	for i, o := range srcOutcomes {
		oid := evidence.SanitizeMetricLabel(o.OutcomeID)
		if oid == evidence.OtherLabel && o.OutcomeID != evidence.OtherLabel {
			oid = fmt.Sprintf("out-%d", i+1)
		}
		refs, _ := evidence.SanitizeEvidenceRefs(o.EvidenceRefs)
		if len(refs) > maxDecisionEvidenceRefs {
			refs = refs[:maxDecisionEvidenceRefs]
		}
		prof := ""
		if o.ProfileID != "" {
			prof = evidence.SanitizeMetricLabel(o.ProfileID)
		}
		var usageCopy *contract.ObservedResourceUsage
		if o.ObservedUsage != nil {
			u := *o.ObservedUsage
			usageCopy = &u
		}
		outcomes = append(outcomes, evidence.OutcomeView{
			OutcomeID:         oid,
			Status:            o.Status,
			PolicyVersion:     evidence.SanitizeMetricLabel(o.PolicyVersion),
			WorkloadClass:     o.WorkloadClass,
			ProfileID:         prof,
			VerifiedProgress:  o.VerifiedProgress,
			ObservedUsage:     usageCopy,
			EvidenceRefs:      refs,
			RecordedAt:        o.RecordedAt,
			ForecastSeparated: true,
		})
	}

	noChangeExpl, _ := evidence.SanitizePublicText(raw.NoChangeExplanation, "")
	whyNot, _ := evidence.SanitizePublicText(raw.WhyNotExpanded, "")
	rendered := sanitizeMultiLineCardText(raw.RenderedText)
	if rendered == "" {
		rendered = sanitizeMultiLineCardText(evidence.RenderCardText(cleanCard))
	}

	var cleanStarter *evidence.StarterMemoriaStatus
	if raw.StarterMemoria != nil {
		st := evidence.SanitizeStarterMemoriaStatus(*raw.StarterMemoria)
		cleanStarter = &st
	}
	cleanDelib := sanitizeDeliberationView(raw.Deliberation)

	out := evidence.TurnDetail{
		Seq:                 raw.Seq,
		EvaluatedAt:         raw.EvaluatedAt,
		EvaluationLatencyMs: raw.EvaluationLatencyMs,
		Card:                cleanCard,
		Dispositions:        disps,
		Actions:             actions,
		Outcomes:            outcomes,
		Deliberation:        cleanDelib,
		StarterMemoria:      cleanStarter,
		NoChangeReason:      raw.NoChangeReason,
		NoChangeExplanation: noChangeExpl,
		WhyNotExpanded:      whyNot,
		RenderedText:        rendered,
		RedactedFields:      raw.RedactedFields,
		SwarmCohort:         cohort,
		SnapshotDigest:      raw.SnapshotDigest,
		PendingReceipts:     raw.PendingReceipts,
		ObservedOutcomes:    raw.ObservedOutcomes,
		ForecastsExcluded:   raw.ForecastsExcluded,
	}
	return out, actionsTrunc, outcomesTrunc, nil
}

func sanitizeDecisionCard(raw contract.DecisionCard) (contract.DecisionCard, []contract.Dimension, []contract.Dimension) {
	decID := evidence.SanitizeMetricLabel(raw.DecisionID)
	if decID == evidence.OtherLabel && raw.DecisionID != evidence.OtherLabel {
		decID = evidence.OpaqueDecisionKey(raw.DecisionID)
	}
	pol := evidence.SanitizeMetricLabel(raw.PolicyVersion)

	var (
		unknownDims []contract.Dimension
		blockedDims []contract.Dimension
		cleanDisps  [8]contract.DimensionDisposition
	)
	for i, d := range raw.Dispositions.Slice() {
		cleanSum, _ := evidence.SanitizePublicText(d.Summary, fmt.Sprintf("%s (%s)", d.Status, d.Reason))
		refs, _ := evidence.SanitizeEvidenceRefs(d.EvidenceRefs)
		if len(refs) > maxDecisionEvidenceRefs {
			refs = refs[:maxDecisionEvidenceRefs]
		}
		lim := ""
		if d.LimitingDimension != "" {
			lim = evidence.SanitizeMetricLabel(d.LimitingDimension)
		}
		reuse := ""
		if d.ReusedFromSnapshotID != "" {
			reuse = evidence.SanitizeMetricLabel(d.ReusedFromSnapshotID)
		}
		cleanOverlay, _ := evidence.SanitizeBlockerOverlay(d.BlockerOverlay)
		cleanDisps[i] = contract.DimensionDisposition{
			Dimension:            d.Dimension,
			Status:               d.Status,
			Reason:               d.Reason,
			LimitingDimension:    lim,
			EvidenceRefs:         refs,
			ReusedFromSnapshotID: reuse,
			Summary:              cleanSum,
			BlockerOverlay:       cleanOverlay,
		}
		if d.Status == contract.DispositionUnknown {
			unknownDims = append(unknownDims, d.Dimension)
		} else if d.Status == contract.DispositionBlocked {
			blockedDims = append(blockedDims, d.Dimension)
		}
	}

	actionSums := make([]string, 0, len(raw.ActionSummary))
	for i, line := range raw.ActionSummary {
		if i >= maxDecisionDetailActions {
			break
		}
		clean, _ := evidence.SanitizePublicText(line, "")
		if clean != "" {
			actionSums = append(actionSums, clean)
		}
	}
	outcomeSum, _ := evidence.SanitizePublicText(raw.OutcomeSummary, "observed status recorded")
	unusedExpl, _ := evidence.SanitizePublicText(raw.UnusedSlotsExplanation, "")

	var cleanBlockers map[contract.ReasonCode]int
	if len(raw.BlockerCounts) > 0 {
		cleanBlockers = maps.Clone(raw.BlockerCounts)
	}

	card := contract.DecisionCard{
		DecisionID:          decID,
		TurnSequence:        raw.TurnSequence,
		Phase:               raw.Phase,
		PolicyVersion:       pol,
		Fallback:            raw.Fallback,
		Workforce:           raw.Workforce,
		ReadyWorkCount:      raw.ReadyWorkCount,
		EligibleReviewCount: raw.EligibleReviewCount,
		SplitCandidateCount: raw.SplitCandidateCount,
		TargetActive:        raw.TargetActive,
		Dispositions: contract.EightDispositions{
			Workforce:    cleanDisps[0],
			Graph:        cleanDisps[1],
			Progress:     cleanDisps[2],
			Resources:    cleanDisps[3],
			Models:       cleanDisps[4],
			Verification: cleanDisps[5],
			Cooperation:  cleanDisps[6],
			Completion:   cleanDisps[7],
		},
		BlockerCounts:          cleanBlockers,
		ActionSummary:          actionSums,
		OutcomeSummary:         outcomeSum,
		UnusedSlotsExplanation: unusedExpl,
	}
	return card, unknownDims, blockedDims
}

func projectMissedParallelismView(s evidence.MissedParallelismSummary) *DecisionMissedParallelismView {
	var totalPtr *float64
	if s.KnownIntervalCount > 0 {
		total := s.TotalMissedTaskSeconds
		totalPtr = &total
	}
	return &DecisionMissedParallelismView{
		TotalMissedTaskSeconds:      totalPtr,
		ExactMissedTaskSeconds:      s.ExactMissedTaskSeconds,
		LowerBoundMissedTaskSeconds: s.LowerBoundMissedTaskSeconds,
		ContainsLowerBound:          s.ContainsLowerBound,
		KnownIntervalCount:          s.KnownIntervalCount,
		KnownIntervalSeconds:        s.KnownIntervalSeconds,
		UnknownIntervalCount:        s.UnknownIntervalCount,
		UnknownIntervalSeconds:      s.UnknownIntervalSeconds,
		HasUnknownGaps:              s.UnknownIntervalCount > 0,
		CurrentLatentSplitCount:     s.CurrentLatentSplitCount,
		MaxLatentSplitCount:         s.MaxLatentSplitCount,
		BlockersByReason:            maps.Clone(s.BlockersByReason),
	}
}

func projectMissedParallelismViewForCohort(s evidence.MissedParallelismSummary, cohort string, hasForeignTurns, cohortHasTurns bool) *DecisionMissedParallelismView {
	if hasForeignTurns && !cohortHasTurns {
		for _, sw := range s.PerSwarm {
			if sw.SwarmCohort == cohort && s.KnownIntervalCount > 0 {
				total := sw.MissedTaskSeconds
				return &DecisionMissedParallelismView{
					TotalMissedTaskSeconds:  &total,
					ExactMissedTaskSeconds:  sw.MissedTaskSeconds,
					KnownIntervalCount:      s.KnownIntervalCount,
					KnownIntervalSeconds:    s.KnownIntervalSeconds,
					UnknownIntervalCount:    s.UnknownIntervalCount,
					UnknownIntervalSeconds:  s.UnknownIntervalSeconds,
					HasUnknownGaps:          s.UnknownIntervalCount > 0,
					CurrentLatentSplitCount: sw.LatestLatentSplits,
					MaxLatentSplitCount:     max(sw.LatestLatentSplits, s.MaxLatentSplitCount),
				}
			}
		}
		// Empty foreign cohort with no turns and no per-swarm allocation must report
		// explicit unknown (nil) rather than leaking sibling swarms' missed work.
		return &DecisionMissedParallelismView{
			HasUnknownGaps: true,
		}
	}
	return projectMissedParallelismView(s)
}

func projectPoolSummaryView(p *evidence.OperatorPoolView) *DecisionPoolSummaryView {
	if p == nil {
		return &DecisionPoolSummaryView{
			Known:     false,
			PoolLabel: "unknown",
		}
	}
	return &DecisionPoolSummaryView{
		Known:            true,
		PoolLabel:        evidence.SanitizeMetricLabel(p.PoolLabel),
		OwnerEpoch:       p.OwnerEpoch,
		PoolRev:          p.PoolRev,
		RunningCount:     p.RunningCount,
		StartingCount:    p.StartingCount,
		DrainingCount:    p.DrainingCount,
		QueuedCount:      p.QueuedCount,
		QuarantinedCount: p.QuarantinedCount,
		FreeCPUMilli:     p.Free.CPUMilli,
		FreeMemoryMiB:    p.Free.MemoryMiB,
		Cordoned:         p.Cordoned,
		CordonReason:     p.CordonReason,
		Pressure:         p.Pressure,
	}
}

func sanitizeCoverageMatrix(matrix []swarm.RuntimeCoverageEntry, runtimeStats []evidence.RuntimeCoverageStats) []DecisionRuntimeGapView {
	statsByKey := make(map[string]evidence.RuntimeCoverageStats, len(runtimeStats))
	for _, st := range runtimeStats {
		statsByKey[string(st.Runtime)+"|"+string(st.MemberRole)] = st
	}

	out := make([]DecisionRuntimeGapView, 0, maxDecisionCoverageEntries)
	seen := make(map[string]bool, maxDecisionCoverageEntries)
	for _, entry := range matrix {
		if len(out) >= maxDecisionCoverageEntries {
			break
		}
		key := string(entry.Runtime) + "|" + string(entry.Role)
		seen[key] = true
		st := statsByKey[key]
		missing := make([]string, 0, len(entry.MissingBoundaries))
		for _, b := range entry.MissingBoundaries {
			missing = append(missing, evidence.SanitizeMetricLabel(b))
		}
		out = append(out, DecisionRuntimeGapView{
			Runtime:           entry.Runtime,
			Role:              entry.Role,
			AdapterMode:       evidence.SanitizeMetricLabel(string(entry.AdapterMode)),
			CoverageGap:       entry.Status.CoverageGap || st.CoverageGap,
			GapReason:         firstReasonCode(entry.Status.GapReason, st.GapReason),
			MissingBoundaries: missing,
			ObservedTurns:     st.ObservedTurns,
			EvaluatedAllEight: st.EvaluatedAllEight,
			MissingHooks:      st.MissingHooks,
			SequenceGaps:      st.SequenceGaps,
		})
	}
	for _, st := range runtimeStats {
		if len(out) >= maxDecisionCoverageEntries {
			break
		}
		key := string(st.Runtime) + "|" + string(st.MemberRole)
		if seen[key] {
			continue
		}
		out = append(out, DecisionRuntimeGapView{
			Runtime:           st.Runtime,
			Role:              st.MemberRole,
			CoverageGap:       st.CoverageGap,
			GapReason:         st.GapReason,
			ObservedTurns:     st.ObservedTurns,
			EvaluatedAllEight: st.EvaluatedAllEight,
			MissingHooks:      st.MissingHooks,
			SequenceGaps:      st.SequenceGaps,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeMultiLineCardText(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	if len(lines) > 24 {
		lines = lines[:24]
	}
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			out = append(out, "")
			continue
		}
		clean, _ := evidence.SanitizePublicText(line, evidence.RedactedPlaceholder)
		out = append(out, clean)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

func cloneCardListItem(item DecisionCardListItem) DecisionCardListItem {
	out := item
	out.UnknownDimensions = slices.Clone(item.UnknownDimensions)
	out.BlockedDimensions = slices.Clone(item.BlockedDimensions)
	out.Card.BlockerCounts = maps.Clone(item.Card.BlockerCounts)
	out.Card.ActionSummary = slices.Clone(item.Card.ActionSummary)
	if item.Deliberation != nil {
		cp := *item.Deliberation
		if item.Deliberation.Passes != nil {
			cp.Passes = slices.Clone(item.Deliberation.Passes)
		}
		out.Deliberation = &cp
	}
	if len(item.BlockerOverlays) > 0 {
		out.BlockerOverlays = make(map[contract.Dimension]*contract.BlockerOverlay, len(item.BlockerOverlays))
		for k, v := range item.BlockerOverlays {
			out.BlockerOverlays[k] = v.Clone()
		}
	}
	return out
}

func extractBlockerOverlays(disps contract.EightDispositions) map[contract.Dimension]*contract.BlockerOverlay {
	var overlays map[contract.Dimension]*contract.BlockerOverlay
	for _, d := range disps.Slice() {
		if d.BlockerOverlay == nil {
			continue
		}
		if cleanOv, _ := evidence.SanitizeBlockerOverlay(d.BlockerOverlay); cleanOv != nil {
			if overlays == nil {
				overlays = make(map[contract.Dimension]*contract.BlockerOverlay)
			}
			overlays[d.Dimension] = cleanOv
		}
	}
	return overlays
}

func sanitizeDeliberationView(raw *evidence.DeliberationView) *evidence.DeliberationView {
	if raw == nil {
		return nil
	}
	trig, _ := evidence.SanitizePublicText(raw.TriggeredBy, "")
	stopped, _ := evidence.SanitizePublicText(raw.StoppedBecause, "")
	out := &evidence.DeliberationView{
		TriggeredBy:      trig,
		StoppedBecause:   stopped,
		Depth:            max(0, raw.Depth),
		TruncatedPasses:  max(0, raw.TruncatedPasses),
		RevertedToRule:   raw.RevertedToRule,
		ChallengeChanged: raw.ChallengeChanged,
	}
	if len(raw.Passes) > 0 {
		limit := len(raw.Passes)
		if limit > evidence.MaxProjectedDeliberationPasses {
			out.TruncatedPasses += limit - evidence.MaxProjectedDeliberationPasses
			limit = evidence.MaxProjectedDeliberationPasses
		}
		passes := make([]evidence.DeliberationPassView, 0, limit)
		for _, p := range raw.Passes[:limit] {
			evRef := ""
			if p.NewEvidenceRef != "" {
				evRef = evidence.SanitizeMetricLabel(p.NewEvidenceRef)
			}
			candDigest := ""
			if p.CandidateDigest != "" {
				trimmed := strings.TrimSpace(p.CandidateDigest)
				if isLowerHexDigest64(trimmed) {
					candDigest = trimmed
				} else {
					candDigest = evidence.SanitizeMetricLabel(trimmed)
				}
			}
			stopReason := ""
			if p.StopReason != "" {
				stopReason = evidence.SanitizeMetricLabel(p.StopReason)
			}
			latMs := p.LatencyMs
			if math.IsNaN(latMs) || math.IsInf(latMs, 0) || latMs < 0 {
				latMs = 0
			}
			passes = append(passes, evidence.DeliberationPassView{
				QuestionKind:    evidence.SanitizeMetricLabel(p.QuestionKind),
				NewEvidenceRef:  evRef,
				CandidateDigest: candDigest,
				StopReason:      stopReason,
				PassIndex:       max(1, p.PassIndex),
				LatencyMs:       latMs,
				ChangedAction:   p.ChangedAction,
			})
		}
		out.Passes = passes
	}
	return out
}

func sanitizePairRejectionViews(raw []evidence.PairRejectionView) []evidence.PairRejectionView {
	if len(raw) == 0 {
		return nil
	}
	limit := min(len(raw), evidence.MaxProjectedPairRejections)
	out := make([]evidence.PairRejectionView, 0, limit)
	for _, r := range raw[:limit] {
		reason := r.Reason
		if !reason.Valid() {
			reason = contract.EligibilityRejectUnknown
		}
		memberLabel := ""
		if strings.TrimSpace(r.MemberLabel) != "" {
			memberLabel = evidence.SanitizeMetricLabel(strings.TrimPrefix(strings.TrimSpace(r.MemberLabel), "@"))
		}
		detail := ""
		if r.Detail != "" {
			detail, _ = evidence.SanitizePublicText(r.Detail, "")
		}
		out = append(out, evidence.PairRejectionView{
			TaskLabel:   evidence.SanitizeMetricLabel(r.TaskLabel),
			MemberLabel: memberLabel,
			Reason:      reason,
			Detail:      detail,
		})
	}
	return out
}

func projectDeliberationMetricsView(m evidence.OperationalMetricsSnapshot, cards []DecisionCardListItem) *DecisionDeliberationMetricsView {
	if m.DeliberationTotal == 0 && m.BlockerOverlayCount == 0 && m.ZeroClaimNoOps == 0 && len(m.EligibilityRejections) == 0 {
		return deriveCohortDeliberationMetrics(cards)
	}
	var byKind map[contract.BlockerKind]uint64
	if len(m.BlockerOverlaysByKind) > 0 {
		byKind = maps.Clone(m.BlockerOverlaysByKind)
	}
	var rejs map[contract.EligibilityRejectionReason]uint64
	if len(m.EligibilityRejections) > 0 {
		rejs = maps.Clone(m.EligibilityRejections)
	}
	return &DecisionDeliberationMetricsView{
		BlockerOverlaysByKind:      byKind,
		EligibilityRejections:      rejs,
		DeliberationTotal:          m.DeliberationTotal,
		DeliberationChallenged:     m.DeliberationChallenged,
		DeliberationChallengeChgd:  m.DeliberationChallengeChgd,
		DeliberationRevertedToRule: m.DeliberationRevertedToRule,
		BlockerOverlayCount:        m.BlockerOverlayCount,
		ZeroClaimNoOps:             m.ZeroClaimNoOps,
	}
}

func deriveCohortDeliberationMetrics(cards []DecisionCardListItem) *DecisionDeliberationMetricsView {
	var v DecisionDeliberationMetricsView
	for _, c := range cards {
		if c.DeliberationDepth > 0 || c.Deliberation != nil {
			v.DeliberationTotal++
			if c.DeliberationDepth >= 2 {
				v.DeliberationChallenged++
			}
			if c.ChallengeChanged {
				v.DeliberationChallengeChgd++
			}
			if c.RevertedToRule {
				v.DeliberationRevertedToRule++
			}
		}
		for _, ov := range c.BlockerOverlays {
			if ov == nil {
				continue
			}
			v.BlockerOverlayCount++
			if v.BlockerOverlaysByKind == nil {
				v.BlockerOverlaysByKind = make(map[contract.BlockerKind]uint64)
			}
			v.BlockerOverlaysByKind[ov.Blocker]++
		}
		if c.ZeroClaimNoOpCount > 0 {
			v.ZeroClaimNoOps += uint64(c.ZeroClaimNoOpCount)
		}
	}
	if v.DeliberationTotal == 0 && v.BlockerOverlayCount == 0 && v.ZeroClaimNoOps == 0 {
		return nil
	}
	return &v
}

func isLowerHexDigest64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func firstReasonCode(a, b contract.ReasonCode) contract.ReasonCode {
	if a != "" {
		return a
	}
	return b
}

func clampPositiveLimit(v, defVal, maxVal int) int {
	if v <= 0 {
		return defVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}
