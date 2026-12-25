package posta

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// RedactedLogger receives strictly privacy-safe operational log lines.
// Implementations only ever receive static event codes, bounded policy reasons,
// and numeric counters — never peer IDs, work refs, filesystem paths, or
// invitation plaintext.
type RedactedLogger interface {
	LogPostaEvent(event string, reason string, fields map[string]string)
}

// MetricsSnapshot is a redacted, point-in-time view of managed Posta queue
// depths, ages, retries, refusals, trust blocks, and superseded results.
// No peer IDs, work refs, paths, fingerprints, or plaintext appear in any field.
type MetricsSnapshot struct {
	ServiceEnabled                bool             `json:"service_enabled"`
	KeyLocked                     bool             `json:"key_locked"`
	ReviewOnlyMode                bool             `json:"review_only_mode"`
	ClockRollbackPaused           bool             `json:"clock_rollback_paused"`
	InboxPending                  int64            `json:"inbox_pending"`
	InboxOpenedReview             int64            `json:"inbox_opened_review"`
	InboxDeferred                 int64            `json:"inbox_deferred"`
	InboxOldestAgeSec             int64            `json:"inbox_oldest_age_sec"`
	OutboxQueued                  int64            `json:"outbox_queued"`
	OutboxTransferring            int64            `json:"outbox_transferring"`
	OutboxStagedDrop              int64            `json:"outbox_staged_drop"`
	OutboxDeliveryUncertain       int64            `json:"outbox_delivery_uncertain"`
	OutboxOldestAgeSec            int64            `json:"outbox_oldest_age_sec"`
	ReviewCopiesActive            int64            `json:"review_copies_active"`
	QuarantinedFiles              int64            `json:"quarantined_files"`
	TombstonesRetained            int64            `json:"tombstones_retained"`
	ReplayClaimsRetained          int64            `json:"replay_claims_retained"`
	AdmittedTotal                 int64            `json:"admitted_total"`
	IdempotentDuplicatesTotal     int64            `json:"idempotent_duplicates_total"`
	ReservedHeadroomUsedTotal     int64            `json:"reserved_headroom_used_total"`
	DeniedTotal                   int64            `json:"denied_total"`
	DeniedByReason                map[string]int64 `json:"denied_by_reason"`
	QuarantinedTotal              int64            `json:"quarantined_total"`
	OpenedTotal                   int64            `json:"opened_total"`
	ConcurrentOpenDedupedTotal    int64            `json:"concurrent_open_deduped_total"`
	DecisionsTotal                int64            `json:"decisions_total"`
	DecisionsByState              map[string]int64 `json:"decisions_by_state"`
	RefusalsTotal                 int64            `json:"refusals_total"`
	OutboxEnqueuedTotal           int64            `json:"outbox_enqueued_total"`
	OutboxRetriesTotal            int64            `json:"outbox_retries_total"`
	OutboxDepositedTotal          int64            `json:"outbox_deposited_total"`
	OutboxStagedDropTotal         int64            `json:"outbox_staged_drop_total"`
	OutboxUncertainTotal          int64            `json:"outbox_uncertain_total"`
	OutboxExpiredTotal            int64            `json:"outbox_expired_total"`
	OutboxKeyBlockedTotal         int64            `json:"outbox_key_blocked_total"`
	TrustBlockedTotal             int64            `json:"trust_blocked_total"`
	TrustRefreshNeededTotal       int64            `json:"trust_refresh_needed_total"`
	SupersededResultsTotal        int64            `json:"superseded_results_total"`
	ContinuationsRecordedTotal    int64            `json:"continuations_recorded_total"`
	ContinuationReplaysTotal      int64            `json:"continuation_replays_total"`
	TombstonesPrunedTotal         int64            `json:"tombstones_pruned_total"`
	ReplayClaimsPrunedTotal       int64            `json:"replay_claims_pruned_total"`
	PrunePausedClockRollbackTotal int64            `json:"prune_paused_clock_rollback_total"`
	ReconcileRunsTotal            int64            `json:"reconcile_runs_total"`
	ScanBatchesTotal              int64            `json:"scan_batches_total"`
}

// allowedMetricReasons bounds label cardinality and guarantees no untrusted
// error string, peer ID, work ref, or payload fragment can ever enter metrics.
var allowedMetricReasons = map[string]struct{}{
	"feature_disabled":                {},
	"invalid_policy_config":           {},
	"invalid_size":                    {},
	"envelope_too_large":              {},
	"invitation_too_large":            {},
	"invalid_schema":                  {},
	"wrong_recipient":                 {},
	"sender_not_pinned":               {},
	"invalid_signature":               {},
	"id_digest_conflict":              {},
	"replay_suppressed":               {},
	"invalid_timestamp":               {},
	"invalid_ttl":                     {},
	"ttl_exceeds_max":                 {},
	"expired":                         {},
	"clock_rollback":                  {},
	"not_yet_valid":                   {},
	"global_quota_full":               {},
	"global_quota_reserved":           {},
	"contact_quota_full":              {},
	"contact_quota_reserved":          {},
	"key_revoked":                     {},
	"needs_out_of_band_repin":         {},
	"key_locked":                      {},
	"keyring_rollback_detected":       {},
	"unknown_key_generation":          {},
	"rotation_unconfirmed":            {},
	"key_not_yet_active":              {},
	"send_requires_active_key":        {},
	"recipient_generation_mismatch":   {},
	"sender_generation_mismatch":      {},
	"recipient_grace_expired":         {},
	"sender_grace_expired":            {},
	"recipient_key_retired":           {},
	"sender_key_retired_late_arrival": {},
	"sender_key_retired":              {},
	"needs_trust_refresh":             {},
	"review_only_mode":                {},
	"human_actor_required":            {},
	"cas_revision_mismatch":           {},
	"terminal_state_locked":           {},
	"illegal_state_transition":        {},
	"duplicate_logical_request":       {},
	"missing_operation_binding":       {},
	"request_id_conflict":             {},
	"unknown_profile_or_version":      {},
	"profile_binding_mismatch":        {},
	"forbidden_profile_key":           {},
	"forbidden_payload_content":       {},
	"contradictory_fields":            {},
	"review_copy_expired":             {},
	"decryption_failed":               {},
	"contact_not_approved":            {},
	"route_not_allowed":               {},
	"malformed_file":                  {},
	"other":                           {},
}

var allowedDecisionMetricStates = map[string]struct{}{
	policy.DecisionOpenedReview:    {},
	policy.DecisionDeferred:        {},
	policy.DecisionDeclined:        {},
	policy.DecisionAcceptedOffline: {},
	policy.DecisionAcceptedLive:    {},
	policy.DecisionCountered:       {},
	policy.DecisionExpired:         {},
	policy.DecisionInvalidated:     {},
}

func sanitizeMetricReason(reason string) string {
	if _, ok := allowedMetricReasons[reason]; ok {
		return reason
	}
	return "other"
}

func sanitizeDecisionMetricState(state string) string {
	if _, ok := allowedDecisionMetricStates[state]; ok {
		return state
	}
	return "other"
}

type metricsRegistry struct {
	mu   sync.RWMutex
	snap MetricsSnapshot
}

func newMetricsRegistry(enabled bool) *metricsRegistry {
	return &metricsRegistry{
		snap: MetricsSnapshot{
			ServiceEnabled:   enabled,
			DeniedByReason:   make(map[string]int64),
			DecisionsByState: make(map[string]int64),
		},
	}
}

func (m *metricsRegistry) snapshot() MetricsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := m.snap
	out.DeniedByReason = maps.Clone(m.snap.DeniedByReason)
	out.DecisionsByState = maps.Clone(m.snap.DecisionsByState)
	return out
}

func (m *metricsRegistry) incAdmitted(usedReserved bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.AdmittedTotal++
	if usedReserved {
		m.snap.ReservedHeadroomUsedTotal++
	}
}

func (m *metricsRegistry) incDuplicate() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.IdempotentDuplicatesTotal++
}

func (m *metricsRegistry) incDenied(reason string) {
	safe := sanitizeMetricReason(reason)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.DeniedTotal++
	m.snap.DeniedByReason[safe]++
	m.snap.RefusalsTotal++
	switch safe {
	case "key_revoked", "needs_out_of_band_repin", "keyring_rollback_detected",
		"sender_not_pinned", "unknown_key_generation", "sender_key_retired",
		"sender_key_retired_late_arrival", "recipient_grace_expired", "recipient_key_retired":
		m.snap.TrustBlockedTotal++
	case "needs_trust_refresh":
		m.snap.TrustRefreshNeededTotal++
	}
}

func (m *metricsRegistry) incQuarantined() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.QuarantinedTotal++
}

func (m *metricsRegistry) incOpened(deduped bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if deduped {
		m.snap.ConcurrentOpenDedupedTotal++
		return
	}
	m.snap.OpenedTotal++
}

func (m *metricsRegistry) incDecision(state string) {
	safe := sanitizeDecisionMetricState(state)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.DecisionsTotal++
	m.snap.DecisionsByState[safe]++
	if safe == policy.DecisionDeclined {
		m.snap.RefusalsTotal++
	}
}

func (m *metricsRegistry) incOutboxEnqueued() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxEnqueuedTotal++
}

func (m *metricsRegistry) incOutboxRetry() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxRetriesTotal++
}

func (m *metricsRegistry) incOutboxDeposited() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxDepositedTotal++
}

func (m *metricsRegistry) incOutboxStaged() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxStagedDropTotal++
}

func (m *metricsRegistry) incOutboxUncertain() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxUncertainTotal++
}

func (m *metricsRegistry) incOutboxExpired() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxExpiredTotal++
}

func (m *metricsRegistry) incOutboxKeyBlocked(n int64) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.OutboxKeyBlockedTotal += n
	m.snap.TrustBlockedTotal += n
}

func (m *metricsRegistry) incTrustBlocked(n int64) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.TrustBlockedTotal += n
}

func (m *metricsRegistry) incTrustRefreshNeeded() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.TrustRefreshNeededTotal++
}

func (m *metricsRegistry) incSupersededResult() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.SupersededResultsTotal++
}

func (m *metricsRegistry) incContinuationRecorded() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.ContinuationsRecordedTotal++
}

func (m *metricsRegistry) incContinuationReplay() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.ContinuationReplaysTotal++
}

func (m *metricsRegistry) incPruned(tombstones, replays int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.TombstonesPrunedTotal += tombstones
	m.snap.ReplayClaimsPrunedTotal += replays
}

func (m *metricsRegistry) incPrunePausedClockRollback() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.PrunePausedClockRollbackTotal++
}

func (m *metricsRegistry) incReconcileRun(scannedBatch bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap.ReconcileRunsTotal++
	if scannedBatch {
		m.snap.ScanBatchesTotal++
	}
}

func (m *metricsRegistry) updateGauges(fn func(s *MetricsSnapshot)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn(&m.snap)
}

// RenderPrometheus renders redacted metrics in Prometheus text exposition
// format without peer IDs, work refs, paths, or plaintext labels.
func (s MetricsSnapshot) RenderPrometheus() string {
	var b strings.Builder
	writeGauge := func(name string, v int64) {
		fmt.Fprintf(&b, "%s %d\n", name, v)
	}
	writeGauge("nectere_posta_service_enabled", int64(boolToInt(s.ServiceEnabled)))
	writeGauge("nectere_posta_key_locked", int64(boolToInt(s.KeyLocked)))
	writeGauge("nectere_posta_review_only_mode", int64(boolToInt(s.ReviewOnlyMode)))
	writeGauge("nectere_posta_clock_rollback_paused", int64(boolToInt(s.ClockRollbackPaused)))
	writeGauge("nectere_posta_inbox_pending", s.InboxPending)
	writeGauge("nectere_posta_inbox_opened_review", s.InboxOpenedReview)
	writeGauge("nectere_posta_inbox_deferred", s.InboxDeferred)
	writeGauge("nectere_posta_inbox_oldest_age_seconds", s.InboxOldestAgeSec)
	writeGauge("nectere_posta_outbox_queued", s.OutboxQueued)
	writeGauge("nectere_posta_outbox_transferring", s.OutboxTransferring)
	writeGauge("nectere_posta_outbox_staged_drop", s.OutboxStagedDrop)
	writeGauge("nectere_posta_outbox_delivery_uncertain", s.OutboxDeliveryUncertain)
	writeGauge("nectere_posta_outbox_oldest_age_seconds", s.OutboxOldestAgeSec)
	writeGauge("nectere_posta_review_copies_active", s.ReviewCopiesActive)
	writeGauge("nectere_posta_quarantined_files", s.QuarantinedFiles)
	writeGauge("nectere_posta_tombstones_retained", s.TombstonesRetained)
	writeGauge("nectere_posta_replay_claims_retained", s.ReplayClaimsRetained)
	writeGauge("nectere_posta_admitted_total", s.AdmittedTotal)
	writeGauge("nectere_posta_idempotent_duplicates_total", s.IdempotentDuplicatesTotal)
	writeGauge("nectere_posta_reserved_headroom_used_total", s.ReservedHeadroomUsedTotal)
	writeGauge("nectere_posta_denied_total", s.DeniedTotal)
	writeGauge("nectere_posta_quarantined_total", s.QuarantinedTotal)
	writeGauge("nectere_posta_opened_total", s.OpenedTotal)
	writeGauge("nectere_posta_concurrent_open_deduped_total", s.ConcurrentOpenDedupedTotal)
	writeGauge("nectere_posta_decisions_total", s.DecisionsTotal)
	writeGauge("nectere_posta_refusals_total", s.RefusalsTotal)
	writeGauge("nectere_posta_outbox_enqueued_total", s.OutboxEnqueuedTotal)
	writeGauge("nectere_posta_outbox_retries_total", s.OutboxRetriesTotal)
	writeGauge("nectere_posta_outbox_deposited_total", s.OutboxDepositedTotal)
	writeGauge("nectere_posta_outbox_staged_drop_total", s.OutboxStagedDropTotal)
	writeGauge("nectere_posta_outbox_uncertain_total", s.OutboxUncertainTotal)
	writeGauge("nectere_posta_outbox_expired_total", s.OutboxExpiredTotal)
	writeGauge("nectere_posta_outbox_key_blocked_total", s.OutboxKeyBlockedTotal)
	writeGauge("nectere_posta_trust_blocked_total", s.TrustBlockedTotal)
	writeGauge("nectere_posta_trust_refresh_needed_total", s.TrustRefreshNeededTotal)
	writeGauge("nectere_posta_superseded_results_total", s.SupersededResultsTotal)
	writeGauge("nectere_posta_continuations_recorded_total", s.ContinuationsRecordedTotal)
	writeGauge("nectere_posta_continuation_replays_total", s.ContinuationReplaysTotal)
	writeGauge("nectere_posta_tombstones_pruned_total", s.TombstonesPrunedTotal)
	writeGauge("nectere_posta_replay_claims_pruned_total", s.ReplayClaimsPrunedTotal)
	writeGauge("nectere_posta_prune_paused_clock_rollback_total", s.PrunePausedClockRollbackTotal)
	writeGauge("nectere_posta_reconcile_runs_total", s.ReconcileRunsTotal)
	writeGauge("nectere_posta_scan_batches_total", s.ScanBatchesTotal)

	reasons := make([]string, 0, len(s.DeniedByReason))
	for k := range s.DeniedByReason {
		reasons = append(reasons, k)
	}
	slices.Sort(reasons)
	for _, r := range reasons {
		fmt.Fprintf(&b, "nectere_posta_denied_by_reason_total{reason=%q} %d\n", sanitizeMetricReason(r), s.DeniedByReason[r])
	}

	states := make([]string, 0, len(s.DecisionsByState))
	for k := range s.DecisionsByState {
		states = append(states, k)
	}
	slices.Sort(states)
	for _, st := range states {
		fmt.Fprintf(&b, "nectere_posta_decisions_by_state_total{state=%q} %d\n", sanitizeDecisionMetricState(st), s.DecisionsByState[st])
	}
	return b.String()
}

// RecordSupersededResult increments the redacted superseded-result counter
// (for example when a downstream recheck or workflow discards a stale reply).
func (s *Service) RecordSupersededResult() {
	if s == nil || s.metrics == nil {
		return
	}
	s.metrics.incSupersededResult()
	s.logRedacted("result_superseded", "superseded", nil)
}

// RefreshMetrics recalculates queue depths, oldest ages, and state gauges from
// SQLite and the quarantine directory without exposing any peer or payload data.
func (s *Service) RefreshMetrics(ctx context.Context) (MetricsSnapshot, error) {
	if err := s.ensureOpen(); err != nil {
		return MetricsSnapshot{}, err
	}
	nowSec := s.now().Unix()

	var inboxPending, inboxOpened, inboxDeferred int64
	var oldestInboxAdmitted int64
	rows, err := s.db.QueryContext(ctx, `
		SELECT state, COUNT(*), COALESCE(MIN(admitted_at_sec), 0)
		FROM inbox_items
		WHERE state IN (?, ?, ?)
		GROUP BY state
	`, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred)
	if err != nil {
		return MetricsSnapshot{}, fmt.Errorf("posta metrics: query inbox gauges: %w", err)
	}
	for rows.Next() {
		var st string
		var cnt, minAdmitted int64
		if err := rows.Scan(&st, &cnt, &minAdmitted); err != nil {
			_ = rows.Close()
			return MetricsSnapshot{}, err
		}
		switch st {
		case policy.DecisionReceived:
			inboxPending = cnt
		case policy.DecisionOpenedReview:
			inboxOpened = cnt
		case policy.DecisionDeferred:
			inboxDeferred = cnt
		}
		if minAdmitted > 0 && (oldestInboxAdmitted == 0 || minAdmitted < oldestInboxAdmitted) {
			oldestInboxAdmitted = minAdmitted
		}
	}
	_ = rows.Close()

	var obQueued, obTransferring, obStaged, obUncertain int64
	var oldestOutboxCreated int64
	orows, err := s.db.QueryContext(ctx, `
		SELECT state, COUNT(*), COALESCE(MIN(created_at_sec), 0)
		FROM outbox_items
		WHERE state IN (?, ?, ?, ?)
		GROUP BY state
	`, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain)
	if err != nil {
		return MetricsSnapshot{}, fmt.Errorf("posta metrics: query outbox gauges: %w", err)
	}
	for orows.Next() {
		var st string
		var cnt, minCreated int64
		if err := orows.Scan(&st, &cnt, &minCreated); err != nil {
			_ = orows.Close()
			return MetricsSnapshot{}, err
		}
		switch st {
		case policy.OutboxQueued:
			obQueued = cnt
		case policy.OutboxTransferring:
			obTransferring = cnt
		case policy.OutboxStagedDrop:
			obStaged = cnt
		case policy.OutboxDeliveryUncertain:
			obUncertain = cnt
		}
		if minCreated > 0 && (oldestOutboxCreated == 0 || minCreated < oldestOutboxCreated) {
			oldestOutboxCreated = minCreated
		}
	}
	_ = orows.Close()

	var reviewActive, tombstonesRetained, replayRetained int64
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM local_review_copies WHERE expires_at_sec > ?`, nowSec).Scan(&reviewActive)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tombstones`).Scan(&tombstonesRetained)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM replay_claims`).Scan(&replayRetained)

	meta, err := readServiceMetaDB(ctx, s.db)
	if err != nil {
		return MetricsSnapshot{}, fmt.Errorf("posta metrics: read service meta: %w", err)
	}

	quarantinedFiles := s.countQuarantinedFiles()
	keyLocked := s.isKeyLocked()

	var inboxOldestAge, outboxOldestAge int64
	if oldestInboxAdmitted > 0 && nowSec > oldestInboxAdmitted {
		inboxOldestAge = nowSec - oldestInboxAdmitted
	}
	if oldestOutboxCreated > 0 && nowSec > oldestOutboxCreated {
		outboxOldestAge = nowSec - oldestOutboxCreated
	}

	s.metrics.updateGauges(func(g *MetricsSnapshot) {
		g.ServiceEnabled = s.enabled
		g.KeyLocked = keyLocked
		g.ReviewOnlyMode = meta.ReviewOnlyMode || s.keyringRollbackErr != nil
		g.ClockRollbackPaused = meta.ClockRollbackPaused
		g.InboxPending = inboxPending
		g.InboxOpenedReview = inboxOpened
		g.InboxDeferred = inboxDeferred
		g.InboxOldestAgeSec = inboxOldestAge
		g.OutboxQueued = obQueued
		g.OutboxTransferring = obTransferring
		g.OutboxStagedDrop = obStaged
		g.OutboxDeliveryUncertain = obUncertain
		g.OutboxOldestAgeSec = outboxOldestAge
		g.ReviewCopiesActive = reviewActive
		g.QuarantinedFiles = quarantinedFiles
		g.TombstonesRetained = tombstonesRetained
		g.ReplayClaimsRetained = replayRetained
	})

	return s.metrics.snapshot(), nil
}

// Metrics returns the latest redacted metrics snapshot.
func (s *Service) Metrics() MetricsSnapshot {
	if s == nil || s.metrics == nil {
		return MetricsSnapshot{}
	}
	return s.metrics.snapshot()
}

func (s *Service) logRedacted(event, reason string, safeFields map[string]string) {
	if s == nil || s.logger == nil {
		return
	}
	out := make(map[string]string, len(safeFields))
	for k, v := range safeFields {
		// Allow only static low-cardinality diagnostic keys.
		switch k {
		case "state", "profile", "stage", "count", "outcome", "route_target":
			out[k] = v
		}
	}
	s.logger.LogPostaEvent(event, sanitizeMetricReason(reason), out)
}
