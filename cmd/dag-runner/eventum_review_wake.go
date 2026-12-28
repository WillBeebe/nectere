package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
)

const (
	defaultEventumReviewNamespace   = "nectere.review"
	defaultEventumReviewTenant      = "nectere"
	defaultEventumReviewApplication = "dag-runner"
	defaultEventumReviewFactSource  = "nectere-review"
	defaultEventumWakeTargetID      = "nectere-review-consumer"
	defaultEventumSchedulerOwner    = "eventum-scheduler"
	legacyEventumSchedulerOwner     = "legacy-sweep"

	defaultWakeReadMaxRows           = 32
	defaultWakeReadMaxScannedRecords = 128
	defaultWakeReadMaxBytes          = 512 * 1024
)

type eventumReviewMode string

const (
	// eventumReviewModeLegacy preserves the existing 15-second reconciler untouched.
	eventumReviewModeLegacy           eventumReviewMode = ""
	eventumReviewModeShadow           eventumReviewMode = "shadow"
	eventumReviewModeEventumScheduler eventumReviewMode = "eventum_scheduler"
)

type eventumReviewCrashPoint string

const (
	reviewCrashNone                      eventumReviewCrashPoint = ""
	reviewCrashAfterIngressIntent        eventumReviewCrashPoint = "after_ingress_intent"
	reviewCrashAfterRecordChange         eventumReviewCrashPoint = "after_record_change"
	reviewCrashAfterSubmitBeforeWake     eventumReviewCrashPoint = "after_submit_before_wake"
	reviewCrashAfterPage                 eventumReviewCrashPoint = "after_bounded_page"
	reviewCrashAfterConsumerCommitNoAck  eventumReviewCrashPoint = "after_consumer_commit_before_ack"
	reviewCrashAfterAckBeforeHostClear   eventumReviewCrashPoint = "after_ack_before_host_clear"
	reviewCrashOnWakeExecutorBeforeDrain eventumReviewCrashPoint = "before_wake_drain"
)

type eventumReviewPageLimits struct {
	MaxRows           int
	MaxScannedRecords int
	MaxBytes          int
}

func normalizeWakePageLimits(in eventumReviewPageLimits) eventumReviewPageLimits {
	out := in
	if out.MaxRows <= 0 {
		out.MaxRows = defaultWakeReadMaxRows
	}
	if out.MaxScannedRecords <= 0 {
		out.MaxScannedRecords = defaultWakeReadMaxScannedRecords
	}
	if out.MaxBytes <= 0 {
		out.MaxBytes = defaultWakeReadMaxBytes
	}
	return out
}

type eventumReviewWakeOptions struct {
	WakePort      trigger.WakePort // optional pre-opened WakePort for shared tests
	WakeDBPath    string
	HostDBPath    string
	ShadowDBPath  string
	Namespace     string
	Tenant        string
	Application   string
	FactSource    string
	WriterID      string
	LegacyOwnerID string // optional legacy owner identity for restart binding (defaults to legacyEventumSchedulerOwner)
	PageLimits    eventumReviewPageLimits
	CrashHook     func(ctx context.Context, point eventumReviewCrashPoint, detail string) error
	IngressPort   trigger.WakePort // optional wrapper for ambiguous RecordChange tests
	EnableShadow  bool             // when Mode == shadow or explicitly paired with legacy
	AutoHandoff   bool             // for eventum_scheduler mode: hand off from legacy on startup
	DisableProbe  bool             // override disabling ProbeHook on consumer
}

type eventumReviewMetrics struct {
	EventsDiscovered          atomic.Int64
	FactsSubmitted            atomic.Int64
	FactDuplicates            atomic.Int64
	FactResubmissions         atomic.Int64
	WakesEmitted              atomic.Int64
	WakesCoalesced            atomic.Int64
	WakeDrainCalls            atomic.Int64
	ExecutorDeliveries        atomic.Int64
	WakeReadCalls             atomic.Int64
	WakeRecordsRead           atomic.Int64
	WakeScannedRecords        atomic.Int64
	WakeBytesRead             atomic.Int64
	JournalReadsDuringAckOnly atomic.Int64
	ConsumerRuns              atomic.Int64
	ConsumerRunsDuringAckOnly atomic.Int64
	AckCalls                  atomic.Int64
	AckDuplicates             atomic.Int64
	AckRetries                atomic.Int64
	BlockedRecords            atomic.Int64
	BlockedGapDetections      atomic.Int64
	BlockedGapReplays         atomic.Int64
	BlockedGapResyncs         atomic.Int64
	ReviewPortObserveCalls    atomic.Int64
	ReviewPortSnapshotCalls   atomic.Int64
	ReviewPortLookupCalls     atomic.Int64
	ShadowActuatorAttempts    atomic.Int64
	ShadowObserveCalls        atomic.Int64
	ShadowSnapshotCalls       atomic.Int64
	ShadowLookupCalls         atomic.Int64
	HandoffsCompleted         atomic.Int64
	RollbacksCompleted        atomic.Int64
	FencedRejections          atomic.Int64
	LegacySuppressed          atomic.Int64
	ShadowComparisons         atomic.Int64
	ShadowDisagreements       atomic.Int64
}

type eventumReviewMetricsSnapshot struct {
	EventsDiscovered          int64 `json:"events_discovered"`
	FactsSubmitted            int64 `json:"facts_submitted"`
	FactDuplicates            int64 `json:"fact_duplicates"`
	FactResubmissions         int64 `json:"fact_resubmissions"`
	WakesEmitted              int64 `json:"wakes_emitted"`
	WakesCoalesced            int64 `json:"wakes_coalesced"`
	WakeDrainCalls            int64 `json:"wake_drain_calls"`
	ExecutorDeliveries        int64 `json:"executor_deliveries"`
	WakeReadCalls             int64 `json:"wake_read_calls"`
	WakeRecordsRead           int64 `json:"wake_records_read"`
	WakeScannedRecords        int64 `json:"wake_scanned_records"`
	WakeBytesRead             int64 `json:"wake_bytes_read"`
	JournalReadsDuringAckOnly int64 `json:"journal_reads_during_ack_only"`
	ConsumerRuns              int64 `json:"consumer_runs"`
	ConsumerRunsDuringAckOnly int64 `json:"consumer_runs_during_ack_only"`
	AckCalls                  int64 `json:"ack_calls"`
	AckDuplicates             int64 `json:"ack_duplicates"`
	AckRetries                int64 `json:"ack_retries"`
	BlockedRecords            int64 `json:"blocked_records"`
	BlockedGapDetections      int64 `json:"blocked_gap_detections"`
	BlockedGapReplays         int64 `json:"blocked_gap_replays"`
	BlockedGapResyncs         int64 `json:"blocked_gap_resyncs"`
	ReviewPortObserveCalls    int64 `json:"review_port_observe_calls"`
	ReviewPortSnapshotCalls   int64 `json:"review_port_snapshot_calls"`
	ReviewPortLookupCalls     int64 `json:"review_port_lookup_calls"`
	ShadowActuatorAttempts    int64 `json:"shadow_actuator_attempts"`
	ShadowObserveCalls        int64 `json:"shadow_observe_calls"`
	ShadowSnapshotCalls       int64 `json:"shadow_snapshot_calls"`
	ShadowLookupCalls         int64 `json:"shadow_lookup_calls"`
	HandoffsCompleted         int64 `json:"handoffs_completed"`
	RollbacksCompleted        int64 `json:"rollbacks_completed"`
	FencedRejections          int64 `json:"fenced_rejections"`
	LegacySuppressed          int64 `json:"legacy_suppressed"`
	ShadowComparisons         int64 `json:"shadow_comparisons"`
	ShadowDisagreements       int64 `json:"shadow_disagreements"`
}

func (m *eventumReviewMetrics) Snapshot() eventumReviewMetricsSnapshot {
	if m == nil {
		return eventumReviewMetricsSnapshot{}
	}
	return eventumReviewMetricsSnapshot{
		EventsDiscovered:          m.EventsDiscovered.Load(),
		FactsSubmitted:            m.FactsSubmitted.Load(),
		FactDuplicates:            m.FactDuplicates.Load(),
		FactResubmissions:         m.FactResubmissions.Load(),
		WakesEmitted:              m.WakesEmitted.Load(),
		WakesCoalesced:            m.WakesCoalesced.Load(),
		WakeDrainCalls:            m.WakeDrainCalls.Load(),
		ExecutorDeliveries:        m.ExecutorDeliveries.Load(),
		WakeReadCalls:             m.WakeReadCalls.Load(),
		WakeRecordsRead:           m.WakeRecordsRead.Load(),
		WakeScannedRecords:        m.WakeScannedRecords.Load(),
		WakeBytesRead:             m.WakeBytesRead.Load(),
		JournalReadsDuringAckOnly: m.JournalReadsDuringAckOnly.Load(),
		ConsumerRuns:              m.ConsumerRuns.Load(),
		ConsumerRunsDuringAckOnly: m.ConsumerRunsDuringAckOnly.Load(),
		AckCalls:                  m.AckCalls.Load(),
		AckDuplicates:             m.AckDuplicates.Load(),
		AckRetries:                m.AckRetries.Load(),
		BlockedRecords:            m.BlockedRecords.Load(),
		BlockedGapDetections:      m.BlockedGapDetections.Load(),
		BlockedGapReplays:         m.BlockedGapReplays.Load(),
		BlockedGapResyncs:         m.BlockedGapResyncs.Load(),
		ReviewPortObserveCalls:    m.ReviewPortObserveCalls.Load(),
		ReviewPortSnapshotCalls:   m.ReviewPortSnapshotCalls.Load(),
		ReviewPortLookupCalls:     m.ReviewPortLookupCalls.Load(),
		ShadowActuatorAttempts:    m.ShadowActuatorAttempts.Load(),
		ShadowObserveCalls:        m.ShadowObserveCalls.Load(),
		ShadowSnapshotCalls:       m.ShadowSnapshotCalls.Load(),
		ShadowLookupCalls:         m.ShadowLookupCalls.Load(),
		HandoffsCompleted:         m.HandoffsCompleted.Load(),
		RollbacksCompleted:        m.RollbacksCompleted.Load(),
		FencedRejections:          m.FencedRejections.Load(),
		LegacySuppressed:          m.LegacySuppressed.Load(),
		ShadowComparisons:         m.ShadowComparisons.Load(),
		ShadowDisagreements:       m.ShadowDisagreements.Load(),
	}
}

var errReviewSchedulerFenced = errors.New("eventum review scheduler fenced or inactive")

// eventumReviewWakeExecutor implements contract.Executor for OpenWakePort.
// OutputRef carries a non-ack marker ("wake-delivered:...") so Eventum tracks
// delivery without auto-acknowledging before the consumer store + host receipt commit.
type eventumReviewWakeExecutor struct {
	clock      contract.Clock
	metrics    *eventumReviewMetrics
	mu         sync.Mutex
	executions map[contract.Key]contract.Observation
}

func newEventumReviewWakeExecutor(clk contract.Clock, metrics *eventumReviewMetrics) *eventumReviewWakeExecutor {
	if clk == nil {
		clk = contract.SystemClock{}
	}
	return &eventumReviewWakeExecutor{
		clock:      clk,
		metrics:    metrics,
		executions: make(map[contract.Key]contract.Observation),
	}
}

func (e *eventumReviewWakeExecutor) Capabilities(_ context.Context) (contract.ExecutorCapabilities, error) {
	return contract.ExecutorCapabilities{
		Adapter:         "nectere-review-wake",
		Version:         "v1",
		IdempotentStart: true,
		LookupByKey:     true,
		CancelGuarantee: false,
		VerifyLevels: []contract.VerifyLevel{
			contract.VerifyAccepted,
			contract.VerifyCompleted,
		},
	}, nil
}

func (e *eventumReviewWakeExecutor) Start(_ context.Context, cmd contract.Command) (contract.Handle, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if obs, ok := e.executions[cmd.EffectKey]; ok {
		return obs.Handle, nil
	}
	now := e.clock.Now().UTC()
	outDigest, err := contract.CanonicalDigest(map[string]any{
		"effect_key":        cmd.EffectKey,
		"run_key":           cmd.RunKey,
		"step_id":           cmd.StepID,
		"iteration":         cmd.Iteration,
		"attempt":           cmd.Attempt,
		"input_fingerprint": cmd.InputFingerprint,
	})
	if err != nil {
		return "", err
	}
	h := contract.Handle("revwake-" + shortHexDigest(string(cmd.EffectKey), 20))
	obs := contract.Observation{
		Handle:       h,
		EffectKey:    cmd.EffectKey,
		Status:       contract.EffectCompleted,
		ObservedAt:   now,
		CompletedAt:  &now,
		NodeID:       cmd.EvidenceNode,
		ResultHash:   outDigest,
		OutputDigest: outDigest,
		OutputRef:    "wake-delivered:" + shortHexDigest(string(cmd.EffectKey), 24),
	}
	e.executions[cmd.EffectKey] = obs
	if e.metrics != nil {
		e.metrics.ExecutorDeliveries.Add(1)
	}
	return h, nil
}

func (e *eventumReviewWakeExecutor) Lookup(_ context.Context, key contract.Key) (contract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	obs, ok := e.executions[key]
	if !ok {
		return contract.Observation{}, contract.NewError(contract.ErrKindNotStarted, contract.ReasonNotFound, "wake execution not started")
	}
	return obs, nil
}

func (e *eventumReviewWakeExecutor) Inspect(_ context.Context, h contract.Handle) (contract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, obs := range e.executions {
		if obs.Handle == h {
			return obs, nil
		}
	}
	return contract.Observation{}, contract.NewError(contract.ErrKindNotStarted, contract.ReasonNotFound, "wake handle not found")
}

func (e *eventumReviewWakeExecutor) Cancel(_ context.Context, h contract.Handle) (contract.Observation, error) {
	return e.Inspect(context.Background(), h)
}

func (e *eventumReviewWakeExecutor) Verify(_ context.Context, expected contract.Pins, obs contract.Observation) (contract.Evidence, error) {
	if obs.EffectKey != "" && obs.EffectKey != expected.EffectKey {
		return contract.Evidence{}, contract.NewError(contract.ErrKindInvalid, contract.ReasonReceiptMismatch, "effect_key mismatch")
	}
	completedAt := e.clock.Now().UTC()
	if obs.CompletedAt != nil && !obs.CompletedAt.IsZero() {
		completedAt = obs.CompletedAt.UTC()
	}
	level := expected.RequiredLevel
	if !level.Valid() {
		level = contract.VerifyCompleted
	}
	return contract.Evidence{
		Verified:         true,
		Level:            level,
		ReceiptRef:       obs.OutputRef,
		Handle:           obs.Handle,
		EffectKey:        expected.EffectKey,
		RunKey:           expected.RunKey,
		NodeID:           expected.EvidenceNode,
		ResultHash:       obs.ResultHash,
		OutputDigest:     obs.OutputDigest,
		CompletedAt:      completedAt,
		VerifiedAt:       e.clock.Now().UTC(),
		PolicyVersion:    "v1",
		PolicyDigest:     expected.PolicyDigest,
		InputFingerprint: expected.InputFingerprint,
	}, nil
}

func shortHexDigest(input string, n int) string {
	sum := sha256.Sum256([]byte(input))
	hexStr := hex.EncodeToString(sum[:])
	if n > 0 && n < len(hexStr) {
		return hexStr[:n]
	}
	return hexStr
}

func sanitizeEventumToken(raw string, maxLen int) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "default"
	}
	var b strings.Builder
	needsHash := false
	for _, r := range s {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		case r == '.':
			// Collapse consecutive dots so validateScopeField never rejects "..".
			cur := b.String()
			if len(cur) > 0 && cur[len(cur)-1] == '.' {
				needsHash = true
				continue
			}
			b.WriteRune('.')
		default:
			needsHash = true
			b.WriteRune('-')
		}
	}
	out := strings.Trim(b.String(), ".-")
	if out == "" {
		out = "tok"
		needsHash = true
	}
	if maxLen <= 0 {
		maxLen = 96
	}
	if len(out) > maxLen || needsHash {
		suffix := "-" + shortHexDigest(s, 10)
		keep := maxLen - len(suffix)
		if keep < 8 {
			keep = 8
		}
		if len(out) > keep {
			out = strings.TrimRight(out[:keep], ".-")
		}
		out += suffix
	}
	return out
}

func canonicalReviewEventPayload(ev evnectere.ReviewEvent) map[string]any {
	return map[string]any{
		"source_id":              ev.SourceID,
		"seq":                    ev.Seq,
		"cursor":                 ev.Cursor,
		"occurred_at":            ev.OccurredAt.UTC().Format(time.RFC3339Nano),
		"kind":                   ev.Kind,
		"scope":                  ev.Scope,
		"subject":                ev.Subject,
		"slot":                   ev.Slot,
		"epoch":                  ev.Epoch,
		"slot_status":            ev.SlotStatus,
		"assignment":             ev.Assignment,
		"job":                    ev.Job,
		"verdict":                ev.Verdict,
		"candidate_replacements": ev.CandidateReplacements,
		"reason_code":            ev.ReasonCode,
		"reason_ref":             ev.ReasonRef,
	}
}

func buildReviewChangeFact(
	namespace, tenant, application, source string,
	ev evnectere.ReviewEvent,
	fallbackClock contract.Clock,
) (trigger.ChangeFact, contract.Digest, error) {
	payloadDigest, err := contract.CanonicalDigest(canonicalReviewEventPayload(ev))
	if err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("canonical review event digest: %w", err)
	}
	swarmID := strings.TrimSpace(ev.Subject.SwarmID)
	if swarmID == "" {
		swarmID = strings.TrimSpace(ev.Scope.SwarmID)
	}
	if swarmID == "" {
		return trigger.ChangeFact{}, "", fmt.Errorf("review event seq %d missing swarm_id", ev.Seq)
	}
	occurredAt := ev.OccurredAt.UTC()
	if occurredAt.IsZero() && fallbackClock != nil {
		occurredAt = fallbackClock.Now().UTC()
	}
	if occurredAt.IsZero() {
		occurredAt = time.Unix(0, 0).UTC()
	}
	eventID := fmt.Sprintf("rev.%020d.%s", ev.Seq, shortHexDigest(ev.SourceID, 12))
	recordRef := fmt.Sprintf("review.seq.%020d.%s.%s",
		ev.Seq,
		sanitizeEventumToken(string(ev.Kind), 24),
		shortHexDigest(swarmID+"|"+ev.Subject.TaskName+"|"+ev.Slot.SlotID+"|"+ev.SourceID, 12),
	)
	seq := int64(ev.Seq)
	gen := int64(ev.Subject.Generation)
	scope := trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(tenant, 48),
		Application: sanitizeEventumToken(application, 48),
		Subject:     sanitizeEventumToken(swarmID, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    trigger.ConsumerReview,
	}
	fact := trigger.ChangeFact{
		Topic:         trigger.TopicReviewChanged,
		Namespace:     namespace,
		Source:        source,
		ID:            eventID,
		OccurredAt:    occurredAt,
		Scope:         scope,
		RecordRef:     recordRef,
		PayloadDigest: payloadDigest,
		Generation:    &gen,
		SourceSeq:     &seq,
		SwarmID:       sanitizeEventumToken(swarmID, 80),
		TaskName:      sanitizeEventumToken(ev.Subject.TaskName, 80),
		StageID:       sanitizeEventumToken(ev.Subject.StageID, 80),
		SlotID:        sanitizeEventumToken(ev.Slot.SlotID, 80),
	}
	if rc := sanitizeEventumToken(ev.ReasonCode, 64); ev.ReasonCode != "" {
		fact.ReasonCode = rc
	}
	rawJSON, err := json.Marshal(fact)
	if err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("marshal ChangeFact: %w", err)
	}
	factDigest, err := contract.CanonicalJSONDigest(rawJSON)
	if err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("canonical ChangeFact digest: %w", err)
	}
	return fact, factDigest, nil
}

// eventumReviewWakeBridge connects Nectere's replayable ReviewPort history,
// host durable cursor/receipt SQLite store, Eventum's WakePort, and a target
// reviewwatch consumer SQLiteStore + Reconciler.
type eventumReviewWakeBridge struct {
	mu               sync.Mutex // lock order: b.mu < reconciler.reconcileMu < scopeSchedulerLock < hostStore.mu
	namespace        string
	tenant           string
	application      string
	factSource       string
	defaultWriterID  string
	explicitWriterID bool
	leasesMu         sync.RWMutex
	leases           map[string]reviewScopeLease
	principal        string
	clock            contract.Clock
	limits           eventumReviewPageLimits
	port             evnectere.ReviewPort
	consumerPort     evnectere.ReviewPort
	consumerStore    *reviewwatch.SQLiteStore
	probeHook        func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error
	checkOwnerFn     func(ctx context.Context, swarmID string, expectedEpoch uint64) (eventumReviewSchedulerState, error)
	acquireLockFn    func(ctx context.Context, swarmID string) (reviewScopeLock, error)
	beforeLockHook   func(swarmID string) // optional unexported test hook before acquiring scope lock on direct bridge calls
	wakePort         trigger.WakePort
	ingressPort      trigger.WakePort
	ownsWakePort     bool
	hostStore        *eventumReviewHostStore
	ownsHostStore    bool
	executor         *eventumReviewWakeExecutor
	crashHook        func(ctx context.Context, point eventumReviewCrashPoint, detail string) error
	metrics          *eventumReviewMetrics
	isShadow         bool
}

type eventumReviewConsumeOutcome struct {
	SwarmID          string
	AckOnlyRecovered bool
	PagesRead        int
	RecordsRead      int
	ScannedRecords   int
	BytesRead        int
	ThroughSeq       uint64
	Generation       uint64
	ReceiptRef       string
	MaxSourceSeq     uint64
	Report           reviewwatch.ReconcileReport
	Blocked          bool
	BlockedGap       *eventumReviewBlockedGap
	DrainTime        time.Duration
}

func openEventumReviewWakeBridge(
	ctx context.Context,
	cfg eventumReviewConfig,
	port evnectere.ReviewPort,
	consumerPort evnectere.ReviewPort,
	consumerStore *reviewwatch.SQLiteStore,
	probeHook func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error,
	checkOwnerFn func(ctx context.Context, swarmID string, expectedEpoch uint64) (eventumReviewSchedulerState, error),
	acquireLockFn func(ctx context.Context, swarmID string) (reviewScopeLock, error),
	metrics *eventumReviewMetrics,
	isShadow bool,
) (*eventumReviewWakeBridge, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts := eventumReviewWakeOptions{}
	if cfg.Wake != nil {
		opts = *cfg.Wake
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	if metrics == nil {
		metrics = &eventumReviewMetrics{}
	}
	ns := strings.TrimSpace(opts.Namespace)
	if ns == "" {
		ns = defaultEventumReviewNamespace
	}
	tenant := strings.TrimSpace(opts.Tenant)
	if tenant == "" {
		tenant = defaultEventumReviewTenant
	}
	app := strings.TrimSpace(opts.Application)
	if app == "" {
		app = defaultEventumReviewApplication
	}
	factSrc := strings.TrimSpace(opts.FactSource)
	if factSrc == "" {
		factSrc = defaultEventumReviewFactSource
	}
	principal := strings.TrimSpace(cfg.CallerPrincipal)
	if principal == "" {
		principal = defaultEventumReviewPrincipal
	}
	writerID := strings.TrimSpace(opts.WriterID)
	explicitWriterID := writerID != ""
	if writerID == "" {
		role := "scheduler"
		if isShadow {
			role = "shadow"
		}
		writerID = fmt.Sprintf("nectere-review-%s-%s", role, sanitizeEventumToken(principal, 32))
	}

	hostDBPath, err := resolveWakeHostDBPath(cfg, isShadow)
	if err != nil {
		return nil, err
	}
	hostStore, err := openEventumReviewHostStore(hostDBPath, clk)
	if err != nil {
		return nil, fmt.Errorf("open review host store: %w", err)
	}

	exec := newEventumReviewWakeExecutor(clk, metrics)
	wakePort := opts.WakePort
	ownsWakePort := false
	if wakePort == nil {
		wakeDBPath, _, err := resolveWakePortDBPath(cfg, isShadow)
		if err != nil {
			_ = hostStore.Close()
			return nil, err
		}
		if err := rejectSymlinksInPath(wakeDBPath); err != nil {
			_ = hostStore.Close()
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(wakeDBPath), 0o755); err != nil {
			_ = hostStore.Close()
			return nil, fmt.Errorf("mkdir wake db dir: %w", err)
		}
		allowed := append(trigger.DefaultChangeSources(), factSrc)
		lh, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
			DBPath:             wakeDBPath,
			Namespace:          ns,
			Principal:          principal,
			OwnerID:            writerID,
			Clock:              clk,
			Executor:           exec,
			TargetID:           defaultEventumWakeTargetID,
			WorkflowID:         trigger.DefaultChangeWorkflowID,
			AllowedSources:     allowed,
			AllowedRefPrefixes: []string{"review."},
		})
		if err != nil {
			_ = hostStore.Close()
			return nil, fmt.Errorf("open Eventum WakePort (%s): %w", wakeDBPath, err)
		}
		wakePort = lh
		ownsWakePort = true
	}

	ingressPort := opts.IngressPort
	if ingressPort == nil {
		ingressPort = wakePort
	}
	if opts.DisableProbe {
		probeHook = nil
	}

	return &eventumReviewWakeBridge{
		namespace:        ns,
		tenant:           tenant,
		application:      app,
		factSource:       factSrc,
		defaultWriterID:  writerID,
		explicitWriterID: explicitWriterID,
		leases:           make(map[string]reviewScopeLease),
		principal:        principal,
		clock:            clk,
		limits:           normalizeWakePageLimits(opts.PageLimits),
		port:             port,
		consumerPort:     consumerPort,
		consumerStore:    consumerStore,
		probeHook:        probeHook,
		checkOwnerFn:     checkOwnerFn,
		acquireLockFn:    acquireLockFn,
		wakePort:         wakePort,
		ingressPort:      ingressPort,
		ownsWakePort:     ownsWakePort,
		hostStore:        hostStore,
		ownsHostStore:    true,
		executor:         exec,
		crashHook:        opts.CrashHook,
		metrics:          metrics,
		isShadow:         isShadow,
	}, nil
}

// admitScope checks whether this live bridge instance is permitted to represent
// the durable (ownerID, epoch) for swarmID. The SQLite registry remains the sole
// authority; b.leases prevents a live instance from impersonating another owner
// or silently surviving an epoch bump across ABA retirement.
func (b *eventumReviewWakeBridge) scopeLease(swarmID string) (reviewScopeLease, bool) {
	b.leasesMu.RLock()
	defer b.leasesMu.RUnlock()
	lease, ok := b.leases[swarmID]
	return lease, ok
}

func (b *eventumReviewWakeBridge) ownsScopeReadOnly(swarmID, ownerID string, epoch uint64) bool {
	b.leasesMu.RLock()
	defer b.leasesMu.RUnlock()
	if lease, ok := b.leases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	return ownerID == b.defaultWriterID
}

func (b *eventumReviewWakeBridge) admitScope(swarmID, ownerID string, epoch uint64) bool {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	if b.leases == nil {
		b.leases = make(map[string]reviewScopeLease)
	}
	if lease, ok := b.leases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	if ownerID != b.defaultWriterID {
		return false
	}
	b.leases[swarmID] = reviewScopeLease{ownerID: ownerID, epoch: epoch}
	return true
}

func (b *eventumReviewWakeBridge) bindScopeAfterHandoff(swarmID, ownerID string, epoch uint64) {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	if b.explicitWriterID && ownerID != b.defaultWriterID {
		// This instance explicitly represents defaultWriterID; transferring swarmID
		// to a distinct owner leaves this instance retired for swarmID.
		return
	}
	if b.leases == nil {
		b.leases = make(map[string]reviewScopeLease)
	}
	b.leases[swarmID] = reviewScopeLease{ownerID: ownerID, epoch: epoch}
}

func (b *eventumReviewWakeBridge) verifyOwner(ctx context.Context, swarmID string, epoch uint64) error {
	if b.checkOwnerFn == nil {
		return nil
	}
	_, err := b.checkOwnerFn(ctx, swarmID, epoch)
	return err
}

func (b *eventumReviewWakeBridge) acquireScopeLockIfNeeded(ctx context.Context, swarmID string, lockHeld bool) (reviewScopeLock, error) {
	if lockHeld || b.acquireLockFn == nil {
		return nil, nil
	}
	return b.acquireLockFn(ctx, swarmID)
}

func (b *eventumReviewWakeBridge) Close() error {
	var errs []error
	if b.ownsWakePort && b.wakePort != nil {
		if err := b.wakePort.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.ownsHostStore && b.hostStore != nil {
		if err := b.hostStore.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *eventumReviewWakeBridge) triggerCrash(ctx context.Context, point eventumReviewCrashPoint, detail string) error {
	if b.crashHook == nil {
		return nil
	}
	return b.crashHook(ctx, point, detail)
}

func (b *eventumReviewWakeBridge) consumerScope(swarmID string) trigger.ConsumerScope {
	return trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(b.tenant, 48),
		Application: sanitizeEventumToken(b.application, 48),
		Subject:     sanitizeEventumToken(swarmID, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    trigger.ConsumerReview,
	}
}

func (b *eventumReviewWakeBridge) reviewScope(swarmID string) evnectere.ReviewScope {
	return evnectere.ReviewScope{
		Namespace:       b.namespace,
		SwarmID:         strings.TrimSpace(swarmID),
		CallerPrincipal: b.principal,
	}
}

func (b *eventumReviewWakeBridge) emitWake(ctx context.Context, scope trigger.ConsumerScope) (trigger.ScopedWakeReceipt, error) {
	receipt, err := b.wakePort.WakeConsumer(ctx, scope)
	if err != nil {
		return receipt, err
	}
	if receipt.Emitted {
		b.metrics.WakesEmitted.Add(1)
	}
	if receipt.Coalesced {
		b.metrics.WakesCoalesced.Add(1)
	}
	return receipt, nil
}

// flushPendingIngressLocked resolves any in-flight persisted fact BEFORE scanning newer
// Nectere events, guaranteeing that ambiguous delivery resubmits strictly the exact same fact.
// Caller holds b.mu and (when acquireLockFn != nil) scopeSchedulerLock for swarmID.
func (b *eventumReviewWakeBridge) flushPendingIngressLocked(ctx context.Context, swarmID string, scope trigger.ConsumerScope, ownerID string, epoch uint64) error {
	st, ok, err := b.hostStore.GetIngress(ctx, swarmID)
	if err != nil || !ok {
		return err
	}
	if st.PendingEventID != "" {
		var fact trigger.ChangeFact
		if err := json.Unmarshal([]byte(st.PendingFactJSON), &fact); err != nil {
			return fmt.Errorf("corrupt pending ChangeFact for %s/%s: %w", swarmID, st.PendingEventID, err)
		}
		gotDigest, err := contract.CanonicalJSONDigest([]byte(st.PendingFactJSON))
		if err != nil {
			return fmt.Errorf("hash pending ChangeFact for %s/%s: %w", swarmID, st.PendingEventID, err)
		}
		if st.PendingFactDigest != "" && string(gotDigest) != st.PendingFactDigest {
			return fmt.Errorf("pending ChangeFact digest mismatch for %s/%s: got=%s want=%s",
				swarmID, st.PendingEventID, gotDigest, st.PendingFactDigest)
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterIngressIntent, fact.ID); err != nil {
			return err
		}
		if err := b.verifyOwner(ctx, swarmID, epoch); err != nil {
			return err
		}
		recpt, err := b.ingressPort.RecordChange(ctx, fact, trigger.WithDeferWake(true))
		if err != nil {
			return fmt.Errorf("resubmit pending fact %s: %w", fact.ID, err)
		}
		b.metrics.FactResubmissions.Add(1)
		if recpt.Duplicate {
			b.metrics.FactDuplicates.Add(1)
		} else {
			b.metrics.FactsSubmitted.Add(1)
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterRecordChange, fact.ID); err != nil {
			return err
		}
		if err := b.hostStore.MarkIngressSubmitted(ctx, swarmID, fact.ID, st.PendingSourceSeq, true, ownerID, epoch); err != nil {
			return err
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterSubmitBeforeWake, fact.ID); err != nil {
			return err
		}
	}
	st, ok, err = b.hostStore.GetIngress(ctx, swarmID)
	if err != nil || !ok {
		return err
	}
	if st.WakeNeeded {
		if err := b.verifyOwner(ctx, swarmID, epoch); err != nil {
			return err
		}
		if _, err := b.emitWake(ctx, scope); err != nil {
			return err
		}
		if err := b.hostStore.ClearWakeNeeded(ctx, swarmID, ownerID, epoch); err != nil {
			return err
		}
	}
	return nil
}

// IngestSwarm discovers replayable ReviewEvents from Nectere after the durable
// submitted_seq, persists host ingress intent before calling Eventum RecordChange,
// and emits a coalesced wake after submitting new facts.
func (b *eventumReviewWakeBridge) IngestSwarm(ctx context.Context, swarmID string) (int, error) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return 0, fmt.Errorf("empty swarm_id")
	}
	if b.beforeLockHook != nil && b.checkOwnerFn != nil {
		if _, err := b.checkOwnerFn(ctx, sid, 0); err != nil {
			return 0, err
		}
		b.beforeLockHook(sid)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	lock, err := b.acquireScopeLockIfNeeded(ctx, sid, false)
	if err != nil {
		return 0, err
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}
	var (
		ownerID string
		epoch   uint64
	)
	if b.checkOwnerFn != nil {
		st, err := b.checkOwnerFn(ctx, sid, 0)
		if err != nil {
			return 0, err
		}
		ownerID = st.OwnerID
		epoch = st.SchedulerEpoch
	}
	return b.ingestSwarmLocked(ctx, sid, ownerID, epoch)
}

func (b *eventumReviewWakeBridge) ingestSwarmLocked(ctx context.Context, swarmID, ownerID string, epoch uint64) (int, error) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return 0, fmt.Errorf("empty swarm_id")
	}
	if err := b.verifyOwner(ctx, sid, epoch); err != nil {
		return 0, err
	}
	scope := b.consumerScope(sid)
	scopeKey, err := scope.Encode()
	if err != nil {
		return 0, fmt.Errorf("encode consumer scope: %w", err)
	}
	if gap, blocked, gErr := b.hostStore.GetBlockedGap(ctx, sid, scopeKey); gErr != nil {
		return 0, gErr
	} else if blocked {
		return 0, b.blockedGapError(gap)
	}
	if err := b.flushPendingIngressLocked(ctx, sid, scope, ownerID, epoch); err != nil {
		return 0, err
	}
	ing, _, err := b.hostStore.GetIngress(ctx, sid)
	if err != nil {
		return 0, err
	}
	afterSeq := ing.SubmittedSeq
	rScope := evnectere.ReviewScope{
		SwarmID:         sid,
		CallerPrincipal: b.principal,
	}
	submittedCount := 0
	for page := 0; page < 64; page++ {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return submittedCount, err
		}
		b.metrics.ReviewPortObserveCalls.Add(1)
		batch, err := b.port.ObserveReviews(ctx, rScope, evnectere.FormatReviewCursorSeq(afterSeq))
		if err != nil {
			if isReviewGapOrBoundaryError(err) {
				return submittedCount, b.recordAndReturnBlockedGapLocked(ctx, sid, scopeKey, afterSeq, afterSeq, err, "ingress", ownerID, epoch)
			}
			return submittedCount, err
		}
		if gErr := validateObserveResponseIntegrity(rScope, afterSeq, afterSeq, batch); gErr != nil {
			return submittedCount, b.recordAndReturnBlockedGapLocked(ctx, sid, scopeKey, afterSeq, afterSeq, gErr, "ingress", ownerID, epoch)
		}
		if pErr := probeZeroCursorRetention(ctx, b.port, rScope, afterSeq, afterSeq, batch, b.metrics, func(cCtx context.Context) error {
			return b.verifyOwner(cCtx, sid, epoch)
		}); pErr != nil {
			if isReviewGapOrBoundaryError(pErr) {
				return submittedCount, b.recordAndReturnBlockedGapLocked(ctx, sid, scopeKey, afterSeq, afterSeq, pErr, "ingress", ownerID, epoch)
			}
			return submittedCount, pErr
		}
		if len(batch.Events) == 0 {
			break
		}
		for _, ev := range batch.Events {
			if ev.Seq <= afterSeq {
				continue
			}
			b.metrics.EventsDiscovered.Add(1)
			fact, factDigest, err := buildReviewChangeFact(b.namespace, b.tenant, b.application, b.factSource, ev, b.clock)
			if err != nil {
				return submittedCount, err
			}
			rawFact, err := json.Marshal(fact)
			if err != nil {
				return submittedCount, err
			}
			if err := b.hostStore.RecordIngressIntent(
				ctx, sid, scopeKey, fact.ID, ev.Seq, string(fact.PayloadDigest), string(factDigest), string(rawFact), ownerID, epoch,
			); err != nil {
				return submittedCount, err
			}
			if err := b.triggerCrash(ctx, reviewCrashAfterIngressIntent, fact.ID); err != nil {
				return submittedCount, err
			}
			if err := b.verifyOwner(ctx, sid, epoch); err != nil {
				return submittedCount, err
			}
			recpt, err := b.ingressPort.RecordChange(ctx, fact, trigger.WithDeferWake(true))
			if err != nil {
				return submittedCount, err
			}
			if recpt.Duplicate {
				b.metrics.FactDuplicates.Add(1)
			} else {
				b.metrics.FactsSubmitted.Add(1)
			}
			submittedCount++
			if err := b.triggerCrash(ctx, reviewCrashAfterRecordChange, fact.ID); err != nil {
				return submittedCount, err
			}
			if err := b.hostStore.MarkIngressSubmitted(ctx, sid, fact.ID, ev.Seq, false, ownerID, epoch); err != nil {
				return submittedCount, err
			}
			afterSeq = ev.Seq
		}
		if batch.HighWaterSeq > afterSeq {
			afterSeq = batch.HighWaterSeq
		}
		if !batch.Truncated {
			break
		}
	}
	if submittedCount > 0 {
		if err := b.triggerCrash(ctx, reviewCrashAfterSubmitBeforeWake, sid); err != nil {
			return submittedCount, err
		}
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return submittedCount, err
		}
		if _, err := b.emitWake(ctx, scope); err != nil {
			return submittedCount, err
		}
		if err := b.hostStore.ClearWakeNeeded(ctx, sid, ownerID, epoch); err != nil {
			return submittedCount, err
		}
	}
	return submittedCount, nil
}

// RecoverPendingAcks retries ONLY WakePort.AcknowledgeScoped for every scope
// owned by this instance that durably saved its consumer result and receipt
// before crashing prior to ack.
func (b *eventumReviewWakeBridge) RecoverPendingAcks(ctx context.Context) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	swarms, err := b.hostStore.ListAllPendingAckSwarms(ctx)
	if err != nil {
		return 0, err
	}
	recovered := 0
	var firstFenced error
	for _, sid := range swarms {
		_, ok, err := b.retryPendingAckOnlyLocked(ctx, sid, "", 0, false, false)
		if err != nil {
			if errors.Is(err, errReviewSchedulerFenced) || errors.Is(err, errReviewGapBlocked) {
				if firstFenced == nil {
					firstFenced = err
				}
				continue
			}
			return recovered, err
		}
		if ok {
			recovered++
		}
	}
	return recovered, firstFenced
}

func (b *eventumReviewWakeBridge) retryPendingAckOnlyLocked(
	ctx context.Context,
	swarmID, ownerID string,
	epoch uint64,
	ownerVerified, lockHeld bool,
) (eventumReviewConsumerState, bool, error) {
	lock, err := b.acquireScopeLockIfNeeded(ctx, swarmID, lockHeld)
	if err != nil {
		return eventumReviewConsumerState{}, false, err
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}
	if !ownerVerified && b.checkOwnerFn != nil {
		st, err := b.checkOwnerFn(ctx, swarmID, 0)
		if err != nil {
			return eventumReviewConsumerState{}, false, err
		}
		ownerID = st.OwnerID
		epoch = st.SchedulerEpoch
	}
	prog, ok, err := b.hostStore.GetConsumerProgress(ctx, swarmID)
	if err != nil || !ok || prog.PendingAckThroughSeq == 0 || prog.PendingAckReceiptRef == "" {
		return eventumReviewConsumerState{}, false, err
	}
	expectedWriterID := b.defaultWriterID
	if b.checkOwnerFn != nil {
		expectedWriterID = reviewScopedEpochWriterID(ownerID, epoch)
	}
	if strings.TrimSpace(prog.PendingAckWriterID) == "" {
		return prog, false, fmt.Errorf("%w: pending ack for %s missing writer_id", errReviewSchedulerFenced, swarmID)
	}
	if prog.PendingAckWriterID != expectedWriterID {
		if dErr := b.hostStore.DiscardStalePendingScopedAck(ctx, swarmID, prog.PendingAckWriterID, ownerID, epoch); dErr != nil {
			return prog, false, dErr
		}
		return prog, false, nil
	}
	scope := b.consumerScope(swarmID)
	scopeKey := prog.ScopeKey
	if scopeKey == "" {
		if enc, encErr := scope.Encode(); encErr == nil {
			scopeKey = enc
		}
	}
	if gap, blocked, gErr := b.hostStore.GetBlockedGap(ctx, swarmID, scopeKey); gErr != nil {
		return prog, false, gErr
	} else if blocked {
		return prog, false, b.blockedGapError(gap)
	}
	// Ack-only recovery MUST NOT re-read WakePort journal pages or re-run reviewwatch.
	b.metrics.AckRetries.Add(1)
	ackRes, ackGen, err := b.ackScopedWithRefreshLocked(
		ctx, swarmID, scopeKey, scope,
		prog.PendingAckGeneration, prog.PendingAckThroughSeq, prog.PendingAckSourceSeq,
		prog.PendingAckReceiptRef, expectedWriterID, prog.PendingAckReportJSON, ownerID, epoch,
		"ack-only retry for",
	)
	if err != nil {
		return prog, false, err
	}
	prog.PendingAckGeneration = ackGen
	if ackRes.Duplicate {
		b.metrics.AckDuplicates.Add(1)
	}
	if err := b.triggerCrash(ctx, reviewCrashAfterAckBeforeHostClear, swarmID); err != nil {
		return prog, false, err
	}
	if err := b.hostStore.ClearPendingScopedAck(
		ctx, swarmID, prog.PendingAckGeneration, prog.PendingAckThroughSeq, prog.PendingAckSourceSeq,
		prog.PendingAckReceiptRef, expectedWriterID, prog.PendingAckReportJSON,
	); err != nil {
		return prog, false, err
	}
	return prog, true, nil
}

func (b *eventumReviewWakeBridge) hasOpenRepairIntents(ctx context.Context, swarmID string) (bool, error) {
	if b.consumerStore == nil {
		return false, nil
	}
	intents, err := b.consumerStore.ListRepairIntents(ctx, swarmID)
	if err != nil {
		return false, err
	}
	for _, it := range intents {
		if it.Status == reviewwatch.IntentPrepared || it.Status == reviewwatch.IntentSentUnknown {
			return true, nil
		}
	}
	return false, nil
}

// ReconcileViaWakePort performs one full bounded Eventum WakePort cycle for swarmID:
//  1. Acquire b.mu and scopeSchedulerLock, verifying active per-scope owner/epoch.
//  2. Retry any saved pre-ack receipt alone (without re-consuming).
//  3. Discover & durably ingest new ReviewEvents from Nectere after submitted_seq.
//  4. Emit/drain coalesced Eventum wake, fence epoch-bound writer, read bounded pages
//     within (since_seq, through_seq], execute reviewwatch up to each page's
//     maxSourceSeq, save consumer result + stable receipt before calling AcknowledgeScoped.
//  5. Also reconcile reopened pending repair intents if any remain open.
func (b *eventumReviewWakeBridge) ReconcileViaWakePort(ctx context.Context, swarmID string) (eventumReviewConsumeOutcome, error) {
	sid := strings.TrimSpace(swarmID)
	if sid != "" && b.beforeLockHook != nil && b.checkOwnerFn != nil {
		if _, err := b.checkOwnerFn(ctx, sid, 0); err != nil {
			return eventumReviewConsumeOutcome{SwarmID: sid}, err
		}
		b.beforeLockHook(sid)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reconcileViaWakePortLocked(ctx, sid, "", 0, false, false)
}

func (b *eventumReviewWakeBridge) reconcileViaWakePortLocked(
	ctx context.Context,
	swarmID, ownerID string,
	epoch uint64,
	ownerVerified, lockHeld bool,
) (eventumReviewConsumeOutcome, error) {
	startTime := b.clock.Now().UTC()
	sid := strings.TrimSpace(swarmID)
	out := eventumReviewConsumeOutcome{SwarmID: sid}
	if sid == "" {
		return out, fmt.Errorf("empty swarm_id")
	}
	lock, err := b.acquireScopeLockIfNeeded(ctx, sid, lockHeld)
	if err != nil {
		return out, err
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}
	if !ownerVerified && b.checkOwnerFn != nil {
		st, err := b.checkOwnerFn(ctx, sid, 0)
		if err != nil {
			return out, err
		}
		ownerID = st.OwnerID
		epoch = st.SchedulerEpoch
		ownerVerified = true
	}
	writerID := b.defaultWriterID
	var checkOwner func(context.Context) error
	if b.checkOwnerFn != nil {
		writerID = reviewScopedEpochWriterID(ownerID, epoch)
		checkOwner = func(cCtx context.Context) error { return b.verifyOwner(cCtx, sid, epoch) }
	}
	consumerPort := wrapFencedReviewPort(b.consumerPort, checkOwner)
	probeHook := wrapFencedProbeHook(b.probeHook, checkOwner)

	scope := b.consumerScope(sid)
	scopeKey, err := scope.Encode()
	if err != nil {
		return out, err
	}
	// Step 0: Fail closed while a persisted blocked gap remains unresolved for this scope.
	if gap, blocked, gErr := b.hostStore.GetBlockedGap(ctx, sid, scopeKey); gErr != nil {
		return out, gErr
	} else if blocked {
		cp := gap
		out.Blocked = true
		out.BlockedGap = &cp
		return out, b.blockedGapError(gap)
	}

	// Step 1: Crash recovery after consumer commit before AcknowledgeScoped retries ack alone.
	if recProg, acked, err := b.retryPendingAckOnlyLocked(ctx, sid, ownerID, epoch, ownerVerified, true); err != nil {
		return out, err
	} else if acked {
		out.AckOnlyRecovered = true
		out.ThroughSeq = recProg.PendingAckThroughSeq
		out.Generation = recProg.PendingAckGeneration
		out.ReceiptRef = recProg.PendingAckReceiptRef
		out.MaxSourceSeq = recProg.PendingAckSourceSeq
		if recProg.PendingAckReportJSON != "" {
			_ = json.Unmarshal([]byte(recProg.PendingAckReportJSON), &out.Report)
		}
	}

	// Step 2: Replayable discovery + exact pending fact resubmission.
	if _, err := b.ingestSwarmLocked(ctx, sid, ownerID, epoch); err != nil {
		if isReviewGapOrBoundaryError(err) {
			b.attachBlockedGapToOutcome(ctx, &out, sid, scopeKey)
		}
		return out, err
	}
	ws, _, err := b.wakePort.LookupScopedWake(ctx, scope)
	if err != nil {
		return out, err
	}
	openRepairs, err := b.hasOpenRepairIntents(ctx, sid)
	if err != nil {
		return out, err
	}
	var wakeGen uint64 = ws.ActiveGeneration
	var wakeThroughHint uint64 = ws.ActiveThroughSeq
	// Only emit a new wake when un-delivered facts exist (HighestFactSeq > DeliveredThroughSeq).
	// If DeliveredThroughSeq == HighestFactSeq > AckedThroughSeq, an already-delivered wake
	// generation is still in bounded consumption or awaiting ack, so reuse its generation
	// and saved page_scan_cursor without minting a new generation.
	if !ws.WakeActive && ws.HighestFactSeq > ws.DeliveredThroughSeq {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return out, err
		}
		recpt, err := b.emitWake(ctx, scope)
		if err != nil {
			return out, err
		}
		if recpt.WakeGeneration > 0 {
			wakeGen = recpt.WakeGeneration
		}
		if recpt.ThroughSeq > 0 {
			wakeThroughHint = recpt.ThroughSeq
		}
		ws, _, err = b.wakePort.LookupScopedWake(ctx, scope)
		if err != nil {
			return out, err
		}
		if ws.ActiveGeneration > 0 {
			wakeGen = ws.ActiveGeneration
		}
		if ws.ActiveThroughSeq > 0 {
			wakeThroughHint = ws.ActiveThroughSeq
		}
	}

	if ws.WakeActive {
		if err := b.triggerCrash(ctx, reviewCrashOnWakeExecutorBeforeDrain, sid); err != nil {
			return out, err
		}
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return out, err
		}
		b.metrics.WakeDrainCalls.Add(1)
		if _, err := b.wakePort.Drain(ctx); err != nil {
			return out, fmt.Errorf("drain Eventum WakePort: %w", err)
		}
		ws, _, err = b.wakePort.LookupScopedWake(ctx, scope)
		if err != nil {
			return out, err
		}
		if ws.ActiveGeneration > 0 {
			wakeGen = ws.ActiveGeneration
		}
	}

	// Fixed boundary (since_seq, through_seq] established by Eventum delivery.
	sinceSeq := ws.AckedThroughSeq
	throughSeq := ws.ActiveThroughSeq
	if throughSeq == 0 {
		throughSeq = wakeThroughHint
	}
	if ws.DeliveredThroughSeq > sinceSeq && (throughSeq == 0 || ws.DeliveredThroughSeq < throughSeq) {
		throughSeq = ws.DeliveredThroughSeq
	}
	if throughSeq <= sinceSeq && ws.DeliveredThroughSeq > sinceSeq {
		throughSeq = ws.DeliveredThroughSeq
	}

	reviewScope := evnectere.ReviewScope{
		SwarmID:         sid,
		CallerPrincipal: b.principal,
	}

	if throughSeq > sinceSeq && wakeGen > 0 {
		// Fence this epoch-bound consumer writer so stale previous owners cannot acknowledge this generation.
		wakeGen, err = b.fenceWakeGenerationLocked(ctx, sid, scope, wakeGen, sinceSeq, throughSeq, writerID, epoch)
		if err != nil {
			return out, err
		}

		pageAfter := sinceSeq
		var maxSourceSeq uint64
		if prog, ok, err := b.hostStore.GetConsumerProgress(ctx, sid); err != nil {
			return out, err
		} else if ok && prog.PageCursorGeneration == wakeGen && prog.PageCursorThroughSeq == throughSeq && prog.PageScanCursor > sinceSeq {
			pageAfter = prog.PageScanCursor
			maxSourceSeq = prog.PageConsumerSourceSeq
		}

		var combined reviewwatch.ReconcileReport
		for {
			if err := b.verifyOwner(ctx, sid, epoch); err != nil {
				return out, err
			}
			b.metrics.WakeReadCalls.Add(1)
			res, err := b.wakePort.ReadChanges(ctx, trigger.ScopedReadRequest{
				Scope:             scope,
				Topic:             trigger.TopicReviewChanged,
				AfterSeq:          pageAfter,
				ThroughSeq:        throughSeq,
				MaxRows:           b.limits.MaxRows,
				MaxScannedRecords: b.limits.MaxScannedRecords,
				MaxBytes:          b.limits.MaxBytes,
			})
			if err != nil {
				if _, isBlocked := trigger.BlockedLocationOf(err); isBlocked {
					b.metrics.BlockedRecords.Add(1)
					out.Blocked = true
				}
				return out, err
			}
			out.PagesRead++
			out.RecordsRead += len(res.Records)
			out.ScannedRecords += res.ScannedRecords
			out.BytesRead += res.BytesRead
			b.metrics.WakeRecordsRead.Add(int64(len(res.Records)))
			b.metrics.WakeScannedRecords.Add(int64(res.ScannedRecords))
			b.metrics.WakeBytesRead.Add(int64(res.BytesRead))

			for _, rec := range res.Records {
				if rec.Fact.SourceSeq != nil && *rec.Fact.SourceSeq > 0 {
					sseq := uint64(*rec.Fact.SourceSeq)
					if sseq > maxSourceSeq {
						maxSourceSeq = sseq
					}
				}
			}

			expectedSeqs := collectSortedUniqueSourceSeqs(res.Records)
			if maxSourceSeq > 0 || openRepairs {
				rep, err := b.runBoundedConsumerReconcileLocked(
					ctx, &out, sid, scopeKey, reviewScope, consumerPort, probeHook, maxSourceSeq, expectedSeqs, ownerID, epoch,
				)
				if err != nil {
					return out, err
				}
				combined = mergeReconcileReports(combined, rep)
				openRepairs = false
			}

			nextScan := res.ScanCursor
			if nextScan == 0 || nextScan <= pageAfter {
				nextScan = throughSeq
			}
			if err := b.hostStore.SavePageCheckpoint(ctx, sid, scopeKey, wakeGen, throughSeq, nextScan, maxSourceSeq, ownerID, epoch); err != nil {
				return out, err
			}
			if err := b.triggerCrash(ctx, reviewCrashAfterPage, fmt.Sprintf("%s:scan=%d", sid, nextScan)); err != nil {
				return out, err
			}
			if !res.HasMore || nextScan >= throughSeq {
				break
			}
			pageAfter = nextScan
		}

		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return out, err
		}
		// Save consumer result + stable receipt in review_host.db BEFORE WakePort.AcknowledgeScoped.
		reportJSONBytes, err := json.Marshal(combined)
		if err != nil {
			return out, err
		}
		tag := shortHexDigest(fmt.Sprintf("%s|%d|%d|%d|%x", sid, wakeGen, throughSeq, maxSourceSeq, sha256.Sum256(reportJSONBytes)), 16)
		receiptRef := trigger.FormatScopedAckReceipt(ws.ScopeKey, wakeGen, throughSeq, tag)
		if err := b.hostStore.SavePendingScopedAck(
			ctx, sid, scopeKey, wakeGen, throughSeq, maxSourceSeq, receiptRef, writerID, string(reportJSONBytes), ownerID, epoch,
		); err != nil {
			return out, err
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterConsumerCommitNoAck, receiptRef); err != nil {
			return out, err
		}
		ackRes, ackGen, err := b.ackScopedWithRefreshLocked(
			ctx, sid, scopeKey, scope,
			wakeGen, throughSeq, maxSourceSeq,
			receiptRef, writerID, string(reportJSONBytes), ownerID, epoch,
			"AcknowledgeScoped",
		)
		if err != nil {
			return out, err
		}
		wakeGen = ackGen
		if ackRes.Duplicate {
			b.metrics.AckDuplicates.Add(1)
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterAckBeforeHostClear, receiptRef); err != nil {
			return out, err
		}
		if err := b.hostStore.ClearPendingScopedAck(
			ctx, sid, wakeGen, throughSeq, maxSourceSeq, receiptRef, writerID, string(reportJSONBytes),
		); err != nil {
			return out, err
		}
		out.ThroughSeq = throughSeq
		out.Generation = wakeGen
		out.ReceiptRef = receiptRef
		out.MaxSourceSeq = maxSourceSeq
		out.Report = combined
	} else if openRepairs {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return out, err
		}
		// Reopen with pending repair intent even when no new change facts arrived:
		// reconcile against a bounded port so LookupRepair settles obligations without
		// consuming uningested events past the durable boundary.
		rep, err := b.runBoundedConsumerReconcileLocked(
			ctx, &out, sid, scopeKey, reviewScope, consumerPort, probeHook, 0, nil, ownerID, epoch,
		)
		if err != nil {
			return out, err
		}
		out.Report = rep
	}

	out.DrainTime = b.clock.Now().UTC().Sub(startTime)
	if out.DrainTime < 0 {
		out.DrainTime = 0
	}
	return out, nil
}
