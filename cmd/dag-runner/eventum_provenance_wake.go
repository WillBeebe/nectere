package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
)

const (
	defaultEventumProvenanceFactSource   = "nectere-provenance"
	defaultEventumProvenanceWakeTargetID = "nectere-provenance-consumer"
)

type eventumProvenanceMode string

const (
	// eventumProvenanceModeLegacy preserves the existing 30-second provenance sweep untouched.
	eventumProvenanceModeLegacy           eventumProvenanceMode = ""
	eventumProvenanceModeShadow           eventumProvenanceMode = "shadow"
	eventumProvenanceModeEventumScheduler eventumProvenanceMode = "eventum_scheduler"
)

type eventumProvenanceWakeOptions struct {
	WakePort      trigger.WakePort
	IngressPort   trigger.WakePort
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
	EnableShadow  bool
	AutoHandoff   bool
}

type eventumProvenanceMetrics struct {
	IdleScans                 atomic.Int64
	ObserveCalls              atomic.Int64
	BoundedRecoveryChecks     atomic.Int64
	FactsSubmitted            atomic.Int64
	FactDuplicates            atomic.Int64
	FactResubmissions         atomic.Int64
	WakesEmitted              atomic.Int64
	WakesCoalesced            atomic.Int64
	WakeDrainCalls            atomic.Int64
	WakeReadCalls             atomic.Int64
	WakeRecordsRead           atomic.Int64
	WakeScannedRecords        atomic.Int64
	WakeBytesRead             atomic.Int64
	JournalReadsDuringAckOnly atomic.Int64
	ConsumerRuns              atomic.Int64
	ConsumerRunsDuringAckOnly atomic.Int64
	AckCalls                  atomic.Int64
	AckRetries                atomic.Int64
	AckDuplicates             atomic.Int64
	BlockedRecords            atomic.Int64
	LegacySuppressed          atomic.Int64
	FencedRejections          atomic.Int64
	HandoffsCompleted         atomic.Int64
	RollbacksCompleted        atomic.Int64
	ShadowComparisons         atomic.Int64
	ShadowDisagreements       atomic.Int64
	ShadowActuatorAttempts    atomic.Int64
}

type eventumProvenanceMetricsSnapshot struct {
	IdleScans                 int64 `json:"idle_scans"`
	ObserveCalls              int64 `json:"observe_calls"`
	BoundedRecoveryChecks     int64 `json:"bounded_recovery_checks"`
	FactsSubmitted            int64 `json:"facts_submitted"`
	FactDuplicates            int64 `json:"fact_duplicates"`
	FactResubmissions         int64 `json:"fact_resubmissions"`
	WakesEmitted              int64 `json:"wakes_emitted"`
	WakesCoalesced            int64 `json:"wakes_coalesced"`
	WakeDrainCalls            int64 `json:"wake_drain_calls"`
	WakeReadCalls             int64 `json:"wake_read_calls"`
	WakeRecordsRead           int64 `json:"wake_records_read"`
	WakeScannedRecords        int64 `json:"wake_scanned_records"`
	WakeBytesRead             int64 `json:"wake_bytes_read"`
	JournalReadsDuringAckOnly int64 `json:"journal_reads_during_ack_only"`
	ConsumerRuns              int64 `json:"consumer_runs"`
	ConsumerRunsDuringAckOnly int64 `json:"consumer_runs_during_ack_only"`
	AckCalls                  int64 `json:"ack_calls"`
	AckRetries                int64 `json:"ack_retries"`
	AckDuplicates             int64 `json:"ack_duplicates"`
	BlockedRecords            int64 `json:"blocked_records"`
	LegacySuppressed          int64 `json:"legacy_suppressed"`
	FencedRejections          int64 `json:"fenced_rejections"`
	HandoffsCompleted         int64 `json:"handoffs_completed"`
	RollbacksCompleted        int64 `json:"rollbacks_completed"`
	ShadowComparisons         int64 `json:"shadow_comparisons"`
	ShadowDisagreements       int64 `json:"shadow_disagreements"`
	ShadowActuatorAttempts    int64 `json:"shadow_actuator_attempts"`
}

func (m *eventumProvenanceMetrics) Snapshot() eventumProvenanceMetricsSnapshot {
	if m == nil {
		return eventumProvenanceMetricsSnapshot{}
	}
	return eventumProvenanceMetricsSnapshot{
		IdleScans:                 m.IdleScans.Load(),
		ObserveCalls:              m.ObserveCalls.Load(),
		BoundedRecoveryChecks:     m.BoundedRecoveryChecks.Load(),
		FactsSubmitted:            m.FactsSubmitted.Load(),
		FactDuplicates:            m.FactDuplicates.Load(),
		FactResubmissions:         m.FactResubmissions.Load(),
		WakesEmitted:              m.WakesEmitted.Load(),
		WakesCoalesced:            m.WakesCoalesced.Load(),
		WakeDrainCalls:            m.WakeDrainCalls.Load(),
		WakeReadCalls:             m.WakeReadCalls.Load(),
		WakeRecordsRead:           m.WakeRecordsRead.Load(),
		WakeScannedRecords:        m.WakeScannedRecords.Load(),
		WakeBytesRead:             m.WakeBytesRead.Load(),
		JournalReadsDuringAckOnly: m.JournalReadsDuringAckOnly.Load(),
		ConsumerRuns:              m.ConsumerRuns.Load(),
		ConsumerRunsDuringAckOnly: m.ConsumerRunsDuringAckOnly.Load(),
		AckCalls:                  m.AckCalls.Load(),
		AckRetries:                m.AckRetries.Load(),
		AckDuplicates:             m.AckDuplicates.Load(),
		BlockedRecords:            m.BlockedRecords.Load(),
		LegacySuppressed:          m.LegacySuppressed.Load(),
		FencedRejections:          m.FencedRejections.Load(),
		HandoffsCompleted:         m.HandoffsCompleted.Load(),
		RollbacksCompleted:        m.RollbacksCompleted.Load(),
		ShadowComparisons:         m.ShadowComparisons.Load(),
		ShadowDisagreements:       m.ShadowDisagreements.Load(),
		ShadowActuatorAttempts:    m.ShadowActuatorAttempts.Load(),
	}
}

var errProvenanceSchedulerFenced = errors.New("eventum provenance scheduler fenced or inactive")

func buildProvenanceChangeFact(
	namespace, tenant, application, source, swarmID string,
	sourceSeq uint64,
	stateDigest, graphDigest contract.Digest,
	kind string,
	clk contract.Clock,
) (trigger.ChangeFact, contract.Digest, error) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return trigger.ChangeFact{}, "", fmt.Errorf("provenance change fact missing swarm_id")
	}
	if err := contract.ValidateDigest(stateDigest); err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("invalid provenance state digest: %w", err)
	}
	if strings.TrimSpace(kind) == "" {
		kind = "state"
	}
	occurredAt := time.Unix(0, 0).UTC()
	if clk != nil {
		occurredAt = clk.Now().UTC()
	}
	headDigest := graphDigest
	if headDigest == "" {
		headDigest = stateDigest
	}
	hash12 := shortHexDigest(sid+"|"+string(stateDigest)+"|"+string(headDigest), 12)
	eventID := fmt.Sprintf("prov.%020d.%s", sourceSeq, hash12)
	recordRef := fmt.Sprintf("provenance.seq.%020d.%s.%s", sourceSeq, sanitizeEventumToken(kind, 24), hash12)
	seq := int64(sourceSeq)
	scope := trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(tenant, 48),
		Application: sanitizeEventumToken(application, 48),
		Subject:     sanitizeEventumToken(sid, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    trigger.ConsumerProvenance,
	}
	fact := trigger.ChangeFact{
		Topic:         trigger.TopicProvenanceChanged,
		Namespace:     namespace,
		Source:        source,
		ID:            eventID,
		OccurredAt:    occurredAt,
		Scope:         scope,
		RecordRef:     recordRef,
		PayloadDigest: stateDigest,
		SourceSeq:     &seq,
		SwarmID:       sanitizeEventumToken(sid, 80),
		GraphID:       sanitizeEventumToken(sanitizeProvenanceGraphID(sid), 80),
		HeadDigest:    headDigest,
		ReasonCode:    sanitizeEventumToken("provenance_"+kind, 64),
	}
	if _, err := fact.Event(); err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("validate provenance ChangeFact: %w", err)
	}
	rawJSON, err := json.Marshal(fact)
	if err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("marshal provenance ChangeFact: %w", err)
	}
	factDigest, err := contract.CanonicalJSONDigest(rawJSON)
	if err != nil {
		return trigger.ChangeFact{}, "", fmt.Errorf("canonical provenance ChangeFact digest: %w", err)
	}
	return fact, factDigest, nil
}

type provenanceScopeLease struct {
	ownerID string
	epoch   uint64
}

type provenanceConsumeResult struct {
	Report           provenanceReconcileReport
	PostDigest       string
	NextExpiryAt     string
	UpdateNextExpiry bool
}

type provenanceStateDigestFunc func(swarmID string) (stateDigest, graphDigest contract.Digest, hasState, found bool, err error)
type provenanceExpiryProbeFunc func(swarmID string, expectedStateDigest contract.Digest, now time.Time) (matched, hasDue bool, nextExpiryAt string, err error)
type provenanceConsumeFunc func(ctx context.Context, swarmID string, expectedEpoch uint64) (provenanceConsumeResult, error)
type provenanceOwnershipCheckFunc func(ctx context.Context, swarmID string, expectedEpoch uint64) (provenanceSchedulerState, error)

func scopedEpochWriterID(ownerID string, epoch uint64) string {
	base := strings.TrimSpace(ownerID)
	if base == "" {
		base = "nectere-provenance-scheduler"
	}
	suffix := fmt.Sprintf("@e%d", epoch)
	maxBase := 120 - len(suffix)
	if maxBase < 16 {
		maxBase = 16
	}
	return sanitizeEventumToken(base, maxBase) + suffix
}

func fencedEpochWriterID(ownerID string, epoch uint64) string {
	wid := scopedEpochWriterID(ownerID, epoch)
	f := "fenced:" + wid
	if len(f) <= 128 {
		return f
	}
	return "fenced:" + shortHexDigest(wid, 24)
}

type eventumProvenanceConsumeOutcome struct {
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
	Report           provenanceReconcileReport
	Blocked          bool
	DrainTime        time.Duration
}

// eventumProvenanceWakeBridge connects replayable canonical provenance state
// snapshots, provenance_host.db (independent cursor/receipt/fencing store),
// Eventum's WakePort (topic provenance.changed, consumer provenance), and the
// three-stage Observe -> Verify -> Apply domain callback.
type eventumProvenanceWakeBridge struct {
	mu                sync.Mutex // lock order: b.mu < reconciler.reconcileMu < hostStore.mu
	namespace         string
	tenant            string
	application       string
	factSource        string
	defaultWriterID   string
	explicitWriterID  bool
	leasesMu          sync.RWMutex
	leases            map[string]provenanceScopeLease
	clock             contract.Clock
	limits            eventumReviewPageLimits
	digestFn          provenanceStateDigestFunc
	expiryFn          provenanceExpiryProbeFunc
	consumeFn         provenanceConsumeFunc
	checkOwnerFn      provenanceOwnershipCheckFunc
	withOwnerLockFn   func(ctx context.Context, swarmID string, expectedEpoch uint64, fn func() error) error
	onScheduleChanged func()
	wakePort          trigger.WakePort
	ingressPort       trigger.WakePort
	ownsWakePort      bool
	hostStore         *eventumProvenanceHostStore
	ownsHostStore     bool
	crashHook         func(ctx context.Context, point eventumReviewCrashPoint, detail string) error
	metrics           *eventumProvenanceMetrics
	isShadow          bool
}

func openEventumProvenanceWakeBridge(
	ctx context.Context,
	cfg eventumProvenanceConfig,
	digestFn provenanceStateDigestFunc,
	expiryFn provenanceExpiryProbeFunc,
	consumeFn provenanceConsumeFunc,
	checkOwnerFn provenanceOwnershipCheckFunc,
	onScheduleChanged func(),
	metrics *eventumProvenanceMetrics,
	isShadow bool,
) (*eventumProvenanceWakeBridge, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts := eventumProvenanceWakeOptions{}
	if cfg.Wake != nil {
		opts = *cfg.Wake
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	if metrics == nil {
		metrics = &eventumProvenanceMetrics{}
	}
	ns := strings.TrimSpace(opts.Namespace)
	if ns == "" {
		ns = strings.TrimSpace(cfg.Namespace)
	}
	if ns == "" {
		ns = defaultProvenanceNamespace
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
		factSrc = defaultEventumProvenanceFactSource
	}
	writerID := strings.TrimSpace(opts.WriterID)
	explicitWriterID := writerID != ""
	if writerID == "" {
		role := "scheduler"
		if isShadow {
			role = "shadow"
		}
		writerID = fmt.Sprintf("nectere-provenance-%s", role)
	}

	hostDBPath, err := resolveProvenanceWakeHostDBPath(cfg, isShadow)
	if err != nil {
		return nil, err
	}
	hostStore, err := openEventumProvenanceHostStore(hostDBPath, clk)
	if err != nil {
		return nil, fmt.Errorf("open provenance host store: %w", err)
	}

	wakePort := opts.WakePort
	ownsWakePort := false
	if wakePort == nil {
		wakeDBPath, _, err := resolveProvenanceWakePortDBPath(cfg, isShadow)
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
			return nil, fmt.Errorf("mkdir provenance wake db dir: %w", err)
		}
		allowed := append(trigger.DefaultChangeSources(), factSrc)
		lh, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
			DBPath:             wakeDBPath,
			Namespace:          ns,
			Principal:          defaultEventumReviewPrincipal,
			OwnerID:            writerID,
			Clock:              clk,
			Executor:           newEventumReviewWakeExecutor(clk, nil),
			TargetID:           defaultEventumProvenanceWakeTargetID,
			WorkflowID:         trigger.DefaultChangeWorkflowID,
			AllowedSources:     allowed,
			AllowedRefPrefixes: []string{"provenance.", "vestigium."},
		})
		if err != nil {
			_ = hostStore.Close()
			return nil, fmt.Errorf("open Eventum provenance WakePort (%s): %w", wakeDBPath, err)
		}
		wakePort = lh
		ownsWakePort = true
	}

	ingressPort := opts.IngressPort
	if ingressPort == nil {
		ingressPort = wakePort
	}

	return &eventumProvenanceWakeBridge{
		namespace:         ns,
		tenant:            tenant,
		application:       app,
		factSource:        factSrc,
		defaultWriterID:   writerID,
		explicitWriterID:  explicitWriterID,
		leases:            make(map[string]provenanceScopeLease),
		clock:             clk,
		limits:            normalizeWakePageLimits(opts.PageLimits),
		digestFn:          digestFn,
		expiryFn:          expiryFn,
		consumeFn:         consumeFn,
		checkOwnerFn:      checkOwnerFn,
		onScheduleChanged: onScheduleChanged,
		wakePort:          wakePort,
		ingressPort:       ingressPort,
		ownsWakePort:      ownsWakePort,
		hostStore:         hostStore,
		ownsHostStore:     true,
		crashHook:         opts.CrashHook,
		metrics:           metrics,
		isShadow:          isShadow,
	}, nil
}

// admitScope checks whether this live bridge instance is permitted to represent
// the durable (ownerID, epoch) for swarmID. The SQLite registry remains the sole
// authority; b.leases only prevents a live instance from impersonating another
// owner or silently surviving an epoch bump after retirement.
func (b *eventumProvenanceWakeBridge) admitScope(swarmID, ownerID string, epoch uint64) bool {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	if lease, ok := b.leases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	if ownerID != b.defaultWriterID {
		return false
	}
	b.leases[swarmID] = provenanceScopeLease{ownerID: ownerID, epoch: epoch}
	return true
}

func (b *eventumProvenanceWakeBridge) ownsScopeReadOnly(swarmID, ownerID string, epoch uint64) bool {
	b.leasesMu.RLock()
	defer b.leasesMu.RUnlock()
	if lease, ok := b.leases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	return ownerID == b.defaultWriterID
}

func (b *eventumProvenanceWakeBridge) bindScopeAfterHandoff(swarmID, ownerID string, epoch uint64) {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	if b.explicitWriterID && ownerID != b.defaultWriterID {
		// This instance explicitly represents defaultWriterID; transferring swarmID
		// to a distinct owner leaves this instance retired for swarmID.
		return
	}
	b.leases[swarmID] = provenanceScopeLease{ownerID: ownerID, epoch: epoch}
}

func (b *eventumProvenanceWakeBridge) runUnderOwnerLock(ctx context.Context, swarmID string, epoch uint64, fn func() error) error {
	if b.withOwnerLockFn != nil && epoch > 0 {
		return b.withOwnerLockFn(ctx, swarmID, epoch, fn)
	}
	if b.checkOwnerFn != nil && epoch > 0 {
		if _, err := b.checkOwnerFn(ctx, swarmID, epoch); err != nil {
			return err
		}
	}
	return fn()
}

func (b *eventumProvenanceWakeBridge) notifyScheduleChanged() {
	if b != nil && b.onScheduleChanged != nil {
		b.onScheduleChanged()
	}
}

func (b *eventumProvenanceWakeBridge) Close() error {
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

func (b *eventumProvenanceWakeBridge) triggerCrash(ctx context.Context, point eventumReviewCrashPoint, detail string) error {
	if b.crashHook == nil {
		return nil
	}
	return b.crashHook(ctx, point, detail)
}

func (b *eventumProvenanceWakeBridge) consumerScope(swarmID string) trigger.ConsumerScope {
	return trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(b.tenant, 48),
		Application: sanitizeEventumToken(b.application, 48),
		Subject:     sanitizeEventumToken(swarmID, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    trigger.ConsumerProvenance,
	}
}

func (b *eventumProvenanceWakeBridge) emitWake(ctx context.Context, scope trigger.ConsumerScope) (trigger.ScopedWakeReceipt, error) {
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

func (b *eventumProvenanceWakeBridge) flushPendingIngressLocked(ctx context.Context, swarmID string, scope trigger.ConsumerScope, ownerID string, epoch uint64) error {
	st, ok, err := b.hostStore.GetIngress(ctx, swarmID)
	if err != nil || !ok {
		return err
	}
	if st.PendingEventID != "" {
		var fact trigger.ChangeFact
		if err := json.Unmarshal([]byte(st.PendingFactJSON), &fact); err != nil {
			return fmt.Errorf("corrupt pending provenance ChangeFact for %s/%s: %w", swarmID, st.PendingEventID, err)
		}
		gotDigest, err := contract.CanonicalJSONDigest([]byte(st.PendingFactJSON))
		if err != nil {
			return fmt.Errorf("hash pending provenance ChangeFact for %s/%s: %w", swarmID, st.PendingEventID, err)
		}
		if st.PendingFactDigest != "" && string(gotDigest) != st.PendingFactDigest {
			return fmt.Errorf("pending provenance ChangeFact digest mismatch for %s/%s: got=%s want=%s",
				swarmID, st.PendingEventID, gotDigest, st.PendingFactDigest)
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterIngressIntent, fact.ID); err != nil {
			return err
		}
		recpt, err := b.ingressPort.RecordChange(ctx, fact, trigger.WithDeferWake(true))
		if err != nil {
			return fmt.Errorf("resubmit pending provenance fact %s: %w", fact.ID, err)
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
		if err := b.hostStore.MarkIngressSubmitted(ctx, swarmID, fact.ID, st.PendingSourceSeq, st.PendingHeadDigest, st.PendingConsumedExpiryAt, true, ownerID, epoch); err != nil {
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
		if _, err := b.emitWake(ctx, scope); err != nil {
			return err
		}
		if err := b.hostStore.ClearWakeNeeded(ctx, swarmID, ownerID, epoch); err != nil {
			return err
		}
	}
	return nil
}

func (b *eventumProvenanceWakeBridge) ingestSwarmLocked(ctx context.Context, swarmID, ownerID string, epoch uint64) (int, error) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return 0, fmt.Errorf("empty swarm_id")
	}
	scope := b.consumerScope(sid)
	scopeKey, err := scope.Encode()
	if err != nil {
		return 0, fmt.Errorf("encode provenance consumer scope: %w", err)
	}
	if err := b.flushPendingIngressLocked(ctx, sid, scope, ownerID, epoch); err != nil {
		return 0, err
	}
	if b.digestFn == nil {
		return 0, nil
	}
	stateDigest, graphDigest, hasState, found, err := b.digestFn(sid)
	if err != nil {
		return 0, err
	}
	if !found || !hasState {
		return 0, nil
	}
	ing, hasIng, err := b.hostStore.GetIngress(ctx, sid)
	if err != nil {
		return 0, err
	}
	now := b.clock.Now().UTC()
	digestChanged := !hasIng || ing.LastObservedHeadDigest != string(stateDigest)
	initialNeeded := hasIng && ing.InitialReconcileNeeded
	expiryDue := false
	consumedExpiryAt := ""
	if hasIng && ing.NextExpiryAt != "" {
		if expTime, parseErr := time.Parse(time.RFC3339Nano, ing.NextExpiryAt); parseErr == nil {
			if !now.Before(expTime.UTC()) {
				expiryDue = true
				consumedExpiryAt = ing.NextExpiryAt
			}
		} else {
			expiryDue = true
			consumedExpiryAt = ing.NextExpiryAt
		}
	}
	if !digestChanged && !initialNeeded && !expiryDue {
		if hasIng && !ing.NextExpiryKnown && b.expiryFn != nil {
			ws, _, wErr := b.wakePort.LookupScopedWake(ctx, scope)
			if wErr != nil {
				return 0, wErr
			}
			if !ws.WakeActive && !ws.Dirty && ws.PendingFacts == 0 && ws.HighestFactSeq <= ws.AckedThroughSeq {
				matched, hasDue, nextExp, pErr := b.expiryFn(sid, stateDigest, now)
				if pErr != nil {
					return 0, pErr
				}
				if matched {
					if hasDue {
						expiryDue = true
					} else {
						if err := b.hostStore.SetIngressNextExpiry(ctx, sid, string(stateDigest), nextExp, ownerID, epoch); err != nil {
							return 0, err
						}
						b.notifyScheduleChanged()
					}
				}
			}
		}
		if !expiryDue {
			return 0, nil
		}
	}

	nextSeq := max(ing.DiscoveredSeq, ing.SubmittedSeq) + 1
	kind := "drift"
	switch {
	case initialNeeded:
		kind = "handoff_sync"
	case !hasIng || ing.LastObservedHeadDigest == "":
		kind = "init"
	case !digestChanged && expiryDue:
		kind = "expiry"
	}
	fact, factDigest, err := buildProvenanceChangeFact(
		b.namespace, b.tenant, b.application, b.factSource, sid, nextSeq, stateDigest, graphDigest, kind, b.clock,
	)
	if err != nil {
		return 0, err
	}
	rawFact, err := json.Marshal(fact)
	if err != nil {
		return 0, err
	}
	if err := b.hostStore.RecordIngressIntent(
		ctx, sid, scopeKey, fact.ID, nextSeq, string(stateDigest), string(fact.PayloadDigest), string(factDigest), string(rawFact), consumedExpiryAt, ownerID, epoch,
	); err != nil {
		return 0, err
	}
	if err := b.triggerCrash(ctx, reviewCrashAfterIngressIntent, fact.ID); err != nil {
		return 0, err
	}
	recpt, err := b.ingressPort.RecordChange(ctx, fact, trigger.WithDeferWake(true))
	if err != nil {
		return 0, err
	}
	if recpt.Duplicate {
		b.metrics.FactDuplicates.Add(1)
	} else {
		b.metrics.FactsSubmitted.Add(1)
	}
	if err := b.triggerCrash(ctx, reviewCrashAfterRecordChange, fact.ID); err != nil {
		return 1, err
	}
	if err := b.hostStore.MarkIngressSubmitted(ctx, sid, fact.ID, nextSeq, string(stateDigest), consumedExpiryAt, false, ownerID, epoch); err != nil {
		return 1, err
	}
	if err := b.triggerCrash(ctx, reviewCrashAfterSubmitBeforeWake, sid); err != nil {
		return 1, err
	}
	if _, err := b.emitWake(ctx, scope); err != nil {
		return 1, err
	}
	if err := b.hostStore.ClearWakeNeeded(ctx, sid, ownerID, epoch); err != nil {
		return 1, err
	}
	return 1, nil
}

// RecoverPendingAcks retries ONLY WakePort.AcknowledgeScoped for every scope
// owned by this instance that durably committed its consumer report and receipt
// prior to acking.
func (b *eventumProvenanceWakeBridge) RecoverPendingAcks(ctx context.Context) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	swarms, err := b.hostStore.ListAllPendingAckSwarms(ctx)
	if err != nil {
		return 0, err
	}
	recovered := 0
	var firstFenced error
	for _, sid := range swarms {
		_, ok, err := b.retryPendingAckOnlyLocked(ctx, sid, "", 0, false)
		if err != nil {
			if errors.Is(err, errProvenanceSchedulerFenced) {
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

func (b *eventumProvenanceWakeBridge) RecoverPendingAckForSwarm(ctx context.Context, swarmID string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok, err := b.retryPendingAckOnlyLocked(ctx, strings.TrimSpace(swarmID), "", 0, false)
	return ok, err
}

func (b *eventumProvenanceWakeBridge) retryPendingAckOnlyLocked(
	ctx context.Context,
	swarmID, ownerID string,
	epoch uint64,
	ownerVerified bool,
) (eventumReviewConsumerState, bool, error) {
	if !ownerVerified && b.checkOwnerFn != nil {
		st, err := b.checkOwnerFn(ctx, swarmID, 0)
		if err != nil {
			return eventumReviewConsumerState{}, false, err
		}
		ownerID = st.OwnerID
		epoch = st.SchedulerEpoch
		ownerVerified = true
	}
	prog, ok, err := b.hostStore.GetConsumerProgress(ctx, swarmID)
	if err != nil || !ok || prog.PendingAckThroughSeq == 0 || prog.PendingAckReceiptRef == "" {
		return eventumReviewConsumerState{}, false, err
	}
	expectedWriterID := b.defaultWriterID
	if b.checkOwnerFn != nil {
		expectedWriterID = scopedEpochWriterID(ownerID, epoch)
	}
	if prog.PendingAckWriterID != "" && prog.PendingAckWriterID != expectedWriterID {
		if dErr := b.hostStore.DiscardStalePendingScopedAck(ctx, swarmID, prog.PendingAckWriterID, ownerID, epoch); dErr != nil {
			return prog, false, dErr
		}
		return prog, false, nil
	}
	scope := b.consumerScope(swarmID)
	// Ack-only recovery MUST NOT re-read WakePort journal pages or re-run Observe/Verify/Apply.
	var ackRes trigger.ScopedAckOutcome
	if err := b.runUnderOwnerLock(ctx, swarmID, epoch, func() error {
		b.metrics.AckRetries.Add(1)
		b.metrics.AckCalls.Add(1)
		var aErr error
		ackRes, aErr = b.wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
			Scope:      scope,
			Generation: prog.PendingAckGeneration,
			ThroughSeq: prog.PendingAckThroughSeq,
			ReceiptRef: prog.PendingAckReceiptRef,
			WriterID:   expectedWriterID,
		})
		if aErr != nil {
			return fmt.Errorf("provenance ack-only retry for %s (gen=%d through=%d): %w",
				swarmID, prog.PendingAckGeneration, prog.PendingAckThroughSeq, aErr)
		}
		return nil
	}); err != nil {
		return prog, false, err
	}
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

// ReconcileViaWakePort performs one bounded Eventum WakePort pass for swarmID:
//  1. Retry any saved pre-ack receipt alone (0 ReadChanges, 0 Observe).
//  2. Replayable canonical digest discovery + exact pending fact resubmission.
//  3. Emit/drain coalesced wake, fence writer, read bounded pages across
//     (sinceSeq, throughSeq], execute the domain Observe -> Verify -> Apply
//     pass once after reading all pages through throughSeq, persist the
//     report + receipt (+ optional post-apply digest) in provenance_host.db
//     before calling AcknowledgeScoped, then clear pending ack.
func (b *eventumProvenanceWakeBridge) ReconcileViaWakePort(ctx context.Context, swarmID string) (eventumProvenanceConsumeOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reconcileViaWakePortLocked(ctx, swarmID, "", 0, false)
}

func (b *eventumProvenanceWakeBridge) BoundedRecoveryCheck(ctx context.Context, swarmID string) (eventumProvenanceConsumeOutcome, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumProvenanceConsumeOutcome{}, false, nil
	}
	var (
		ownerID       string
		epoch         uint64
		ownerVerified bool
	)
	if b.checkOwnerFn != nil {
		st, err := b.checkOwnerFn(ctx, sid, 0)
		if err != nil {
			return eventumProvenanceConsumeOutcome{}, false, err
		}
		ownerID = st.OwnerID
		epoch = st.SchedulerEpoch
		ownerVerified = true
	}
	if _, _, err := b.retryPendingAckOnlyLocked(ctx, sid, ownerID, epoch, ownerVerified); err != nil {
		return eventumProvenanceConsumeOutcome{}, false, err
	}
	if _, err := b.ingestSwarmLocked(ctx, sid, ownerID, epoch); err != nil {
		return eventumProvenanceConsumeOutcome{}, false, err
	}
	scope := b.consumerScope(sid)
	ws, found, err := b.wakePort.LookupScopedWake(ctx, scope)
	if err != nil {
		return eventumProvenanceConsumeOutcome{}, false, err
	}
	if !found || (ws.PendingFacts == 0 && !ws.WakeActive && !ws.Dirty && ws.HighestFactSeq <= ws.AckedThroughSeq) {
		return eventumProvenanceConsumeOutcome{SwarmID: sid}, false, nil
	}
	out, err := b.reconcileViaWakePortLocked(ctx, sid, ownerID, epoch, ownerVerified)
	return out, true, err
}

func (b *eventumProvenanceWakeBridge) reconcileViaWakePortLocked(
	ctx context.Context,
	swarmID, ownerID string,
	epoch uint64,
	ownerVerified bool,
) (eventumProvenanceConsumeOutcome, error) {
	startTime := b.clock.Now().UTC()
	sid := strings.TrimSpace(swarmID)
	out := eventumProvenanceConsumeOutcome{SwarmID: sid}
	if sid == "" {
		return out, fmt.Errorf("empty swarm_id")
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
	if b.checkOwnerFn != nil {
		writerID = scopedEpochWriterID(ownerID, epoch)
	}

	if recProg, acked, err := b.retryPendingAckOnlyLocked(ctx, sid, ownerID, epoch, ownerVerified); err != nil {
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

	if _, err := b.ingestSwarmLocked(ctx, sid, ownerID, epoch); err != nil {
		return out, err
	}

	scope := b.consumerScope(sid)
	scopeKey, err := scope.Encode()
	if err != nil {
		return out, err
	}
	ws, _, err := b.wakePort.LookupScopedWake(ctx, scope)
	if err != nil {
		return out, err
	}
	wakeGen := ws.ActiveGeneration
	wakeThroughHint := ws.ActiveThroughSeq
	if !ws.WakeActive && ws.HighestFactSeq > ws.DeliveredThroughSeq {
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
		b.metrics.WakeDrainCalls.Add(1)
		if _, err := b.wakePort.Drain(ctx); err != nil {
			return out, fmt.Errorf("drain Eventum provenance WakePort: %w", err)
		}
		ws, _, err = b.wakePort.LookupScopedWake(ctx, scope)
		if err != nil {
			return out, err
		}
		if ws.ActiveGeneration > 0 {
			wakeGen = ws.ActiveGeneration
		}
	}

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

	if throughSeq > sinceSeq && wakeGen > 0 {
		if err := b.runUnderOwnerLock(ctx, sid, epoch, func() error {
			if _, fErr := b.wakePort.FenceScopedWriter(ctx, scope, wakeGen, writerID); fErr != nil {
				return fmt.Errorf("fence provenance scoped writer %q gen=%d: %w", writerID, wakeGen, fErr)
			}
			return nil
		}); err != nil {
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

		for pageAfter < throughSeq {
			b.metrics.WakeReadCalls.Add(1)
			res, err := b.wakePort.ReadChanges(ctx, trigger.ScopedReadRequest{
				Scope:             scope,
				Topic:             trigger.TopicProvenanceChanged,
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

		// Execute the domain Observe -> Verify -> Apply pass once per boundary after
		// all bounded pages through throughSeq are validated and checkpointed.
		if b.checkOwnerFn != nil {
			if _, err := b.checkOwnerFn(ctx, sid, epoch); err != nil {
				return out, err
			}
		}
		var cRes provenanceConsumeResult
		if b.consumeFn != nil {
			b.metrics.ConsumerRuns.Add(1)
			var cErr error
			cRes, cErr = b.consumeFn(ctx, sid, epoch)
			if cErr != nil {
				out.Report = cRes.Report
				return out, cErr
			}
		}
		rep := cRes.Report

		if b.checkOwnerFn != nil {
			if _, err := b.checkOwnerFn(ctx, sid, epoch); err != nil {
				return out, err
			}
		}
		reportJSONBytes, err := json.Marshal(rep)
		if err != nil {
			return out, err
		}
		corrKey := ws.ScopeKey
		if corrKey == "" {
			if ck, ckErr := scope.CorrelationKey(); ckErr == nil {
				corrKey = ck
			}
		}
		tag := shortHexDigest(fmt.Sprintf("%s|%d|%d|%d|%x", sid, wakeGen, throughSeq, maxSourceSeq, sha256.Sum256(reportJSONBytes)), 16)
		receiptRef := trigger.FormatScopedAckReceipt(corrKey, wakeGen, throughSeq, tag)
		if err := b.hostStore.SavePendingScopedAck(
			ctx, sid, scopeKey, wakeGen, throughSeq, maxSourceSeq, receiptRef, writerID, string(reportJSONBytes),
			cRes.PostDigest, cRes.NextExpiryAt, cRes.UpdateNextExpiry, ownerID, epoch,
		); err != nil {
			return out, err
		}
		if cRes.UpdateNextExpiry {
			b.notifyScheduleChanged()
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterConsumerCommitNoAck, receiptRef); err != nil {
			return out, err
		}
		var ackRes trigger.ScopedAckOutcome
		if err := b.runUnderOwnerLock(ctx, sid, epoch, func() error {
			b.metrics.AckCalls.Add(1)
			var aErr error
			ackRes, aErr = b.wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
				Scope:      scope,
				Generation: wakeGen,
				ThroughSeq: throughSeq,
				ReceiptRef: receiptRef,
				WriterID:   writerID,
			})
			if aErr != nil {
				return fmt.Errorf("provenance AcknowledgeScoped %s gen=%d through=%d: %w", sid, wakeGen, throughSeq, aErr)
			}
			return nil
		}); err != nil {
			return out, err
		}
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
		out.Report = rep
	}

	out.DrainTime = b.clock.Now().UTC().Sub(startTime)
	if out.DrainTime < 0 {
		out.DrainTime = 0
	}
	return out, nil
}
