package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/vestigium"
)

// l03CorrectionHostConfig configures the disabled-by-default host-side L03
// correction bridge connecting synchronous AdviceFenceStore commits, V01
// paginated dependency diffs, and E01 scoped Eventum WakePort delivery.
type l03CorrectionHostConfig struct {
	Enabled     bool
	FenceStore  *evidence.AdviceFenceStore
	WakePort    trigger.WakePort
	Clock       evcontract.Clock
	Namespace   string
	Tenant      string
	Application string
	FactSource  string
	PageSize    int
}

type l03CorrectionHost struct {
	fenceStore  *evidence.AdviceFenceStore
	wakePort    trigger.WakePort
	clock       evcontract.Clock
	namespace   string
	tenant      string
	application string
	factSource  string
	pageSize    int
}

type l03SourceCorrectionInput struct {
	IntentID                string
	Scope                   string
	SourceClaimID           string
	BeforeGraph             *vestigium.Graph
	AfterGraph              *vestigium.Graph
	BeforeEvaluatedAt       time.Time
	EvaluatedAt             time.Time
	PriorRevision           uint64
	CurrentRevision         uint64
	EvidenceDigest          string
	Reason                  string
	RemoteSourceUnavailable bool
	PartitionReason         string
	DropWakeDelivery        bool
}

type l03SourceCorrectionResult struct {
	DiffChanges    []vestigium.EvidenceChange
	PagesRead      int
	BeforeHead     string
	AfterHead      string
	Commit         evidence.CorrectionCommitResult
	WakePublished  bool
	WakeDuplicate  bool
	EventumEventID string
}

type l03DrainResult struct {
	FactsProcessed int
	PagesRead      int
	ScannedRecords int
	ThroughSeq     uint64
	ReceiptRef     string
	Acknowledged   bool
}

func newL03CorrectionHost(cfg l03CorrectionHostConfig) (*l03CorrectionHost, error) {
	if !cfg.Enabled {
		return nil, errors.New("l03 correction host is disabled by default")
	}
	if cfg.FenceStore == nil {
		return nil, errors.New("l03 correction host requires a non-nil AdviceFenceStore")
	}
	if cfg.WakePort == nil {
		return nil, errors.New("l03 correction host requires a non-nil Eventum WakePort")
	}
	clk := cfg.Clock
	if clk == nil {
		clk = evcontract.SystemClock{}
	}
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		ns = trigger.DefaultChangeNamespace
	}
	tenant := strings.TrimSpace(cfg.Tenant)
	if tenant == "" {
		return nil, errors.New("l03 correction host requires tenant")
	}
	app := strings.TrimSpace(cfg.Application)
	if app == "" {
		app = "nectere"
	}
	src := strings.TrimSpace(cfg.FactSource)
	if src == "" {
		src = defaultEventumProvenanceFactSource
	}
	pageSize := cfg.PageSize
	if pageSize <= 0 {
		pageSize = 2
	}
	return &l03CorrectionHost{
		fenceStore:  cfg.FenceStore,
		wakePort:    cfg.WakePort,
		clock:       clk,
		namespace:   ns,
		tenant:      tenant,
		application: app,
		factSource:  src,
		pageSize:    pageSize,
	}, nil
}

func (h *l03CorrectionHost) consumerScope(scope, consumer string) trigger.ConsumerScope {
	return trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(h.tenant, 48),
		Application: sanitizeEventumToken(h.application, 48),
		Subject:     sanitizeEventumToken(scope, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    consumer,
	}
}

// collectPaginatedV01Diff exports V01 evidence changes in dependency order
// across bounded pages while pinning both graph heads and evaluation instant.
func collectPaginatedV01Diff(
	before, after *vestigium.Graph,
	beforeAt, now time.Time,
	pageSize int,
) (beforeHead, afterHead string, changes []vestigium.EvidenceChange, pages int, err error) {
	if before == nil || after == nil {
		return "", "", nil, 0, errors.New("before and after graphs are required")
	}
	if pageSize <= 0 {
		pageSize = 2
	}
	beforeHead, err = before.Head()
	if err != nil {
		return "", "", nil, 0, fmt.Errorf("before head: %w", err)
	}
	afterHead, err = after.Head()
	if err != nil {
		return "", "", nil, 0, fmt.Errorf("after head: %w", err)
	}
	cursor := ""
	seen := make(map[string]bool)
	for {
		res, dErr := vestigium.DiffEvidence(before, after, now, vestigium.EvidenceDiffOptions{
			BeforeEvaluatedAt:  beforeAt,
			ExpectedBeforeHead: beforeHead,
			ExpectedAfterHead:  afterHead,
			PageSize:           pageSize,
			Cursor:             cursor,
		})
		if dErr != nil {
			return "", "", nil, pages, fmt.Errorf("v01 diff page %d: %w", pages+1, dErr)
		}
		pages++
		for _, ch := range res.Changes {
			if seen[ch.ClaimID] {
				return "", "", nil, pages, fmt.Errorf("v01 diff emitted duplicate claim %q", ch.ClaimID)
			}
			seen[ch.ClaimID] = true
			changes = append(changes, ch)
		}
		if !res.Page.HasMore {
			break
		}
		cursor = res.Page.NextCursor
	}
	return beforeHead, afterHead, changes, pages, nil
}

// commitSourceCorrection executes the host commit: computes V01 impacted claims,
// synchronously fences affected advice AND persists the durable notify intent,
// then publishes the Eventum ChangeFact unless DropWakeDelivery simulates a lost wake.
func (h *l03CorrectionHost) commitSourceCorrection(ctx context.Context, in l03SourceCorrectionInput) (l03SourceCorrectionResult, error) {
	beforeHead, afterHead, changes, pages, err := collectPaginatedV01Diff(
		in.BeforeGraph, in.AfterGraph, in.BeforeEvaluatedAt, in.EvaluatedAt, h.pageSize,
	)
	if err != nil {
		return l03SourceCorrectionResult{}, err
	}
	affected := make([]string, 0, len(changes))
	for _, ch := range changes {
		affected = append(affected, ch.ClaimID)
	}
	if !slices.Contains(affected, in.SourceClaimID) {
		affected = append(affected, in.SourceClaimID)
	}
	eventID := fmt.Sprintf("l03.%s.%04d", sanitizeEventumToken(in.IntentID, 32), in.CurrentRevision)

	commitRes, err := h.fenceStore.ApplyCorrectionCommit(evidence.CorrectionCommitRequest{
		IntentID:                in.IntentID,
		Tenant:                  h.tenant,
		Scope:                   in.Scope,
		SourceClaimID:           in.SourceClaimID,
		AffectedClaims:          affected,
		PriorRevision:           in.PriorRevision,
		CurrentRevision:         in.CurrentRevision,
		EvidenceDigest:          in.EvidenceDigest,
		EventumEventID:          eventID,
		Reason:                  in.Reason,
		RemoteSourceUnavailable: in.RemoteSourceUnavailable,
		PartitionReason:         in.PartitionReason,
		OccurredAtUTC:           in.EvaluatedAt.UTC(),
	})
	if err != nil {
		return l03SourceCorrectionResult{}, fmt.Errorf("host correction commit: %w", err)
	}

	out := l03SourceCorrectionResult{
		DiffChanges:    changes,
		PagesRead:      pages,
		BeforeHead:     beforeHead,
		AfterHead:      afterHead,
		Commit:         commitRes,
		EventumEventID: eventID,
	}
	if in.DropWakeDelivery {
		// Simulate lost Eventum notification after the durable host commit.
		// Pending intent remains durably stored on disk for recovery.
		return out, nil
	}

	dup, err := h.publishIntentFact(ctx, commitRes.Intent, afterHead)
	if err != nil {
		return out, err
	}
	out.WakePublished = true
	out.WakeDuplicate = dup
	return out, nil
}

func (h *l03CorrectionHost) publishIntentFact(ctx context.Context, intent evidence.NotifyIntentRecord, headHex string) (bool, error) {
	scope := h.consumerScope(intent.Scope, trigger.ConsumerProvenance)
	seq := int64(intent.CurrentRevision)
	rev := int64(intent.CurrentRevision)
	payloadDig := evcontract.Digest(intent.EvidenceDigest)
	headDig := payloadDig
	if headHex != "" {
		headDig = evcontract.Digest(headHex)
	}
	fact := trigger.ChangeFact{
		Topic:         trigger.TopicProvenanceChanged,
		Namespace:     h.namespace,
		Source:        h.factSource,
		ID:            intent.EventumEventID,
		OccurredAt:    intent.OccurredAtUTC.UTC(),
		Scope:         scope,
		RecordRef:     fmt.Sprintf("correction.%s.%s.rev.%d", sanitizeEventumToken(intent.Scope, 24), sanitizeEventumToken(intent.SourceClaimID, 32), intent.CurrentRevision),
		PayloadDigest: payloadDig,
		SourceSeq:     &seq,
		Revision:      &rev,
		SwarmID:       sanitizeEventumToken(intent.Scope, 80),
		GraphID:       sanitizeEventumToken("graph-"+intent.Scope, 80),
		ClaimID:       sanitizeEventumToken(intent.SourceClaimID, 80),
		HeadDigest:    headDig,
		ReasonCode:    "source_corrected",
	}
	pub, err := h.wakePort.PublishChange(ctx, fact)
	if err != nil {
		return false, fmt.Errorf("publish correction ChangeFact: %w", err)
	}
	if err := h.fenceStore.MarkIntentDelivered(intent.IntentID); err != nil {
		return pub.Fact.Duplicate, fmt.Errorf("mark intent delivered: %w", err)
	}
	return pub.Fact.Duplicate, nil
}

// recoverPendingIntents reconciles any durable host intents whose Eventum
// notification was lost before delivery or before process restart.
func (h *l03CorrectionHost) recoverPendingIntents(ctx context.Context, headHex string) (submitted int, duplicates int, err error) {
	pending := h.fenceStore.PendingIntents()
	for _, intent := range pending {
		dup, pErr := h.publishIntentFact(ctx, intent, headHex)
		if pErr != nil {
			return submitted, duplicates, pErr
		}
		if dup {
			duplicates++
		} else {
			submitted++
		}
	}
	return submitted, duplicates, nil
}

// drainAndAckScope performs one bounded Eventum scoped read, invokes onFact
// for every returned fact, and acknowledges the processed prefix with a stable
// receipt before marking durable host intents acknowledged.
func (h *l03CorrectionHost) drainAndAckScope(
	ctx context.Context,
	scopeName, writerID string,
	maxRows, maxScanned, maxBytes int,
	onFact func(rec trigger.ChangeRecord) error,
) (l03DrainResult, error) {
	scope := h.consumerScope(scopeName, trigger.ConsumerProvenance)
	wakeState, found, err := h.wakePort.LookupScopedWake(ctx, scope)
	if err != nil {
		return l03DrainResult{}, fmt.Errorf("lookup scoped wake: %w", err)
	}
	if !found || wakeState.HighestFactSeq <= wakeState.AckedThroughSeq {
		return l03DrainResult{}, nil
	}
	if wakeState.DeliveredThroughSeq < wakeState.HighestFactSeq {
		if _, err := h.wakePort.WakeConsumer(ctx, scope); err != nil {
			return l03DrainResult{}, fmt.Errorf("wake consumer: %w", err)
		}
		if _, err := h.wakePort.Drain(ctx); err != nil {
			return l03DrainResult{}, fmt.Errorf("drain wake port: %w", err)
		}
		wakeState, found, err = h.wakePort.LookupScopedWake(ctx, scope)
		if err != nil || !found {
			return l03DrainResult{}, fmt.Errorf("re-lookup scoped wake: %w", err)
		}
	}
	through := wakeState.DeliveredThroughSeq
	if through <= wakeState.AckedThroughSeq {
		return l03DrainResult{}, nil
	}

	var out l03DrainResult
	processedEventIDs := make(map[string]bool)
	afterSeq := wakeState.AckedThroughSeq
	for {
		page, rErr := h.wakePort.ReadChanges(ctx, trigger.ScopedReadRequest{
			Scope:             scope,
			Topic:             trigger.TopicProvenanceChanged,
			AfterSeq:          afterSeq,
			ThroughSeq:        through,
			MaxRows:           maxRows,
			MaxScannedRecords: maxScanned,
			MaxBytes:          maxBytes,
		})
		if rErr != nil {
			return out, fmt.Errorf("read scoped changes: %w", rErr)
		}
		out.PagesRead++
		out.ScannedRecords += page.ScannedRecords
		for _, rec := range page.Records {
			if onFact != nil {
				if err := onFact(rec); err != nil {
					return out, err
				}
			}
			processedEventIDs[rec.Fact.ID] = true
			out.FactsProcessed++
		}
		if !page.HasMore || page.ScanCursor <= afterSeq {
			break
		}
		afterSeq = page.ScanCursor
	}

	scopeKey, err := scope.Encode()
	if err != nil {
		return out, err
	}
	receipt := trigger.FormatScopedAckReceipt(scopeKey, wakeState.ActiveGeneration, through, "l03")
	ackOut, err := h.wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope:      scope,
		Generation: wakeState.ActiveGeneration,
		ThroughSeq: through,
		ReceiptRef: receipt,
		WriterID:   writerID,
	})
	if err != nil {
		return out, fmt.Errorf("acknowledge scoped wake: %w", err)
	}
	out.ThroughSeq = ackOut.WakeState.AckedThroughSeq
	out.ReceiptRef = receipt
	out.Acknowledged = true

	for _, intent := range h.fenceStore.PendingIntents() {
		if intent.Scope == scopeName && intent.Delivered && processedEventIDs[intent.EventumEventID] {
			if err := h.fenceStore.MarkIntentAcknowledged(intent.IntentID); err != nil {
				return out, err
			}
		}
	}
	return out, nil
}
