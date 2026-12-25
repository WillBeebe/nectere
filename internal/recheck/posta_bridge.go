package recheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	eventumcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	internalposta "github.com/WillBeebe/nectere/v2/internal/posta"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	"github.com/WillBeebe/nexum/v3/nex"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/vestigium"
)

// Eventum topics emitted and handled by the opt-in Posta recheck bridge.
// Eventum may ONLY schedule reminders and expiry; it never approves work.
const (
	EventumTopicReminder = "posta.recheck.reminder"
	EventumTopicExpiry   = "posta.recheck.expiry"

	postaBridgeStateSchema  = "nectere/posta-recheck-bridge/v1"
	postaBridgeStateVersion = 1

	BridgeStateDispatched = "dispatched"
	BridgeStateApplying   = "applying"
	BridgeStateRefreshed  = "refreshed"
	BridgeStateSuperseded = "superseded"
	BridgeStateDeclined   = "declined"
	BridgeStateFailed     = "failed"
	BridgeStateExpired    = "expired"
)

// Sentinel errors returned by the opt-in Vestigium/Eventum Posta recheck bridge.
var (
	ErrPostaBridgeDisabled      = errors.New("recheck posta bridge: feature is disabled (opt-in required)")
	ErrPostaBridgeInvalidConfig = errors.New("recheck posta bridge: invalid configuration")
	ErrEventumCannotApproveWork = errors.New("recheck posta bridge: Eventum can schedule reminders and expiry only, never approve work")
	ErrPostaReturnInvalid       = errors.New("recheck posta bridge: invalid or unverifiable return evidence")
	ErrPostaDispatchNotFound    = errors.New("recheck posta bridge: dispatch record not found")
)

// RequiredMethodPin optionally binds a recheck claim's accepted Nexum handoff
// to a required verification method (such as Speculum or Concordia).
type RequiredMethodPin struct {
	CriteriaHash string `json:"criteria_hash"`
	MethodDomain string `json:"method_domain"`
	PolicySHA256 string `json:"policy_sha256"`
	Slot         string `json:"slot"`
}

// PostaRecheckBinding is an operator-owned binding mapping one Vestigium claim
// to an approved Posta peer, allowed delivery route, expected verification
// method, and refresh TTL. The Vestigium graph never supplies these fields.
type PostaRecheckBinding struct {
	Binding            Binding            `json:"binding"`
	BindingID          string             `json:"binding_id,omitempty"`
	RecipientContactID string             `json:"recipient_contact_id"`
	RouteID            string             `json:"route_id,omitempty"`
	ExpectedMethod     string             `json:"expected_method"`
	InvitationTTL      time.Duration      `json:"invitation_ttl,omitempty"`
	ReminderLeadTime   time.Duration      `json:"reminder_lead_time,omitempty"`
	RequiredMethod     *RequiredMethodPin `json:"required_method,omitempty"`
}

// EventumScheduleSink receives validated Eventum contract.Event schedules for
// reminders and expiry. Implementations are advisory schedulers only.
type EventumScheduleSink interface {
	SchedulePostaEvent(ctx context.Context, ev eventumcontract.Event, fireAt time.Time) error
}

// ScheduledEventumEvent records an emitted Eventum reminder or expiry event.
type ScheduledEventumEvent struct {
	Event  eventumcontract.Event `json:"event"`
	FireAt time.Time             `json:"fire_at"`
}

// PostaBridgeConfig configures the opt-in Vestigium/Eventum -> Posta recheck bridge.
// Enabled defaults to false so upgrades never emit Posta mail automatically.
type PostaBridgeConfig struct {
	Enabled      bool
	GraphPath    string
	StatePath    string
	PostaService *internalposta.Service
	Bindings     map[string]PostaRecheckBinding
	Clock        Clock
	EventumSink  EventumScheduleSink
	CrashHook    func(point string) error // test-only crash injection seam
}

// PostaBridgePassItem summarizes one stale claim observed during ObserveAndEmit.
type PostaBridgePassItem struct {
	ClaimID                  string    `json:"claim_id"`
	Status                   string    `json:"status"` // dispatched, deduplicated, blocked, unbound, failed
	DedupeKey                string    `json:"dedupe_key,omitempty"`
	Revision                 uint64    `json:"revision,omitempty"`
	DependencySnapshotDigest string    `json:"dependency_snapshot_digest,omitempty"`
	ExpectedMethod           string    `json:"expected_method,omitempty"`
	RecipientContactID       string    `json:"recipient_contact_id,omitempty"`
	OutboxID                 string    `json:"outbox_id,omitempty"`
	EnvelopeID               string    `json:"envelope_id,omitempty"`
	EnvelopeDigest           string    `json:"envelope_digest,omitempty"`
	ExpiresAt                time.Time `json:"expires_at,omitempty"`
	ReminderAt               time.Time `json:"reminder_at,omitempty"`
	BlockedBy                []string  `json:"blocked_by,omitempty"`
	Reason                   string    `json:"reason,omitempty"`
}

// PostaBridgePassReport summarizes one upstream-first observation pass.
type PostaBridgePassReport struct {
	Items           []PostaBridgePassItem   `json:"items"`
	ScheduledEvents []ScheduledEventumEvent `json:"scheduled_events,omitempty"`
}

// PostaRecheckReturn supplies a peer's signed response.v1 reply and verified
// finalized Nexum handoff to apply against the original dispatch snapshot.
type PostaRecheckReturn struct {
	DedupeKey             string
	ReplyEnvelope         *libposta.Envelope
	ReplyInvitation       libposta.Invitation
	Node                  *engine.NodeRunState
	RequiredMethodHandoff *nex.TaskHandoffV3
	RequiredMethodPins    *nex.TaskHandoffV3Pins
	RequiredMethodProof   []byte
}

// PostaReturnResult reports the outcome of verifying and applying a return.
type PostaReturnResult struct {
	ClaimID    string `json:"claim_id"`
	DedupeKey  string `json:"dedupe_key"`
	Status     string `json:"status"` // refreshed, superseded, failed, declined, pending
	Digest     string `json:"digest,omitempty"`
	TaskID     string `json:"task_id,omitempty"`
	ResultHash string `json:"result_hash,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

// EventumHandleResult reports the non-authoritative handling of a scheduled
// Eventum reminder or expiry event.
type EventumHandleResult struct {
	Action       string `json:"action"` // remind_operator, expire_dispatch, noop
	DedupeKey    string `json:"dedupe_key"`
	ClaimID      string `json:"claim_id"`
	State        string `json:"state"`
	ApprovedWork bool   `json:"approved_work"` // always false
}

// PostaDispatchRecord is the persisted crash-recoverable record for a single
// (claim_id, revision, dependency_snapshot, method, recipient) invitation.
type PostaDispatchRecord struct {
	DedupeKey                string                `json:"dedupe_key"`
	ClaimID                  string                `json:"claim_id"`
	Revision                 uint64                `json:"revision"`
	DependencySnapshotDigest string                `json:"dependency_snapshot_digest"`
	ExpectedMethod           string                `json:"expected_method"`
	RecipientContactID       string                `json:"recipient_contact_id"`
	RouteID                  string                `json:"route_id,omitempty"`
	BindingID                string                `json:"binding_id,omitempty"`
	RequestID                string                `json:"request_id"`
	OutboxID                 string                `json:"outbox_id"`
	EnvelopeID               string                `json:"envelope_id"`
	EnvelopeDigest           string                `json:"envelope_digest"`
	InvitationID             string                `json:"invitation_id"`
	Snapshot                 serializedDispatchPin `json:"snapshot"`
	IssuedAt                 time.Time             `json:"issued_at"`
	ExpiresAt                time.Time             `json:"expires_at"`
	ReminderAt               time.Time             `json:"reminder_at,omitempty"`
	State                    string                `json:"state"`
	ReminderScheduled        bool                  `json:"reminder_scheduled"`
	ReminderFired            bool                  `json:"reminder_fired"`
	ExpiryScheduled          bool                  `json:"expiry_scheduled"`
	PendingApply             *pendingApplyIntent   `json:"pending_apply,omitempty"`
	AppliedDigest            string                `json:"applied_digest,omitempty"`
	TaskID                   string                `json:"task_id,omitempty"`
	ResultHash               string                `json:"result_hash,omitempty"`
	Reason                   string                `json:"reason,omitempty"`
}

type pendingApplyIntent struct {
	Digest              string `json:"digest"`
	ExpectedNewRevision uint64 `json:"expected_new_revision"`
	ReplyEnvelopeDigest string `json:"reply_envelope_digest"`
	TaskID              string `json:"task_id,omitempty"`
	ResultHash          string `json:"result_hash,omitempty"`
}

type serializedClaimPin struct {
	Revision            uint64                                  `json:"revision"`
	EvidenceSHA256      string                                  `json:"evidence_sha256"`
	CreatedAt           time.Time                               `json:"created_at"`
	Statement           string                                  `json:"statement"`
	Author              string                                  `json:"author"`
	Confidence          float64                                 `json:"confidence"`
	Expiry              time.Time                               `json:"expiry"`
	UpdatedAt           time.Time                               `json:"updated_at"`
	Dependencies        []string                                `json:"dependencies,omitempty"`
	DependencySnapshots map[string]vestigium.DependencySnapshot `json:"dependency_snapshots,omitempty"`
}

type serializedDispatchPin struct {
	ClaimID   string                        `json:"claim_id"`
	Target    serializedClaimPin            `json:"target"`
	Ancestors map[string]serializedClaimPin `json:"ancestors,omitempty"`
}

type bridgeStateFile struct {
	Schema  string                          `json:"schema"`
	Version int                             `json:"version"`
	Records map[string]*PostaDispatchRecord `json:"records"`
}

// PostaRecheckBridge connects Vestigium's stale-claim queue, Eventum reminder/
// expiry scheduling, and Nectere's managed Posta service via recheck.v1.
type PostaRecheckBridge struct {
	mu          sync.Mutex
	enabled     bool
	graphPath   string
	statePath   string
	posta       *internalposta.Service
	bindings    map[string]PostaRecheckBinding
	bindingTTLs map[string]time.Duration
	clock       Clock
	eventumSink EventumScheduleSink
	crashHook   func(point string) error
	state       bridgeStateFile
}

// NewPostaRecheckBridge initializes an opt-in Vestigium/Eventum Posta bridge.
// When cfg.Enabled is false, the bridge constructs cleanly in disabled posture
// and refuses active emit/apply/event operations with ErrPostaBridgeDisabled.
func NewPostaRecheckBridge(cfg PostaBridgeConfig) (*PostaRecheckBridge, error) {
	clk := cfg.Clock
	if clk == nil {
		clk = func() time.Time { return time.Now().UTC() }
	}
	b := &PostaRecheckBridge{
		enabled:     cfg.Enabled,
		graphPath:   strings.TrimSpace(cfg.GraphPath),
		statePath:   strings.TrimSpace(cfg.StatePath),
		posta:       cfg.PostaService,
		clock:       clk,
		eventumSink: cfg.EventumSink,
		crashHook:   cfg.CrashHook,
		state: bridgeStateFile{
			Schema:  postaBridgeStateSchema,
			Version: postaBridgeStateVersion,
			Records: map[string]*PostaDispatchRecord{},
		},
	}
	if !cfg.Enabled {
		return b, nil
	}
	if b.graphPath == "" || b.statePath == "" || b.posta == nil {
		return nil, fmt.Errorf("%w: graph_path, state_path, and posta_service are required when enabled", ErrPostaBridgeInvalidConfig)
	}
	b.bindings = make(map[string]PostaRecheckBinding, len(cfg.Bindings))
	b.bindingTTLs = make(map[string]time.Duration, len(cfg.Bindings))
	for _, claimID := range slices.Sorted(maps.Keys(cfg.Bindings)) {
		bind := cfg.Bindings[claimID]
		ttl, err := validatePostaRecheckBinding(claimID, bind)
		if err != nil {
			return nil, err
		}
		bind.Binding = cloneBinding(bind.Binding)
		b.bindings[claimID] = bind
		b.bindingTTLs[claimID] = ttl
	}
	if err := b.loadStateLocked(); err != nil {
		return nil, err
	}
	return b, nil
}

// Enabled reports whether the opt-in Posta recheck bridge is active.
func (b *PostaRecheckBridge) Enabled() bool { return b != nil && b.enabled }

// DispatchRecord returns a copy of a persisted dispatch record by dedupe key.
func (b *PostaRecheckBridge) DispatchRecord(dedupeKey string) (PostaDispatchRecord, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.state.Records[dedupeKey]
	if !ok || rec == nil {
		return PostaDispatchRecord{}, false
	}
	cp := *rec
	if rec.PendingApply != nil {
		pa := *rec.PendingApply
		cp.PendingApply = &pa
	}
	return cp, true
}

// RecheckDedupeKey computes the deterministic key enforcing at most one
// invitation per (claim_id, revision, dependency_snapshot, method, recipient).
func RecheckDedupeKey(claimID string, revision uint64, depSnapshotDigest, expectedMethod, recipientContactID string) string {
	h := sha256.New()
	writePart := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writePart("nectere/recheck-posta/dedupe/v1")
	writePart(claimID)
	writePart(strconv.FormatUint(revision, 10))
	writePart(depSnapshotDigest)
	writePart(expectedMethod)
	writePart(recipientContactID)
	return hex.EncodeToString(h.Sum(nil))
}

// ObserveAndEmit reads Vestigium's stale revalidation queue upstream-first and
// emits at most one sealed recheck.v1 invitation per ready bound claim tuple
// (claim_id, revision, dependency_snapshot, method, recipient).
//
// Invariant at visibility point:
//   - InvitationID and EnqueueRequest.RequestID are derived deterministically
//     from DedupeKey, so crashing before OR after EnqueueOutbox commits and
//     before StatePath persists recovers on retry to ONE consistent OutboxItem
//     and ONE consistent PostaDispatchRecord with zero duplicate envelopes.
func (b *PostaRecheckBridge) ObserveAndEmit(ctx context.Context) (PostaBridgePassReport, error) {
	report := PostaBridgePassReport{Items: []PostaBridgePassItem{}}
	if b == nil || !b.enabled {
		return report, ErrPostaBridgeDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	g, err := vestigium.Load(b.graphPath)
	if err != nil {
		return report, err
	}
	at := b.now()
	queue, err := g.RevalidationQueue(at)
	if err != nil {
		return report, err
	}

	for _, qi := range queue {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		id := qi.ClaimID
		if len(qi.BlockingDependencies) > 0 {
			report.Items = append(report.Items, PostaBridgePassItem{
				ClaimID: id, Status: StatusBlocked, BlockedBy: slices.Clone(qi.BlockingDependencies), Reason: reasonBlocked,
			})
			continue
		}
		bind, bound := b.bindings[id]
		if !bound {
			report.Items = append(report.Items, PostaBridgePassItem{
				ClaimID: id, Status: StatusUnbound, Reason: reasonUnbound,
			})
			continue
		}

		pin, err := captureDispatchPin(g, id, at)
		if err != nil {
			return report, err
		}
		depSnapDigest := computeDependencySnapshotDigest(pin)
		dedupeKey := RecheckDedupeKey(id, pin.target.revision, depSnapDigest, bind.ExpectedMethod, bind.RecipientContactID)

		if existing, ok := b.state.Records[dedupeKey]; ok && existing != nil {
			report.Items = append(report.Items, PostaBridgePassItem{
				ClaimID: id, Status: "deduplicated", DedupeKey: dedupeKey,
				Revision: existing.Revision, DependencySnapshotDigest: existing.DependencySnapshotDigest,
				ExpectedMethod: existing.ExpectedMethod, RecipientContactID: existing.RecipientContactID,
				OutboxID: existing.OutboxID, EnvelopeID: existing.EnvelopeID,
				EnvelopeDigest: existing.EnvelopeDigest, ExpiresAt: existing.ExpiresAt,
				ReminderAt: existing.ReminderAt, Reason: "existing_state:" + existing.State,
			})
			continue
		}

		invTTL := bind.InvitationTTL
		if invTTL <= 0 {
			invTTL = policy.DefaultTTL
		}
		expiresAt := at.Add(invTTL)
		var reminderAt time.Time
		if bind.ReminderLeadTime > 0 && bind.ReminderLeadTime < invTTL {
			reminderAt = expiresAt.Add(-bind.ReminderLeadTime)
		}

		invID := "inv-rc-" + dedupeKey[:24]
		reqID := "recheck:" + dedupeKey[:48]
		inv, err := (libposta.RecheckProfile{
			ClaimID:                  id,
			Revision:                 int(pin.target.revision),
			ExpectedMethod:           bind.ExpectedMethod,
			Expiry:                   expiresAt,
			DependencySnapshotDigest: depSnapDigest,
			PreviousEvidenceDigest:   "sha256:" + pin.target.evidenceSHA256,
			BindingID:                bind.BindingID,
			ReminderAt:               reminderAt,
		}).ToInvitation(libposta.InvitationMeta{
			InvitationID: invID,
			WorkRef:      "recheck-" + id + "-r" + strconv.FormatUint(pin.target.revision, 10),
			Summary:      fmt.Sprintf("Recheck stale claim %s (rev %d) for pinned dependency snapshot", id, pin.target.revision),
		})
		if err != nil {
			return report, fmt.Errorf("recheck posta bridge: build invitation for %q: %w", id, err)
		}

		if b.crashHook != nil {
			if err := b.crashHook("emit_before_enqueue"); err != nil {
				return report, err
			}
		}

		ob, err := b.posta.EnqueueOutbox(ctx, internalposta.EnqueueRequest{
			ContactID:  bind.RecipientContactID,
			RouteID:    bind.RouteID,
			Invitation: inv,
			ExpiresAt:  expiresAt,
			RequestID:  reqID,
		})
		if err != nil {
			report.Items = append(report.Items, PostaBridgePassItem{
				ClaimID: id, Status: StatusFailed, DedupeKey: dedupeKey,
				Revision: pin.target.revision, DependencySnapshotDigest: depSnapDigest,
				ExpectedMethod: bind.ExpectedMethod, RecipientContactID: bind.RecipientContactID,
				Reason: "outbox_enqueue_failed",
			})
			continue
		}

		if b.crashHook != nil {
			if err := b.crashHook("emit_after_enqueue_before_state_save"); err != nil {
				return report, err
			}
		}

		rec := &PostaDispatchRecord{
			DedupeKey:                dedupeKey,
			ClaimID:                  id,
			Revision:                 pin.target.revision,
			DependencySnapshotDigest: depSnapDigest,
			ExpectedMethod:           bind.ExpectedMethod,
			RecipientContactID:       bind.RecipientContactID,
			RouteID:                  ob.RouteID,
			BindingID:                bind.BindingID,
			RequestID:                reqID,
			OutboxID:                 ob.OutboxID,
			EnvelopeID:               ob.EnvelopeID,
			EnvelopeDigest:           ob.EnvelopeDigest,
			InvitationID:             invID,
			Snapshot:                 serializeDispatchPin(pin),
			IssuedAt:                 at,
			ExpiresAt:                ob.ExpiresAt,
			ReminderAt:               reminderAt,
			State:                    BridgeStateDispatched,
		}
		b.state.Records[dedupeKey] = rec
		if err := b.saveStateLocked(); err != nil {
			delete(b.state.Records, dedupeKey)
			return report, err
		}

		// Schedule Eventum reminder and expiry (advisory timers ONLY; never approves work).
		scheduled, err := b.scheduleEventumTimersLocked(ctx, rec, at)
		if err != nil {
			return report, err
		}
		report.ScheduledEvents = append(report.ScheduledEvents, scheduled...)
		report.Items = append(report.Items, PostaBridgePassItem{
			ClaimID: id, Status: BridgeStateDispatched, DedupeKey: dedupeKey,
			Revision: rec.Revision, DependencySnapshotDigest: rec.DependencySnapshotDigest,
			ExpectedMethod: rec.ExpectedMethod, RecipientContactID: rec.RecipientContactID,
			OutboxID: rec.OutboxID, EnvelopeID: rec.EnvelopeID, EnvelopeDigest: rec.EnvelopeDigest,
			ExpiresAt: rec.ExpiresAt, ReminderAt: rec.ReminderAt,
		})
	}
	return report, nil
}

// ApplyReturn verifies a returned response.v1 reply and finalized Nexum
// handoff, re-compares the full Vestigium dispatch snapshot under Vestigium's
// writer lock, discards superseded results, leaves declined/failed claims stale,
// and refreshes only current verified claims.
//
// Invariant at visibility point:
//   - PendingApply (target digest + expected new revision) is durably persisted
//     BEFORE vestigium.Update. Crashing before vestigium.Update leaves the graph
//     unmodified so retry refreshes once. Crashing after vestigium.Update and
//     before final state save leaves PendingApply on disk; retry detects that
//     the exact expected revision+digest+dependency_snapshots already committed
//     and reconciles state to refreshed without double-revising or false supersession.
func (b *PostaRecheckBridge) ApplyReturn(ctx context.Context, req PostaRecheckReturn) (PostaReturnResult, error) {
	if b == nil || !b.enabled {
		return PostaReturnResult{}, ErrPostaBridgeDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PostaReturnResult{}, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	rec, err := b.findDispatchLocked(req)
	if err != nil {
		return PostaReturnResult{}, err
	}
	bind, ok := b.bindings[rec.ClaimID]
	if !ok {
		return PostaReturnResult{}, fmt.Errorf("%w: claim %q has no operator binding", ErrPostaReturnInvalid, rec.ClaimID)
	}
	ttl := b.bindingTTLs[rec.ClaimID]

	// Verify response.v1 structure, sender authorization, original binding, and non-extended expiry.
	resp, replyEnvDigest, err := b.verifyReplyBindingLocked(ctx, rec, req.ReplyEnvelope, req.ReplyInvitation)
	if err != nil {
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "invalid_reply"}, err
	}

	at := b.now()
	if rec.State == BridgeStateExpired || !at.Before(rec.ExpiresAt) {
		if rec.State == BridgeStateDispatched {
			rec.State = BridgeStateExpired
			rec.Reason = "dispatch_expired"
			_ = b.saveStateLocked()
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "dispatch_expired"}, libposta.ErrExpired
	}
	if rec.State == BridgeStateSuperseded {
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusSuperseded, Reason: rec.Reason}, nil
	}
	if rec.State == BridgeStateDeclined {
		if resp.Decision == "decline" {
			return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: BridgeStateDeclined, Reason: rec.Reason}, nil
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "already_declined"},
			fmt.Errorf("%w: dispatch %q already declined", ErrPostaReturnInvalid, rec.DedupeKey)
	}
	if rec.State == BridgeStateFailed {
		if resp.Decision == "failed" || resp.Decision == "blocked" {
			return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: rec.Reason}, nil
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "already_failed"},
			fmt.Errorf("%w: dispatch %q already failed", ErrPostaReturnInvalid, rec.DedupeKey)
	}

	// Handle non-refresh decisions without mutating the Vestigium graph.
	switch resp.Decision {
	case "decline":
		rec.State = BridgeStateDeclined
		rec.Reason = "peer_declined"
		if err := b.saveStateLocked(); err != nil {
			return PostaReturnResult{}, err
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: BridgeStateDeclined, Reason: rec.Reason}, nil
	case "failed", "blocked":
		rec.State = BridgeStateFailed
		rec.Reason = "peer_" + resp.Decision
		if err := b.saveStateLocked(); err != nil {
			return PostaReturnResult{}, err
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: rec.Reason}, nil
	case "defer":
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: "pending", Reason: "peer_deferred"}, nil
	case "verified", "attested", "accept":
	default:
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "unsupported_decision"},
			fmt.Errorf("%w: unsupported reply decision %q", ErrPostaReturnInvalid, resp.Decision)
	}

	// Verify finalized Nexum handoff and exact output digest before touching Vestigium.
	if err := verifyNode(bind.Binding.Node, req.Node); err != nil {
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "handoff_verification_failed"},
			fmt.Errorf("%w: %v", ErrPostaReturnInvalid, err)
	}
	digest, err := vestigium.NormalizeSHA256(req.Node.HandoffDigest)
	if err != nil {
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: reasonInvalidDigest},
			fmt.Errorf("%w: %v", ErrPostaReturnInvalid, err)
	}
	if resp.EvidenceDigest == "" || subtle.ConstantTimeCompare([]byte(resp.EvidenceDigest), []byte("sha256:"+digest)) != 1 {
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "reply_evidence_digest_mismatch"},
			fmt.Errorf("%w: signed reply evidence digest does not match finalized Nexum handoff digest", ErrPostaReturnInvalid)
	}
	if bind.RequiredMethod != nil {
		if req.RequiredMethodHandoff == nil || req.RequiredMethodPins == nil {
			return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "missing_required_method_handoff"},
				fmt.Errorf("%w: required method handoff and pins are required for claim %q", ErrPostaReturnInvalid, rec.ClaimID)
		}
		if err := internalposta.VerifyNexumRequiredMethod(internalposta.RequiredMethodEvidence{
			Handoff:      *req.RequiredMethodHandoff,
			Pins:         *req.RequiredMethodPins,
			CriteriaHash: bind.RequiredMethod.CriteriaHash,
			MethodDomain: bind.RequiredMethod.MethodDomain,
			PolicySHA256: bind.RequiredMethod.PolicySHA256,
			Slot:         bind.RequiredMethod.Slot,
			ProofBytes:   req.RequiredMethodProof,
		}); err != nil {
			return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "required_method_verification_failed"},
				fmt.Errorf("%w: %w", ErrPostaReturnInvalid, err)
		}
	}

	taskID := req.Node.Finalized.TaskID
	resultHash := nex.Hash(req.Node.Finalized.Result)

	// Already finalized idempotently (reject conflicting digest on an already-refreshed dispatch).
	if rec.State == BridgeStateRefreshed {
		if rec.AppliedDigest == digest {
			return PostaReturnResult{
				ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusRefreshed,
				Digest: rec.AppliedDigest, TaskID: rec.TaskID, ResultHash: rec.ResultHash,
			}, nil
		}
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: "already_refreshed_conflict"},
			fmt.Errorf("%w: dispatch %q already refreshed with different digest", ErrPostaReturnInvalid, rec.DedupeKey)
	}

	// Persist PendingApply intent BEFORE the Vestigium visibility point.
	if rec.PendingApply == nil {
		rec.State = BridgeStateApplying
		rec.PendingApply = &pendingApplyIntent{
			Digest:              digest,
			ExpectedNewRevision: rec.Snapshot.Target.Revision + 1,
			ReplyEnvelopeDigest: replyEnvDigest,
			TaskID:              taskID,
			ResultHash:          resultHash,
		}
		if err := b.saveStateLocked(); err != nil {
			return PostaReturnResult{}, err
		}
	}

	if b.crashHook != nil {
		if err := b.crashHook("apply_before_vestigium_update"); err != nil {
			return PostaReturnResult{}, err
		}
	}

	pin := deserializeDispatchPin(rec.Snapshot)
	var supersededReason string
	err = vestigium.Update(b.graphPath, func(latest *vestigium.Graph) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		writeNow := b.now()
		// Crash-recovery idempotency: detect our own already-committed revision
		// when recovering from a crash between vestigium.Update and state save.
		if rec.PendingApply != nil && matchesCommittedApply(latest, pin, rec.PendingApply) {
			return nil
		}
		reason, ok, err := verifyDispatchPin(latest, pin, writeNow)
		if err != nil {
			return err
		}
		if !ok {
			supersededReason = reason
			return errPlanSuperseded
		}
		expiry := writeNow.Add(ttl)
		_, err = latest.Revise(vestigium.ClaimRevision{
			ID: rec.ClaimID, EvidenceSHA256: &digest, Expiry: &expiry,
		}, writeNow)
		return err
	})

	if b.crashHook != nil {
		if err := b.crashHook("apply_after_vestigium_update_before_state_save"); err != nil {
			return PostaReturnResult{}, err
		}
	}

	switch {
	case err == nil:
		rec.State = BridgeStateRefreshed
		rec.AppliedDigest = digest
		rec.TaskID = taskID
		rec.ResultHash = resultHash
		rec.Reason = ""
		rec.PendingApply = nil
		if saveErr := b.saveStateLocked(); saveErr != nil {
			return PostaReturnResult{}, saveErr
		}
		return PostaReturnResult{
			ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusRefreshed,
			Digest: digest, TaskID: taskID, ResultHash: resultHash,
		}, nil

	case errors.Is(err, errPlanSuperseded):
		rec.State = BridgeStateSuperseded
		rec.Reason = supersededReason
		rec.PendingApply = nil
		if saveErr := b.saveStateLocked(); saveErr != nil {
			return PostaReturnResult{}, saveErr
		}
		b.posta.RecordSupersededResult()
		return PostaReturnResult{
			ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusSuperseded, Reason: supersededReason,
		}, nil

	default:
		return PostaReturnResult{ClaimID: rec.ClaimID, DedupeKey: rec.DedupeKey, Status: StatusFailed, Reason: reasonPersistFailed}, err
	}
}

// HandleEventumEvent handles an Eventum timer callback. Eventum can ONLY fire
// reminders or mark expired dispatches; any attempt to approve work or revise
// a claim fails closed with ErrEventumCannotApproveWork.
func (b *PostaRecheckBridge) HandleEventumEvent(ctx context.Context, ev eventumcontract.Event) (EventumHandleResult, error) {
	if b == nil || !b.enabled {
		return EventumHandleResult{}, ErrPostaBridgeDisabled
	}
	if ctx != nil && ctx.Err() != nil {
		return EventumHandleResult{}, ctx.Err()
	}
	if err := eventumcontract.ValidateEvent(ev); err != nil {
		return EventumHandleResult{}, fmt.Errorf("%w: invalid eventum event: %v", ErrPostaReturnInvalid, err)
	}
	if ev.Type != EventumTopicReminder && ev.Type != EventumTopicExpiry {
		return EventumHandleResult{ApprovedWork: false}, fmt.Errorf("%w: disallowed event type %q", ErrEventumCannotApproveWork, ev.Type)
	}
	for k := range ev.Data {
		lower := strings.ToLower(k)
		if strings.Contains(lower, "approve") || strings.Contains(lower, "revise") || strings.Contains(lower, "accept") || strings.Contains(lower, "execute") {
			return EventumHandleResult{ApprovedWork: false}, fmt.Errorf("%w: disallowed authority field %q", ErrEventumCannotApproveWork, k)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	rec, ok := b.state.Records[ev.Correlation]
	if !ok || rec == nil {
		return EventumHandleResult{ApprovedWork: false}, ErrPostaDispatchNotFound
	}
	at := b.now()
	switch ev.Type {
	case EventumTopicReminder:
		if rec.State != BridgeStateDispatched || !at.Before(rec.ExpiresAt) {
			return EventumHandleResult{Action: "noop", DedupeKey: rec.DedupeKey, ClaimID: rec.ClaimID, State: rec.State, ApprovedWork: false}, nil
		}
		rec.ReminderFired = true
		if err := b.saveStateLocked(); err != nil {
			return EventumHandleResult{}, err
		}
		return EventumHandleResult{Action: "remind_operator", DedupeKey: rec.DedupeKey, ClaimID: rec.ClaimID, State: rec.State, ApprovedWork: false}, nil

	case EventumTopicExpiry:
		if rec.State != BridgeStateDispatched {
			return EventumHandleResult{Action: "noop", DedupeKey: rec.DedupeKey, ClaimID: rec.ClaimID, State: rec.State, ApprovedWork: false}, nil
		}
		if at.Before(rec.ExpiresAt) {
			return EventumHandleResult{Action: "noop", DedupeKey: rec.DedupeKey, ClaimID: rec.ClaimID, State: rec.State, ApprovedWork: false}, nil
		}
		rec.State = BridgeStateExpired
		rec.Reason = "eventum_expiry"
		if err := b.saveStateLocked(); err != nil {
			return EventumHandleResult{}, err
		}
		return EventumHandleResult{Action: "expire_dispatch", DedupeKey: rec.DedupeKey, ClaimID: rec.ClaimID, State: rec.State, ApprovedWork: false}, nil
	}
	return EventumHandleResult{ApprovedWork: false}, ErrEventumCannotApproveWork
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

func (b *PostaRecheckBridge) now() time.Time { return b.clock().UTC() }

func validatePostaRecheckBinding(claimID string, bind PostaRecheckBinding) (time.Duration, error) {
	if strings.TrimSpace(claimID) == "" {
		return 0, fmt.Errorf("%w: empty claim_id", ErrPostaBridgeInvalidConfig)
	}
	if err := bind.Binding.ValidateTarget(); err != nil {
		return 0, fmt.Errorf("%w: claim %q: %v", ErrPostaBridgeInvalidConfig, claimID, err)
	}
	ttl, err := parsePositiveTTL(bind.Binding.TTL)
	if err != nil {
		return 0, fmt.Errorf("%w: claim %q: %v", ErrPostaBridgeInvalidConfig, claimID, err)
	}
	if strings.TrimSpace(bind.RecipientContactID) == "" || strings.TrimSpace(bind.ExpectedMethod) == "" {
		return 0, fmt.Errorf("%w: claim %q requires recipient_contact_id and expected_method", ErrPostaBridgeInvalidConfig, claimID)
	}
	if bind.InvitationTTL < 0 || bind.InvitationTTL > policy.MaxTTL {
		return 0, fmt.Errorf("%w: claim %q invitation_ttl out of bounds", ErrPostaBridgeInvalidConfig, claimID)
	}
	effInvTTL := bind.InvitationTTL
	if effInvTTL == 0 {
		effInvTTL = policy.DefaultTTL
	}
	if bind.ReminderLeadTime < 0 || bind.ReminderLeadTime >= effInvTTL {
		return 0, fmt.Errorf("%w: claim %q reminder_lead_time must be in [0, invitation_ttl)", ErrPostaBridgeInvalidConfig, claimID)
	}
	if bind.RequiredMethod != nil {
		if strings.TrimSpace(bind.RequiredMethod.CriteriaHash) == "" ||
			strings.TrimSpace(bind.RequiredMethod.Slot) == "" {
			return 0, fmt.Errorf("%w: claim %q required_method missing criteria_hash or slot", ErrPostaBridgeInvalidConfig, claimID)
		}
		if _, err := internalposta.RequiredMethodHash(bind.RequiredMethod.MethodDomain, bind.RequiredMethod.PolicySHA256); err != nil {
			return 0, fmt.Errorf("%w: claim %q required_method: %v", ErrPostaBridgeInvalidConfig, claimID, err)
		}
	}
	return ttl, nil
}

func computeDependencySnapshotDigest(pin dispatchPin) string {
	type canonicalDep struct {
		ID             string `json:"id"`
		Revision       uint64 `json:"revision"`
		EvidenceSHA256 string `json:"evidence_sha256"`
	}
	type canonicalClaim struct {
		ID                  string         `json:"id"`
		Revision            uint64         `json:"revision"`
		EvidenceSHA256      string         `json:"evidence_sha256"`
		Statement           string         `json:"statement"`
		Author              string         `json:"author"`
		Confidence          float64        `json:"confidence"`
		Expiry              string         `json:"expiry"`
		UpdatedAt           string         `json:"updated_at"`
		Dependencies        []string       `json:"dependencies,omitempty"`
		DependencySnapshots []canonicalDep `json:"dependency_snapshots,omitempty"`
	}
	toCanonical := func(id string, c claimPin) canonicalClaim {
		deps := slices.Clone(c.dependencies)
		slices.Sort(deps)
		var snaps []canonicalDep
		for _, depID := range slices.Sorted(maps.Keys(c.dependencySnapshots)) {
			ds := c.dependencySnapshots[depID]
			snaps = append(snaps, canonicalDep{ID: depID, Revision: ds.Revision, EvidenceSHA256: ds.EvidenceSHA256})
		}
		return canonicalClaim{
			ID: id, Revision: c.revision, EvidenceSHA256: c.evidenceSHA256,
			Statement: c.statement, Author: c.author, Confidence: c.confidence,
			Expiry: c.expiry.UTC().Format(time.RFC3339Nano), UpdatedAt: c.updatedAt.UTC().Format(time.RFC3339Nano),
			Dependencies: deps, DependencySnapshots: snaps,
		}
	}
	ancestors := make([]canonicalClaim, 0, len(pin.ancestors))
	for _, ancID := range slices.Sorted(maps.Keys(pin.ancestors)) {
		ancestors = append(ancestors, toCanonical(ancID, pin.ancestors[ancID]))
	}
	b, _ := json.Marshal(struct {
		Domain    string           `json:"domain"`
		Target    canonicalClaim   `json:"target"`
		Ancestors []canonicalClaim `json:"ancestors,omitempty"`
	}{
		Domain:    "nectere/recheck-dep-snapshot/v1",
		Target:    toCanonical(pin.claimID, pin.target),
		Ancestors: ancestors,
	})
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func serializeClaimPin(c claimPin) serializedClaimPin {
	return serializedClaimPin{
		Revision: c.revision, EvidenceSHA256: c.evidenceSHA256, CreatedAt: c.createdAt.UTC(),
		Statement: c.statement, Author: c.author, Confidence: c.confidence,
		Expiry: c.expiry.UTC(), UpdatedAt: c.updatedAt.UTC(),
		Dependencies: slices.Clone(c.dependencies), DependencySnapshots: maps.Clone(c.dependencySnapshots),
	}
}

func deserializeClaimPin(c serializedClaimPin) claimPin {
	return claimPin{
		revision: c.Revision, evidenceSHA256: c.EvidenceSHA256, createdAt: c.CreatedAt.UTC(),
		statement: c.Statement, author: c.Author, confidence: c.Confidence,
		expiry: c.Expiry.UTC(), updatedAt: c.UpdatedAt.UTC(),
		dependencies: slices.Clone(c.Dependencies), dependencySnapshots: maps.Clone(c.DependencySnapshots),
	}
}

func serializeDispatchPin(p dispatchPin) serializedDispatchPin {
	anc := make(map[string]serializedClaimPin, len(p.ancestors))
	for id, cp := range p.ancestors {
		anc[id] = serializeClaimPin(cp)
	}
	return serializedDispatchPin{ClaimID: p.claimID, Target: serializeClaimPin(p.target), Ancestors: anc}
}

func deserializeDispatchPin(p serializedDispatchPin) dispatchPin {
	anc := make(map[string]claimPin, len(p.Ancestors))
	for id, cp := range p.Ancestors {
		anc[id] = deserializeClaimPin(cp)
	}
	return dispatchPin{claimID: p.ClaimID, target: deserializeClaimPin(p.Target), ancestors: anc}
}

func matchesCommittedApply(latest *vestigium.Graph, pin dispatchPin, intent *pendingApplyIntent) bool {
	curr, ok := latest.Get(pin.claimID)
	if !ok || curr.Revision != intent.ExpectedNewRevision || curr.EvidenceSHA256 != intent.Digest {
		return false
	}
	if !slices.Equal(curr.Dependencies, pin.target.dependencies) {
		return false
	}
	for _, depID := range pin.target.dependencies {
		pinnedAnc, ok := pin.ancestors[depID]
		if !ok {
			return false
		}
		gotSnap, ok := curr.DependencySnapshots[depID]
		if !ok || gotSnap.Revision != pinnedAnc.revision || gotSnap.EvidenceSHA256 != pinnedAnc.evidenceSHA256 {
			return false
		}
	}
	return true
}

func (b *PostaRecheckBridge) findDispatchLocked(req PostaRecheckReturn) (*PostaDispatchRecord, error) {
	if req.DedupeKey != "" {
		rec, ok := b.state.Records[req.DedupeKey]
		if !ok || rec == nil {
			return nil, ErrPostaDispatchNotFound
		}
		return rec, nil
	}
	if decoded, err := libposta.DecodeProfile(req.ReplyInvitation); err == nil && decoded.Response != nil {
		for _, rec := range b.state.Records {
			if rec != nil && subtle.ConstantTimeCompare([]byte(rec.EnvelopeDigest), []byte(decoded.Response.OriginalEnvelopeDigest)) == 1 {
				return rec, nil
			}
		}
	}
	return nil, ErrPostaDispatchNotFound
}

func (b *PostaRecheckBridge) verifyReplyBindingLocked(ctx context.Context, rec *PostaDispatchRecord, replyEnv *libposta.Envelope, replyInv libposta.Invitation) (*libposta.ResponseProfile, string, error) {
	if replyEnv == nil {
		return nil, "", fmt.Errorf("%w: nil reply envelope", ErrPostaReturnInvalid)
	}
	if err := replyEnv.ValidateStructure(); err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrPostaReturnInvalid, err)
	}
	origRaw, _, err := b.posta.ReadOutboxSealedBytes(ctx, rec.OutboxID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: load original outbox envelope: %v", ErrPostaReturnInvalid, err)
	}
	origEnv, err := libposta.UnmarshalEnvelopeBounded(origRaw, int(policy.MaxEnvelopeBytes))
	if err != nil {
		return nil, "", fmt.Errorf("%w: decode original envelope: %v", ErrPostaReturnInvalid, err)
	}
	origDigest, err := origEnv.Digest()
	if err != nil || subtle.ConstantTimeCompare([]byte(origDigest), []byte(rec.EnvelopeDigest)) != 1 {
		return nil, "", fmt.Errorf("%w: original envelope digest mismatch", ErrPostaReturnInvalid)
	}
	if replyEnv.SenderID != rec.RecipientContactID ||
		replyEnv.SenderID != origEnv.RecipientID ||
		subtle.ConstantTimeCompare([]byte(replyEnv.SenderFingerprint), []byte(origEnv.RecipientFingerprint)) != 1 {
		return nil, "", fmt.Errorf("%w: reply sender %q is not addressed recipient %q", ErrPostaReturnInvalid, replyEnv.SenderID, rec.RecipientContactID)
	}
	decoded, err := libposta.DecodeProfile(replyInv)
	if err != nil || decoded.Profile != libposta.ProfileResponse || decoded.Response == nil {
		return nil, "", fmt.Errorf("%w: reply must use response.v1 profile", ErrPostaReturnInvalid)
	}
	resp := decoded.Response
	if subtle.ConstantTimeCompare([]byte(resp.OriginalEnvelopeDigest), []byte(rec.EnvelopeDigest)) != 1 {
		return nil, "", fmt.Errorf("%w: original_envelope_digest mismatch", ErrPostaReturnInvalid)
	}
	if resp.OriginalInvitationID != rec.InvitationID {
		return nil, "", fmt.Errorf("%w: original_invitation_id mismatch", ErrPostaReturnInvalid)
	}
	if resp.OriginalProfile != "" && resp.OriginalProfile != libposta.ProfileRecheck {
		return nil, "", fmt.Errorf("%w: original_profile %q is not %q", ErrPostaReturnInvalid, resp.OriginalProfile, libposta.ProfileRecheck)
	}
	origExp, err := time.Parse(time.RFC3339Nano, origEnv.ExpiresAt)
	if err != nil {
		return nil, "", fmt.Errorf("%w: original expires_at invalid", ErrPostaReturnInvalid)
	}
	replyExp, err := time.Parse(time.RFC3339Nano, replyEnv.ExpiresAt)
	if err != nil {
		return nil, "", fmt.Errorf("%w: reply expires_at invalid", ErrPostaReturnInvalid)
	}
	if replyExp.UTC().After(origExp.UTC()) || replyExp.UTC().After(rec.ExpiresAt.UTC()) {
		return nil, "", fmt.Errorf("%w: reply cannot extend original expiry", ErrPostaReturnInvalid)
	}
	if !resp.Expiry.IsZero() && (resp.Expiry.UTC().After(origExp.UTC()) || resp.Expiry.UTC().After(rec.ExpiresAt.UTC())) {
		return nil, "", fmt.Errorf("%w: reply constraint expiry cannot extend original expiry", ErrPostaReturnInvalid)
	}
	replyEnvDigest, err := replyEnv.Digest()
	if err != nil {
		return nil, "", fmt.Errorf("%w: reply digest: %v", ErrPostaReturnInvalid, err)
	}
	return resp, replyEnvDigest, nil
}

func (b *PostaRecheckBridge) scheduleEventumTimersLocked(ctx context.Context, rec *PostaDispatchRecord, now time.Time) ([]ScheduledEventumEvent, error) {
	var scheduled []ScheduledEventumEvent
	emit := func(topic, suffix string, fireAt time.Time) error {
		ev := eventumcontract.Event{
			Schema:      eventumcontract.SchemaEventV1,
			Namespace:   "nectere.posta.recheck",
			Source:      "nectere.recheck-posta-bridge",
			ID:          fmt.Sprintf("ev-%s-%s", suffix, rec.DedupeKey[:24]),
			Type:        topic,
			Subject:     rec.ClaimID,
			OccurredAt:  eventumcontract.FormatUTC(now),
			Correlation: rec.DedupeKey,
			Data: map[string]any{
				"claim_id":      rec.ClaimID,
				"revision":      rec.Revision,
				"fire_at":       eventumcontract.FormatUTC(fireAt),
				"advisory_only": true,
			},
		}
		if err := eventumcontract.ValidateEvent(ev); err != nil {
			return fmt.Errorf("recheck posta bridge: invalid Eventum %s event: %w", topic, err)
		}
		if b.eventumSink != nil {
			if err := b.eventumSink.SchedulePostaEvent(ctx, ev, fireAt.UTC()); err != nil {
				return err
			}
		}
		scheduled = append(scheduled, ScheduledEventumEvent{Event: ev, FireAt: fireAt.UTC()})
		return nil
	}
	if !rec.ReminderAt.IsZero() {
		if err := emit(EventumTopicReminder, "rem", rec.ReminderAt); err != nil {
			return nil, err
		}
		rec.ReminderScheduled = true
	}
	if err := emit(EventumTopicExpiry, "exp", rec.ExpiresAt); err != nil {
		return nil, err
	}
	rec.ExpiryScheduled = true
	if err := b.saveStateLocked(); err != nil {
		return nil, err
	}
	return scheduled, nil
}

func (b *PostaRecheckBridge) loadStateLocked() error {
	raw, err := os.ReadFile(b.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("recheck posta bridge: read state: %w", err)
	}
	var st bridgeStateFile
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		return fmt.Errorf("recheck posta bridge: decode state: %w", err)
	}
	if st.Schema != postaBridgeStateSchema || st.Version != postaBridgeStateVersion {
		return fmt.Errorf("%w: unsupported bridge state schema %q v%d", ErrPostaBridgeInvalidConfig, st.Schema, st.Version)
	}
	if st.Records == nil {
		st.Records = map[string]*PostaDispatchRecord{}
	}
	b.state = st
	return nil
}

func (b *PostaRecheckBridge) saveStateLocked() error {
	dir := filepath.Dir(b.statePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(b.state, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".posta-bridge-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, b.statePath); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
