package voicegraph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnwire"
)

const (
	// AdapterModeLegacy uses the original OpenAI-compatible or local whisper.cpp HTTP adapter.
	AdapterModeLegacy = "legacy"
	// AdapterModeAdaConversation routes speech transcription through an optional
	// ada-conversation runtime (transitional in-process engine or checked loopback HTTP transport).
	AdapterModeAdaConversation = "ada-conversation"
	// AdapterModeAuto uses ada-conversation when configured and legacy otherwise.
	AdapterModeAuto = "auto"

	maxAppliedTurnLedger = 2048
	maxHostCaptionBytes  = 4096
)

var (
	// ErrUnauthorizedTurn indicates Nectere rejected operator/session authorization before signing.
	ErrUnauthorizedTurn = errors.New("voicegraph: unauthorized voice turn")
	// ErrDuplicateTurnEffect indicates an approved final turn was already applied and cannot repeat.
	ErrDuplicateTurnEffect = errors.New("voicegraph: duplicate final turn redelivery rejected")
	// ErrInvalidConversationTransport indicates an unsafe or incomplete local ada-conversation endpoint.
	ErrInvalidConversationTransport = errors.New("voicegraph: invalid local ada-conversation transport")
	// ErrNonFinalConversationEvent indicates a non-final/draft/assistant event attempted to commit.
	ErrNonFinalConversationEvent = errors.New("voicegraph: non-final or non-heard conversation event cannot commit")
	// ErrInvalidTurnObservation indicates a malformed, oversized, or out-of-range host observation.
	ErrInvalidTurnObservation = errors.New("voicegraph: invalid turn observation")
	// ErrStaleTurnEpoch indicates an observation or reset targeted a non-current turn epoch.
	ErrStaleTurnEpoch = errors.New("voicegraph: stale turn epoch")
	// ErrStaleTurnRevision indicates a final observation carried a revision older than the latest observed revision.
	ErrStaleTurnRevision = errors.New("voicegraph: stale turn revision")
	// ErrTurnCanceled indicates an observation arrived for an already canceled turn.
	ErrTurnCanceled = errors.New("voicegraph: turn canceled")
	// ErrEmptyTurnCaption indicates a final observation contained only empty or whitespace text.
	ErrEmptyTurnCaption = errors.New("voicegraph: empty turn caption")
	// ErrUncertainTurnOutcome indicates a prior final delivery or response outcome is uncertain;
	// callers must inspect recorded state via InspectTurnOutcome rather than blindly re-submitting.
	ErrUncertainTurnOutcome = errors.New("voicegraph: prior final turn outcome uncertain; inspect recorded state")
)

// ObservationKind classifies a narrow, host-neutral turn observation.
// A partial observation can request preview only; raw runtime events and
// client-supplied grants are excluded from the host boundary.
type ObservationKind string

const (
	ObservationPartial ObservationKind = "partial"
	ObservationFinal   ObservationKind = "final"
	ObservationCancel  ObservationKind = "cancel"
)

func (k ObservationKind) valid() bool {
	return k == ObservationPartial || k == ObservationFinal || k == ObservationCancel
}

// HostTurnObservation is the narrow immutable value crossing from an optional
// capture/transport adapter into Nectere's host turn coordinator.
// It carries only session, turn, epoch, revision, event kind, and transient
// caption text. Swarm, caller, current tasks, continuation binding, and
// authorization grants are derived exclusively by the host.
type HostTurnObservation struct {
	SessionID string
	TurnID    string
	Epoch     uint64
	Revision  int
	Kind      ObservationKind
	Caption   string
}

// TurnAuthRequest describes a Nectere-owned authorization check before signing
// or applying any voice graph frame. Authorization stays strictly in Nectere.
type TurnAuthRequest struct {
	SwarmID       string
	SessionID     string
	TurnID        string
	Epoch         uint64
	Revision      int
	Kind          string
	CallerID      string
	ExistingTasks []string
	Edits         []GraphEdit
}

// TurnAuthorizer validates operator/session authority in Nectere before signing.
type TurnAuthorizer func(ctx context.Context, req TurnAuthRequest) error

// TurnDedupStore optionally provides durable external redelivery suppression
// keyed by Nectere's turn effect key.
type TurnDedupStore interface {
	Seen(key string) bool
	Mark(key string)
}

// HostTurnSummary is a redacted telemetry snapshot of the host coordinator's
// active turn state. Raw caption text is strictly excluded.
type HostTurnSummary struct {
	SessionID        string `json:"session_id"`
	TurnID           string `json:"turn_id"`
	Epoch            uint64 `json:"epoch"`
	HighestRevision  int    `json:"highest_revision"`
	FinalRevision    int    `json:"final_revision"`
	PartialCount     int    `json:"partial_count"`
	StaleCount       int    `json:"stale_count"`
	Finalized        bool   `json:"finalized"`
	Canceled         bool   `json:"canceled"`
	OutcomeUncertain bool   `json:"outcome_uncertain"`
}

// TurnInspection reports read-only recorded host state for recovery after a
// lost response (including durable TurnDedupStore status when configured).
type TurnInspection struct {
	EffectKey        string
	Applied          bool
	Canceled         bool
	Finalized        bool
	OutcomeUncertain bool
	ActiveEpoch      uint64
	ActiveTurnID     string
}

// HostTurnCoordinatorConfig configures a host-only HostTurnCoordinator bound to
// one swarm and pinned VoiceSession.
type HostTurnCoordinatorConfig struct {
	SwarmID       string
	Session       *VoiceSession
	Authorizer    TurnAuthorizer
	DedupStore    TurnDedupStore
	SessionID     string
	TurnID        string
	Epoch         uint64
	RequireReview bool
	MaxHistory    int
}

// HostTurnOutcome summarizes one coordinator step (preview, review-held preview,
// cancel, or committed final).
type HostTurnOutcome struct {
	Kind           string
	Committed      bool
	Duplicate      bool
	Stale          bool
	Canceled       bool
	Uncertain      bool
	ReviewRequired bool
	ReviewReason   string
	EffectKey      string
	Continuation   Continuation
	Frame          FrameResult
	Edits          []GraphEdit
	Summary        HostTurnSummary
}

// HostTurnCoordinator owns Nectere's authoritative voice turn state without
// importing any voice runtime, capture detector, or engine types.
//
// Lock order invariant: callers holding an outer wrapper lock (such as
// ConversationTurnBridge.mu) may acquire c.mu; c.mu may acquire session.mu
// (via VoiceSession.Position, Drafts, Deliver). Neither session nor external
// callbacks may re-enter c.mu.
type HostTurnCoordinator struct {
	mu            sync.Mutex
	swarmID       string
	session       *VoiceSession
	authorizer    TurnAuthorizer
	dedup         TurnDedupStore
	requireReview bool
	maxHistory    int

	sessionID        string
	turnID           string
	epoch            uint64
	hasRevision      bool
	highestRevision  int
	finalRevision    int
	partialCount     int
	staleCount       int
	finalized        bool
	canceled         bool
	outcomeUncertain bool

	previewPos  *Position
	previewCont Continuation
	appliedKeys map[string]struct{}
	appliedSeq  []string
	canceledSet map[string]struct{}
	canceledSeq []string
}

func validateHostTurnID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		ch := id[i]
		if ch <= 0x20 || ch >= 0x7f || ch == '/' || ch == '\\' {
			return false
		}
	}
	return true
}

// NewHostTurnCoordinator constructs a checked host coordinator. It fails closed
// if SwarmID, Session, or Authorizer is missing, if Session is bound to a
// different swarm, or if SessionID/TurnID is malformed.
func NewHostTurnCoordinator(cfg HostTurnCoordinatorConfig) (*HostTurnCoordinator, error) {
	swarmID := strings.TrimSpace(cfg.SwarmID)
	if swarmID == "" || cfg.Session == nil || cfg.Session.SwarmID() != swarmID {
		return nil, fmt.Errorf("%w: swarm and voice session binding mismatch", ErrUnauthorizedTurn)
	}
	if cfg.Authorizer == nil {
		return nil, fmt.Errorf("%w: Nectere authorizer is required", ErrUnauthorizedTurn)
	}
	sessionID := strings.TrimSpace(cfg.SessionID)
	if sessionID == "" {
		sessionID = turnwire.NewUUID()
	}
	turnID := strings.TrimSpace(cfg.TurnID)
	if turnID == "" {
		turnID = turnwire.NewUUID()
	}
	if !validateHostTurnID(sessionID) || !validateHostTurnID(turnID) {
		return nil, ErrInvalidTurnObservation
	}
	epoch := cfg.Epoch
	if epoch == 0 {
		epoch = 1
	}
	maxHist := cfg.MaxHistory
	if maxHist <= 0 {
		maxHist = maxAppliedTurnLedger
	}
	return &HostTurnCoordinator{
		swarmID:         swarmID,
		session:         cfg.Session,
		authorizer:      cfg.Authorizer,
		dedup:           cfg.DedupStore,
		requireReview:   cfg.RequireReview,
		maxHistory:      maxHist,
		sessionID:       sessionID,
		turnID:          turnID,
		epoch:           epoch,
		highestRevision: -1,
		finalRevision:   -1,
		appliedKeys:     make(map[string]struct{}),
		canceledSet:     make(map[string]struct{}),
	}, nil
}

// SessionID returns the pinned host coordinator session identifier.
func (c *HostTurnCoordinator) SessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID
}

// TurnID returns the active host coordinator turn identifier.
func (c *HostTurnCoordinator) TurnID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.turnID
}

// Epoch returns the active host coordinator epoch.
func (c *HostTurnCoordinator) Epoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch
}

// TurnKey returns the canonical effect deduplication key for a turn revision.
func (c *HostTurnCoordinator) TurnKey(turnID string, epoch uint64, revision int) string {
	c.mu.Lock()
	swarmID := c.swarmID
	sessionID := c.sessionID
	c.mu.Unlock()
	return fmt.Sprintf("%s/%s/%s/%d/%d", swarmID, sessionID, turnID, epoch, revision)
}

func (c *HostTurnCoordinator) turnKeyLocked(turnID string, epoch uint64, revision int) string {
	return fmt.Sprintf("%s/%s/%s/%d/%d", c.swarmID, c.sessionID, turnID, epoch, revision)
}

func (c *HostTurnCoordinator) turnCancelKeyLocked(turnID string, epoch uint64) string {
	return fmt.Sprintf("%s/%s/%s/%d", c.swarmID, c.sessionID, turnID, epoch)
}

// Continuation returns the latest verified Nectere preview continuation, if any.
func (c *HostTurnCoordinator) Continuation() Continuation {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.previewCont
}

// Summary returns the redacted host turn summary (strictly zero raw caption text).
func (c *HostTurnCoordinator) Summary() HostTurnSummary {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.summaryLocked()
}

func (c *HostTurnCoordinator) summaryLocked() HostTurnSummary {
	return HostTurnSummary{
		SessionID:        c.sessionID,
		TurnID:           c.turnID,
		Epoch:            c.epoch,
		HighestRevision:  c.highestRevision,
		FinalRevision:    c.finalRevision,
		PartialCount:     c.partialCount,
		StaleCount:       c.staleCount,
		Finalized:        c.finalized,
		Canceled:         c.canceled,
		OutcomeUncertain: c.outcomeUncertain,
	}
}

// MarkResponseLost marks the active turn's final outcome as uncertain after a
// lost reply so subsequent retries fail closed with ErrUncertainTurnOutcome
// until the caller inspects recorded state and advances via ResetTurn.
func (c *HostTurnCoordinator) MarkResponseLost() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outcomeUncertain = true
	c.finalized = true
}

// InspectTurnOutcome returns read-only recorded host state for (turnID, epoch, revision)
// so callers recovering from a lost response can check whether an effect applied.
func (c *HostTurnCoordinator) InspectTurnOutcome(turnID string, epoch uint64, revision int) TurnInspection {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := c.turnKeyLocked(turnID, epoch, revision)
	_, wasCanceled := c.canceledSet[c.turnCancelKeyLocked(turnID, epoch)]
	active := turnID == c.turnID && epoch == c.epoch
	return TurnInspection{
		EffectKey:        key,
		Applied:          c.isAppliedLocked(key),
		Canceled:         wasCanceled || (active && c.canceled),
		Finalized:        active && c.finalized,
		OutcomeUncertain: active && c.outcomeUncertain,
		ActiveEpoch:      c.epoch,
		ActiveTurnID:     c.turnID,
	}
}

// ResetTurn advances the coordinator to a strictly higher epoch and fresh turn ID.
// If this coordinator still holds an open preview binding, ResetTurn first closes
// only its own verified preview continuation (never a foreign writer's replacement);
// if closing fails with a non-stale error (such as ErrVoiceBusy), the preview
// binding and current epoch are preserved so the caller can retry cleanup.
// Bounded dedup and cancel ledgers are preserved across resets.
func (c *HostTurnCoordinator) ResetTurn(nextEpoch uint64, nextTurnID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nextEpoch <= c.epoch {
		return ErrStaleTurnEpoch
	}
	nextTurnID = strings.TrimSpace(nextTurnID)
	if nextTurnID == "" {
		nextTurnID = turnwire.NewUUID()
	}
	if !validateHostTurnID(nextTurnID) {
		return ErrInvalidTurnObservation
	}
	if c.previewCont.DraftID != "" {
		if _, err := c.cancelOwnPreviewLocked(context.Background(), "turn reset"); err != nil && !errors.Is(err, ErrVoiceStale) {
			return err
		}
	}
	c.epoch = nextEpoch
	c.turnID = nextTurnID
	c.hasRevision = false
	c.highestRevision = -1
	c.finalRevision = -1
	c.partialCount = 0
	c.staleCount = 0
	c.finalized = false
	c.canceled = false
	c.outcomeUncertain = false
	c.previewPos = nil
	c.previewCont = Continuation{}
	return nil
}

// Observe evaluates one narrow immutable HostTurnObservation under host-derived
// identity (callerID), task snapshot (existingTasks), and continuation binding (expected).
//
// Invariants:
//   - ObservationPartial can request preview ("part") only with apply=nil and Committed=false.
//   - A stale continuation (expected != open preview, or non-empty expected with no open preview)
//     fails closed with ErrVoiceStale; a stale "end" never becomes an independent "say".
//   - Raw caption text is transient and never stored in HostTurnSummary or ledgers.
//   - Once a final commits (or its outcome is uncertain), duplicate finals fail closed with zero effects.
func (c *HostTurnCoordinator) Observe(
	ctx context.Context,
	callerID string,
	obs HostTurnObservation,
	expected Continuation,
	existingTasks []string,
	apply func(FrameResult),
) (HostTurnOutcome, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return HostTurnOutcome{Summary: c.summaryLocked()}, err
	}
	if _, canceled := c.canceledSet[c.turnCancelKeyLocked(c.turnID, c.epoch)]; canceled || c.canceled {
		return HostTurnOutcome{Canceled: true, Summary: c.summaryLocked()}, ErrTurnCanceled
	}
	if (obs.SessionID != "" && obs.SessionID != c.sessionID) || (obs.TurnID != "" && obs.TurnID != c.turnID) {
		return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, ErrVoiceStale
	}
	if obs.Epoch > 0 && obs.Epoch != c.epoch {
		return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, ErrStaleTurnEpoch
	}
	if !obs.Kind.valid() || obs.Revision < 0 || len(obs.Caption) > maxHostCaptionBytes || !utf8.ValidString(obs.Caption) || strings.ContainsRune(obs.Caption, 0) {
		return HostTurnOutcome{Summary: c.summaryLocked()}, ErrInvalidTurnObservation
	}

	effectKey := c.turnKeyLocked(c.turnID, c.epoch, obs.Revision)
	if obs.Kind == ObservationFinal || obs.Kind == ObservationCancel {
		if c.outcomeUncertain {
			return HostTurnOutcome{
				Uncertain: true,
				EffectKey: effectKey,
				Summary:   c.summaryLocked(),
			}, ErrUncertainTurnOutcome
		}
	}
	if obs.Kind == ObservationFinal {
		if c.isAppliedLocked(effectKey) {
			return HostTurnOutcome{
				Duplicate: true,
				EffectKey: effectKey,
				Summary:   c.summaryLocked(),
			}, ErrDuplicateTurnEffect
		}
	}

	pos := c.session.Position()
	if c.previewPos != nil && c.previewCont != (Continuation{}) {
		if expected != c.previewCont {
			return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, ErrVoiceStale
		}
	} else if expected != (Continuation{}) {
		// Never convert a stale continuation ("end") into an independent "say".
		return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, ErrVoiceStale
	}

	kind := "say"
	switch obs.Kind {
	case ObservationPartial:
		kind = "part"
	case ObservationCancel:
		kind = "cancel"
	case ObservationFinal:
		if c.previewCont.DraftID != "" {
			kind = "end"
		}
	}
	if err := pos.Check(kind, expected); err != nil {
		return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, err
	}

	tasksCopy := slices.Clone(existingTasks)
	edits := ParseSpokenEdits(obs.Caption, tasksCopy)
	isCancelDraft := obs.Kind == ObservationFinal && strings.TrimSpace(obs.Caption) != "" && len(edits) == 1 && edits[0].Op == "cancel_draft"
	authKind := kind
	if isCancelDraft {
		authKind = "cancel"
	}

	authReq := TurnAuthRequest{
		SwarmID:       c.swarmID,
		SessionID:     c.sessionID,
		TurnID:        c.turnID,
		Epoch:         c.epoch,
		Revision:      obs.Revision,
		Kind:          authKind,
		CallerID:      strings.TrimSpace(callerID),
		ExistingTasks: tasksCopy,
		Edits:         cloneEdits(edits),
	}
	if err := c.authorizer(ctx, authReq); err != nil {
		return HostTurnOutcome{Summary: c.summaryLocked()}, fmt.Errorf("%w: %v", ErrUnauthorizedTurn, err)
	}

	if c.finalized {
		if obs.Kind == ObservationFinal || obs.Kind == ObservationCancel {
			if c.outcomeUncertain {
				return HostTurnOutcome{Uncertain: true, EffectKey: effectKey, Summary: c.summaryLocked()}, ErrUncertainTurnOutcome
			}
			return HostTurnOutcome{Duplicate: true, EffectKey: effectKey, Summary: c.summaryLocked()}, ErrDuplicateTurnEffect
		}
		if obs.Kind == ObservationPartial {
			c.staleCount++
			return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, nil
		}
	}
	if c.hasRevision && obs.Revision < c.highestRevision {
		c.staleCount++
		if obs.Kind == ObservationPartial {
			return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, nil
		}
		return HostTurnOutcome{Stale: true, Summary: c.summaryLocked()}, ErrStaleTurnRevision
	}
	if obs.Kind == ObservationFinal && strings.TrimSpace(obs.Caption) == "" {
		return HostTurnOutcome{Summary: c.summaryLocked()}, ErrEmptyTurnCaption
	}

	if obs.Kind == ObservationCancel || isCancelDraft {
		out, err := c.cancelLocked(ctx, obs.Caption)
		if obs.Kind == ObservationFinal && out.Canceled {
			c.hasRevision = true
			c.highestRevision = obs.Revision
			c.finalRevision = obs.Revision
			c.finalized = true
			out.Summary = c.summaryLocked()
		}
		return out, err
	}

	if obs.Kind == ObservationPartial {
		frame, err := c.session.Deliver(ctx, pos, "part", edits, nil)
		if err != nil {
			return HostTurnOutcome{Summary: c.summaryLocked()}, err
		}
		c.hasRevision = true
		c.highestRevision = obs.Revision
		c.partialCount++
		c.previewPos = c.session.Position()
		c.previewCont = frame.Continuation
		return HostTurnOutcome{
			Kind:         frame.Kind,
			Committed:    false,
			Continuation: frame.Continuation,
			Frame:        frame,
			Edits:        frame.Edits,
			Summary:      c.summaryLocked(),
		}, nil
	}

	if c.requireReview {
		var reviewReason string
		if err := CheckSpokenDraft(edits, slices.Clone(tasksCopy)); err != nil {
			reviewReason = err.Error()
		} else if !SafeSpokenMatch(edits, c.session.Drafts()) {
			reviewReason = "final requires confirmation matching preview"
		}
		if reviewReason != "" {
			frame, err := c.session.Deliver(ctx, pos, "part", edits, nil)
			if err != nil {
				return HostTurnOutcome{Summary: c.summaryLocked()}, err
			}
			c.hasRevision = true
			c.highestRevision = obs.Revision
			c.partialCount++
			c.previewPos = c.session.Position()
			c.previewCont = frame.Continuation
			return HostTurnOutcome{
				Kind:           frame.Kind,
				Committed:      false,
				ReviewRequired: true,
				ReviewReason:   reviewReason,
				Continuation:   frame.Continuation,
				Frame:          frame,
				Edits:          frame.Edits,
				Summary:        c.summaryLocked(),
			}, nil
		}
	}

	var effectRan bool
	deliverCompleted := false
	defer func() {
		if !deliverCompleted {
			c.outcomeUncertain = true
			c.finalized = true
			c.hasRevision = true
			if obs.Revision > c.highestRevision {
				c.highestRevision = obs.Revision
			}
			c.finalRevision = obs.Revision
			c.previewPos = nil
			c.previewCont = Continuation{}
		}
	}()

	frame, err := c.session.Deliver(ctx, pos, kind, edits, func(f FrameResult) {
		if !f.Commit || f.Pending || f.FrameID == "" {
			return
		}
		if c.isAppliedLocked(effectKey) {
			return
		}
		c.markAppliedLocked(effectKey)
		effectRan = true
		if apply != nil {
			apply(f)
		}
	})
	deliverCompleted = true
	if err != nil {
		preSignRefusal := !effectRan && (errors.Is(err, ErrVoiceBusy) || errors.Is(err, ErrVoiceStale) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
		if !preSignRefusal {
			c.outcomeUncertain = true
			c.finalized = true
			c.hasRevision = true
			c.highestRevision = obs.Revision
			c.finalRevision = obs.Revision
			c.previewPos = nil
			c.previewCont = Continuation{}
		}
		return HostTurnOutcome{Uncertain: c.outcomeUncertain, Summary: c.summaryLocked()}, err
	}
	c.hasRevision = true
	c.highestRevision = obs.Revision
	c.finalRevision = obs.Revision
	c.finalized = true
	c.previewPos = nil
	c.previewCont = Continuation{}
	return HostTurnOutcome{
		Kind:         frame.Kind,
		Committed:    effectRan && frame.Commit,
		EffectKey:    effectKey,
		Continuation: frame.Continuation,
		Frame:        frame,
		Edits:        frame.Edits,
		Summary:      c.summaryLocked(),
	}, nil
}

// cancelOwnPreviewLocked verifies that c.previewCont is still the active draft on
// c.session before delivering a cancel on that same Position so another writer's
// replacement draft is never canceled.
//
// On success or ErrVoiceStale (our draft is no longer live), the local preview
// binding is cleared. On any other failure (e.g. context.Canceled or ErrVoiceBusy),
// the local preview binding is preserved so the caller can retry cleanup.
// Caller must hold c.mu.
func (c *HostTurnCoordinator) cancelOwnPreviewLocked(ctx context.Context, reason string) (FrameResult, error) {
	if c.previewCont.DraftID == "" {
		return FrameResult{}, nil
	}
	pos := c.session.Position()
	if err := pos.Check("cancel", c.previewCont); err != nil {
		if errors.Is(err, ErrVoiceStale) {
			c.previewPos = nil
			c.previewCont = Continuation{}
		}
		return FrameResult{}, err
	}
	frame, err := c.session.Deliver(ctx, pos, "cancel", []GraphEdit{{Op: "cancel_draft", Reason: reason}}, nil)
	if err != nil {
		if errors.Is(err, ErrVoiceStale) {
			c.previewPos = nil
			c.previewCont = Continuation{}
		}
		return FrameResult{}, err
	}
	c.previewPos = nil
	c.previewCont = Continuation{}
	return frame, nil
}

// DiscardPreview cancels only this coordinator's open preview draft (verified via
// pos.Check against c.previewCont on the same Position). If another writer replaced
// the session draft, DiscardPreview leaves the foreign draft intact, clears the
// stale local binding, and returns ErrVoiceStale. If delivery fails (e.g. canceled
// ctx), the binding is preserved so cleanup can be retried, including after CancelTurn.
func (c *HostTurnCoordinator) DiscardPreview(ctx context.Context, reason string) (HostTurnOutcome, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.previewCont.DraftID == "" {
		return HostTurnOutcome{Kind: "cancel", Summary: c.summaryLocked()}, nil
	}
	frame, err := c.cancelOwnPreviewLocked(ctx, reason)
	if err != nil {
		return HostTurnOutcome{
			Kind:    "cancel",
			Stale:   errors.Is(err, ErrVoiceStale),
			Summary: c.summaryLocked(),
		}, err
	}
	return HostTurnOutcome{
		Kind:         frame.Kind,
		Committed:    false,
		Continuation: frame.Continuation,
		Frame:        frame,
		Edits:        frame.Edits,
		Summary:      c.summaryLocked(),
	}, nil
}

// CancelTurn permanently cancels the active turn (blocking subsequent observations
// with ErrTurnCanceled) and attempts to cancel only this coordinator's own open
// preview draft. A foreign writer's replacement draft is never canceled (returns
// ErrVoiceStale with Canceled=true). If delivery fails due to ctx/busy, the preview
// binding is preserved so the caller can later call DiscardPreview, CancelTurn, or
// ResetTurn for cleanup while finals remain permanently blocked.
func (c *HostTurnCoordinator) CancelTurn(ctx context.Context, reason string) (HostTurnOutcome, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cancelLocked(ctx, reason)
}

func (c *HostTurnCoordinator) cancelLocked(ctx context.Context, reason string) (HostTurnOutcome, error) {
	if c.finalized && !c.canceled {
		if c.outcomeUncertain {
			return HostTurnOutcome{Uncertain: true, Summary: c.summaryLocked()}, ErrUncertainTurnOutcome
		}
		return HostTurnOutcome{Duplicate: true, Summary: c.summaryLocked()}, ErrDuplicateTurnEffect
	}
	c.canceled = true
	c.markCanceledLocked(c.turnCancelKeyLocked(c.turnID, c.epoch))
	out := HostTurnOutcome{
		Kind:     "cancel",
		Canceled: true,
		Summary:  c.summaryLocked(),
	}
	if c.previewCont.DraftID != "" {
		frame, err := c.cancelOwnPreviewLocked(ctx, reason)
		if err != nil {
			out.Stale = errors.Is(err, ErrVoiceStale)
			out.Summary = c.summaryLocked()
			return out, err
		}
		out.Frame = frame
		out.Edits = frame.Edits
		out.Continuation = frame.Continuation
		out.Summary = c.summaryLocked()
	}
	return out, nil
}

func (c *HostTurnCoordinator) isAppliedLocked(key string) bool {
	if _, ok := c.appliedKeys[key]; ok {
		return true
	}
	if c.dedup != nil && c.dedup.Seen(key) {
		return true
	}
	return false
}

func (c *HostTurnCoordinator) markAppliedLocked(key string) {
	if _, exists := c.appliedKeys[key]; !exists {
		if len(c.appliedSeq) >= c.maxHistory {
			evict := c.appliedSeq[0]
			c.appliedSeq = c.appliedSeq[1:]
			delete(c.appliedKeys, evict)
		}
		c.appliedKeys[key] = struct{}{}
		c.appliedSeq = append(c.appliedSeq, key)
	}
	if c.dedup != nil {
		c.dedup.Mark(key)
	}
}

func (c *HostTurnCoordinator) markCanceledLocked(key string) {
	if _, exists := c.canceledSet[key]; exists {
		return
	}
	if len(c.canceledSeq) >= c.maxHistory {
		evict := c.canceledSeq[0]
		c.canceledSeq = c.canceledSeq[1:]
		delete(c.canceledSet, evict)
	}
	c.canceledSet[key] = struct{}{}
	c.canceledSeq = append(c.canceledSeq, key)
}
