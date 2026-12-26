package voicegraph

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adarelay "github.com/WillBeebe/ada-conversation/relay"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

const (
	// AdapterModeLegacy uses the original OpenAI-compatible or local whisper.cpp HTTP adapter.
	AdapterModeLegacy = "legacy"
	// AdapterModeAdaConversation routes speech transcription through github.com/WillBeebe/ada-conversation
	// (either an injected in-process turn.Engine or a checked loopback ada07/v1 HTTP transport).
	AdapterModeAdaConversation = "ada-conversation"
	// AdapterModeAuto uses ada-conversation when configured and legacy otherwise.
	AdapterModeAuto = "auto"

	maxAppliedTurnLedger = 2048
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
)

func normalizeAdapterMode(raw, convURL string, eng *adaturn.Engine) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case AdapterModeLegacy:
		return AdapterModeLegacy
	case AdapterModeAdaConversation:
		return AdapterModeAdaConversation
	case AdapterModeAuto, "":
		if eng != nil || strings.TrimSpace(convURL) != "" {
			return AdapterModeAdaConversation
		}
		return AdapterModeLegacy
	default:
		return AdapterModeLegacy
	}
}

// AdapterMode reports the active speech adapter mode ("legacy" or "ada-conversation").
func (c *AdaClient) AdapterMode() string {
	if c == nil {
		return AdapterModeLegacy
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.adapterMode == "" {
		return AdapterModeLegacy
	}
	return c.adapterMode
}

// UsingAdaConversation reports whether TranscribeAudio currently routes via ada-conversation.
func (c *AdaClient) UsingAdaConversation() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.adapterMode == AdapterModeAdaConversation
}

// UseLegacyAdapter rolls the client back cleanly to the existing legacy STT adapter.
func (c *AdaClient) UseLegacyAdapter() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.adapterMode = AdapterModeLegacy
	c.mu.Unlock()
}

// ValidateConversationBaseURL enforces loopback-only local transport with no
// embedded credentials for ada-conversation HTTP endpoints.
func ValidateConversationBaseURL(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty conversation URL", ErrInvalidConversationTransport)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: parse URL: %v", ErrInvalidConversationTransport, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("%w: unsupported scheme %q", ErrInvalidConversationTransport, u.Scheme)
	}
	if u.User != nil {
		return "", fmt.Errorf("%w: embedded URL credentials forbidden", ErrInvalidConversationTransport)
	}
	host := u.Hostname()
	if host == "" || !adarelay.IsLoopbackHost(host) {
		return "", fmt.Errorf("%w: host %q must be loopback", ErrInvalidConversationTransport, host)
	}
	return trimmed, nil
}

// ExtractVerifiedHeardTranscript extracts the single verified final heard
// transcript from ada-conversation StreamEvents. Drafts, non-final frames, and
// assistant LLM delta/phrase outputs carry zero command authority and are ignored.
func ExtractVerifiedHeardTranscript(events []adaturn.StreamEvent) (string, error) {
	var heard string
	found := false
	for _, ev := range events {
		if ev.Type == adaturn.EventError {
			code := strings.TrimSpace(ev.Code)
			if code == "" {
				code = "turn_error"
			}
			return "", fmt.Errorf("ada-conversation turn error (%s)", code)
		}
		if ev.Type != adaturn.EventHeard {
			continue
		}
		if !ev.Final || ev.IsDraft {
			return "", ErrNonFinalConversationEvent
		}
		if found {
			return "", adaturn.ErrDuplicateFinal
		}
		heard = strings.TrimSpace(ev.Text)
		found = true
	}
	if !found || heard == "" {
		return "", adaturn.ErrEmptyTranscript
	}
	return heard, nil
}

func scrubSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[redacted]")
}

func (c *AdaClient) transcribeViaAdaConversation(ctx context.Context, audio []byte, modelOverride, prompt string) (TranscribeResult, bool, error) {
	c.mu.RLock()
	eng := c.conversationEngine
	convURL := c.conversationURL
	convToken := c.conversationToken
	fallbackOK := c.fallbackToLegacy
	hc := c.httpClient
	c.mu.RUnlock()

	start := time.Now()
	model := strings.TrimSpace(modelOverride)
	if model == "" {
		model = adaturn.DefaultQwenModelID
	}

	if eng != nil {
		res, err := transcribeWithEngine(ctx, eng, audio, model, prompt, start)
		if err != nil {
			allowFallback := fallbackOK && errors.Is(err, adaturn.ErrEngineClosed)
			return res, allowFallback, err
		}
		return res, false, nil
	}

	baseURL, err := ValidateConversationBaseURL(convURL)
	if err != nil {
		return TranscribeResult{}, false, err
	}
	if strings.TrimSpace(convToken) == "" {
		return TranscribeResult{}, false, fmt.Errorf("%w: bearer token required for HTTP transport", ErrInvalidConversationTransport)
	}
	if hc == nil {
		hc = sharedVoiceHTTPClient
	}
	return transcribeWithLoopbackHTTP(ctx, hc, baseURL, convToken, audio, model, prompt, fallbackOK, start)
}

func transcribeWithEngine(ctx context.Context, eng *adaturn.Engine, audio []byte, model, hint string, start time.Time) (TranscribeResult, error) {
	sid, _, _ := eng.NewSession("nectere-voice")
	if sid == "" {
		return TranscribeResult{Model: model}, adaturn.ErrEngineClosed
	}
	defer func() {
		_, _ = eng.Clear(sid)
	}()
	eng.SetF2Readiness(sid, true, nil)

	turnID := adaturn.NewUUID()
	var events []adaturn.StreamEvent
	tel, err := eng.Ask(ctx, adaturn.AskRequest{
		Version:   adaturn.ProtocolVersion,
		UserID:    "nectere-voice",
		SessionID: sid,
		TurnID:    turnID,
		Arm:       adacap.ArmS0,
		Model:     model,
		Source:    "mic",
		WAV:       audio,
		Hint:      hint,
	}, func(ev adaturn.StreamEvent) error {
		events = append(events, ev)
		return nil
	})
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("ada-conversation ask failed: %w", err)
	}
	if auditErr := adaturn.AuditTurnTelemetry(tel); auditErr != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("ada-conversation telemetry audit failed: %w", auditErr)
	}
	text, err := ExtractVerifiedHeardTranscript(events)
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, err
	}
	return TranscribeResult{
		Text:      text,
		Model:     "ada-conversation/" + model,
		LatencyMs: elapsed,
	}, nil
}

func transcribeWithLoopbackHTTP(
	ctx context.Context,
	hc *http.Client,
	baseURL, bearerToken string,
	audio []byte,
	model, hint string,
	fallbackOK bool,
	start time.Time,
) (TranscribeResult, bool, error) {
	sid := adaturn.NewUUID()
	turnID := adaturn.NewUUID()
	payload, err := json.Marshal(struct {
		Version string `json:"version"`
		Session string `json:"session"`
		ID      string `json:"id"`
		Arm     string `json:"arm"`
		Model   string `json:"model"`
		Source  string `json:"source"`
		WAV     string `json:"wav"`
		Hint    string `json:"hint,omitempty"`
	}{
		Version: adaturn.ProtocolVersion,
		Session: sid,
		ID:      turnID,
		Arm:     string(adacap.ArmS0),
		Model:   model,
		Source:  "mic",
		WAV:     base64.StdEncoding.EncodeToString(audio),
		Hint:    hint,
	})
	if err != nil {
		return TranscribeResult{}, false, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/ask", bytes.NewReader(payload))
	if err != nil {
		return TranscribeResult{}, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearerToken)

	// Disallow redirects so local audio and Bearer credentials never leave loopback.
	client := *hc
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	resp, err := client.Do(req)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		allowFallback := fallbackOK && ctx.Err() == nil
		return TranscribeResult{Model: model, LatencyMs: elapsed}, allowFallback, fmt.Errorf("ada-conversation HTTP request failed: %s", scrubSecret(err.Error(), bearerToken))
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAdaResponseBytes))
	if readErr != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("read ada-conversation response: %w", readErr)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("%w: HTTP %d", ErrUnauthorizedTurn, resp.StatusCode)
	}
	if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusBadGateway {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fallbackOK, fmt.Errorf("ada-conversation unavailable: HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("ada-conversation HTTP %d", resp.StatusCode)
	}

	events, err := adaturn.ParseNDJSON(raw)
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("parse ada-conversation stream: %w", err)
	}
	text, err := ExtractVerifiedHeardTranscript(events)
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, false, err
	}
	return TranscribeResult{
		Text:      text,
		Model:     "ada-conversation/" + model,
		LatencyMs: elapsed,
	}, false, nil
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

// ConversationTurnBridgeConfig binds a reusable ada-conversation turn lifecycle
// to one Nectere VoiceSession without delegating parsing, swarm selection,
// preview continuation binding, signed approvals, or graph effects.
type ConversationTurnBridgeConfig struct {
	SwarmID        string
	Session        *VoiceSession
	Authorizer     TurnAuthorizer
	DedupStore     TurnDedupStore
	SessionID      string
	TurnID         string
	Epoch          uint64
	AudioAdapter   *AdaClient
	DetectorConfig *adacap.Config
}

// TurnOutcome summarizes one bridge step (preview, cancel, or committed final).
type TurnOutcome struct {
	Kind         string
	Committed    bool
	Duplicate    bool
	Stale        bool
	Canceled     bool
	EffectKey    string
	Continuation Continuation
	Frame        FrameResult
	Edits        []GraphEdit
	Summary      adaturn.CaptionSummary
}

// ConversationTurnBridge adapts ada-conversation capture/turn/caption events
// into Nectere's signed VoiceSession + ParseSpokenEdits + operator authorization
// boundary. Partial, canceled, stale, unauthorized, and redelivered inputs
// always produce zero host effects.
type ConversationTurnBridge struct {
	mu           sync.Mutex
	swarmID      string
	session      *VoiceSession
	authorizer   TurnAuthorizer
	dedup        TurnDedupStore
	audioAdapter *AdaClient
	detector     *adacap.Detector

	sessionID   string
	turnID      string
	epoch       uint64
	window      *adaturn.CaptionWindow
	previewPos  *Position
	previewCont Continuation
	appliedKeys map[string]struct{}
	appliedSeq  []string
	canceledSet map[string]struct{}
}

// NewConversationTurnBridge constructs a checked Nectere bridge bound to one
// swarm and VoiceSession. It fails closed if SwarmID, Session, or Authorizer is missing.
func NewConversationTurnBridge(cfg ConversationTurnBridgeConfig) (*ConversationTurnBridge, error) {
	swarmID := strings.TrimSpace(cfg.SwarmID)
	if swarmID == "" || cfg.Session == nil || cfg.Session.SwarmID() != swarmID {
		return nil, fmt.Errorf("%w: swarm and voice session binding mismatch", ErrUnauthorizedTurn)
	}
	if cfg.Authorizer == nil {
		return nil, fmt.Errorf("%w: Nectere authorizer is required", ErrUnauthorizedTurn)
	}
	sessionID := strings.TrimSpace(cfg.SessionID)
	if sessionID == "" {
		sessionID = adaturn.NewUUID()
	}
	turnID := strings.TrimSpace(cfg.TurnID)
	if turnID == "" {
		turnID = adaturn.NewUUID()
	}
	epoch := cfg.Epoch
	if epoch == 0 {
		epoch = 1
	}
	win, err := adaturn.NewCaptionWindow(sessionID, turnID, epoch)
	if err != nil {
		return nil, err
	}
	var det *adacap.Detector
	if cfg.DetectorConfig != nil {
		det, err = adacap.NewDetector(*cfg.DetectorConfig)
		if err != nil {
			return nil, err
		}
	}
	return &ConversationTurnBridge{
		swarmID:      swarmID,
		session:      cfg.Session,
		authorizer:   cfg.Authorizer,
		dedup:        cfg.DedupStore,
		audioAdapter: cfg.AudioAdapter,
		detector:     det,
		sessionID:    sessionID,
		turnID:       turnID,
		epoch:        epoch,
		window:       win,
		appliedKeys:  make(map[string]struct{}),
		canceledSet:  make(map[string]struct{}),
	}, nil
}

// TurnKey returns the canonical effect deduplication key for a turn revision.
func (b *ConversationTurnBridge) TurnKey(turnID string, epoch uint64, revision int) string {
	return fmt.Sprintf("%s/%s/%s/%d/%d", b.swarmID, b.sessionID, turnID, epoch, revision)
}

func (b *ConversationTurnBridge) turnCancelKey(turnID string, epoch uint64) string {
	return fmt.Sprintf("%s/%s/%s/%d", b.swarmID, b.sessionID, turnID, epoch)
}

// ResetTurn advances the bridge to a fresh turn ID and monotonically higher
// epoch, clearing any open preview binding while preserving the redelivery ledger.
func (b *ConversationTurnBridge) ResetTurn(nextEpoch uint64, nextTurnID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if nextEpoch <= b.epoch {
		return adaturn.ErrStaleEpoch
	}
	if strings.TrimSpace(nextTurnID) == "" {
		nextTurnID = adaturn.NewUUID()
	}
	if err := b.window.Reset(nextEpoch, nextTurnID); err != nil {
		return err
	}
	b.epoch = nextEpoch
	b.turnID = nextTurnID
	b.previewPos = nil
	b.previewCont = Continuation{}
	return nil
}

// Continuation returns the latest verified Nectere preview continuation, if any.
func (b *ConversationTurnBridge) Continuation() Continuation {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.previewCont
}

// TelemetrySummary returns the redacted ada-conversation caption summary.
func (b *ConversationTurnBridge) TelemetrySummary() adaturn.CaptionSummary {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.window.TelemetrySummary()
}

// ObserveCaption processes one interim (Partial=true) or final (Partial=false)
// caption update from ada-conversation.
func (b *ConversationTurnBridge) ObserveCaption(
	ctx context.Context,
	callerID string,
	update adaturn.CaptionUpdate,
	expected Continuation,
	existingTasks []string,
	apply func(FrameResult),
) (TurnOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return TurnOutcome{Summary: b.window.TelemetrySummary()}, err
	}
	if _, canceled := b.canceledSet[b.turnCancelKey(b.turnID, b.epoch)]; canceled {
		return TurnOutcome{Canceled: true, Summary: b.window.TelemetrySummary()}, adaturn.ErrTurnStopped
	}
	if update.Epoch > 0 && update.Epoch != b.epoch {
		return TurnOutcome{Stale: true, Summary: b.window.TelemetrySummary()}, adaturn.ErrStaleEpoch
	}
	if update.Revision < 0 || len(update.Text) > adaturn.MaxCaptionBytes || !utf8.ValidString(update.Text) || strings.ContainsRune(update.Text, 0) {
		return TurnOutcome{Summary: b.window.TelemetrySummary()}, adaturn.ErrInvalidRequest
	}

	effectKey := b.TurnKey(b.turnID, b.epoch, update.Revision)
	if !update.Partial && b.isAppliedLocked(effectKey) {
		return TurnOutcome{
			Duplicate: true,
			EffectKey: effectKey,
			Summary:   b.window.TelemetrySummary(),
		}, ErrDuplicateTurnEffect
	}

	pos := b.session.Position()
	if b.previewPos != nil && b.previewCont != (Continuation{}) {
		if expected != b.previewCont {
			return TurnOutcome{Stale: true, Summary: b.window.TelemetrySummary()}, ErrVoiceStale
		}
	} else if expected != (Continuation{}) {
		return TurnOutcome{Stale: true, Summary: b.window.TelemetrySummary()}, ErrVoiceStale
	}

	kind := "say"
	if update.Partial {
		kind = "part"
	} else if b.previewCont.DraftID != "" {
		kind = "end"
	}
	if err := pos.Check(kind, expected); err != nil {
		return TurnOutcome{Stale: true, Summary: b.window.TelemetrySummary()}, err
	}

	edits := ParseSpokenEdits(update.Text, existingTasks)
	isCancelDraft := !update.Partial && strings.TrimSpace(update.Text) != "" && len(edits) == 1 && edits[0].Op == "cancel_draft"
	authKind := kind
	if isCancelDraft {
		authKind = "cancel"
	}

	authReq := TurnAuthRequest{
		SwarmID:       b.swarmID,
		SessionID:     b.sessionID,
		TurnID:        b.turnID,
		Epoch:         b.epoch,
		Revision:      update.Revision,
		Kind:          authKind,
		CallerID:      strings.TrimSpace(callerID),
		ExistingTasks: existingTasks,
		Edits:         cloneEdits(edits),
	}
	if err := b.authorizer(ctx, authReq); err != nil {
		return TurnOutcome{Summary: b.window.TelemetrySummary()}, fmt.Errorf("%w: %v", ErrUnauthorizedTurn, err)
	}

	dec, err := b.window.Observe(update)
	if err != nil {
		if errors.Is(err, adaturn.ErrDuplicateFinal) {
			return TurnOutcome{Duplicate: true, EffectKey: effectKey, Summary: b.window.TelemetrySummary()}, ErrDuplicateTurnEffect
		}
		stale := errors.Is(err, adaturn.ErrStaleEpoch) || errors.Is(err, adaturn.ErrStaleRevision)
		return TurnOutcome{Stale: stale, Summary: b.window.TelemetrySummary()}, err
	}
	if !dec.Accepted {
		return TurnOutcome{Stale: dec.Stale, Summary: b.window.TelemetrySummary()}, nil
	}

	if isCancelDraft {
		return b.cancelLocked(ctx, update.Text)
	}

	if update.Partial || !dec.CommittedFinal {
		frame, err := b.session.Deliver(ctx, pos, "part", edits, nil)
		if err != nil {
			return TurnOutcome{Summary: b.window.TelemetrySummary()}, err
		}
		b.previewPos = b.session.Position()
		b.previewCont = frame.Continuation
		return TurnOutcome{
			Kind:         frame.Kind,
			Committed:    false,
			Continuation: frame.Continuation,
			Frame:        frame,
			Edits:        frame.Edits,
			Summary:      b.window.TelemetrySummary(),
		}, nil
	}

	var effectRan bool
	frame, err := b.session.Deliver(ctx, pos, kind, edits, func(f FrameResult) {
		if !f.Commit || f.Pending || f.FrameID == "" {
			return
		}
		if b.isAppliedLocked(effectKey) {
			return
		}
		b.markAppliedLocked(effectKey)
		effectRan = true
		if apply != nil {
			apply(f)
		}
	})
	if err != nil {
		return TurnOutcome{Summary: b.window.TelemetrySummary()}, err
	}
	b.previewPos = nil
	b.previewCont = Continuation{}
	return TurnOutcome{
		Kind:         frame.Kind,
		Committed:    effectRan && frame.Commit,
		EffectKey:    effectKey,
		Continuation: frame.Continuation,
		Frame:        frame,
		Edits:        frame.Edits,
		Summary:      b.window.TelemetrySummary(),
	}, nil
}

// ObserveStreamEvent bridges one outward ada-conversation StreamEvent into the
// Nectere turn bridge. Only EventHeard with Final=true && !IsDraft can commit;
// assistant delta/phrase outputs and draft frames are rejected fail-closed.
func (b *ConversationTurnBridge) ObserveStreamEvent(
	ctx context.Context,
	callerID string,
	ev adaturn.StreamEvent,
	expected Continuation,
	existingTasks []string,
	apply func(FrameResult),
) (TurnOutcome, error) {
	if ev.Type != adaturn.EventHeard || !ev.Final || ev.IsDraft {
		return TurnOutcome{Summary: b.TelemetrySummary()}, ErrNonFinalConversationEvent
	}
	return b.ObserveCaption(ctx, callerID, adaturn.CaptionUpdate{
		Epoch:    b.currentEpoch(),
		Revision: ev.Revision,
		Text:     ev.Text,
		Partial:  false,
	}, expected, existingTasks, apply)
}

func (b *ConversationTurnBridge) currentEpoch() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.epoch
}

// SubmitAudioTurn runs canonical WAV audio through the configured AudioAdapter
// and delivers the verified transcript through Nectere's authorization + signing
// boundary. Partial=true opens/updates a preview with zero effects.
func (b *ConversationTurnBridge) SubmitAudioTurn(
	ctx context.Context,
	callerID string,
	wav []byte,
	revision int,
	partial bool,
	expected Continuation,
	existingTasks []string,
	apply func(FrameResult),
) (TurnOutcome, error) {
	b.mu.Lock()
	adapter := b.audioAdapter
	epoch := b.epoch
	b.mu.Unlock()

	if adapter == nil {
		return TurnOutcome{}, errors.New("voicegraph: audio adapter not configured")
	}
	prompt := "Tasks: " + strings.Join(existingTasks, ", ")
	tr, err := adapter.TranscribeAudio(ctx, wav, "utterance.wav", "", prompt)
	if err != nil {
		return TurnOutcome{}, err
	}
	return b.ObserveCaption(ctx, callerID, adaturn.CaptionUpdate{
		Epoch:    epoch,
		Revision: revision,
		Text:     tr.Text,
		Partial:  partial,
	}, expected, existingTasks, apply)
}

// ProcessCaptureChunk feeds 20 ms-aligned float32 audio samples into the
// canonical ada-conversation/capture.Detector and routes emitted events into
// Nectere's preview/cancel/final boundary without delegating command authority.
func (b *ConversationTurnBridge) ProcessCaptureChunk(
	ctx context.Context,
	callerID string,
	chunk []float32,
	existingTasks []string,
	apply func(FrameResult),
) ([]TurnOutcome, error) {
	b.mu.Lock()
	det := b.detector
	b.mu.Unlock()
	if det == nil {
		return nil, errors.New("voicegraph: capture detector not configured")
	}
	events, err := det.ProcessChunk(chunk)
	if err != nil {
		return nil, err
	}
	var outcomes []TurnOutcome
	for _, ev := range events {
		switch ev.Kind {
		case adacap.EventPreview:
			out, err := b.SubmitAudioTurn(ctx, callerID, ev.WAV, ev.Revision, true, b.Continuation(), existingTasks, nil)
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		case adacap.EventRevoke:
			out, err := b.DiscardPreview(ctx, "capture revoke")
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		case adacap.EventFinal:
			out, err := b.SubmitAudioTurn(ctx, callerID, ev.WAV, ev.Revision, false, b.Continuation(), existingTasks, apply)
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		}
	}
	return outcomes, nil
}

// DiscardPreview cancels an open Nectere preview draft when capture revokes
// speculative audio, leaving the turn open for a higher revision final.
func (b *ConversationTurnBridge) DiscardPreview(ctx context.Context, reason string) (TurnOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.previewCont.DraftID == "" {
		return TurnOutcome{Kind: "cancel", Summary: b.window.TelemetrySummary()}, nil
	}
	pos := b.session.Position()
	frame, err := b.session.Deliver(ctx, pos, "cancel", []GraphEdit{{Op: "cancel_draft", Reason: reason}}, nil)
	if err != nil {
		return TurnOutcome{Summary: b.window.TelemetrySummary()}, err
	}
	b.previewPos = nil
	b.previewCont = Continuation{}
	return TurnOutcome{
		Kind:         frame.Kind,
		Committed:    false,
		Continuation: frame.Continuation,
		Frame:        frame,
		Edits:        frame.Edits,
		Summary:      b.window.TelemetrySummary(),
	}, nil
}

// CancelTurn permanently cancels the active turn window and clears any open
// Nectere preview draft. Subsequent finals for the same (turnID, epoch) fail
// closed with ErrTurnStopped and zero effects.
func (b *ConversationTurnBridge) CancelTurn(ctx context.Context, reason string) (TurnOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cancelLocked(ctx, reason)
}

func (b *ConversationTurnBridge) cancelLocked(ctx context.Context, reason string) (TurnOutcome, error) {
	b.window.Cancel()
	b.canceledSet[b.turnCancelKey(b.turnID, b.epoch)] = struct{}{}
	out := TurnOutcome{
		Kind:     "cancel",
		Canceled: true,
		Summary:  b.window.TelemetrySummary(),
	}
	if b.previewCont.DraftID != "" {
		pos := b.session.Position()
		frame, err := b.session.Deliver(ctx, pos, "cancel", []GraphEdit{{Op: "cancel_draft", Reason: reason}}, nil)
		b.previewPos = nil
		b.previewCont = Continuation{}
		if err != nil {
			return out, err
		}
		out.Frame = frame
		out.Edits = frame.Edits
		out.Continuation = frame.Continuation
	}
	return out, nil
}

func (b *ConversationTurnBridge) isAppliedLocked(key string) bool {
	if _, ok := b.appliedKeys[key]; ok {
		return true
	}
	if b.dedup != nil && b.dedup.Seen(key) {
		return true
	}
	return false
}

func (b *ConversationTurnBridge) markAppliedLocked(key string) {
	if len(b.appliedSeq) >= maxAppliedTurnLedger {
		evict := b.appliedSeq[0]
		b.appliedSeq = b.appliedSeq[1:]
		delete(b.appliedKeys, evict)
	}
	b.appliedKeys[key] = struct{}{}
	b.appliedSeq = append(b.appliedSeq, key)
	if b.dedup != nil {
		b.dedup.Mark(key)
	}
}
