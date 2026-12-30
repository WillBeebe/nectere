// Package driver implements the optional enhanced voice capture and
// transcription adapter for github.com/WillBeebe/nectere/voice, wiring
// Nectere's public voicecli contract to github.com/WillBeebe/ada-conversation.
//
// This package holds zero host authority: it never receives Nectere
// credentials, target swarm IDs, draft continuations, or raw graph executors,
// and it never imports github.com/WillBeebe/nectere/v2/internal/... packages.
package driver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/voicecli"
)

const (
	// DefaultModel is the default local ada-conversation model identifier.
	DefaultModel = adaturn.DefaultQwenModelID
	// DefaultMaxHistory bounds per-session and per-bridge turn ledger sizes.
	DefaultMaxHistory = 2048

	maxTrackedEngineEvents = 64
)

var (
	// ErrEngineUnavailable reports that an in-process ada-conversation engine is
	// nil or closed before any transcript commit; callers may fall back to legacy
	// audio upload only when FallbackToLegacy is explicitly opted in and ctx is live.
	ErrEngineUnavailable = errors.New("driver: ada-conversation engine unavailable")
	// ErrDuplicateTurnEffect reports a duplicate or in-flight final submission for
	// an already-recorded turn or effect key.
	ErrDuplicateTurnEffect = errors.New("driver: duplicate turn effect")
)

// TranscribeResult holds a single verified final heard transcript from
// ada-conversation (either in-process Engine or checked loopback HTTP /ask).
type TranscribeResult struct {
	Text      string
	Model     string
	LatencyMs float64
}

// ValidateURL validates raw as a loopback-only http/https base URL with no
// embedded credentials, delegating directly to voicecli's single turnwire
// implementation.
func ValidateURL(raw string) (string, error) {
	return voicecli.ValidateConversationURL(raw)
}

// ExtractVerifiedHeardTranscript extracts the single nonempty, valid-UTF-8,
// final non-draft EventHeard transcript from ada-conversation stream events.
// Assistant delta/phrase outputs and EventEnd carry zero command authority and
// are ignored. EventError fails closed with constant voicecli.ErrStreamError
// without echoing arbitrary provider text or codes.
func ExtractVerifiedHeardTranscript(events []adaturn.StreamEvent) (string, error) {
	var heard string
	found := false
	for _, ev := range events {
		if ev.Type == adaturn.EventError {
			return "", voicecli.ErrStreamError
		}
		if ev.Type != adaturn.EventHeard {
			continue
		}
		if !ev.Final || ev.IsDraft {
			return "", voicecli.ErrNonFinalEvent
		}
		if found {
			return "", fmt.Errorf("%w: %w", voicecli.ErrDuplicateFinal, adaturn.ErrDuplicateFinal)
		}
		if len(ev.Text) > adaturn.MaxCaptionBytes || !utf8.ValidString(ev.Text) || strings.ContainsRune(ev.Text, 0) {
			return "", voicecli.ErrMalformedStream
		}
		heard = strings.TrimSpace(ev.Text)
		found = true
	}
	if !found || heard == "" {
		return "", fmt.Errorf("%w: %w", voicecli.ErrEmptyTranscript, adaturn.ErrEmptyTranscript)
	}
	return heard, nil
}

// TranscribeWithEngine runs a single WAV payload through an in-process
// ada-conversation/turn.Engine, auditing turn telemetry and enforcing
// post-callback cancellation and single-final heard validation.
//
// allowFallback is true only when fallbackOK is true, ctx is still live, and
// the engine is unavailable or closed before any commit.
func TranscribeWithEngine(
	ctx context.Context,
	eng *adaturn.Engine,
	audio []byte,
	model, hint string,
	fallbackOK bool,
) (TranscribeResult, bool, error) {
	if ctx == nil {
		return TranscribeResult{}, false, fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	resolvedModel := strings.TrimSpace(model)
	if resolvedModel == "" {
		resolvedModel = DefaultModel
	}
	if err := ctx.Err(); err != nil {
		return TranscribeResult{Model: resolvedModel}, false, err
	}
	if eng == nil {
		return TranscribeResult{Model: resolvedModel}, fallbackOK, ErrEngineUnavailable
	}
	if len(audio) == 0 {
		return TranscribeResult{Model: resolvedModel}, false, fmt.Errorf("%w: empty WAV payload", adaturn.ErrInvalidRequest)
	}

	start := time.Now()
	sid, _, _ := eng.NewSession("nectere-voice")
	if sid == "" {
		elapsed := float64(time.Since(start).Microseconds()) / 1000.0
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed},
			fallbackOK && ctx.Err() == nil,
			fmt.Errorf("%w: %w", ErrEngineUnavailable, adaturn.ErrEngineClosed)
	}
	defer func() {
		_, _ = eng.Clear(sid)
	}()
	eng.SetF2Readiness(sid, true, nil)

	turnID := adaturn.NewUUID()
	events := make([]adaturn.StreamEvent, 0, 2)
	tel, err := eng.Ask(ctx, adaturn.AskRequest{
		Version:   adaturn.ProtocolVersion,
		UserID:    "nectere-voice",
		SessionID: sid,
		TurnID:    turnID,
		Arm:       adacap.ArmS0,
		Model:     resolvedModel,
		Source:    "mic",
		WAV:       audio,
		Hint:      hint,
	}, func(ev adaturn.StreamEvent) error {
		switch ev.Type {
		case adaturn.EventHeard, adaturn.EventError:
			if len(events) >= maxTrackedEngineEvents {
				return voicecli.ErrResponseTooLarge
			}
			events = append(events, ev)
		}
		return nil
	})
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0

	// Discard any captured transcript if the caller's context expired during Ask.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, false, ctxErr
	}
	if err != nil {
		if errors.Is(err, adaturn.ErrEngineClosed) {
			return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed},
				fallbackOK && ctx.Err() == nil,
				fmt.Errorf("%w: %w", ErrEngineUnavailable, err)
		}
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, false, fmt.Errorf("ada-conversation ask failed: %w", err)
	}
	if auditErr := adaturn.AuditTurnTelemetry(tel); auditErr != nil {
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, false, fmt.Errorf("ada-conversation telemetry audit failed: %w", auditErr)
	}
	text, err := ExtractVerifiedHeardTranscript(events)
	if err != nil {
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, false, err
	}
	return TranscribeResult{
		Text:      text,
		Model:     "ada-conversation/" + resolvedModel,
		LatencyMs: elapsed,
	}, false, nil
}

// TranscriberConfig configures a Transcriber backed either by an in-process
// ada-conversation Engine or by Nectere's shared loopback voicecli.AskLoopback.
type TranscriberConfig struct {
	Mode              string
	Rollback          bool
	FallbackToLegacy  bool
	ConversationURL   string
	ConversationToken string
	Engine            *adaturn.Engine
	HTTPClient        *http.Client
}

// Transcriber routes WAV transcription either to an in-process Engine or to
// Nectere's single shared loopback wire client (voicecli.AskLoopback), with
// thread-safe explicit rollback to legacy mode.
type Transcriber struct {
	mu                sync.RWMutex
	mode              string
	fallbackToLegacy  bool
	conversationURL   string
	conversationToken string
	engine            *adaturn.Engine
	httpClient        *http.Client
}

// NewTranscriber constructs a Transcriber. Rollback always selects legacy mode;
// otherwise explicit legacy selects legacy, explicit ada-conversation selects
// ada-conversation, and empty mode enables ada-conversation only when Engine or
// ConversationURL is supplied.
func NewTranscriber(cfg TranscriberConfig) *Transcriber {
	mode := voicecli.AdapterModeLegacy
	if !cfg.Rollback {
		switch strings.ToLower(strings.TrimSpace(cfg.Mode)) {
		case voicecli.AdapterModeLegacy:
			mode = voicecli.AdapterModeLegacy
		case voicecli.AdapterModeAdaConversation:
			mode = voicecli.AdapterModeAdaConversation
		case "":
			if cfg.Engine != nil || strings.TrimSpace(cfg.ConversationURL) != "" {
				mode = voicecli.AdapterModeAdaConversation
			}
		}
	}
	return &Transcriber{
		mode:              mode,
		fallbackToLegacy:  cfg.FallbackToLegacy,
		conversationURL:   cfg.ConversationURL,
		conversationToken: cfg.ConversationToken,
		engine:            cfg.Engine,
		httpClient:        cfg.HTTPClient,
	}
}

// Mode returns the currently active adapter mode (legacy or ada-conversation).
func (t *Transcriber) Mode() string {
	if t == nil {
		return voicecli.AdapterModeLegacy
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.mode == "" {
		return voicecli.AdapterModeLegacy
	}
	return t.mode
}

// UsingAdaConversation reports whether Transcribe currently uses ada-conversation.
func (t *Transcriber) UsingAdaConversation() bool {
	return t.Mode() == voicecli.AdapterModeAdaConversation
}

// UseLegacy pins this Transcriber to legacy mode (reversible only by building a
// new Transcriber).
func (t *Transcriber) UseLegacy() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.mode = voicecli.AdapterModeLegacy
	t.mu.Unlock()
}

// Transcribe transcribes audio via ada-conversation when active. When in legacy
// mode it returns ErrEngineUnavailable with allowFallback=true (when ctx is live)
// and zero contact with ada-conversation.
func (t *Transcriber) Transcribe(ctx context.Context, audio []byte, model, hint string) (TranscribeResult, bool, error) {
	if ctx == nil {
		return TranscribeResult{}, false, fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	if t == nil {
		return TranscribeResult{}, ctx.Err() == nil, ErrEngineUnavailable
	}
	t.mu.RLock()
	mode := t.mode
	fallbackOK := t.fallbackToLegacy
	convURL := t.conversationURL
	convToken := t.conversationToken
	eng := t.engine
	hc := t.httpClient
	t.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return TranscribeResult{}, false, err
	}
	if mode != voicecli.AdapterModeAdaConversation {
		return TranscribeResult{}, true, ErrEngineUnavailable
	}
	if eng != nil {
		return TranscribeWithEngine(ctx, eng, audio, model, hint, fallbackOK)
	}
	start := time.Now()
	text, resolvedModel, allowFallback, err := voicecli.AskLoopback(ctx, hc, convURL, convToken, model, hint, audio, fallbackOK)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if ctxErr := ctx.Err(); ctxErr != nil {
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, false, ctxErr
	}
	if err != nil {
		return TranscribeResult{Model: resolvedModel, LatencyMs: elapsed}, allowFallback, scrubTokenErr(err, convToken)
	}
	return TranscribeResult{
		Text:      text,
		Model:     resolvedModel,
		LatencyMs: elapsed,
	}, false, nil
}

func scrubToken(msg, token string) string {
	for _, s := range []string{token, strings.TrimSpace(token)} {
		if s == "" {
			continue
		}
		msg = strings.ReplaceAll(msg, s, "[REDACTED]")
	}
	return msg
}

type redactedError struct {
	msg   string
	cause error
}

func (e redactedError) Error() string { return e.msg }
func (e redactedError) Unwrap() error { return e.cause }

func scrubTokenErr(err error, token string) error {
	if err == nil {
		return nil
	}
	trimmed := strings.TrimSpace(token)
	if (token == "" || !strings.Contains(err.Error(), token)) && (trimmed == "" || !strings.Contains(err.Error(), trimmed)) {
		return err
	}
	return redactedError{msg: scrubToken(err.Error(), token), cause: err}
}

// boundedSet maintains a FIFO-bounded set of string keys to keep turn ledgers
// strictly bounded in long-running microphone sessions.
type boundedSet struct {
	limit int
	items map[string]struct{}
	order []string
}

func newBoundedSet(limit int) *boundedSet {
	if limit <= 0 {
		limit = DefaultMaxHistory
	}
	return &boundedSet{
		limit: limit,
		items: make(map[string]struct{}),
	}
}

func (s *boundedSet) has(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.items[key]
	return ok
}

func (s *boundedSet) add(key string) {
	if s == nil {
		return
	}
	if _, exists := s.items[key]; exists {
		return
	}
	if len(s.order) >= s.limit {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.items, oldest)
	}
	s.items[key] = struct{}{}
	s.order = append(s.order, key)
}

func (s *boundedSet) remove(key string) {
	if s == nil {
		return
	}
	if _, exists := s.items[key]; !exists {
		return
	}
	delete(s.items, key)
	for i, existing := range s.order {
		if existing == key {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
}
