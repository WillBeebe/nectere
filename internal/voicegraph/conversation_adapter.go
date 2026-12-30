package voicegraph

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnwire"
)

// ErrLocalTranscriberUnavailable indicates a bounded LocalTranscriber failed
// before any transcript commit (for example, a closed local runtime) and may
// fall back to the legacy STT adapter only when FallbackToLegacy is enabled.
var ErrLocalTranscriberUnavailable = errors.New("voicegraph: local transcriber unavailable")

// LocalTranscriber is a bounded, caller-supplied local transcription function
// used in tests or temporary caller shims without exposing engine types or a
// global registry in voicegraph.
type LocalTranscriber func(ctx context.Context, audio []byte, model, hint string) (TranscribeResult, error)

func normalizeAdapterMode(raw, convURL string, hasLocal bool) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case AdapterModeLegacy:
		return AdapterModeLegacy
	case AdapterModeAdaConversation:
		return AdapterModeAdaConversation
	case AdapterModeAuto, "":
		if hasLocal || strings.TrimSpace(convURL) != "" {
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
	base, err := turnwire.ValidateBaseURL(raw)
	if err != nil {
		return "", mapTurnwireError(err)
	}
	return base, nil
}

func mapTurnwireError(err error) error {
	switch {
	case errors.Is(err, turnwire.ErrInvalidTransport):
		return fmt.Errorf("%w: %v", ErrInvalidConversationTransport, err)
	case errors.Is(err, turnwire.ErrUnauthorized):
		return fmt.Errorf("%w: %v", ErrUnauthorizedTurn, err)
	case errors.Is(err, turnwire.ErrNonFinalEvent):
		return ErrNonFinalConversationEvent
	case errors.Is(err, turnwire.ErrDuplicateFinal):
		return turnwire.ErrDuplicateFinal
	case errors.Is(err, turnwire.ErrEmptyTranscript):
		return turnwire.ErrEmptyTranscript
	default:
		return err
	}
}

func (c *AdaClient) transcribeViaAdaConversation(ctx context.Context, audio []byte, modelOverride, prompt string) (TranscribeResult, bool, error) {
	c.mu.RLock()
	localFn := c.localTranscriber
	convURL := c.conversationURL
	convToken := c.conversationToken
	fallbackOK := c.fallbackToLegacy
	hc := c.httpClient
	c.mu.RUnlock()

	start := time.Now()
	model := strings.TrimSpace(modelOverride)
	if model == "" {
		model = turnwire.DefaultModel
	}

	if localFn != nil {
		if err := ctx.Err(); err != nil {
			return TranscribeResult{Model: model}, false, err
		}
		res, err := localFn(ctx, audio, model, prompt)
		elapsed := float64(time.Since(start).Microseconds()) / 1000.0
		if res.Model == "" {
			res.Model = "ada-conversation/" + model
		}
		if res.LatencyMs == 0 {
			res.LatencyMs = elapsed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return TranscribeResult{Model: res.Model, LatencyMs: res.LatencyMs}, false, ctxErr
		}
		if err != nil {
			allowFallback := fallbackOK && errors.Is(err, ErrLocalTranscriberUnavailable)
			return TranscribeResult{Model: res.Model, LatencyMs: res.LatencyMs}, allowFallback, err
		}
		if len(res.Text) > maxAdaResponseBytes || !utf8.ValidString(res.Text) || strings.ContainsRune(res.Text, 0) {
			return TranscribeResult{Model: res.Model, LatencyMs: res.LatencyMs}, false, fmt.Errorf("local transcriber response invalid or exceeds %d bytes", maxAdaResponseBytes)
		}
		res.Text = strings.TrimSpace(res.Text)
		if res.Text == "" {
			return TranscribeResult{Model: res.Model, LatencyMs: res.LatencyMs}, false, turnwire.ErrEmptyTranscript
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

func transcribeWithLoopbackHTTP(
	ctx context.Context,
	hc *http.Client,
	baseURL, bearerToken string,
	audio []byte,
	model, hint string,
	fallbackOK bool,
	start time.Time,
) (TranscribeResult, bool, error) {
	res, fallback, err := turnwire.Ask(ctx, turnwire.AskRequest{
		HTTPClient:       hc,
		BaseURL:          baseURL,
		BearerToken:      bearerToken,
		Model:            model,
		WAV:              audio,
		Hint:             hint,
		FallbackOK:       fallbackOK,
		MaxResponseBytes: maxAdaResponseBytes,
		Start:            start,
	})
	if err != nil {
		return TranscribeResult{Model: res.Model, LatencyMs: res.LatencyMs}, fallback, mapTurnwireError(err)
	}
	return TranscribeResult{
		Text:      res.Text,
		Model:     res.Model,
		LatencyMs: res.LatencyMs,
	}, false, nil
}
