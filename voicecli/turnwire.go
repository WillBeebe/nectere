package voicecli

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/WillBeebe/nectere/v2/internal/turnwire"
)

var (
	// ErrInvalidTransport indicates an unsafe or incomplete local conversation endpoint or missing token.
	ErrInvalidTransport = errors.New("voicecli: invalid local conversation transport")
	// ErrUnauthorized indicates the local conversation endpoint rejected the bearer token (HTTP 401/403).
	ErrUnauthorized = errors.New("voicecli: unauthorized conversation transport")
	// ErrNonFinalEvent indicates a non-final, draft, or non-heard event cannot be treated as a final transcript.
	ErrNonFinalEvent = errors.New("voicecli: non-final or non-heard conversation event")
	// ErrDuplicateFinal indicates more than one final heard event appeared in a single /ask stream.
	ErrDuplicateFinal = errors.New("voicecli: duplicate final heard event")
	// ErrEmptyTranscript indicates a conversation /ask stream contained no nonempty final heard transcript.
	ErrEmptyTranscript = errors.New("voicecli: empty heard transcript")
	// ErrResponseTooLarge indicates the /ask response body exceeded the allowed byte limit.
	ErrResponseTooLarge = errors.New("voicecli: conversation response exceeds limit")
	// ErrMalformedStream indicates the /ask NDJSON response body was invalid.
	ErrMalformedStream = errors.New("voicecli: malformed conversation stream")
	// ErrStreamError indicates the /ask NDJSON stream emitted a terminal error event.
	ErrStreamError = errors.New("voicecli: conversation stream error")
)

// ValidateConversationURL validates that raw is a loopback-only http/https base
// URL with no embedded credentials, returning the trimmed base URL. Returned
// errors are sanitized and never echo raw URLs or embedded secrets.
func ValidateConversationURL(raw string) (string, error) {
	base, err := turnwire.ValidateBaseURL(raw)
	if err != nil {
		return "", mapTurnwireError(err)
	}
	return base, nil
}

// AskLoopback submits a single WAV payload to POST {baseURL}/ask over checked
// loopback HTTP using Nectere's single internal/turnwire implementation. It
// refuses redirects, enforces response limits and strict NDJSON/UTF-8 parsing,
// redacts bearer tokens, and sets allowFallback only on proven pre-send dial
// unavailability or HTTP 502/503 when fallbackOK is true and ctx is live.
func AskLoopback(
	ctx context.Context,
	hc *http.Client,
	baseURL, bearerToken, model, hint string,
	wav []byte,
	fallbackOK bool,
) (text, resolvedModel string, allowFallback bool, err error) {
	if ctx == nil {
		return "", "", false, fmt.Errorf("%w: nil context", ErrInvalidTransport)
	}
	if hc == nil {
		hc = newHTTPClient(nil)
	}
	res, fb, callErr := turnwire.Ask(ctx, turnwire.AskRequest{
		HTTPClient:       hc,
		BaseURL:          baseURL,
		BearerToken:      bearerToken,
		Model:            model,
		WAV:              wav,
		Hint:             hint,
		FallbackOK:       fallbackOK,
		MaxResponseBytes: turnwire.DefaultMaxResponseBytes,
	})
	if callErr != nil {
		return "", res.Model, fb, mapTurnwireError(callErr)
	}
	return res.Text, res.Model, false, nil
}

func mapTurnwireError(err error) error {
	switch {
	case errors.Is(err, turnwire.ErrInvalidTransport):
		return fmt.Errorf("%w: %s", ErrInvalidTransport, err.Error())
	case errors.Is(err, turnwire.ErrUnauthorized):
		return fmt.Errorf("%w: %s", ErrUnauthorized, err.Error())
	case errors.Is(err, turnwire.ErrNonFinalEvent):
		return ErrNonFinalEvent
	case errors.Is(err, turnwire.ErrDuplicateFinal):
		return ErrDuplicateFinal
	case errors.Is(err, turnwire.ErrEmptyTranscript):
		return ErrEmptyTranscript
	case errors.Is(err, turnwire.ErrResponseTooLarge):
		return ErrResponseTooLarge
	case errors.Is(err, turnwire.ErrMalformedStream):
		return ErrMalformedStream
	case errors.Is(err, turnwire.ErrStreamError):
		if err == turnwire.ErrStreamError {
			return ErrStreamError
		}
		return fmt.Errorf("%w: %s", ErrStreamError, err.Error())
	default:
		return err
	}
}
