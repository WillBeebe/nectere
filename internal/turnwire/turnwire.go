// Package turnwire implements the stdlib-only consumer view of the
// ada-conversation/v1 (ada07/v1) loopback HTTP /ask JSON/NDJSON transport.
// It carries only the fields required on the wire and never imports
// ada-conversation or copies engine, detector, provider, caption, or codec logic.
package turnwire

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	// ProtocolVersion is the ada-conversation /ask wire protocol version.
	ProtocolVersion = "ada07/v1"
	// DefaultArm is the frozen S0 baseline arm sent on /ask.
	DefaultArm = "S0"
	// DefaultModel is the default local model identifier when none is specified.
	DefaultModel = "qwen3-1.7b"
	// DefaultSource is the audio source identifier sent on /ask.
	DefaultSource = "mic"
	// DefaultMaxResponseBytes bounds the maximum /ask NDJSON response body read.
	DefaultMaxResponseBytes = 256 << 10

	maxErrorMsgBytes = 160

	// EventHeard carries the recognized user transcript.
	EventHeard = "heard"
	// EventDelta carries an assistant token delta (never command authority).
	EventDelta = "delta"
	// EventPhrase carries an assistant spoken phrase (never command authority).
	EventPhrase = "phrase"
	// EventEnd marks normal stream termination.
	EventEnd = "end"
	// EventError marks terminal stream failure.
	EventError = "error"
)

var (
	// ErrInvalidTransport indicates an unsafe or incomplete local endpoint or missing token.
	ErrInvalidTransport = errors.New("turnwire: invalid local transport")
	// ErrUnauthorized indicates the endpoint rejected the bearer credential (HTTP 401/403).
	ErrUnauthorized = errors.New("turnwire: unauthorized")
	// ErrNonFinalEvent indicates a non-final or draft heard event was encountered.
	ErrNonFinalEvent = errors.New("turnwire: non-final or draft heard event")
	// ErrDuplicateFinal indicates more than one final heard event appeared in the stream.
	ErrDuplicateFinal = errors.New("turnwire: duplicate final heard event")
	// ErrEmptyTranscript indicates no nonempty final heard transcript was present.
	ErrEmptyTranscript = errors.New("turnwire: empty heard transcript")
	// ErrResponseTooLarge indicates the /ask response body exceeded the configured byte limit.
	ErrResponseTooLarge = errors.New("turnwire: response body exceeds limit")
	// ErrMalformedStream indicates the /ask NDJSON response body was syntactically or structurally invalid.
	ErrMalformedStream = errors.New("turnwire: malformed stream")
	// ErrStreamError indicates the /ask NDJSON stream emitted a terminal error event.
	ErrStreamError = errors.New("turnwire: stream error")

	errStreamTurnError = fmt.Errorf("%w (turn_error)", ErrStreamError)

	// knownStreamErrors maps only recognized public ada07/v1 protocol error codes
	// (from ada-conversation/turn/{session,registry,server}.go) to constant errors.
	// Arbitrary provider strings are never interpolated or returned.
	knownStreamErrors = map[string]error{
		"adopted_asr_error":    fmt.Errorf("%w (adopted_asr_error)", ErrStreamError),
		"adopted_stream_error": fmt.Errorf("%w (adopted_stream_error)", ErrStreamError),
		"ask_failed":           fmt.Errorf("%w (ask_failed)", ErrStreamError),
		"asr_error":            fmt.Errorf("%w (asr_error)", ErrStreamError),
		"canceled":             fmt.Errorf("%w (canceled)", ErrStreamError),
		"duplicate_final":      fmt.Errorf("%w (duplicate_final)", ErrStreamError),
		"empty_transcript":     fmt.Errorf("%w (empty_transcript)", ErrStreamError),
		"empty_typed_text":     fmt.Errorf("%w (empty_typed_text)", ErrStreamError),
		"engine_closed":        fmt.Errorf("%w (engine_closed)", ErrStreamError),
		"f1_request_retry":     fmt.Errorf("%w (f1_request_retry)", ErrStreamError),
		"f1_reserve_conflict":  fmt.Errorf("%w (f1_reserve_conflict)", ErrStreamError),
		"fence_capacity_full":  fmt.Errorf("%w (fence_capacity_full)", ErrStreamError),
		"incomplete_draft":     fmt.Errorf("%w (incomplete_draft)", ErrStreamError),
		"invalid_arm":          fmt.Errorf("%w (invalid_arm)", ErrStreamError),
		"invalid_request":      fmt.Errorf("%w (invalid_request)", ErrStreamError),
		"invalid_source":       fmt.Errorf("%w (invalid_source)", ErrStreamError),
		"invalid_wav":          fmt.Errorf("%w (invalid_wav)", ErrStreamError),
		"invalid_wav_encoding": fmt.Errorf("%w (invalid_wav_encoding)", ErrStreamError),
		"llm_error":            fmt.Errorf("%w (llm_error)", ErrStreamError),
		"sink_error":           fmt.Errorf("%w (sink_error)", ErrStreamError),
		"stopped_before_end":   fmt.Errorf("%w (stopped_before_end)", ErrStreamError),
		"turn_stopped":         fmt.Errorf("%w (turn_stopped)", ErrStreamError),
		"unsupported_model":    fmt.Errorf("%w (unsupported_model)", ErrStreamError),
		"unsupported_version":  fmt.Errorf("%w (unsupported_version)", ErrStreamError),
	}
)

// Event is the minimal consumer view of one NDJSON line in an /ask response stream.
type Event struct {
	Type    string
	Text    string
	Code    string
	Final   bool
	IsDraft bool
}

type askRequestWire struct {
	Version string `json:"version"`
	Session string `json:"session"`
	ID      string `json:"id"`
	Arm     string `json:"arm"`
	Model   string `json:"model"`
	Source  string `json:"source"`
	WAV     string `json:"wav"`
	Hint    string `json:"hint,omitempty"`
}

// AskRequest configures one loopback POST /ask call.
type AskRequest struct {
	HTTPClient       *http.Client
	BaseURL          string
	BearerToken      string
	SessionID        string
	TurnID           string
	Model            string
	WAV              []byte
	Hint             string
	FallbackOK       bool
	MaxResponseBytes int
	Start            time.Time
}

// AskResult holds the verified transcript and metadata returned by Ask.
type AskResult struct {
	Text      string
	Model     string
	LatencyMs float64
}

// IsLoopbackHost reports whether host is a loopback hostname or IP address.
func IsLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(strings.Trim(host, "[]")))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// ValidateBaseURL enforces loopback-only http/https transport with no embedded credentials.
// Returned errors are sanitized so raw URLs or embedded secrets are never echoed.
func ValidateBaseURL(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty conversation URL", ErrInvalidTransport)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: malformed conversation URL", ErrInvalidTransport)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("%w: unsupported scheme", ErrInvalidTransport)
	}
	if u.User != nil {
		return "", fmt.Errorf("%w: embedded URL credentials forbidden", ErrInvalidTransport)
	}
	host := u.Hostname()
	if host == "" || !IsLoopbackHost(host) {
		return "", fmt.Errorf("%w: host must be loopback", ErrInvalidTransport)
	}
	return trimmed, nil
}

// ScrubSecret replaces occurrences of secret in msg with "[redacted]".
func ScrubSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[redacted]")
}

func sanitizeMessage(msg, secret string) string {
	s := ScrubSecret(msg, secret)
	var b strings.Builder
	b.Grow(min(len(s), maxErrorMsgBytes))
	for i := 0; i < len(s) && b.Len() < maxErrorMsgBytes; i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(c)
	}
	return strings.TrimSpace(b.String())
}

func streamErrorForCode(code string) error {
	if mapped, ok := knownStreamErrors[strings.TrimSpace(code)]; ok {
		return mapped
	}
	return errStreamTurnError
}

// NewUUID generates an RFC 4122 v4 UUID using crypto/rand.
func NewUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("turnwire.NewUUID: %v", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// ParseNDJSON parses an /ask NDJSON response body into consumer Events.
// The body must be valid UTF-8, and every non-empty line must be a single JSON
// object with a non-empty string "type", no duplicate or case-colliding control
// fields, and no explicit null values for control fields. Per ada07/v1, omitted
// "final" defaults to true; explicit "final": false or "is_draft": true is
// preserved so ExtractHeard rejects it.
func ParseNDJSON(body []byte) ([]Event, error) {
	if !utf8.Valid(body) {
		return nil, fmt.Errorf("%w: invalid UTF-8", ErrMalformedStream)
	}
	var events []Event
	for _, line := range bytes.Split(body, []byte{'\n'}) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		ev, err := parseEventObject(trimmed)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, nil
}

func parseEventObject(line []byte) (Event, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	tok, err := dec.Token()
	if err != nil {
		return Event{}, fmt.Errorf("%w: invalid JSON", ErrMalformedStream)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return Event{}, fmt.Errorf("%w: event must be a JSON object", ErrMalformedStream)
	}

	ev := Event{Final: true}
	seenControl := make(map[string]struct{}, 5)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return Event{}, fmt.Errorf("%w: invalid object key", ErrMalformedStream)
		}
		key, ok := keyTok.(string)
		if !ok {
			return Event{}, fmt.Errorf("%w: non-string object key", ErrMalformedStream)
		}
		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return Event{}, fmt.Errorf("%w: invalid field value", ErrMalformedStream)
		}

		lower := strings.ToLower(key)
		switch lower {
		case "type", "text", "code", "final", "is_draft":
			if _, dup := seenControl[lower]; dup {
				return Event{}, fmt.Errorf("%w: duplicate control field %q", ErrMalformedStream, lower)
			}
			seenControl[lower] = struct{}{}
			if key != lower {
				return Event{}, fmt.Errorf("%w: ambiguous control field casing", ErrMalformedStream)
			}
			if isJSONNull(rawVal) {
				return Event{}, fmt.Errorf("%w: null control field %q", ErrMalformedStream, lower)
			}
			switch lower {
			case "type":
				if err := json.Unmarshal(rawVal, &ev.Type); err != nil {
					return Event{}, fmt.Errorf("%w: invalid type field", ErrMalformedStream)
				}
			case "text":
				if err := json.Unmarshal(rawVal, &ev.Text); err != nil {
					return Event{}, fmt.Errorf("%w: invalid text field", ErrMalformedStream)
				}
			case "code":
				if err := json.Unmarshal(rawVal, &ev.Code); err != nil {
					return Event{}, fmt.Errorf("%w: invalid code field", ErrMalformedStream)
				}
			case "final":
				if err := json.Unmarshal(rawVal, &ev.Final); err != nil {
					return Event{}, fmt.Errorf("%w: invalid final field", ErrMalformedStream)
				}
			case "is_draft":
				if err := json.Unmarshal(rawVal, &ev.IsDraft); err != nil {
					return Event{}, fmt.Errorf("%w: invalid is_draft field", ErrMalformedStream)
				}
			}
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return Event{}, fmt.Errorf("%w: unterminated object", ErrMalformedStream)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return Event{}, fmt.Errorf("%w: expected closing brace", ErrMalformedStream)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Event{}, fmt.Errorf("%w: trailing tokens after event", ErrMalformedStream)
	}
	if strings.TrimSpace(ev.Type) == "" {
		return Event{}, fmt.Errorf("%w: missing event type", ErrMalformedStream)
	}
	return ev, nil
}

// ExtractHeard extracts the single nonempty final non-draft heard transcript.
// Error events fail closed with ErrStreamError mapped only from recognized public
// ada07/v1 protocol codes to constant errors; arbitrary provider text is never
// returned. Assistant delta/phrase outputs carry zero command authority and are ignored.
func ExtractHeard(events []Event) (string, error) {
	var heard string
	found := false
	for _, ev := range events {
		if ev.Type == EventError {
			return "", streamErrorForCode(ev.Code)
		}
		if ev.Type != EventHeard {
			continue
		}
		if !ev.Final || ev.IsDraft {
			return "", ErrNonFinalEvent
		}
		if found {
			return "", ErrDuplicateFinal
		}
		if !utf8.ValidString(ev.Text) || strings.ContainsRune(ev.Text, 0) {
			return "", ErrMalformedStream
		}
		heard = strings.TrimSpace(ev.Text)
		found = true
	}
	if !found || heard == "" {
		return "", ErrEmptyTranscript
	}
	return heard, nil
}

func isPreSendDialUnavailable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// Ask sends a single WAV audio payload to POST {BaseURL}/ask over checked loopback HTTP,
// validates the NDJSON stream, and returns (result, allowFallback, err).
// Fallback is permitted only when req.FallbackOK is true, ctx is still live, and
// the failure is strictly a proven pre-send dial unavailability (request not yet
// written) or an opted-in HTTP 502/503 response.
func Ask(ctx context.Context, req AskRequest) (AskResult, bool, error) {
	baseURL, err := ValidateBaseURL(req.BaseURL)
	if err != nil {
		return AskResult{}, false, err
	}
	token := strings.TrimSpace(req.BearerToken)
	if token == "" {
		return AskResult{}, false, fmt.Errorf("%w: bearer token required for HTTP transport", ErrInvalidTransport)
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = DefaultModel
	}
	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		sid = NewUUID()
	}
	turnID := strings.TrimSpace(req.TurnID)
	if turnID == "" {
		turnID = NewUUID()
	}
	maxBytes := req.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}
	start := req.Start
	if start.IsZero() {
		start = time.Now()
	}
	hc := req.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}

	payload, err := json.Marshal(askRequestWire{
		Version: ProtocolVersion,
		Session: sid,
		ID:      turnID,
		Arm:     DefaultArm,
		Model:   model,
		Source:  DefaultSource,
		WAV:     base64.StdEncoding.EncodeToString(req.WAV),
		Hint:    req.Hint,
	})
	if err != nil {
		return AskResult{}, false, fmt.Errorf("encode ask request: %s", sanitizeMessage(err.Error(), token))
	}

	var wroteRequest atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) {
			wroteRequest.Store(true)
		},
	}
	httpReq, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, baseURL+"/ask", bytes.NewReader(payload))
	if err != nil {
		return AskResult{}, false, fmt.Errorf("build ask request: %s", sanitizeMessage(err.Error(), token))
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+token)

	// Disallow redirects so local audio and Bearer credentials never leave loopback.
	client := *hc
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	resp, err := client.Do(httpReq)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		allowFallback := req.FallbackOK && ctx.Err() == nil && !wroteRequest.Load() && isPreSendDialUnavailable(err)
		return AskResult{Model: model, LatencyMs: elapsed}, allowFallback, fmt.Errorf("ada-conversation HTTP request failed: %s", sanitizeMessage(err.Error(), token))
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return AskResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("%w: HTTP %d", ErrUnauthorized, resp.StatusCode)
	}
	if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusBadGateway {
		return AskResult{Model: model, LatencyMs: elapsed}, req.FallbackOK && ctx.Err() == nil, fmt.Errorf("ada-conversation unavailable: HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AskResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("ada-conversation HTTP %d", resp.StatusCode)
	}

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if readErr != nil {
		return AskResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("read ada-conversation response: %s", sanitizeMessage(readErr.Error(), token))
	}
	if len(raw) > maxBytes {
		return AskResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, maxBytes)
	}

	events, err := ParseNDJSON(raw)
	if err != nil {
		return AskResult{Model: model, LatencyMs: elapsed}, false, fmt.Errorf("parse ada-conversation stream: %w", ErrMalformedStream)
	}
	text, err := ExtractHeard(events)
	if err != nil {
		if errors.Is(err, ErrStreamError) && strings.Contains(err.Error(), token) {
			err = ErrStreamError
		}
		return AskResult{Model: model, LatencyMs: elapsed}, false, err
	}
	return AskResult{
		Text:      text,
		Model:     "ada-conversation/" + model,
		LatencyMs: elapsed,
	}, false, nil
}
