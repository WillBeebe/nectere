package relay

import (
	"encoding/json"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

// AuditEvent describes one structured JSON audit record written by the relay.
// Callers must never place raw bearer tokens, OAuth auth codes, PKCE
// verifiers, client secrets, cookies, or swarm session tokens into any field.
type AuditEvent struct {
	Timestamp string         `json:"ts"`
	Event     string         `json:"event"`
	Status    string         `json:"status,omitempty"`
	Method    string         `json:"method,omitempty"`
	Path      string         `json:"path,omitempty"`
	HTTPCode  int            `json:"http_status,omitempty"`
	UserID    string         `json:"user_id,omitempty"`
	ClientID  string         `json:"client_id,omitempty"`
	SessionID string         `json:"session_id,omitempty"`
	ConvID    string         `json:"conv_id,omitempty"`
	Peer      string         `json:"peer,omitempty"`
	Resource  string         `json:"resource,omitempty"`
	Tool      string         `json:"tool,omitempty"`
	SwarmID   string         `json:"swarm_id,omitempty"`
	ClientIP  string         `json:"client_ip,omitempty"`
	Origin    string         `json:"origin,omitempty"`
	Protocol  string         `json:"protocol_version,omitempty"`
	ErrorCode string         `json:"error_code,omitempty"`
	Detail    string         `json:"detail,omitempty"`
	Extra     map[string]any `json:"extra,omitempty"`
}

// AuditLogger writes single-line JSON audit records safely across goroutines
// while scrubbing sensitive keys and token substrings before output.
type AuditLogger struct {
	mu  sync.Mutex
	out io.Writer
}

// NewAuditLogger creates a structured JSON audit logger writing to out (stderr
// when out is nil).
func NewAuditLogger(out io.Writer) *AuditLogger {
	if out == nil {
		out = os.Stderr
	}
	return &AuditLogger{out: out}
}

// Log scrubs and writes one JSON-encoded AuditEvent line.
func (l *AuditLogger) Log(ev AuditEvent) {
	if l == nil {
		return
	}
	if ev.Timestamp == "" {
		ev.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if ev.Path != "" {
		ev.Path = scrubAuditPath(ev.Path)
	}
	if ev.Detail != "" {
		ev.Detail = scrubSecretText(ev.Detail)
	}
	if len(ev.Extra) > 0 {
		ev.Extra = scrubAuditMap(ev.Extra)
	}

	line, err := json.Marshal(ev)
	if err != nil {
		return
	}
	line = append(line, '\n')

	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.out
	if out == nil {
		out = os.Stderr
	}
	_, _ = out.Write(line)
}

var (
	bearerPattern     = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*`)
	querySecretKV     = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|client_secret|code_verifier|session_token|sidecar_token|authorization|token|code|secret)=([^&\s"']+)`)
	sensitiveKeyExact = map[string]struct{}{
		"code":                {},
		"authorization":       {},
		"cookie":              {},
		"set-cookie":          {},
		"x-sidecar-token":     {},
		"x-nectere-conv-sig":  {},
		"client_secret":       {},
		"code_verifier":       {},
		"code_challenge":      {},
		"access_token":        {},
		"refresh_token":       {},
		"id_token":            {},
		"session_token":       {},
		"hmac_key":            {},
		"sidecar_token":       {},
		"oauth_client_secret": {},
	}
)

func isSensitiveAuditKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if _, exact := sensitiveKeyExact[lower]; exact {
		return true
	}
	for _, needle := range []string{
		"secret", "token", "password", "verifier", "authorization",
		"cookie", "signature", "private_key", "credential", "hmac",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func scrubAuditPath(raw string) string {
	idx := strings.IndexByte(raw, '?')
	if idx < 0 {
		return raw
	}
	pathOnly := raw[:idx]
	queryRaw := raw[idx+1:]
	vals, err := url.ParseQuery(queryRaw)
	if err != nil {
		return pathOnly + "?[REDACTED]"
	}
	for k := range vals {
		if isSensitiveAuditKey(k) || strings.EqualFold(k, "state") {
			vals.Set(k, "[REDACTED]")
		}
	}
	encoded := vals.Encode()
	if encoded == "" {
		return pathOnly
	}
	return pathOnly + "?" + encoded
}

func scrubSecretText(s string) string {
	if s == "" {
		return ""
	}
	s = bearerPattern.ReplaceAllString(s, "Bearer [REDACTED]")
	s = querySecretKV.ReplaceAllString(s, "$1=[REDACTED]")
	return s
}

func scrubAuditMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		if isSensitiveAuditKey(k) {
			out[k] = "[REDACTED]"
			continue
		}
		switch typed := v.(type) {
		case map[string]any:
			out[k] = scrubAuditMap(typed)
		case []any:
			out[k] = scrubAuditSlice(typed)
		case []string:
			cp := make([]string, len(typed))
			for i, item := range typed {
				cp[i] = scrubSecretText(item)
			}
			out[k] = cp
		case string:
			out[k] = scrubSecretText(typed)
		default:
			out[k] = v
		}
	}
	return out
}

func scrubAuditSlice(in []any) []any {
	out := make([]any, len(in))
	for i, item := range in {
		switch typed := item.(type) {
		case map[string]any:
			out[i] = scrubAuditMap(typed)
		case []any:
			out[i] = scrubAuditSlice(typed)
		case string:
			out[i] = scrubSecretText(typed)
		default:
			out[i] = item
		}
	}
	return out
}
