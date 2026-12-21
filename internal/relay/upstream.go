package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

var (
	// ErrPeerDenied indicates the target Comlink peer is not permitted by relay policy.
	ErrPeerDenied = errors.New("relay: peer not in allowed_peers")
	// ErrUpstreamUnavailable indicates no MCP upstream is configured or reachable.
	ErrUpstreamUnavailable = errors.New("relay: upstream unavailable")
)

// CallContext conveys authenticated relay caller metadata to an Upstream.
type CallContext struct {
	UserID              string
	SessionID           string
	ConvID              string
	Peer                string
	ClientID            string
	Resource            string
	Scopes              []string
	AllowedPeers        []string
	EnforceAllowedPeers bool
}

// EffectiveConvID returns CallContext.ConvID when non-empty, or derives the
// deterministic synthetic RelayConvID(UserID, SessionID).
func (c CallContext) EffectiveConvID() string {
	if conv := strings.TrimSpace(c.ConvID); conv != "" {
		return conv
	}
	return RelayConvID(c.UserID, c.SessionID)
}

// WakeEvent represents an asynchronous swarm wake notification delivered to
// connected MCP SSE subscribers.
type WakeEvent struct {
	Peer         string `json:"peer,omitempty"`
	SwarmID      string `json:"swarm_id"`
	MemberName   string `json:"member_name"`
	ConvID       string `json:"conv_id,omitempty"`
	HostKind     string `json:"host_kind,omitempty"`
	Seq          uint64 `json:"seq,omitempty"`
	Reason       string `json:"reason,omitempty"`
	ActionPrompt string `json:"action_prompt,omitempty"`
	Urgent       bool   `json:"urgent,omitempty"`
}

// UpstreamRPCError captures a structured JSON-RPC error returned by an upstream.
type UpstreamRPCError struct {
	Code    int
	Message string
}

func (e *UpstreamRPCError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("upstream rpc error (%d): %s", e.Code, e.Message)
}

// Upstream abstracts the execution and wake-subscription backend behind /mcp
// and /peers/{peer}/mcp.
type Upstream interface {
	CallTool(ctx context.Context, call CallContext, toolName string, args map[string]any) (mcp.CallResult, error)
	SubscribeWakes(ctx context.Context, call CallContext) (<-chan WakeEvent, func(), error)
	Close() error
}

// RelayConvID returns a deterministic synthetic relay conversation ID of the form
// "relay:<userID>:<shortSHA256>".
func RelayConvID(userID, sessionID string) string {
	cleanUser := sanitizeRelayConvSegment(userID)
	if cleanUser == "" {
		cleanUser = "user"
	}
	cleanSess := strings.TrimSpace(sessionID)
	sum := sha256.Sum256([]byte(cleanUser + "\x00" + cleanSess))
	shortHex := hex.EncodeToString(sum[:])[:12]
	return activeconv.RelayConvIDPrefix + cleanUser + ":" + shortHex
}

func sanitizeRelayConvSegment(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c <= 0x20 || c == 0x7f {
			b.WriteByte('_')
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// StripCallerFields returns a shallow-cloned non-nil map with all _caller_*
// reserved authentication fields removed (case-insensitively and including
// nested Arguments maps when present) without mutating args.
func StripCallerFields(args map[string]any) map[string]any {
	if len(args) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(args))
	for k, v := range args {
		normKey := strings.ToLower(strings.TrimSpace(k))
		if strings.HasPrefix(normKey, "_caller_") {
			continue
		}
		if sub, ok := v.(map[string]any); ok && strings.EqualFold(strings.TrimSpace(k), "arguments") {
			out[k] = StripCallerFields(sub)
			continue
		}
		out[k] = v
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
