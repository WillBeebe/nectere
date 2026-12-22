package mcp

import (
	"context"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// HeaderBridgeSession carries the stable caller identity minted by the stdio
// nectere-mcp bridge for hosts that never run Nectere lifecycle hooks (for
// example Grok Build, which loads plugin MCP servers but not their PreToolUse
// hooks). The server honors it only on X-Sidecar-Token-authenticated calls and
// only after the signed PreToolUse stamp and the single-use hook ticket have
// both been checked, so hosts that do run hooks keep their per-conversation
// identity. The model never chooses this value: the bridge process sets it.
const HeaderBridgeSession = "X-Nectere-Bridge-Session"

// maxBridgeSessionIDLen bounds the header value accepted as a conversation ID.
const maxBridgeSessionIDLen = 160

type bridgeSessionCtxKey struct{}

// NormalizeBridgeSessionID returns id trimmed when it is a safe, non-synthetic
// conversation identifier ([A-Za-z0-9._:-], at most 160 bytes), or "" otherwise.
func NormalizeBridgeSessionID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" || len(id) > maxBridgeSessionIDLen || activeconv.IsSyntheticConvID(id) {
		return ""
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.', r == ':':
		default:
			return ""
		}
	}
	return id
}

// WithBridgeSession attaches a validated bridge session identity to ctx. Invalid
// or empty identities leave ctx unchanged. Callers must only attach identities
// received on X-Sidecar-Token-authenticated requests.
func WithBridgeSession(ctx context.Context, id string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if id = NormalizeBridgeSessionID(id); id == "" {
		return ctx
	}
	return context.WithValue(ctx, bridgeSessionCtxKey{}, id)
}

func bridgeSessionFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(bridgeSessionCtxKey{}).(string)
	return id
}
