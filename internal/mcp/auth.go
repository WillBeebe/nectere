// Package mcp implements Nectere's zero-dependency MCP JSON-RPC 2.0 tool
// schema, HMAC caller-identity anti-spoofing, shared runtime discovery, and
// sidecar tool dispatch into internal/swarm.
package mcp

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	CallerConvField    = activeconv.CallerConvField
	CallerStepField    = activeconv.CallerStepField
	CallerSigField     = activeconv.CallerSigField
	PreviousTokenGrace = activeconv.PreviousTokenGrace
)

// ErrInvalidCallerSig is returned when an MCP tool call carries a forged or
// mismatched HMAC caller identity stamp.
var ErrInvalidCallerSig = activeconv.ErrInvalidCallerSig

// RuntimeInfo is written by dag-runner to PLUGIN_DATA/runtime.json (and mirrored
// to ANTIGRAVITY_EXECUTABLE_DATA_DIR/runtime.json) so nectere-mcp, nectere-hook,
// and dag-ctl discover the sidecar cleanly inside the sandbox boundary.
type RuntimeInfo = activeconv.RuntimeInfo

// RuntimePaths returns candidate runtime.json locations in priority order.
func RuntimePaths() []string {
	return activeconv.RuntimePaths()
}

// ActiveConvsPaths returns candidate active_convs.json locations for fast-path hook checks.
func ActiveConvsPaths() []string {
	return activeconv.ActiveConvsPaths()
}

// DiscoverRuntime loads the active runtime.json, short-circuiting immediately
// when a primary candidate carries a live sidecar PID.
func DiscoverRuntime() (*RuntimeInfo, string, error) {
	return activeconv.DiscoverRuntime()
}

// LoadOrCreateHMACKey loads or atomically creates a persisted 0600 HMAC key
// inside dir so binary restarts do not break in-flight caller signatures.
func LoadOrCreateHMACKey(dir string) (string, error) {
	return activeconv.LoadOrCreateHMACKey(dir)
}

// RotateRuntimeTokens returns the previous token and 60s grace expiration
// across a sidecar restart when the bearer token changes.
func RotateRuntimeTokens(prev *RuntimeInfo, newToken string, now time.Time) (string, time.Time) {
	return activeconv.RotateRuntimeTokens(prev, newToken, now)
}

// SignCaller computes a domain-separated HMAC-SHA256 binding Antigravity's trusted
// PreToolUse conversationId + stepIdx + toolName using the sidecar token or HMAC key.
func SignCaller(token, convID string, stepIdx int, toolName string) string {
	return activeconv.SignCaller(token, convID, stepIdx, toolName)
}

// NormalizeToolName strips optional Antigravity MCP prefixes (e.g. "mcp_nectere_" or
// plugin-namespaced "mcp_nectere_nectere_").
func NormalizeToolName(name string) string {
	return activeconv.NormalizeToolName(name)
}

// VerifyAndStripCaller validates any _caller_* stamp in args, strips those
// internal fields from args, and returns the authenticated conversationId.
// If _caller_sig is present and invalid, VerifyAndStripCaller ALWAYS fails closed.
func VerifyAndStripCaller(token, toolName string, args map[string]any) (convID string, verified bool, err error) {
	return activeconv.VerifyAndStripCaller(token, toolName, args)
}

// VerifyCallerWithFallback validates and strips _caller_* fields using token
// first and falling back to prevToken while within its grace window.
func VerifyCallerWithFallback(token, prevToken string, prevExpiresAt time.Time, toolName string, args map[string]any) (convID string, verified bool, err error) {
	return activeconv.VerifyCallerWithFallback(token, prevToken, prevExpiresAt, toolName, args)
}

func intFromAny(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int32:
		return int(x)
	case int64:
		return int(x)
	case float64:
		return int(x)
	case json.Number:
		n, _ := x.Int64()
		return int(n)
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(x))
		return n
	default:
		return 0
	}
}
