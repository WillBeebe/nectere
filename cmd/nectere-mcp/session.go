package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

// envMCPSessionIdentity controls the hook-less caller identity forwarded to the
// daemon as mcp.HeaderBridgeSession:
//
//	unset / "auto" / "on" / "1"        → host session ID (GROK_SESSION_ID) or a
//	                                     fresh per-process random bridge ID
//	"stable"                           → host session ID (GROK_SESSION_ID) or
//	                                     legacy deterministic per-user, per-host
//	                                     sha256(home+host) bridge ID
//	"off" / "0" / "false" / "none"     → disabled (hooks-only identity)
//	any other valid conversation ID    → used verbatim
//
// The daemon only uses this identity after signed PreToolUse stamps, exec
// tokens, and single-use hook tickets have all been checked, so hosts that run
// Nectere hooks keep per-conversation identity.
const envMCPSessionIdentity = "NECTERE_MCP_SESSION_IDENTITY"

// hostSessionEnvVars lists MCP-process environment variables through which a
// host exposes its own conversation ID. Using the raw value keeps the identity
// aligned with hook stamps (which carry the same session_id) when a host runs
// hooks for some calls but not others.
var hostSessionEnvVars = []string{"GROK_SESSION_ID"}

func resolveBridgeSessionID() string {
	stable := false
	switch v := strings.TrimSpace(os.Getenv(envMCPSessionIdentity)); strings.ToLower(v) {
	case "off", "0", "false", "no", "none", "disabled":
		return ""
	case "stable":
		stable = true
	case "", "auto", "on", "1", "true", "yes":
	default:
		return mcp.NormalizeBridgeSessionID(v)
	}
	for _, key := range hostSessionEnvVars {
		if id := mcp.NormalizeBridgeSessionID(os.Getenv(key)); id != "" {
			return id
		}
	}
	host := strings.ToLower(strings.TrimSpace(os.Getenv(envNectereHost)))
	if stable {
		return defaultBridgeSessionID(host)
	}
	return randomBridgeSessionID(host)
}

func bridgeSessionHostLabel(host string) string {
	if host != "" && mcp.NormalizeBridgeSessionID(host) == host && len(host) <= 32 && !strings.Contains(host, ":") {
		return host
	}
	return "auto"
}

// randomBridgeSessionID generates a fresh 128-bit per-process identity so
// concurrent hook-less bridge processes (such as separate Claude Desktop chat
// tabs) never collide into a single coordinator identity.
func randomBridgeSessionID(host string) string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return ""
	}
	return "mcp-bridge-" + bridgeSessionHostLabel(host) + "-" + hex.EncodeToString(id[:])
}

// defaultBridgeSessionID derives the legacy opt-in deterministic identity from
// the user's home directory and host name so it survives MCP server restarts
// and plugin version upgrades (the plugin root path is deliberately excluded).
func defaultBridgeSessionID(host string) string {
	home, _ := os.UserHomeDir()
	sum := sha256.Sum256([]byte("nectere-mcp-bridge\x00" + home + "\x00" + host))
	return "mcp-bridge-" + bridgeSessionHostLabel(host) + "-" + hex.EncodeToString(sum[:8])
}
