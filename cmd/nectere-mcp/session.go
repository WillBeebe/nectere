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
//	                                     stable per-user, per-host bridge ID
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
	switch v := strings.TrimSpace(os.Getenv(envMCPSessionIdentity)); strings.ToLower(v) {
	case "off", "0", "false", "no", "none", "disabled":
		return ""
	case "", "auto", "on", "1", "true", "yes":
	default:
		return mcp.NormalizeBridgeSessionID(v)
	}
	for _, key := range hostSessionEnvVars {
		if id := mcp.NormalizeBridgeSessionID(os.Getenv(key)); id != "" {
			return id
		}
	}
	// Portable clients do not expose a standard session ID to MCP servers.
	// Give each bridge process its own identity instead of sharing one across
	// every portable client session on this machine.
	if strings.EqualFold(strings.TrimSpace(os.Getenv(envNectereHost)), "agent-plugins") {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return ""
		}
		return "mcp-bridge-agent-plugins-" + hex.EncodeToString(id[:])
	}
	return defaultBridgeSessionID(strings.ToLower(strings.TrimSpace(os.Getenv(envNectereHost))))
}

// defaultBridgeSessionID derives a stable identity from the user's home
// directory and host name so it survives MCP server restarts and plugin version
// upgrades (the plugin root path is deliberately excluded).
func defaultBridgeSessionID(host string) string {
	home, _ := os.UserHomeDir()
	sum := sha256.Sum256([]byte("nectere-mcp-bridge\x00" + home + "\x00" + host))
	label := "auto"
	if host != "" && mcp.NormalizeBridgeSessionID(host) == host && len(host) <= 32 && !strings.Contains(host, ":") {
		label = host
	}
	return "mcp-bridge-" + label + "-" + hex.EncodeToString(sum[:8])
}
