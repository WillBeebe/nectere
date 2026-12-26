package exthelper

import sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"

// MCPContentBlock mirrors mcp.ContentBlock without importing internal/mcp or internal/swarm.
type MCPContentBlock = sdkexthelper.MCPContentBlock

// MCPCallResult mirrors the JSON response of POST /api/mcp/call.
type MCPCallResult = sdkexthelper.MCPCallResult

// SidecarClient defines the loopback authenticated interface used by Style #3 engines.
type SidecarClient = sdkexthelper.SidecarClient

// HTTPClient is a strictly loopback-only HTTP client authenticating with an NC-2 execauth bearer token.
type HTTPClient = sdkexthelper.HTTPClient

// NewHTTPClient creates a loopback-only authenticated sidecar client, rejecting non-loopback URLs.
func NewHTTPClient(env ExecAuthEnvelope) (*HTTPClient, error) {
	return sdkexthelper.NewHTTPClient(env)
}
