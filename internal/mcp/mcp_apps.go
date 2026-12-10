package mcp

import (
	"embed"
	"errors"
	"fmt"
	"strings"
)

const (
	// MCPAppMimeType is the SEP-1865 MCP App HTML bundle MIME type.
	MCPAppMimeType = "text/html;profile=mcp-app"

	// MCPAppProtocolVersion is the SEP-1865 UI bridge protocol version.
	MCPAppProtocolVersion = "2026-01-26"

	// MCPAppMaxHTMLBytes bounds single-file HTML bundle size for fast inline load.
	MCPAppMaxHTMLBytes = 100 * 1024

	// MCPAppSwarmCardURI renders live Nexum Swarm status inline in chat.
	MCPAppSwarmCardURI = "ui://nectere/swarm-card.html"

	// MCPAppMeshCardURI renders Comlink v2 federation peer health inline in chat.
	MCPAppMeshCardURI = "ui://nectere/mesh-card.html"

	// MCPAppProofCardURI renders offline-verifiable Nexum proof bundles inline in chat.
	MCPAppProofCardURI = "ui://nectere/proof-card.html"

	// NectereAuxPaneURI opens the full Nectere Swarm Board in Antigravity AuxPane.
	NectereAuxPaneURI = "sidecar://nectere/dag_runner/?view=aux"
)

// ErrResourceNotFound indicates a requested MCP resource URI is unknown.
var ErrResourceNotFound = errors.New("resource not found")

//go:embed assets/swarm-card.html assets/mesh-card.html assets/proof-card.html
var mcpAppAssetsFS embed.FS

// ResourceDef matches the MCP 2025-03-26 resources/list Resource entry with
// SEP-1865 _meta.ui preferences.
type ResourceDef struct {
	URI         string         `json:"uri"`
	Name        string         `json:"name"`
	Title       string         `json:"title,omitempty"`
	Description string         `json:"description,omitempty"`
	MimeType    string         `json:"mimeType"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

// ResourceContent matches the MCP 2025-03-26 resources/read TextResourceContents
// entry with SEP-1865 _meta.ui preferences.
type ResourceContent struct {
	URI      string         `json:"uri"`
	MimeType string         `json:"mimeType"`
	Text     string         `json:"text"`
	Meta     map[string]any `json:"_meta,omitempty"`
}

type mcpAppSpec struct {
	URI         string
	Name        string
	Title       string
	Description string
	AssetPath   string
}

var mcpAppSpecs = []mcpAppSpec{
	{
		URI:         MCPAppSwarmCardURI,
		Name:        "nectere-swarm-card",
		Title:       "Nectere Swarm Card",
		Description: "Inline Nexum Swarm status card displaying progress, tasks, remote peer host hosts, witnesses, Accords, and attention alerts.",
		AssetPath:   "assets/swarm-card.html",
	},
	{
		URI:         MCPAppMeshCardURI,
		Name:        "nectere-mesh-card",
		Title:       "Nectere Mesh Card",
		Description: "Inline Comlink v2 federation peer directory card showing peer host peers, capacity slots, latency, git_ref, DualLane, and outcomes_v1 status.",
		AssetPath:   "assets/mesh-card.html",
	},
	{
		URI:         MCPAppProofCardURI,
		Name:        "nectere-proof-card",
		Title:       "Nectere Proof Card",
		Description: "Inline Nexum cryptographic proof card showing verified TaskHandoffs, AccordBundles with GuardStatuses, ChildSwarmProofRollups, and SHA-256 digests.",
		AssetPath:   "assets/proof-card.html",
	},
}

func defaultMCPAppMeta() map[string]any {
	return map[string]any{
		"ui": map[string]any{
			"prefersBorder": true,
		},
	}
}

// MCPAppResourceDefinitions returns all SEP-1865 inline UI resources exposed by nectere-mcp.
func MCPAppResourceDefinitions() []ResourceDef {
	out := make([]ResourceDef, 0, len(mcpAppSpecs))
	for _, spec := range mcpAppSpecs {
		out = append(out, ResourceDef{
			URI:         spec.URI,
			Name:        spec.Name,
			Title:       spec.Title,
			Description: spec.Description,
			MimeType:    MCPAppMimeType,
			Meta:        defaultMCPAppMeta(),
		})
	}
	return out
}

// ReadMCPAppResource loads an embedded single-file SEP-1865 HTML resource by URI.
func ReadMCPAppResource(uri string) (ResourceContent, error) {
	clean := strings.TrimSpace(uri)
	for _, spec := range mcpAppSpecs {
		if spec.URI != clean {
			continue
		}
		raw, err := mcpAppAssetsFS.ReadFile(spec.AssetPath)
		if err != nil {
			return ResourceContent{}, fmt.Errorf("read embedded resource %q: %w", spec.URI, err)
		}
		if len(raw) == 0 {
			return ResourceContent{}, fmt.Errorf("embedded resource %q is empty", spec.URI)
		}
		if len(raw) > MCPAppMaxHTMLBytes {
			return ResourceContent{}, fmt.Errorf("embedded resource %q exceeds %d bytes (%d)", spec.URI, MCPAppMaxHTMLBytes, len(raw))
		}
		return ResourceContent{
			URI:      spec.URI,
			MimeType: MCPAppMimeType,
			Text:     string(raw),
			Meta:     defaultMCPAppMeta(),
		}, nil
	}
	return ResourceContent{}, fmt.Errorf("%w: %s", ErrResourceNotFound, clean)
}
