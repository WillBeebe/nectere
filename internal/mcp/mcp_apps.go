package mcp

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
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

	// NectereAuxPaneURI opens the full Nectere Swarm Board in Antigravity AuxPane
	// using the default "nectere" sidecar plugin host.
	NectereAuxPaneURI = "sidecar://nectere/dag_runner/?view=aux"

	// EnvSidecarHost overrides the sidecar:// plugin host ID (for example
	// "overlay-nectere" in overlay builds).
	EnvSidecarHost = "NECTERE_SIDECAR_HOST"

	// DefaultSidecarHost is the default sidecar:// plugin host ID when no env
	// override or overlay plugin ID is active.
	DefaultSidecarHost = "nectere"
)

func sanitizeSidecarHost(raw string) string {
	host := strings.Trim(strings.TrimSpace(raw), "/")
	if host == "" {
		return ""
	}
	for _, r := range host {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return ""
	}
	return host
}

// SidecarHost resolves the active sidecar:// plugin host ID from
// NECTERE_SIDECAR_HOST, then the active modelprofile's MCPServerName
// (<plugin>_nectere), defaulting to DefaultSidecarHost ("nectere").
func SidecarHost() string {
	if host := sanitizeSidecarHost(os.Getenv(EnvSidecarHost)); host != "" {
		return host
	}
	if srv := strings.TrimSpace(modelprofile.Active().MCPServerName); srv != "" {
		if prefix, ok := strings.CutSuffix(srv, "_nectere"); ok {
			if host := sanitizeSidecarHost(prefix); host != "" {
				return host
			}
		}
	}
	return DefaultSidecarHost
}

// AuxPaneURI returns the sidecar AuxPane URI for the Nectere Swarm Board using
// the resolved SidecarHost(), optionally scoped to swarmID.
func AuxPaneURI(swarmID string) string {
	base := "sidecar://" + SidecarHost() + "/dag_runner/?view=aux"
	if trimmed := strings.TrimSpace(swarmID); trimmed != "" {
		return base + "&swarm=" + url.QueryEscape(trimmed)
	}
	return base
}

// ErrResourceNotFound indicates a requested MCP resource URI is unknown.
var ErrResourceNotFound = errors.New("resource not found")

//go:embed assets/swarm-card.html assets/mesh-card.html assets/proof-card.html assets/base.css assets/list.css assets/base.js
var mcpAppAssetsFS embed.FS

const (
	mcpAppBaseCSSPath   = "assets/base.css"
	mcpAppBaseJSPath    = "assets/base.js"
	mcpAppBaseCSSMarker = "/* __NECTERE_BASE_CSS__ */"
	mcpAppBaseJSMarker  = "/* __NECTERE_BASE_JS__ */"
)

const DashboardLinkTool = "nex_dashboard_link"

// AppToolDefinitions adds the card-only navigation action to the model tools.
func AppToolDefinitions() []ToolDef {
	return append(ToolDefinitions(), ToolDef{
		Name: DashboardLinkTool, Description: "Prepare a single-use link to the local Nectere board.",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{
			"swarm_id": map[string]any{"type": "string"},
			"subtab":   map[string]any{"type": "string", "enum": []string{"proofs"}},
		}},
		Meta: map[string]any{"ui": map[string]any{"visibility": []string{"app"}}},
	})
}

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
		Description: "Inline Nexum Swarm status card displaying progress, tasks, remote peer hosts, witnesses, Accords, and attention alerts.",
		AssetPath:   "assets/swarm-card.html",
	},
	{
		URI:         MCPAppMeshCardURI,
		Name:        "nectere-mesh-card",
		Title:       "Nectere Mesh Card",
		Description: "Inline Comlink v2 federation peer directory card showing remote peers, capacity slots, latency, git_ref, DualLane, and outcomes_v1 status.",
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
			"csp": map[string]any{
				"connectDomains":  []string{},
				"resourceDomains": []string{},
			},
		},
		"openai/widgetPrefersBorder": true,
		"openai/widgetCSP": map[string]any{
			"connect_domains":  []string{},
			"resource_domains": []string{},
		},
	}
}

func marshalResourceListJSON(resources []ResourceDef) json.RawMessage {
	raw, err := json.Marshal(struct {
		Resources []ResourceDef `json:"resources"`
	}{Resources: resources})
	if err != nil {
		return json.RawMessage(`{"resources":[]}`)
	}
	return json.RawMessage(raw)
}

var (
	cachedMCPAppResourceDefs  = sync.OnceValue(buildMCPAppResourceDefinitions)
	cachedMCPAppResourcesJSON = sync.OnceValue(func() json.RawMessage {
		return marshalResourceListJSON(cachedMCPAppResourceDefs())
	})
	cachedMCPAppResourceDefsNoMesh = sync.OnceValue(func() []ResourceDef {
		all := cachedMCPAppResourceDefs()
		out := make([]ResourceDef, 0, len(all))
		for _, r := range all {
			if r.URI != MCPAppMeshCardURI {
				out = append(out, r)
			}
		}
		return out
	})
	cachedMCPAppResourcesJSONNoMesh = sync.OnceValue(func() json.RawMessage {
		return marshalResourceListJSON(cachedMCPAppResourceDefsNoMesh())
	})
)

// MCPAppResourceDefinitions returns all SEP-1865 inline UI resources exposed by nectere-mcp.
func MCPAppResourceDefinitions() []ResourceDef {
	return cachedMCPAppResourceDefs()
}

// MCPAppResourceDefinitionsListJSON returns the pre-marshaled {"resources":[...]} payload.
func MCPAppResourceDefinitionsListJSON() json.RawMessage {
	return cachedMCPAppResourcesJSON()
}

// MCPAppResourceDefinitionsForMesh returns SEP-1865 inline UI resources exposed
// by nectere-mcp, omitting MCPAppMeshCardURI when includeMesh is false.
func MCPAppResourceDefinitionsForMesh(includeMesh bool) []ResourceDef {
	if includeMesh {
		return cachedMCPAppResourceDefs()
	}
	return cachedMCPAppResourceDefsNoMesh()
}

// MCPAppResourceDefinitionsListJSONForMesh returns the pre-marshaled
// {"resources":[...]} payload, omitting MCPAppMeshCardURI when includeMesh is false.
func MCPAppResourceDefinitionsListJSONForMesh(includeMesh bool) json.RawMessage {
	if includeMesh {
		return cachedMCPAppResourcesJSON()
	}
	return cachedMCPAppResourcesJSONNoMesh()
}

func buildMCPAppResourceDefinitions() []ResourceDef {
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

func liveMCPAssetsDir() string {
	if strings.TrimSpace(os.Getenv("NECTERE_LIVE_ASSETS")) == "0" {
		return ""
	}
	if envDir := strings.TrimSpace(os.Getenv("NECTERE_LIVE_MCP_ASSETS_DIR")); envDir != "" {
		if st, err := os.Stat(filepath.Join(envDir, "swarm-card.html")); err == nil && !st.IsDir() {
			return envDir
		}
	}
	exe, err := os.Executable()
	if err != nil || strings.TrimSpace(exe) == "" {
		return ""
	}
	if realExe, err := filepath.EvalSymlinks(exe); err == nil && realExe != "" {
		exe = realExe
	}
	cand := filepath.Join(filepath.Dir(exe), "..", "internal", "mcp", "assets")
	if st, err := os.Stat(filepath.Join(cand, "swarm-card.html")); err == nil && !st.IsDir() {
		return cand
	}
	return ""
}

func readMCPAsset(assetPath string) ([]byte, error) {
	if liveDir := liveMCPAssetsDir(); liveDir != "" {
		rel := strings.TrimPrefix(assetPath, "assets/")
		if b, err := os.ReadFile(filepath.Join(liveDir, rel)); err == nil && len(b) > 0 {
			return b, nil
		}
	}
	return mcpAppAssetsFS.ReadFile(assetPath)
}

type mcpAppFileStamp struct {
	modNano int64
	size    int64
	exists  bool
}

type cachedMCPAppEntry struct {
	content   ResourceContent
	mainStamp mcpAppFileStamp
	cssStamp  mcpAppFileStamp
	jsStamp   mcpAppFileStamp
}

var (
	mcpAppCacheMu sync.RWMutex
	mcpAppCache   = make(map[string]cachedMCPAppEntry)
)

func statMCPAppFile(liveDir, assetPath string) mcpAppFileStamp {
	if liveDir == "" {
		return mcpAppFileStamp{}
	}
	rel := strings.TrimPrefix(assetPath, "assets/")
	st, err := os.Stat(filepath.Join(liveDir, rel))
	if err != nil || st.IsDir() {
		return mcpAppFileStamp{}
	}
	return mcpAppFileStamp{
		modNano: st.ModTime().UnixNano(),
		size:    st.Size(),
		exists:  true,
	}
}

// ReadMCPAppResource loads a single-file SEP-1865 HTML resource by URI (live-reloading from disk with mtime caching when available).
func ReadMCPAppResource(uri string) (ResourceContent, error) {
	clean := strings.TrimSpace(uri)
	for _, spec := range mcpAppSpecs {
		if spec.URI != clean {
			continue
		}
		liveDir := liveMCPAssetsDir()
		sidecarHost := SidecarHost()
		cacheKey := spec.URI + "|" + liveDir + "|" + sidecarHost
		mainStamp := statMCPAppFile(liveDir, spec.AssetPath)
		cssStamp := statMCPAppFile(liveDir, mcpAppBaseCSSPath)
		jsStamp := statMCPAppFile(liveDir, mcpAppBaseJSPath)

		mcpAppCacheMu.RLock()
		if cached, ok := mcpAppCache[cacheKey]; ok {
			if cached.mainStamp == mainStamp && cached.cssStamp == cssStamp && cached.jsStamp == jsStamp {
				mcpAppCacheMu.RUnlock()
				return cached.content, nil
			}
		}
		mcpAppCacheMu.RUnlock()

		raw, err := readMCPAsset(spec.AssetPath)
		if err != nil {
			return ResourceContent{}, fmt.Errorf("read embedded resource %q: %w", spec.URI, err)
		}
		composed, err := composeMCPAppHTMLWithHost(spec.URI, raw, sidecarHost)
		if err != nil {
			return ResourceContent{}, err
		}
		content := ResourceContent{
			URI:      spec.URI,
			MimeType: MCPAppMimeType,
			Text:     string(composed),
			Meta:     defaultMCPAppMeta(),
		}
		mcpAppCacheMu.Lock()
		mcpAppCache[cacheKey] = cachedMCPAppEntry{
			content:   content,
			mainStamp: mainStamp,
			cssStamp:  cssStamp,
			jsStamp:   jsStamp,
		}
		mcpAppCacheMu.Unlock()
		return content, nil
	}
	return ResourceContent{}, fmt.Errorf("%w: %s", ErrResourceNotFound, clean)
}

// composeMCPAppHTML injects optional shared base.css / base.js markers and
// validates size limits on the composed single-file output. Files without markers
// are returned verbatim before size checks.
func composeMCPAppHTML(uri string, raw []byte) ([]byte, error) {
	return composeMCPAppHTMLWithHost(uri, raw, SidecarHost())
}

func composeMCPAppHTMLWithHost(uri string, raw []byte, sidecarHost string) ([]byte, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("embedded resource %q is empty", uri)
	}
	text := string(raw)
	if strings.Contains(text, mcpAppBaseCSSMarker) {
		cssBytes, err := readMCPAsset(mcpAppBaseCSSPath)
		if err != nil || len(cssBytes) == 0 {
			return nil, fmt.Errorf("read embedded base CSS %q for %q: %w", mcpAppBaseCSSPath, uri, err)
		}
		text = strings.ReplaceAll(text, mcpAppBaseCSSMarker, string(cssBytes))
	}
	if strings.Contains(text, "/* __NECTERE_LIST_CSS__ */") {
		css, err := readMCPAsset("assets/list.css")
		if err != nil {
			return nil, err
		}
		text = strings.ReplaceAll(text, "/* __NECTERE_LIST_CSS__ */", string(css))
	}
	if strings.Contains(text, mcpAppBaseJSMarker) {
		jsBytes, err := readMCPAsset(mcpAppBaseJSPath)
		if err != nil || len(jsBytes) == 0 {
			return nil, fmt.Errorf("read embedded base JS %q for %q: %w", mcpAppBaseJSPath, uri, err)
		}
		text = strings.ReplaceAll(text, mcpAppBaseJSMarker, string(jsBytes))
	}
	if sidecarHost != "" && sidecarHost != DefaultSidecarHost {
		text = strings.ReplaceAll(text, NectereAuxPaneURI, "sidecar://"+sidecarHost+"/dag_runner/?view=aux")
	}
	out := []byte(text)
	if len(out) > MCPAppMaxHTMLBytes {
		return nil, fmt.Errorf("embedded resource %q exceeds %d bytes (%d)", uri, MCPAppMaxHTMLBytes, len(out))
	}
	return out, nil
}
