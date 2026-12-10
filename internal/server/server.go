// Package server implements the loopback-only HTTP server and embedded Web UI
// for the nectere (Nectere) Antigravity Sidecar.
package server

import (
	"bytes"
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
)

var slowRPCLatencyThreshold = 500 * time.Millisecond

//go:embed assets/* assets/js/*.js
var embeddedAssets embed.FS

var appJSModules = []string{
	"assets/js/01_format.js",
	"assets/js/02_api.js",
	"assets/js/03_ui.js",
	"assets/js/04_graph.js",
	"assets/js/05_swarm.js",
	"assets/js/06_dag.js",
	"assets/js/07_boot.js",
}

// Config configures the Sidecar HTTP server.
type Config struct {
	PluginRoot             string
	DataDir                string
	Token                  string
	HMACKey                string
	PreviousToken          string
	PreviousTokenExpiresAt time.Time
	LS                     lsclient.API
	Manager                *engine.Manager
	Swarms                 *swarm.Manager
	MCP                    *mcp.Executor
}

// PipelineSummary is returned by GET /api/pipelines.
type PipelineSummary struct {
	ID          string                `json:"id"`
	Name        string                `json:"name"`
	Description string                `json:"description,omitempty"`
	Source      string                `json:"source"` // "builtin" | "user"
	Path        string                `json:"path"`
	YAML        string                `json:"yaml"`
	Plan        *schema.ValidatedPlan `json:"plan,omitempty"`
	ParseError  string                `json:"parse_error,omitempty"`
}

// Server serves the Nectere UI and authenticated JSON API.
type Server struct {
	cfg               Config
	mux               *http.ServeMux
	started           time.Time
	events            *eventHub
	appJSBundle       []byte
	usageMu           sync.Mutex
	usageCache        map[string]cachedUsage
	agentsMu          sync.RWMutex
	agentsCacheDir    string
	agentsCacheMod    time.Time
	agentsCacheHasMod bool
	agentsCacheLoaded bool
	agentsCache       []swarm.AgentDescriptor
	convMetaOnce      sync.Once
	convMeta          *convMetaCache
	hookUIOnce        sync.Once
	hookUICache       *hookUICache
	prefsMu           sync.RWMutex
	memPrefs          mcp.UIPrefs
	hasMemPref        bool
}

// New constructs a Server wired to Config.
func New(cfg Config) *Server {
	if cfg.MCP != nil {
		if cfg.MCP.DataDir == "" && cfg.DataDir != "" {
			cfg.MCP.DataDir = cfg.DataDir
		}
		if cfg.MCP.Token == "" && cfg.Token != "" {
			cfg.MCP.Token = cfg.Token
		}
		if cfg.MCP.HMACKey == "" && cfg.HMACKey != "" {
			cfg.MCP.HMACKey = cfg.HMACKey
		}
		if cfg.MCP.PreviousToken == "" && cfg.PreviousToken != "" {
			cfg.MCP.PreviousToken = cfg.PreviousToken
			cfg.MCP.PreviousTokenExpiresAt = cfg.PreviousTokenExpiresAt
		}
	}
	s := &Server{
		cfg:         cfg,
		mux:         http.NewServeMux(),
		started:     time.Now().UTC(),
		events:      newEventHub(),
		appJSBundle: buildAppJSBundle(),
	}
	if cfg.Swarms != nil {
		cfg.Swarms.SetChangeListener(s.events.PublishSwarm)
		if cfg.PluginRoot != "" && cfg.Swarms.AgentRegistry() == nil {
			_ = cfg.Swarms.LoadAgentRegistry(cfg.PluginRoot)
		}
	}
	if cfg.Manager != nil {
		cfg.Manager.SetChangeListener(s.events.PublishRun)
	}
	s.routes()
	return s
}

func buildAppJSBundle() []byte {
	var buf bytes.Buffer
	for _, name := range appJSModules {
		b, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			log.Printf("[nectere/error] missing embedded asset %s: %v", name, err)
			continue
		}
		buf.WriteString("\n/* --- ")
		buf.WriteString(filepath.Base(name))
		buf.WriteString(" --- */\n")
		buf.Write(b)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes()
}

// Close gracefully terminates all active SSE subscribers and rejects new streams.
func (s *Server) Close() {
	if s != nil && s.events != nil {
		s.events.Close()
	}
}

// Handler returns the HTTP handler wrapped with defensive baseline response
// headers (leaving framing permitted for host AuxPane/Sidebar embedding).
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		s.mux.ServeHTTP(w, r)
	})
}

func (s *Server) routes() {
	// Embedded static UI assets (unauthenticated GET, matching Sidecar SDK convention).
	s.mux.HandleFunc("GET /", s.serveAsset("assets/index.html", "text/html; charset=utf-8"))
	s.mux.HandleFunc("GET /app.js", s.serveAppJS)
	s.mux.HandleFunc("GET /styles.css", s.serveAsset("assets/styles.css", "text/css; charset=utf-8"))
	s.mux.HandleFunc("GET /preload.js", s.serveAsset("assets/preload.js", "application/javascript; charset=utf-8"))

	// Authenticated live SSE hint stream (with automatic client polling fallback).
	s.mux.HandleFunc("GET /api/events", s.auth(s.handleEvents))

	// Sidecar SDK preload.js agent companion bridge backed directly by lsclient.
	s.mux.HandleFunc("POST /_sidecar/send-message", s.auth(s.handleSidecarSendMessage))
	s.mux.HandleFunc("POST /_sidecar/new-conversation", s.auth(s.handleSidecarNewConversation))
	s.mux.HandleFunc("POST /_sidecar/get-conversation-metadata", s.auth(s.handleSidecarConvMetadata))

	// Authenticated JSON API endpoints (constant-time token check).
	s.mux.HandleFunc("GET /api/health", s.auth(s.handleHealth))
	s.mux.HandleFunc("GET /api/prefs", s.auth(s.handleGetPrefs))
	s.mux.HandleFunc("POST /api/prefs", s.auth(s.handleSavePrefs))
	s.mux.HandleFunc("GET /api/telemetry", s.auth(s.handleTelemetry))
	s.mux.HandleFunc("GET /api/models", s.auth(s.handleModels))
	s.mux.HandleFunc("GET /api/agents", s.auth(s.handleAgents))
	s.mux.HandleFunc("GET /api/pipelines", s.auth(s.handleListPipelines))
	s.mux.HandleFunc("POST /api/pipelines/validate", s.auth(s.handleValidatePipeline))
	s.mux.HandleFunc("POST /api/pipelines/save", s.auth(s.handleSavePipeline))
	s.mux.HandleFunc("GET /api/runs", s.auth(s.handleListRuns))
	s.mux.HandleFunc("POST /api/runs", s.auth(s.handleStartRun))
	s.mux.HandleFunc("GET /api/runs/{id}", s.auth(s.handleGetRun))
	s.mux.HandleFunc("GET /api/runs/{id}/usage", s.auth(s.handleRunUsage))
	s.mux.HandleFunc("POST /api/runs/{id}/cancel", s.auth(s.handleCancelRun))
	s.mux.HandleFunc("POST /api/runs/{id}/resume", s.auth(s.handleResumeRun))

	// Interactive Nexum Swarm API.
	s.mux.HandleFunc("GET /api/swarms", s.auth(s.handleListSwarms))
	s.mux.HandleFunc("GET /api/conversations/{convId}/swarm", s.auth(s.handleSwarmByConversation))
	s.mux.HandleFunc("GET /api/swarms/{id}", s.auth(s.handleGetSwarm))
	s.mux.HandleFunc("GET /api/swarms/{id}/tree", s.auth(s.handleSwarmTree))
	s.mux.HandleFunc("GET /api/swarms/{id}/usage", s.auth(s.handleSwarmUsage))
	s.mux.HandleFunc("GET /api/swarms/{id}/stats", s.auth(s.handleSwarmStats))
	s.mux.HandleFunc("GET /api/swarms/{id}/telemetry", s.auth(s.handleSwarmTelemetry))
	s.mux.HandleFunc("GET /api/swarms/{id}/discovery", s.auth(s.handleSwarmDiscovery))
	s.mux.HandleFunc("GET /api/swarms/{id}/waitfor", s.auth(s.handleSwarmWaitFor))
	s.mux.HandleFunc("GET /api/swarms/{id}/board", s.auth(s.handleGetSwarmBoard))
	s.mux.HandleFunc("GET /api/swarms/{id}/blackboard", s.auth(s.handleSwarmBlackboard))
	s.mux.HandleFunc("POST /api/swarms/{id}/verify", s.auth(s.handleVerifySwarm))
	s.mux.HandleFunc("POST /api/swarms/{id}/prune", s.auth(s.handlePruneSwarm))
	s.mux.HandleFunc("POST /api/swarms/{id}/members/{name}/kill", s.auth(s.handleKillSwarmMember))
	s.mux.HandleFunc("POST /api/swarms/{id}/members/{name}/model", s.auth(s.handleSwitchSwarmModel))
	s.mux.HandleFunc("POST /api/swarms/{id}/finish", s.auth(s.handleFinishSwarm))
	s.mux.HandleFunc("POST /api/swarms/{id}/attention/{eventId}", s.auth(s.handleResolveAttention))

	// Peer Workspace Bus API.
	s.mux.HandleFunc("GET /api/workspaces", s.auth(s.handleListWorkspaces))
	s.mux.HandleFunc("GET /api/workspaces/events", s.auth(s.handleWorkspaceEvents))
	s.mux.HandleFunc("POST /api/workspaces/message", s.auth(s.handleWorkspaceMessage))

	// MCP stdio bridge & Antigravity lifecycle hook endpoints.
	s.mux.HandleFunc("POST /api/mcp/call", s.auth(s.handleMCPCall))
	s.mux.HandleFunc("POST /api/hooks/session-start", s.auth(s.handleHookSessionStart))
	s.mux.HandleFunc("POST /api/hooks/pre-invocation", s.auth(s.handleHookPreInvocation))
	s.mux.HandleFunc("POST /api/hooks/post-tool-use", s.auth(s.handleHookPostToolUse))
	s.mux.HandleFunc("POST /api/hooks/stop", s.auth(s.handleHookStop))
}

func (s *Server) serveAsset(name, contentType string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if name == "assets/index.html" && r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		b, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			http.Error(w, "asset missing: "+name, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(b)
	}
}

func (s *Server) serveAppJS(w http.ResponseWriter, _ *http.Request) {
	if len(s.appJSBundle) == 0 {
		http.Error(w, "asset missing: app.js", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(s.appJSBundle)
}

func (s *Server) handleSidecarSendMessage(w http.ResponseWriter, r *http.Request) {
	if s.cfg.LS == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "language server unavailable"})
		return
	}
	var req struct {
		ConversationID string `json:"conversationId"`
		Message        string `json:"message"`
		Model          string `json:"model"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	convID := strings.TrimSpace(req.ConversationID)
	msg := strings.TrimSpace(req.Message)
	if convID == "" || msg == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "conversationId and message are required"})
		return
	}
	if err := s.cfg.LS.SendUserCascadeMessage(r.Context(), lsclient.SendMessageParams{
		CascadeID: convID,
		Prompt:    msg,
		PlanModel: strings.TrimSpace(req.Model),
	}); err != nil {
		log.Printf("[nectere/error] sidecar_send_message conv=%s err=%v", convID, err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "could not deliver message to conversation"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "conversationId": convID})
}

func (s *Server) handleSidecarNewConversation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.LS == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "language server unavailable"})
		return
	}
	var req struct {
		Message       string   `json:"message"`
		Title         string   `json:"title"`
		Model         string   `json:"model"`
		WorkspaceURIs []string `json:"workspaceUris"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "message is required"})
		return
	}
	convID, err := s.cfg.LS.StartCascade(r.Context(), lsclient.StartCascadeParams{
		Title:          strings.TrimSpace(req.Title),
		RequestedModel: strings.TrimSpace(req.Model),
		WorkspaceURIs:  req.WorkspaceURIs,
	})
	if err != nil {
		log.Printf("[nectere/error] sidecar_new_conversation start err=%v", err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "could not start conversation"})
		return
	}
	if err := s.cfg.LS.SendUserCascadeMessage(r.Context(), lsclient.SendMessageParams{
		CascadeID: convID,
		Prompt:    msg,
		PlanModel: strings.TrimSpace(req.Model),
	}); err != nil {
		log.Printf("[nectere/error] sidecar_new_conversation send conv=%s err=%v", convID, err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "conversation started but prompt delivery failed", "conversationId": convID})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "conversationId": convID, "cascadeId": convID})
}

func (s *Server) handleSidecarConvMetadata(w http.ResponseWriter, r *http.Request) {
	if s.cfg.LS == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "language server unavailable"})
		return
	}
	var req struct {
		ConversationID string `json:"conversationId"`
		SummaryOnly    bool   `json:"summaryOnly"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	convID := strings.TrimSpace(req.ConversationID)
	if convID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "conversationId is required"})
		return
	}
	summaryOnly := req.SummaryOnly || isSummaryOnlyRequest(r)
	res, err := s.getConvMetadata(r.Context(), convID, summaryOnly)
	if err != nil {
		log.Printf("[nectere/error] sidecar_conv_metadata conv=%s err=%v", convID, err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "could not load conversation metadata"})
		return
	}
	resp := map[string]any{
		"conversationId": convID,
		"trajectory":     res.Snapshot,
	}
	if res.SummaryOnly {
		resp["summaryOnly"] = true
	}
	if res.Truncated {
		resp["truncated"] = true
	}
	writeJSON(w, http.StatusOK, resp)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) isTokenValid(got string) bool {
	if s.cfg.Token == "" {
		// Fail closed if the server was misconfigured without a token.
		return false
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.Token)) == 1 {
		return true
	}
	if s.cfg.PreviousToken != "" && !s.cfg.PreviousTokenExpiresAt.IsZero() && time.Now().Before(s.cfg.PreviousTokenExpiresAt) {
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.PreviousToken)) == 1 {
			return true
		}
	}
	return false
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("X-Sidecar-Token")
		if got == "" {
			if authz := strings.TrimSpace(r.Header.Get("Authorization")); len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
				got = strings.TrimSpace(authz[7:])
			}
		}
		if got == "" {
			got = r.URL.Query().Get("token")
		}
		if !s.isTokenValid(got) {
			if execReq, handled, status, msg := s.authenticateExecRequest(r); handled {
				if status != 0 {
					log.Printf("[nectere/error] exec_auth_rejected method=%s path=%s status=%d", r.Method, r.URL.Path, status)
					writeJSON(w, status, map[string]any{"error": msg})
					return
				}
				r = execReq
			} else {
				log.Printf("[nectere/error] auth_rejected method=%s path=%s", r.Method, r.URL.Path)
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
				return
			}
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)
		if dur := time.Since(start); dur > slowRPCLatencyThreshold && r.URL.Path != "/api/events" {
			log.Printf("[nectere/rpc] slow_http method=%s path=%s status=%d duration_ms=%d",
				r.Method, r.URL.Path, rec.status, dur.Milliseconds())
		}
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	totalRuns := 0
	active := 0
	if s.cfg.Manager != nil {
		runs := s.cfg.Manager.ListRuns()
		totalRuns = len(runs)
		for _, run := range runs {
			if run.Status == engine.RunStatusRunning {
				active++
			}
		}
	}
	lsOK := false
	modelCount := 0
	if s.cfg.LS != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if models, err := s.cfg.LS.GetModels(ctx); err == nil {
			lsOK = true
			modelCount = len(models)
		}
	}
	var swarmCounts swarm.SwarmCounts
	var storeStats swarm.SwarmStoreStats
	if s.cfg.Swarms != nil {
		swarmCounts = s.cfg.Swarms.SwarmCounts()
		storeStats = s.cfg.Swarms.AggregateStoreStats()
	}
	activeSSE := 0
	if s.events != nil {
		activeSSE = s.events.ActiveCount()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                 "ok",
		"uptime_seconds":         int(time.Since(s.started).Seconds()),
		"ls_connected":           lsOK,
		"model_count":            modelCount,
		"active_runs":            active,
		"total_runs":             totalRuns,
		"active_swarms":          swarmCounts.Active,
		"total_swarms":           swarmCounts.Total,
		"active_sse_subscribers": activeSSE,
		"swarm_counts":           swarmCounts,
		"store_stats":            storeStats,
		"plugin_root":            s.cfg.PluginRoot,
		"data_dir":               s.cfg.DataDir,
	})
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if s.cfg.LS == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "language server client unavailable"})
		return
	}
	if s.cfg.Swarms != nil {
		enriched, err := s.cfg.Swarms.EnrichedModels(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"models": enriched})
		return
	}
	models, err := s.cfg.LS.GetModels(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	enriched := swarm.ModelMetadataForAPI(models, nil, swarm.DefaultCongestionLoader().Snapshot())
	writeJSON(w, http.StatusOK, map[string]any{"models": enriched})
}

func (s *Server) handleAgents(w http.ResponseWriter, r *http.Request) {
	refresh := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true")
	var agents []swarm.AgentDescriptor

	// Prefer the already-loaded in-memory AgentRegistry on Swarm Manager to avoid
	// per-request filesystem scans of all 38+ agent manifests on every GET /api/agents.
	if s.cfg.Swarms != nil {
		if refresh {
			if strings.TrimSpace(s.cfg.PluginRoot) != "" {
				_ = s.cfg.Swarms.LoadAgentRegistry(s.cfg.PluginRoot)
			} else if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
				_ = reg.Reload()
			}
		}
		if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
			if list := reg.List(); len(list) > 0 {
				writeJSON(w, http.StatusOK, map[string]any{"agents": list})
				return
			}
		}
	}

	// Fallback for standalone Server instances (Swarms == nil or empty registry):
	// cache LoadAgentRegistry keyed by agentsDir + directory ModTime, bypassing on refresh=true.
	agentsDir := ""
	if strings.TrimSpace(s.cfg.PluginRoot) != "" {
		agentsDir = filepath.Join(s.cfg.PluginRoot, "agents")
	}
	var modTime time.Time
	hasMod := false
	if agentsDir != "" {
		if fi, err := os.Stat(agentsDir); err == nil && fi.IsDir() {
			modTime = fi.ModTime()
			hasMod = true
		}
	}

	if !refresh {
		s.agentsMu.RLock()
		if s.agentsCacheLoaded && s.agentsCacheDir == agentsDir && s.agentsCacheHasMod == hasMod && (!hasMod || s.agentsCacheMod.Equal(modTime)) {
			agents = s.agentsCache
			s.agentsMu.RUnlock()
			writeJSON(w, http.StatusOK, map[string]any{"agents": agents})
			return
		}
		s.agentsMu.RUnlock()
	}

	if agentsDir != "" {
		if reg, err := swarm.LoadAgentRegistry(agentsDir); err == nil {
			agents = reg.List()
		}
	}
	if len(agents) == 0 && s.cfg.Swarms != nil {
		if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
			agents = reg.List()
		}
	}
	if agents == nil {
		agents = []swarm.AgentDescriptor{}
	}

	s.agentsMu.Lock()
	s.agentsCacheDir = agentsDir
	s.agentsCacheMod = modTime
	s.agentsCacheHasMod = hasMod
	s.agentsCacheLoaded = true
	s.agentsCache = agents
	s.agentsMu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{"agents": agents})
}

func (s *Server) listPipelineSummaries() []PipelineSummary {
	byID := make(map[string]PipelineSummary)
	scanDir := func(dir, source string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			ext := strings.ToLower(filepath.Ext(e.Name()))
			if ext != ".yaml" && ext != ".yml" && ext != ".json" {
				continue
			}
			fullPath := filepath.Join(dir, e.Name())
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				continue
			}
			id := strings.TrimSuffix(e.Name(), ext)
			sum := PipelineSummary{
				ID:     id,
				Name:   id,
				Source: source,
				Path:   fullPath,
				YAML:   string(raw),
			}
			plan, err := schema.ParseAndValidate(raw, fullPath)
			if err != nil {
				sum.ParseError = err.Error()
			} else {
				sum.Name = plan.Pipeline.Name
				sum.Description = plan.Pipeline.Description
				sum.Plan = plan
			}
			byID[id] = sum
		}
	}
	// Built-in pipelines first; user-saved pipelines in DataDir override matching IDs.
	scanDir(filepath.Join(s.cfg.PluginRoot, "pipelines"), "builtin")
	scanDir(filepath.Join(s.cfg.DataDir, "pipelines"), "user")

	out := make([]PipelineSummary, 0, len(byID))
	for _, v := range byID {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Server) handleListPipelines(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"pipelines": s.listPipelineSummaries()})
}

func (s *Server) handleValidatePipeline(w http.ResponseWriter, r *http.Request) {
	var req struct {
		YAML       string `json:"yaml"`
		SourcePath string `json:"source_path"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	sourcePath := req.SourcePath
	if sourcePath == "" {
		sourcePath = filepath.Join(s.cfg.PluginRoot, "pipelines", "inline.yaml")
	}
	plan, err := schema.ParseAndValidate([]byte(req.YAML), sourcePath)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"valid": false, "error": err.Error()})
		return
	}
	// Also validate model resolution against live LS if available.
	warnings := append([]string(nil), plan.Warnings...)
	if s.cfg.LS != nil {
		for _, n := range plan.Pipeline.Nodes {
			if n.Model == "" {
				continue
			}
			res, mErr := s.cfg.LS.ResolveModel(r.Context(), n.Model)
			if mErr != nil {
				writeJSON(w, http.StatusOK, map[string]any{
					"valid": false,
					"error": fmt.Sprintf("node %q: %v", n.ID, mErr),
				})
				return
			}
			if res.Warning != "" {
				warnings = append(warnings, fmt.Sprintf("node %q: %s", n.ID, res.Warning))
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":    true,
		"plan":     plan,
		"warnings": warnings,
	})
}

func (s *Server) handleSavePipeline(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID   string `json:"id"`
		YAML string `json:"yaml"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	id := sanitizeFileID(req.ID)
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "pipeline id is required"})
		return
	}
	userDir := filepath.Join(s.cfg.DataDir, "pipelines")
	if err := os.MkdirAll(userDir, 0o700); err != nil {
		logIfDiskError("save_pipeline_mkdir", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	target := filepath.Join(userDir, id+".yaml")
	// Allow relative `uses: ./components/...` to resolve from PluginRoot/pipelines if not present in userDir.
	baseHint := filepath.Join(s.cfg.PluginRoot, "pipelines", id+".yaml")
	plan, err := schema.ParseAndValidate([]byte(req.YAML), baseHint)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if err := os.WriteFile(target, []byte(req.YAML), 0o600); err != nil {
		logIfDiskError("save_pipeline_write", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"saved": true,
		"id":    id,
		"path":  target,
		"plan":  plan,
	})
}

func (s *Server) handleListRuns(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"runs": s.cfg.Manager.ListRuns()})
}

func (s *Server) handleStartRun(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PipelineID    string            `json:"pipeline_id"`
		PipelinePath  string            `json:"pipeline_path"`
		YAML          string            `json:"yaml"`
		Inputs        map[string]string `json:"inputs"`
		WorkspaceURIs []string          `json:"workspace_uris"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	var plan *schema.ValidatedPlan
	var err error
	switch {
	case strings.TrimSpace(req.YAML) != "":
		baseHint := filepath.Join(s.cfg.PluginRoot, "pipelines", "inline.yaml")
		plan, err = schema.ParseAndValidate([]byte(req.YAML), baseHint)
	case strings.TrimSpace(req.PipelinePath) != "":
		plan, err = schema.LoadFile(req.PipelinePath)
	case strings.TrimSpace(req.PipelineID) != "":
		for _, sum := range s.listPipelineSummaries() {
			if sum.ID == req.PipelineID || sum.Name == req.PipelineID {
				if sum.ParseError != "" {
					err = fmt.Errorf("pipeline %q has parse error: %s", sum.ID, sum.ParseError)
				} else {
					plan = sum.Plan
				}
				break
			}
		}
		if plan == nil && err == nil {
			err = fmt.Errorf("pipeline %q not found", req.PipelineID)
		}
	default:
		err = fmt.Errorf("provide one of pipeline_id, pipeline_path, or yaml")
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	st, err := s.cfg.Manager.StartRun(r.Context(), plan, req.Inputs, req.WorkspaceURIs)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"run": st})
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	st, ok := s.cfg.Manager.GetRun(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "run not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": st})
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.cfg.Manager.CancelRun(id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	st, _ := s.cfg.Manager.GetRun(id)
	writeJSON(w, http.StatusOK, map[string]any{"run": st})
}

func (s *Server) handleResumeRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	st, err := s.cfg.Manager.ResumeRun(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"run": st})
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{"swarms": []swarm.SwarmSummary{}})
		return
	}
	if q := r.URL.Query().Get("full"); q == "1" || strings.EqualFold(q, "true") {
		writeJSON(w, http.StatusOK, map[string]any{"swarms": s.cfg.Swarms.ListSwarms()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"swarms": s.cfg.Swarms.ListSwarmSummaries()})
}

func (s *Server) handleSwarmStats(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	stats, err := s.cfg.Swarms.SwarmStoreStats(id)
	if err != nil {
		logIfDiskError("swarm_store_stats", err)
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	resp := map[string]any{
		"swarm_id":    id,
		"store_stats": stats,
	}
	if disc, discErr := s.cfg.Swarms.DiscoverSwarmGoal(id); discErr == nil {
		resp["discovery"] = disc
	} else {
		logIfDiskError("discover_swarm_goal", discErr)
		resp["discovery_error"] = discErr.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSwarmDiscovery(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	disc, err := s.cfg.Swarms.DiscoverSwarmGoal(id)
	if err != nil {
		logIfDiskError("discover_swarm_goal", err)
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, disc)
}

func (s *Server) handleSwarmByConversation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	convID := r.PathValue("convId")
	snap, member, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "no swarm linked to conversation"})
		return
	}
	ready, _ := s.cfg.Swarms.ReadyTasks(snap.SwarmID)
	memberships := s.cfg.Swarms.MembershipsForConversation(convID)
	if len(memberships) == 0 {
		memberships = s.cfg.Swarms.AllMembershipsForConversation(convID)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"swarm":       snap,
		"member":      member,
		"ready_tasks": ready,
		"memberships": memberships,
	})
}

func (s *Server) handleSwarmTree(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	tree, err := s.cfg.Swarms.BuildSwarmTreeSummary(id)
	if err != nil {
		logIfDiskError("swarm_tree", err)
		writeJSON(w, statusForSwarmErr(err, http.StatusNotFound), map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, tree)
}

func (s *Server) handleGetSwarm(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	ready, _ := s.cfg.Swarms.ReadyTasks(id)
	writeJSON(w, http.StatusOK, map[string]any{
		"swarm":       snap,
		"ready_tasks": ready,
	})
}

func (s *Server) handleGetSwarmBoard(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	q := r.URL.Query()
	var since uint64
	if rawSince := q.Get("since"); rawSince != "" {
		if n, err := strconv.ParseUint(rawSince, 10, 64); err == nil {
			since = n
		}
	}
	limit := 200
	if rawLim := q.Get("limit"); rawLim != "" {
		if n, err := strconv.Atoi(rawLim); err == nil && n > 0 {
			limit = n
		}
	}
	tail := q.Get("tail") == "1" || strings.EqualFold(q.Get("tail"), "true")
	unreadFalse := false
	var kinds []string
	if k := strings.TrimSpace(q.Get("kind")); k != "" {
		kinds = []string{k}
	}
	res, err := s.cfg.Swarms.ReadBoardWithOptions(swarm.ReadBoardOptions{
		SwarmID:          id,
		SinceSeq:         since,
		SinceSeqExplicit: true,
		UnreadOnly:       &unreadFalse,
		Tail:             &tail,
		Author:           q.Get("author"),
		TaskName:         q.Get("task"),
		AccordGateID:     q.Get("accord"),
		Channel:          q.Get("channel"),
		ThreadID:         q.Get("thread_id"),
		Intent:           q.Get("intent"),
		Kinds:            kinds,
		Format:           "full",
		Limit:            limit,
	})
	if err != nil {
		writeJSON(w, statusForSwarmErr(err, http.StatusBadRequest), map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSwarmBlackboard(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	q := r.URL.Query()
	req := swarm.QueryBlackboardRequest{
		SwarmID:    id,
		Kind:       q.Get("kind"),
		Domain:     q.Get("domain"),
		Status:     q.Get("status"),
		FilePrefix: q.Get("file"),
	}
	if req.FilePrefix == "" {
		req.FilePrefix = q.Get("file_prefix")
	}
	if rawSince := strings.TrimSpace(q.Get("since_seq")); rawSince != "" {
		if n, err := strconv.ParseUint(rawSince, 10, 64); err == nil {
			req.SinceSeq = n
		}
	}
	if rawLim := strings.TrimSpace(q.Get("limit")); rawLim != "" {
		if n, err := strconv.Atoi(rawLim); err == nil && n > 0 {
			req.Limit = n
		}
	}
	if rawAnc := strings.TrimSpace(q.Get("include_ancestors")); rawAnc != "" {
		b := rawAnc == "1" || strings.EqualFold(rawAnc, "true")
		req.IncludeAncestors = &b
	}
	entries, err := s.cfg.Swarms.QueryBlackboard(req)
	if err != nil {
		logIfDiskError("swarm_blackboard", err)
		writeJSON(w, statusForSwarmErr(err, http.StatusBadRequest), map[string]any{"error": err.Error()})
		return
	}
	if entries == nil {
		entries = []swarm.BlackboardEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"swarm_id": id,
		"entries":  entries,
	})
}

func (s *Server) handleVerifySwarm(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	var req struct {
		Raw       bool `json:"raw"`
		Recursive bool `json:"recursive"`
	}
	_ = decodeJSON(r, &req)
	var (
		rep *swarm.SwarmProofReport
		err error
	)
	rep, err = s.cfg.Swarms.VerifySwarmWithV3(id, req.Raw, req.Recursive)
	if err != nil {
		writeJSON(w, statusForSwarmErr(err, http.StatusNotFound), map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handlePruneSwarm(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	var req struct {
		CallerConvID string `json:"caller_conv_id"`
		Reason       string `json:"reason"`
		KeepPartial  *bool  `json:"keep_partial"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	callerConv := strings.TrimSpace(req.CallerConvID)
	if callerConv == "" {
		callerConv = snap.CoordinatorConvID
	}
	keepPartial := true
	if req.KeepPartial != nil {
		keepPartial = *req.KeepPartial
	}
	out, err := s.cfg.Swarms.PruneChildSwarm(r.Context(), callerConv, id, req.Reason, keepPartial)
	if err != nil {
		logIfDiskError("prune_swarm", err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"swarm": out})
}

func (s *Server) handleSwarmWaitFor(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	stallThreshold := swarm.DefaultWaitForStallThreshold
	if raw := strings.TrimSpace(r.URL.Query().Get("stall_seconds")); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			stallThreshold = time.Duration(sec) * time.Second
		}
	}
	rep, err := s.cfg.Swarms.WaitForGraph(id, stallThreshold)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleKillSwarmMember(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	name := r.PathValue("name")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	var req struct {
		Force bool `json:"force"`
	}
	_ = decodeJSON(r, &req)
	res, err := s.cfg.Swarms.KillMember(r.Context(), id, snap.CoordinatorConvID, name, req.Force)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSwitchSwarmModel(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	name := r.PathValue("name")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	mem, err := s.cfg.Swarms.SwitchModel(r.Context(), id, snap.CoordinatorConvID, name, req.Model)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"member": mem})
}

func (s *Server) handleFinishSwarm(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	var req struct {
		Status      string `json:"status"`
		KillMembers bool   `json:"kill_members"`
		Force       bool   `json:"force"`
	}
	_ = decodeJSON(r, &req)
	out, err := s.cfg.Swarms.FinishSwarmWithForce(r.Context(), id, snap.CoordinatorConvID, req.Status, req.KillMembers, true, req.Force)
	if err != nil {
		logIfDiskError("finish_swarm", err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"swarm": out})
}

func (s *Server) handleResolveAttention(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	eventID := r.PathValue("eventId")
	var req struct {
		Allow   bool                            `json:"allow"`
		Answer  string                          `json:"answer"`
		Answers []swarm.AttentionQuestionAnswer `json:"answers,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	var err error
	if req.Answers != nil {
		err = s.cfg.Swarms.ResolvePendingAttentionAnswers(r.Context(), id, eventID, req.Answers)
	} else {
		err = s.cfg.Swarms.ResolvePendingAttention(r.Context(), id, eventID, req.Allow, req.Answer)
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	snap, _ := s.cfg.Swarms.GetSwarm(id)
	writeJSON(w, http.StatusOK, map[string]any{"resolved": true, "swarm": snap})
}

func (s *Server) handleMCPCall(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MCP == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "MCP executor unavailable"})
		return
	}
	var req struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	boundArgs, bindErr := bindExecTokenToMCPArgs(r, req.Arguments)
	if bindErr != "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": bindErr})
		return
	}
	req.Arguments = boundArgs
	start := time.Now()
	res := s.cfg.MCP.Execute(r.Context(), req.Name, req.Arguments)
	dur := time.Since(start)
	if res.IsError {
		errMsg := firstMCPText(res)
		if isHMACRejectionText(errMsg) {
			log.Printf("[nectere/error] hmac_rejected tool=%s duration_ms=%d error=%q", req.Name, dur.Milliseconds(), errMsg)
		} else if isDiskErrorText(errMsg) {
			log.Printf("[nectere/error] disk_error tool=%s duration_ms=%d error=%q", req.Name, dur.Milliseconds(), errMsg)
		} else {
			log.Printf("[nectere/error] mcp_error tool=%s duration_ms=%d error=%q", req.Name, dur.Milliseconds(), errMsg)
		}
	}
	if dur > slowRPCLatencyThreshold {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", req.Name, res.IsError, dur.Milliseconds())
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListWorkspaces(w http.ResponseWriter, r *http.Request) {
	wsKey := strings.TrimSpace(r.URL.Query().Get("ws"))
	if wsKey == "" {
		wsKey = strings.TrimSpace(r.URL.Query().Get("ws_key"))
	}
	if s.cfg.Swarms == nil {
		if wsKey != "" {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{}})
		return
	}
	if wsKey != "" {
		rep, err := s.cfg.Swarms.WorkspaceStatus(r.Context(), swarm.WorkspaceStatusRequest{WSKey: wsKey})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{rep}})
		return
	}
	workspaces, err := s.cfg.Swarms.ListActiveWorkspaces(r.Context())
	if err != nil {
		logIfDiskError("list_workspaces", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if workspaces == nil {
		workspaces = []*swarm.WorkspaceStatusReport{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": workspaces})
}

func (s *Server) handleWorkspaceEvents(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	q := r.URL.Query()
	wsKey := strings.TrimSpace(q.Get("ws"))
	if wsKey == "" {
		wsKey = strings.TrimSpace(q.Get("ws_key"))
	}
	var sinceSeq uint64
	rawSince := strings.TrimSpace(q.Get("since_seq"))
	if rawSince == "" {
		rawSince = strings.TrimSpace(q.Get("since"))
	}
	if rawSince != "" {
		n, err := strconv.ParseUint(rawSince, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid since_seq"})
			return
		}
		sinceSeq = n
	}
	var limit int
	if rawLim := strings.TrimSpace(q.Get("limit")); rawLim != "" {
		n, err := strconv.Atoi(rawLim)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid limit"})
			return
		}
		limit = n
	}
	res, err := s.cfg.Swarms.WorkspaceRead(swarm.WorkspaceReadRequest{
		WSKey:    wsKey,
		SinceSeq: sinceSeq,
		Kind:     strings.TrimSpace(q.Get("kind")),
		Path:     strings.TrimSpace(q.Get("path")),
		From:     strings.TrimSpace(q.Get("from")),
		Limit:    limit,
	})
	if err != nil {
		logIfDiskError("workspace_events", err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if res.Events == nil {
		res.Events = []swarm.WorkspaceEvent{}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleWorkspaceMessage(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	var req struct {
		WSKey         string                      `json:"ws_key"`
		WS            string                      `json:"ws"`
		WorkspaceURIs []string                    `json:"workspace_uris"`
		To            string                      `json:"to"`
		ToMember      string                      `json:"to_member"`
		Intent        string                      `json:"intent"`
		Paths         []string                    `json:"paths"`
		Text          string                      `json:"text"`
		ThreadID      string                      `json:"thread_id"`
		TTLHops       *int                        `json:"ttl_hops"`
		Silent        bool                        `json:"silent"`
		Wake          bool                        `json:"wake"`
		FromLabel     string                      `json:"from_label"`
		Branch        string                      `json:"branch"`
		CommitSHA     string                      `json:"commit_sha"`
		ArtifactRef   *swarm.WorkspaceArtifactRef `json:"artifact_ref"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	wsKey := strings.TrimSpace(req.WSKey)
	if wsKey == "" {
		wsKey = strings.TrimSpace(req.WS)
	}
	ev, err := s.cfg.Swarms.WorkspaceMessage(swarm.WorkspaceMessageRequest{
		WSKey:         wsKey,
		WorkspaceURIs: req.WorkspaceURIs,
		FromLabel:     sanitizeWorkspaceLabel(req.FromLabel),
		To:            req.To,
		ToMember:      req.ToMember,
		Intent:        req.Intent,
		Paths:         req.Paths,
		Text:          req.Text,
		ThreadID:      req.ThreadID,
		TTLHops:       req.TTLHops,
		Silent:        req.Silent,
		Wake:          req.Wake,
		Branch:        req.Branch,
		CommitSHA:     req.CommitSHA,
		ArtifactRef:   req.ArtifactRef,
	})
	if err != nil {
		logIfDiskError("workspace_message", err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleHookSessionStart(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	var req struct {
		ConversationID     string   `json:"conversationId"`
		RootConversationID string   `json:"rootConversationId"`
		WorkspacePaths     []string `json:"workspacePaths"`
	}
	_ = decodeJSON(r, &req)
	msg := s.cfg.Swarms.BuildSessionStartContextWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths)
	steps := buildHookInjectSteps(msg, nil)
	if len(steps) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"injectSteps": steps,
	})
}

func (s *Server) handleHookPreInvocation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	var req struct {
		ConversationID     string   `json:"conversationId"`
		RootConversationID string   `json:"rootConversationId"`
		WorkspacePaths     []string `json:"workspacePaths"`
		InvocationNum      int      `json:"invocationNum"`
	}
	_ = decodeJSON(r, &req)
	msg := s.cfg.Swarms.BuildPreInvocationDeltaWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths, req.InvocationNum)
	uiSteps := s.buildPreInvocationUISteps(req.ConversationID)
	steps := buildHookInjectSteps(msg, uiSteps)
	if len(steps) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"injectSteps": steps,
	})
}

func (s *Server) handleHookPostToolUse(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	var req struct {
		ConversationID     string   `json:"conversationId"`
		RootConversationID string   `json:"rootConversationId"`
		WorkspacePaths     []string `json:"workspacePaths"`
		StepIdx            int      `json:"stepIdx"`
		Result             string   `json:"result"`
		Error              string   `json:"error"`
		ToolCall           *struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		} `json:"toolCall"`
	}
	if err := decodeJSON(r, &req); err != nil || req.ToolCall == nil || strings.TrimSpace(req.Error) != "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	editedPath := extractHookEditedPath(req.ToolCall.Args)
	if editedPath == "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	adv, err := s.cfg.Swarms.RecordFileEdit(swarm.FileEditHookRequest{
		ConversationID:     req.ConversationID,
		RootConversationID: req.RootConversationID,
		WorkspacePaths:     req.WorkspacePaths,
		ToolName:           req.ToolCall.Name,
		EditedPath:         editedPath,
		StepIdx:            req.StepIdx,
	})
	if err != nil || adv == nil || strings.TrimSpace(adv.AdvisoryText) == "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	combined := adv.AdvisoryText
	if strings.TrimSpace(req.Result) != "" {
		combined = strings.TrimRight(req.Result, "\r\n") + "\n\n" + adv.AdvisoryText
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"overwriteResult": combined,
	})
}

func sanitizeWorkspaceLabel(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
		if b.Len() >= 48 {
			break
		}
	}
	lbl := strings.TrimSpace(b.String())
	if lbl == "" {
		return "ui"
	}
	return lbl
}

func extractHookEditedPath(args map[string]any) string {
	for _, key := range []string{"Path", "TargetFile", "file_path", "path"} {
		if v, ok := args[key].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func (s *Server) handleHookStop(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	var req struct {
		ConversationID string `json:"conversationId"`
	}
	_ = decodeJSON(r, &req)
	block, reason := s.cfg.Swarms.CheckStopGuard(req.ConversationID)
	if !block {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"decision": "continue",
		"reason":   reason,
	})
}

func decodeJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func sanitizeFileID(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func firstMCPText(res mcp.CallResult) string {
	for _, b := range res.Content {
		if t := strings.TrimSpace(b.Text); t != "" {
			if len(t) > 240 {
				return t[:240] + "..."
			}
			return t
		}
	}
	return ""
}

func isHMACRejectionText(msg string) bool {
	lo := strings.ToLower(msg)
	return strings.Contains(lo, "caller identity verification failed") ||
		strings.Contains(lo, "invalid caller identity signature") ||
		strings.Contains(lo, "unverified caller identity") ||
		strings.Contains(lo, "exec token verification failed") ||
		strings.Contains(lo, "exec token binding failed") ||
		strings.Contains(lo, "exec token scope mismatch")
}

func isDiskErrorText(msg string) bool {
	lo := strings.ToLower(msg)
	return strings.Contains(lo, "no space left on device") ||
		strings.Contains(lo, "enospc") ||
		strings.Contains(lo, "disk quota exceeded") ||
		strings.Contains(lo, "read-only file system") ||
		strings.Contains(lo, "input/output error")
}

func logIfDiskError(op string, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EIO) || isDiskErrorText(err.Error()) {
		log.Printf("[nectere/error] disk_error op=%s error=%q", op, err.Error())
	}
}

func statusForSwarmErr(err error, fallback int) int {
	if err == nil {
		return http.StatusOK
	}
	lo := strings.ToLower(err.Error())
	if strings.Contains(lo, "not found") || strings.Contains(lo, "unknown swarm") {
		return http.StatusNotFound
	}
	return fallback
}
