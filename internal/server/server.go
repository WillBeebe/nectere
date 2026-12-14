package server

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/internal/worktree"
)

var slowRPCLatencyThreshold = 500 * time.Millisecond

//go:embed assets/* assets/js/*.js
var embeddedAssets embed.FS

var appJSModules = []string{
	"assets/js/00_store.js", "assets/js/01_format.js", "assets/js/02_api.js", "assets/js/03_ui.js",
	"assets/js/04_graph.js", "assets/js/05_swarm.js", "assets/js/06_workspace_graph.js", "assets/js/07_boot.js",
}

// Config configures the Sidecar HTTP server.
type Config struct {
	PluginRoot, DataDir, Token, HMACKey, PreviousToken string
	PreviousTokenExpiresAt                             time.Time
	LS                                                 lsclient.API
	Manager                                            *engine.Manager
	Swarms                                             *swarm.Manager
	MCP                                                *mcp.Executor
	BuildBroker                                        *buildbroker.Broker
	Worktrees                                          *worktree.Manager
	Jev                                                *decisions.ShadowRunner
}

// PipelineSummary is returned by GET /api/pipelines.
type PipelineSummary struct {
	ID          string                `json:"id"`
	Name        string                `json:"name"`
	Description string                `json:"description,omitempty"`
	Source      string                `json:"source"`
	Path        string                `json:"path"`
	YAML        string                `json:"yaml"`
	Plan        *schema.ValidatedPlan `json:"plan,omitempty"`
	ParseError  string                `json:"parse_error,omitempty"`
}

type (
	assetFileSig struct {
		modNano int64
		size    int64
	}
	liveAssetCacheEntry struct {
		dir       string
		sigs      [10]assetFileSig
		sigN      int
		asset     cachedStaticAsset
		gzChecked bool
	}
	cachedStaticAsset struct {
		raw, gz           []byte
		etag, contentType string
	}
	// authorityStateTracker is a nil-safe hook satisfied by optional BFT
	// authority cluster tracking (wired by t12's authority_routes.go).
	authorityStateTracker interface {
		removeSwarm(swarmID string)
	}
	hookSessionReq struct {
		ConversationID     string   `json:"conversationId"`
		RootConversationID string   `json:"rootConversationId"`
		WorkspacePaths     []string `json:"workspacePaths"`
	}
	hookPreInvReq struct {
		hookSessionReq
		InvocationNum int `json:"invocationNum"`
	}
	hookPostToolReq struct {
		hookSessionReq
		StepIdx  int    `json:"stepIdx"`
		Result   string `json:"result"`
		Error    string `json:"error"`
		ToolCall *struct {
			ID, Name string
			Args     map[string]any
		} `json:"toolCall"`
	}
	hookCursorPreToolReq struct {
		ConversationID     string   `json:"conversation_id"`
		RootConversationID string   `json:"root_conversation_id,omitempty"`
		ToolName           string   `json:"tool_name"`
		ArgsSHA256         string   `json:"args_sha256"`
		AltArgsSHA256      string   `json:"alt_args_sha256,omitempty"`
		GenerationID       string   `json:"generation_id,omitempty"`
		ToolUseID          string   `json:"tool_use_id,omitempty"`
		MCPServerName      string   `json:"mcp_server_name,omitempty"`
		HookEventName      string   `json:"hook_event_name,omitempty"`
		WorkspacePaths     []string `json:"workspace_paths,omitempty"`
	}
	wsMsgReq struct {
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
	pruneSwarmReq struct {
		CallerConvID string `json:"caller_conv_id"`
		Reason       string `json:"reason"`
		KeepPartial  *bool  `json:"keep_partial"`
	}
	finishSwarmReq struct {
		Status      string `json:"status"`
		KillMembers bool   `json:"kill_members"`
		Force       bool   `json:"force"`
	}
	resolveAttnReq struct {
		Allow   bool                            `json:"allow"`
		Answer  string                          `json:"answer"`
		Answers []swarm.AttentionQuestionAnswer `json:"answers,omitempty"`
	}
	startRunReq struct {
		PipelineID    string            `json:"pipeline_id"`
		PipelinePath  string            `json:"pipeline_path"`
		YAML          string            `json:"yaml"`
		Inputs        map[string]string `json:"inputs"`
		WorkspaceURIs []string          `json:"workspace_uris"`
	}
	verifyRunReq struct {
		WorkspaceDir   string            `json:"workspace_dir"`
		WorkspaceKey   string            `json:"workspace_key"`
		BaseCommitSHA  string            `json:"base_commit_sha"`
		TreeSHA256     string            `json:"tree_sha256"`
		PkgClosureHash string            `json:"pkg_closure_hash"`
		Argv           []string          `json:"argv"`
		Env            map[string]string `json:"env"`
		TimeoutSec     int               `json:"timeout_sec"`
		TimeoutSeconds int               `json:"timeout_seconds"`
		TimeoutMS      int64             `json:"timeout_ms"`
		ForceRefresh   bool              `json:"force_refresh"`
		BypassCache    bool              `json:"bypass_cache"`
	}
	pruneWorktreesReq struct {
		DryRun        bool    `json:"dry_run"`
		Force         bool    `json:"force"`
		MaxAgeSeconds int64   `json:"max_age_seconds"`
		MaxAgeHours   float64 `json:"max_age_hours"`
		MaxAge        string  `json:"max_age"`
	}
	skipTaskReq struct {
		Reason       string   `json:"reason"`
		Cascade      bool     `json:"cascade"`
		SupersededBy []string `json:"superseded_by"`
	}
	cancelTaskReq struct {
		Reason  string `json:"reason"`
		Cascade bool   `json:"cascade"`
	}
	holdTaskReq struct {
		Reason string `json:"reason"`
	}
	archiveSwarmReq struct {
		Archived *bool `json:"archived"`
	}
	statusRecorder struct {
		http.ResponseWriter
		status int
	}
	// Server serves the Nectere UI and authenticated JSON API.
	Server struct {
		cfg                Config
		mux                *http.ServeMux
		started            time.Time
		events             *eventHub
		interactiveWakes   *interactiveWakeHub
		appJSBundle        []byte
		staticAssets       map[string]cachedStaticAsset
		liveAssetsMu       sync.RWMutex
		liveAssets         map[string]liveAssetCacheEntry
		usageMu            sync.Mutex
		usageCache         map[string]cachedUsage
		agentsMu           sync.RWMutex
		agentsCacheDir     string
		agentsCacheMod     time.Time
		agentsCacheHasMod  bool
		agentsCacheLoaded  bool
		agentsCache        []swarm.AgentDescriptor
		pipelinesMu        sync.RWMutex
		pipelinesSig       string
		pipelinesGen       uint64
		pipelinesCached    bool
		pipelinesCheckedAt time.Time
		pipelinesCache     []PipelineSummary
		convMetaOnce       sync.Once
		convMeta           atomic.Pointer[convMetaCache]
		dashboardMu        sync.Mutex
		dashboardLinks     map[string]dashboardLaunch
		hookUIOnce         sync.Once
		hookUICache        *hookUICache
		prefsMu            sync.RWMutex
		memPrefs           mcp.UIPrefs
		hasMemPref         bool
		buildBroker        atomic.Pointer[buildbroker.Broker]
		jevRunner          atomic.Pointer[decisions.ShadowRunner]
		graphsMu           sync.Mutex
		graphsScanMu       sync.Mutex
		graphsCache        map[graphsCacheKey]graphsCacheEntry
		graphsNow          func() time.Time
		wtMu               sync.Mutex
		worktrees          *worktree.Manager
		ownedWorktrees     *worktree.Manager
		authorityState     authorityStateTracker
	}
)

const pipelineSigCacheTTL = time.Second

// New constructs a Server wired to Config.
func New(cfg Config) *Server {
	if m := cfg.MCP; m != nil {
		m.DataDir, m.Token, m.HMACKey = cmp.Or(m.DataDir, cfg.DataDir), cmp.Or(m.Token, cfg.Token), cmp.Or(m.HMACKey, cfg.HMACKey)
		if m.PreviousToken == "" && cfg.PreviousToken != "" {
			m.PreviousToken, m.PreviousTokenExpiresAt = cfg.PreviousToken, cfg.PreviousTokenExpiresAt
		}
	}
	s := &Server{
		cfg: cfg, mux: http.NewServeMux(), started: time.Now().UTC(),
		events: newEventHub(), interactiveWakes: newInteractiveWakeHub(),
		staticAssets: buildStaticAssets(buildAppJSBundle()),
		worktrees:    cfg.Worktrees, authorityState: newAuthorityClusterTracker(),
	}
	if cfg.BuildBroker != nil {
		s.buildBroker.Store(cfg.BuildBroker)
	}
	if cfg.Jev != nil {
		s.jevRunner.Store(cfg.Jev)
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

// SetBuildBroker wires or replaces the Phase 0B single-flight BuildBroker used
// by POST /api/verify/run. Passing nil disables brokered verification fail-closed (503).
func (s *Server) SetBuildBroker(b *buildbroker.Broker) {
	if s == nil {
		return
	}
	s.buildBroker.Store(b)
}

// SetJev wires or replaces the optional Jev ShadowRunner used by
// GET /api/telemetry/jev, GET /api/telemetry/jev/experiments, and POST /api/telemetry/jev/replay.
func (s *Server) SetJev(r *decisions.ShadowRunner) {
	if s == nil {
		return
	}
	s.jevRunner.Store(r)
}

func (s *Server) getJev() *decisions.ShadowRunner {
	if s == nil {
		return nil
	}
	return s.jevRunner.Load()
}

// SetWorktreeManager wires an explicit worktree.Manager for GET /api/worktrees
// and POST /api/worktrees/prune. When unset, Server falls back to SwarmManager
// or a lazily initialized manager rooted at filepath.Join(cfg.DataDir, "worktrees").
func (s *Server) SetWorktreeManager(wm *worktree.Manager) {
	if s == nil {
		return
	}
	s.wtMu.Lock()
	s.worktrees = wm
	s.wtMu.Unlock()
}

func buildAppJSBundle() []byte {
	var buf bytes.Buffer
	for _, name := range appJSModules {
		b, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			log.Printf("[nectere/error] missing embedded asset %s: %v", name, err)
			continue
		}
		fmt.Fprintf(&buf, "\n/* --- %s --- */\n", filepath.Base(name))
		buf.Write(b)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes()
}

// Close gracefully terminates all active SSE subscribers and rejects new streams.
func (s *Server) Close() {
	if s == nil {
		return
	}
	if s.events != nil {
		s.events.Close()
	}
	if s.interactiveWakes != nil {
		s.interactiveWakes.Close()
	}
	s.wtMu.Lock()
	owned := s.ownedWorktrees
	s.ownedWorktrees = nil
	s.wtMu.Unlock()
	if owned != nil {
		_ = owned.Close()
	}
}

// Handler returns the HTTP handler wrapped with defensive baseline response headers.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		s.mux.ServeHTTP(w, r)
	})
}

func (s *Server) swarmTarget(w http.ResponseWriter, r *http.Request, needSnap bool) (*swarm.Manager, *swarm.SwarmSnapshot, bool) {
	if needSnap {
		return s.requireSwarm(w, r.PathValue("id"))
	}
	swarms, ok := s.requireSwarms(w)
	return swarms, nil, ok
}

func swarmGetHandler(s *Server, needSnap bool, diskOp string, errStatus int, fn func(*swarm.Manager, *swarm.SwarmSnapshot, *http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		swarms, snap, ok := s.swarmTarget(w, r, needSnap)
		if !ok {
			return
		}
		res, err := fn(swarms, snap, r)
		if err != nil {
			logIfDiskError(diskOp, err)
			writeErr(w, statusForSwarmErr(err, errStatus), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func swarmPostHandler[Req any](s *Server, needSnap, strictJSON bool, diskOp string, fn func(context.Context, *swarm.Manager, *swarm.SwarmSnapshot, *http.Request, Req) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		swarms, snap, ok := s.swarmTarget(w, r, needSnap)
		if !ok {
			return
		}
		var req Req
		if err := decodeJSON(r, &req); err != nil && strictJSON {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		res, err := fn(r.Context(), swarms, snap, r, req)
		if err != nil {
			logIfDiskError(diskOp, err)
			writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func hookHandler[Req any](s *Server, fn func(*swarm.Manager, Req) map[string]any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		out := map[string]any{}
		if s.cfg.Swarms != nil {
			var req Req
			_ = decodeJSON(r, &req)
			if res := fn(s.cfg.Swarms, req); len(res) > 0 {
				out = res
			}
		}
		writeJSON(w, http.StatusOK, out)
	}
}

func wrapField(key string, v any, err error) (any, error) { return map[string]any{key: v}, err }

func (s *Server) runHandler(okCode int, fn func(context.Context, *engine.Manager, string) (*engine.RunState, int, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		st, errCode, err := fn(r.Context(), s.cfg.Manager, r.PathValue("id"))
		if err != nil {
			writeErr(w, errCode, err.Error())
			return
		}
		writeJSON(w, okCode, map[string]any{"run": st})
	}
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /dashboard/open/{ticket}", s.openDashboard)
	for _, st := range [][3]string{
		{"GET /", "assets/index.html", "text/html; charset=utf-8"},
		{"GET /app.js", "app.js", "application/javascript; charset=utf-8"},
		{"GET /styles.css", "assets/styles.css", "text/css; charset=utf-8"},
		{"GET /preload.js", "assets/preload.js", "application/javascript; charset=utf-8"},
		{"GET /logo.svg", "assets/logo.svg", "image/svg+xml"},
	} {
		s.mux.HandleFunc(st[0], s.serveStatic(st[1], st[2]))
	}
	jsonOK := func(key string, fn func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, http.StatusOK, map[string]any{key: fn()}) }
	}
	for _, rt := range []struct {
		pat string
		fn  http.HandlerFunc
	}{
		{"GET /api/events", s.handleEvents},
		{"POST /_sidecar/send-message", s.handleSidecarSendMessage},
		{"POST /_sidecar/new-conversation", s.handleSidecarNewConversation},
		{"POST /_sidecar/get-conversation-metadata", s.handleSidecarConvMetadata},
		{"GET /api/health", s.handleHealth},
		{"GET /api/prefs", s.handleGetPrefs},
		{"POST /api/prefs", s.handleSavePrefs},
		{"GET /api/telemetry", s.handleTelemetry},
		{"GET /api/telemetry/graphs", s.handleTelemetryGraphs},
		{"GET /api/telemetry/jev", s.handleTelemetryJev},
		{"GET /api/telemetry/jev/experiments", s.handleTelemetryJevExperiments},
		{"POST /api/telemetry/jev/replay", s.handleTelemetryJevReplay},
		{"GET /api/debug/memory", s.handleDebugMemory},
		{"GET /api/models", s.handleModels},
		{"GET /api/agents", s.handleAgents},
		{"GET /api/pipelines", jsonOK("pipelines", func() any { return s.listPipelineSummariesReadOnly() })},
		{"POST /api/pipelines/validate", s.handleValidatePipeline},
		{"POST /api/pipelines/save", s.handleSavePipeline},
		{"GET /api/runs", jsonOK("runs", func() any { return s.cfg.Manager.ListRuns() })},
		{"POST /api/runs", s.handleStartRun},
		{"GET /api/runs/{id}", s.runHandler(http.StatusOK, func(_ context.Context, m *engine.Manager, id string) (*engine.RunState, int, error) {
			if st, ok := m.GetRun(id); ok {
				return st, http.StatusOK, nil
			}
			return nil, http.StatusNotFound, errors.New("run not found")
		})},
		{"GET /api/runs/{id}/usage", s.handleRunUsage},
		{"POST /api/runs/{id}/cancel", s.runHandler(http.StatusOK, func(_ context.Context, m *engine.Manager, id string) (*engine.RunState, int, error) {
			if err := m.CancelRun(id); err != nil {
				return nil, http.StatusNotFound, err
			}
			st, _ := m.GetRun(id)
			return st, http.StatusOK, nil
		})},
		{"POST /api/runs/{id}/resume", s.runHandler(http.StatusAccepted, func(ctx context.Context, m *engine.Manager, id string) (*engine.RunState, int, error) {
			st, err := m.ResumeRun(ctx, id)
			return st, http.StatusBadRequest, err
		})},
		{"GET /api/swarms", s.handleListSwarms},
		{"GET /api/conversations/{convId}/swarm", s.handleSwarmByConversation},
		{"GET /api/swarms/{id}", swarmGetHandler(s, true, "", http.StatusNotFound, func(m *swarm.Manager, snap *swarm.SwarmSnapshot, _ *http.Request) (any, error) {
			ready, _ := m.ReadyTasks(snap.SwarmID)
			return map[string]any{
				"swarm":            snap,
				"ready_tasks":      ready,
				"effective_stats":  swarm.ComputeEffectiveTaskStats(snap),
				"orphan_hints":     nonNilSlice(swarm.DetectOrphanTaskHints(snap)),
				"blackboard_count": s.swarmBlackboardCount(m, snap.SwarmID),
			}, nil
		})},
		{"GET /api/swarms/{id}/tree", swarmGetHandler(s, false, "swarm_tree", http.StatusNotFound, func(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
			return m.BuildSwarmTreeSummary(r.PathValue("id"))
		})},
		{"GET /api/swarms/{id}/usage", s.handleSwarmUsage},
		{"GET /api/swarms/{id}/stats", s.handleSwarmStats},
		{"GET /api/swarms/{id}/telemetry", s.handleSwarmTelemetry},
		{"GET /api/swarms/{id}/discovery", swarmGetHandler(s, false, "discover_swarm_goal", http.StatusNotFound, func(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
			return m.DiscoverSwarmGoal(r.PathValue("id"))
		})},
		{"GET /api/swarms/{id}/waitfor", swarmGetHandler(s, false, "", http.StatusNotFound, func(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
			th := swarm.DefaultWaitForStallThreshold
			if sec, ok := parseOptPosInt(r.URL.Query().Get("stall_seconds")); ok {
				th = time.Duration(sec) * time.Second
			}
			return m.WaitForGraph(r.PathValue("id"), th)
		})},
		{"GET /api/swarms/{id}/board", swarmGetHandler(s, false, "", http.StatusBadRequest, s.querySwarmBoard)},
		{"GET /api/swarms/{id}/blackboard", swarmGetHandler(s, false, "swarm_blackboard", http.StatusBadRequest, s.querySwarmBlackboard)},
		{"POST /api/swarms/{id}/verify", swarmPostHandler(s, false, false, "", func(_ context.Context, m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request, req struct{ Raw, Recursive bool }) (any, error) {
			return m.VerifySwarmWithV3(r.PathValue("id"), req.Raw, req.Recursive)
		})},
		{"POST /api/swarms/{id}/fides/bind", s.handleFidesBinding},
		{"GET /api/swarms/{id}/authority/status", s.handleAuthorityStatus},
		{"POST /api/swarms/{id}/authority/proposal", s.handleAuthorityProposal},
		{"POST /api/swarms/{id}/authority/vote", s.handleAuthorityVote},
		{"POST /api/swarms/{id}/authority/view-change", s.handleAuthorityViewChange},
		{"POST /api/swarms/{id}/authority/checkpoint", s.handleAuthorityCheckpoint},
		{"POST /api/swarms/{id}/prune", swarmPostHandler(s, true, true, "prune_swarm", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, _ *http.Request, req pruneSwarmReq) (any, error) {
			out, err := m.PruneChildSwarm(ctx, firstNonEmpty(req.CallerConvID, snap.CoordinatorConvID), snap.SwarmID, req.Reason, req.KeepPartial == nil || *req.KeepPartial)
			if err == nil && s.authorityState != nil {
				s.authorityState.removeSwarm(snap.SwarmID)
			}
			return wrapField("swarm", out, err)
		})},
		{"POST /api/swarms/{id}/members/{name}/kill", swarmPostHandler(s, true, false, "", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req struct{ Force bool }) (any, error) {
			return m.KillMember(ctx, snap.SwarmID, snap.CoordinatorConvID, r.PathValue("name"), req.Force)
		})},
		{"POST /api/swarms/{id}/members/{name}/model", swarmPostHandler(s, true, true, "", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req struct{ Model string }) (any, error) {
			mem, err := m.SwitchModel(ctx, snap.SwarmID, snap.CoordinatorConvID, r.PathValue("name"), req.Model)
			return wrapField("member", mem, err)
		})},
		{"POST /api/swarms/{id}/finish", swarmPostHandler(s, true, false, "finish_swarm", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, _ *http.Request, req finishSwarmReq) (any, error) {
			out, err := m.FinishSwarmWithForce(ctx, snap.SwarmID, snap.CoordinatorConvID, req.Status, req.KillMembers, true, req.Force)
			if err == nil && s.authorityState != nil {
				s.authorityState.removeSwarm(snap.SwarmID)
			}
			return wrapField("swarm", out, err)
		})},
		{"POST /api/swarms/{id}/tasks/{name}/skip", swarmPostHandler(s, true, true, "skip_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req skipTaskReq) (any, error) {
			task, err := m.SkipTask(swarm.SkipTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason, SupersededBy: req.SupersededBy, Cascade: req.Cascade,
			})
			if err != nil {
				return nil, err
			}
			action := "task_skipped"
			if task.Status == swarm.TaskStatusSuperseded {
				action = "task_superseded"
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, action), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/cancel", swarmPostHandler(s, true, true, "cancel_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req cancelTaskReq) (any, error) {
			task, err := m.CancelTask(swarm.CancelTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason, Cascade: req.Cascade,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_cancelled"), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/hold", swarmPostHandler(s, true, true, "hold_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req holdTaskReq) (any, error) {
			task, err := m.HoldTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_held"), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/resume", swarmPostHandler(s, true, true, "resume_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req holdTaskReq) (any, error) {
			task, err := m.ResumeTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_resumed"), nil
		})},
		{"POST /api/swarms/{id}/archive", swarmPostHandler(s, true, true, "archive_swarm", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, _ *http.Request, req archiveSwarmReq) (any, error) {
			archived := req.Archived == nil || *req.Archived
			sum, err := m.SetSwarmArchived(snap.SwarmID, archived)
			if err != nil {
				return nil, err
			}
			updated, _ := m.GetSwarm(snap.SwarmID)
			s.broadcastSwarmImmediate(snap.SwarmID, updated, "swarm_archived")
			return map[string]any{
				"summary":         sum,
				"archived":        sum.Archived,
				"swarm":           updated,
				"effective_stats": swarm.ComputeEffectiveTaskStats(updated),
			}, nil
		})},
		{"POST /api/verify/run", s.handleVerifyRun},
		{"GET /api/worktrees", s.handleListWorktrees},
		{"POST /api/worktrees/prune", s.handlePruneWorktrees},
		{"POST /api/swarms/{id}/attention/{eventId}", swarmPostHandler(s, false, true, "", func(ctx context.Context, m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request, req resolveAttnReq) (any, error) {
			id, eventID, err := r.PathValue("id"), r.PathValue("eventId"), error(nil)
			if req.Answers != nil {
				err = m.ResolvePendingAttentionAnswers(ctx, id, eventID, req.Answers)
			} else {
				err = m.ResolvePendingAttention(ctx, id, eventID, req.Allow, req.Answer)
			}
			if err != nil {
				return nil, err
			}
			snap, _ := m.GetSwarm(id)
			return map[string]any{"resolved": true, "swarm": snap}, nil
		})},
		{"GET /api/workspaces", s.handleListWorkspaces},
		{"GET /api/workspaces/graph", s.handleWorkspaceGraph},
		{"GET /api/workspaces/events", s.handleWorkspaceEvents},
		{"POST /api/workspaces/message", swarmPostHandler(s, false, true, "workspace_message", func(_ context.Context, m *swarm.Manager, _ *swarm.SwarmSnapshot, _ *http.Request, req wsMsgReq) (any, error) {
			return m.WorkspaceMessage(swarm.WorkspaceMessageRequest{
				WSKey: firstNonEmpty(req.WSKey, req.WS), WorkspaceURIs: req.WorkspaceURIs, FromLabel: sanitizeWorkspaceLabel(req.FromLabel),
				To: req.To, ToMember: req.ToMember, Intent: req.Intent, Paths: req.Paths, Text: req.Text,
				ThreadID: req.ThreadID, TTLHops: req.TTLHops, Silent: req.Silent, Wake: req.Wake,
				Branch: req.Branch, CommitSHA: req.CommitSHA, ArtifactRef: req.ArtifactRef,
			})
		})},
		{"POST /api/mcp/call", s.handleMCPCall},
		{"POST /api/hooks/session-start", hookHandler(s, func(m *swarm.Manager, req hookSessionReq) map[string]any {
			return injectStepsMap(buildHookInjectSteps(m.BuildSessionStartContextWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths), nil))
		})},
		{"POST /api/hooks/pre-invocation", hookHandler(s, func(m *swarm.Manager, req hookPreInvReq) map[string]any {
			return injectStepsMap(buildHookInjectSteps(m.BuildPreInvocationDeltaWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths, req.InvocationNum), s.buildPreInvocationUISteps(req.ConversationID)))
		})},
		{"POST /api/hooks/post-tool-use", s.handleHookPostToolUse},
		{"GET /api/sessions/{conv_id}/wakes", s.handleSessionWakesSSE},
		{"POST /api/sessions/{conv_id}/wakes/{id}/ack", s.handleSessionWakeAck},
		{"POST /api/hooks/cursor-pre-tool", s.handleHookCursorPreTool},
		{"POST /api/hooks/pre-tool-ticket", s.handleHookCursorPreTool},
		{"POST /api/hooks/stop", hookHandler(s, func(m *swarm.Manager, req struct {
			ConversationID string `json:"conversationId"`
		}) map[string]any {
			if block, reason := m.CheckStopGuard(req.ConversationID); block {
				return map[string]any{"decision": "continue", "reason": reason}
			}
			return nil
		})},
	} {
		s.mux.HandleFunc(rt.pat, s.auth(rt.fn))
	}
	s.RegisterDriverAndMCPRoutes(s.mux)
	s.registerOptionalPprofRoutes()
}

func injectStepsMap(steps []hookInjectedStep) map[string]any {
	if len(steps) == 0 {
		return nil
	}
	return map[string]any{"injectSteps": steps}
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		gw, _ := gzip.NewWriterLevel(io.Discard, gzip.DefaultCompression)
		return gw
	},
}

func gzipStaticBytes(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	gw := gzipWriterPool.Get().(*gzip.Writer)
	var gzBuf bytes.Buffer
	gw.Reset(&gzBuf)
	_, werr := gw.Write(raw)
	cerr := gw.Close()
	gw.Reset(io.Discard)
	gzipWriterPool.Put(gw)
	if werr == nil && cerr == nil && gzBuf.Len() < len(raw) {
		return gzBuf.Bytes()
	}
	return nil
}

func computeETag(raw []byte) string {
	sum := sha256.Sum256(raw)
	return fmt.Sprintf(`"%x"`, sum[:16])
}

func buildStaticAsset(raw []byte, ct string) cachedStaticAsset {
	return cachedStaticAsset{raw: raw, gz: gzipStaticBytes(raw), etag: computeETag(raw), contentType: ct}
}

func buildStaticAssets(appJS []byte) map[string]cachedStaticAsset {
	assets := make(map[string]cachedStaticAsset, 4)
	for _, spec := range [][2]string{
		{"assets/index.html", "text/html; charset=utf-8"},
		{"assets/styles.css", "text/css; charset=utf-8"},
		{"assets/preload.js", "application/javascript; charset=utf-8"},
		{"assets/logo.svg", "image/svg+xml"},
	} {
		if raw, err := fs.ReadFile(embeddedAssets, spec[0]); err == nil {
			assets[spec[0]] = buildStaticAsset(raw, spec[1])
		}
	}
	if len(appJS) > 0 {
		assets["app.js"] = buildStaticAsset(appJS, "application/javascript; charset=utf-8")
	}
	return assets
}

func acceptsGzip(hdr string) bool {
	hdr = strings.TrimSpace(hdr)
	if hdr == "" {
		return false
	}
	if strings.EqualFold(hdr, "gzip") {
		return true
	}
	for hdr != "" {
		var part string
		part, hdr, _ = strings.Cut(hdr, ",")
		name, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
			continue
		}
		for params != "" {
			var p string
			p, params, _ = strings.Cut(params, ";")
			if k, v, ok := strings.Cut(p, "="); ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f <= 0 {
					return false
				}
			}
		}
		return true
	}
	return false
}

func matchesETag(r *http.Request, etag string) bool {
	if r == nil || etag == "" {
		return false
	}
	inm := r.Header.Get("If-None-Match")
	for inm != "" {
		var part string
		part, inm, _ = strings.Cut(inm, ",")
		c := strings.TrimPrefix(strings.TrimSpace(part), "W/")
		if c == "*" || c == etag {
			return true
		}
	}
	return false
}

func serveCachedStaticAsset(w http.ResponseWriter, r *http.Request, asset cachedStaticAsset) {
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", asset.etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, asset.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	body := asset.raw
	if r != nil && len(asset.gz) > 0 && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		w.Header().Set("Content-Encoding", "gzip")
		body = asset.gz
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func statLiveAsset(liveDir, name string) ([10]assetFileSig, int, bool) {
	var sigs [10]assetFileSig
	if name == "app.js" {
		if len(appJSModules) > len(sigs) {
			return sigs, 0, false
		}
		for i, mod := range appJSModules {
			rel := strings.TrimPrefix(mod, "assets/")
			fi, err := os.Stat(filepath.Join(liveDir, rel))
			if err != nil || fi.IsDir() {
				return sigs, 0, false
			}
			sigs[i] = assetFileSig{modNano: fi.ModTime().UnixNano(), size: fi.Size()}
		}
		return sigs, len(appJSModules), true
	}
	fi, err := os.Stat(filepath.Join(liveDir, strings.TrimPrefix(name, "assets/")))
	if err != nil || fi.IsDir() {
		return sigs, 0, false
	}
	sigs[0] = assetFileSig{modNano: fi.ModTime().UnixNano(), size: fi.Size()}
	return sigs, 1, true
}

func (s *Server) serveLiveAsset(w http.ResponseWriter, r *http.Request, liveDir, name, ct string) bool {
	sigs, sigN, ok := statLiveAsset(liveDir, name)
	if !ok {
		return false
	}
	s.liveAssetsMu.RLock()
	entry, hit := s.liveAssets[name]
	s.liveAssetsMu.RUnlock()
	if hit && entry.dir == liveDir && entry.sigN == sigN && entry.sigs == sigs {
		if matchesETag(r, entry.asset.etag) {
			serveCachedStaticAsset(w, r, entry.asset)
			return true
		}
		if r != nil && !entry.gzChecked && acceptsGzip(r.Header.Get("Accept-Encoding")) {
			s.liveAssetsMu.Lock()
			cur, curHit := s.liveAssets[name]
			if curHit && cur.dir == liveDir && cur.sigN == sigN && cur.sigs == sigs && !cur.gzChecked {
				cur.asset.gz = gzipStaticBytes(cur.asset.raw)
				cur.gzChecked = true
				if s.liveAssets == nil {
					s.liveAssets = make(map[string]liveAssetCacheEntry)
				}
				s.liveAssets[name] = cur
				entry = cur
			} else if curHit && cur.dir == liveDir && cur.sigN == sigN && cur.sigs == sigs {
				entry = cur
			}
			s.liveAssetsMu.Unlock()
		}
		serveCachedStaticAsset(w, r, entry.asset)
		return true
	}

	var (
		raw []byte
		err error
	)
	if name == "app.js" {
		raw, err = buildAppJSFromDir(liveDir)
	} else {
		raw, err = os.ReadFile(filepath.Join(liveDir, strings.TrimPrefix(name, "assets/")))
	}
	if err != nil || len(raw) == 0 {
		return false
	}
	etag := computeETag(raw)
	newEntry := liveAssetCacheEntry{
		dir:  liveDir,
		sigs: sigs,
		sigN: sigN,
		asset: cachedStaticAsset{
			raw:         raw,
			etag:        etag,
			contentType: ct,
		},
	}
	if !matchesETag(r, etag) && r != nil && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		newEntry.asset.gz = gzipStaticBytes(raw)
		newEntry.gzChecked = true
	}
	s.liveAssetsMu.Lock()
	if s.liveAssets == nil {
		s.liveAssets = make(map[string]liveAssetCacheEntry)
	}
	s.liveAssets[name] = newEntry
	s.liveAssetsMu.Unlock()
	serveCachedStaticAsset(w, r, newEntry.asset)
	return true
}

func (s *Server) liveAssetsDir() string {
	if strings.TrimSpace(os.Getenv("NECTERE_LIVE_ASSETS")) == "0" {
		return ""
	}
	if envDir := strings.TrimSpace(os.Getenv("NECTERE_LIVE_ASSETS_DIR")); envDir != "" {
		if st, err := os.Stat(filepath.Join(envDir, "index.html")); err == nil && !st.IsDir() {
			return envDir
		}
	}
	if s.cfg.PluginRoot != "" {
		cand := filepath.Join(s.cfg.PluginRoot, "internal", "server", "assets")
		if st, err := os.Stat(filepath.Join(cand, "index.html")); err == nil && !st.IsDir() {
			return cand
		}
	}
	return ""
}

func buildAppJSFromDir(assetsDir string) ([]byte, error) {
	var buf bytes.Buffer
	for _, name := range appJSModules {
		rel := strings.TrimPrefix(name, "assets/")
		b, err := os.ReadFile(filepath.Join(assetsDir, rel))
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&buf, "\n/* --- %s --- */\n", filepath.Base(name))
		buf.Write(b)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes(), nil
}

func (s *Server) serveStatic(name, ct string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if name == "assets/index.html" && r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		if liveDir := s.liveAssetsDir(); liveDir != "" {
			if s.serveLiveAsset(w, r, liveDir, name, ct) {
				return
			}
		}
		if asset, ok := s.staticAssets[name]; ok {
			serveCachedStaticAsset(w, r, asset)
			return
		}
		if raw, err := fs.ReadFile(embeddedAssets, name); err == nil && len(raw) > 0 {
			serveCachedStaticAsset(w, r, buildStaticAsset(raw, ct))
			return
		}
		http.Error(w, "asset missing: "+name, http.StatusNotFound)
	}
}

func nonNilSlice[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func parseOptPosInt(raw string) (int, bool) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	return n, err == nil && n > 0
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func (s *Server) decodeBody(w http.ResponseWriter, r *http.Request, dst any, badMsg string) bool {
	if err := decodeJSON(r, dst); err != nil {
		writeErr(w, http.StatusBadRequest, firstNonEmpty(badMsg, err.Error()))
		return false
	}
	return true
}

func (s *Server) requireSwarms(w http.ResponseWriter) (*swarm.Manager, bool) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return nil, false
	}
	return s.cfg.Swarms, true
}

func (s *Server) requireSwarm(w http.ResponseWriter, id string) (*swarm.Manager, *swarm.SwarmSnapshot, bool) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return nil, nil, false
	}
	snap, ok := swarms.GetSwarm(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "swarm not found")
		return nil, nil, false
	}
	return swarms, snap, true
}

func queryFirst(q url.Values, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(q.Get(k)); v != "" {
			return v
		}
	}
	return ""
}

func queryBool(q url.Values, keys ...string) bool {
	v := queryFirst(q, keys...)
	return v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
}

func decodeSidecarBody(s *Server, w http.ResponseWriter, r *http.Request, dst any) (lsclient.API, bool) {
	if s.cfg.LS == nil {
		writeErr(w, http.StatusServiceUnavailable, "language server unavailable")
		return nil, false
	}
	return s.cfg.LS, s.decodeBody(w, r, dst, "invalid request body")
}

func (s *Server) handleSidecarSendMessage(w http.ResponseWriter, r *http.Request) {
	var req struct{ ConversationID, Message, Model string }
	ls, ok := decodeSidecarBody(s, w, r, &req)
	if !ok {
		return
	}
	convID, msg := strings.TrimSpace(req.ConversationID), strings.TrimSpace(req.Message)
	if convID == "" || msg == "" {
		writeErr(w, http.StatusBadRequest, "conversationId and message are required")
		return
	}
	if err := ls.SendUserCascadeMessage(r.Context(), lsclient.SendMessageParams{CascadeID: convID, Prompt: msg, PlanModel: strings.TrimSpace(req.Model)}); err != nil {
		log.Printf("[nectere/error] sidecar_send_message conv=%s err=%v", convID, err)
		writeErr(w, http.StatusBadGateway, "could not deliver message to conversation")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "conversationId": convID})
}

func (s *Server) handleSidecarNewConversation(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Message, Title, Model string
		WorkspaceURIs         []string `json:"workspaceUris"`
	}
	ls, ok := decodeSidecarBody(s, w, r, &req)
	if !ok {
		return
	}
	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		writeErr(w, http.StatusBadRequest, "message is required")
		return
	}
	convID, err := ls.StartCascade(r.Context(), lsclient.StartCascadeParams{
		Title: strings.TrimSpace(req.Title), RequestedModel: strings.TrimSpace(req.Model), WorkspaceURIs: req.WorkspaceURIs,
	})
	if err != nil {
		log.Printf("[nectere/error] sidecar_new_conversation start err=%v", err)
		writeErr(w, http.StatusBadGateway, "could not start conversation")
		return
	}
	if err := ls.SendUserCascadeMessage(r.Context(), lsclient.SendMessageParams{CascadeID: convID, Prompt: msg, PlanModel: strings.TrimSpace(req.Model)}); err != nil {
		log.Printf("[nectere/error] sidecar_new_conversation send conv=%s err=%v", convID, err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "conversation started but prompt delivery failed", "conversationId": convID})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "conversationId": convID, "cascadeId": convID})
}

func (s *Server) handleSidecarConvMetadata(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConversationID string `json:"conversationId"`
		SummaryOnly    bool   `json:"summaryOnly"`
	}
	if _, ok := decodeSidecarBody(s, w, r, &req); !ok {
		return
	}
	convID := strings.TrimSpace(req.ConversationID)
	if convID == "" {
		writeErr(w, http.StatusBadRequest, "conversationId is required")
		return
	}
	res, err := s.getConvMetadata(r.Context(), convID, req.SummaryOnly || isSummaryOnlyRequest(r))
	if err != nil {
		log.Printf("[nectere/error] sidecar_conv_metadata conv=%s err=%v", convID, err)
		writeErr(w, http.StatusBadGateway, "could not load conversation metadata")
		return
	}
	resp := map[string]any{"conversationId": convID, "trajectory": res.Snapshot}
	if res.SummaryOnly {
		resp["summaryOnly"] = true
	}
	if res.Truncated {
		resp["truncated"] = true
	}
	writeJSON(w, http.StatusOK, resp)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
func (r *statusRecorder) WriteHeader(code int)        { r.status = code; r.ResponseWriter.WriteHeader(code) }

func (s *Server) isTokenValid(got string) bool {
	if s.cfg.Token == "" {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.Token)) == 1 {
		return true
	}
	return s.cfg.PreviousToken != "" && !s.cfg.PreviousTokenExpiresAt.IsZero() &&
		time.Now().Before(s.cfg.PreviousTokenExpiresAt) &&
		subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.PreviousToken)) == 1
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
			execReq, handled, status, msg := s.authenticateExecRequest(r)
			if !handled {
				log.Printf("[nectere/error] auth_rejected method=%s path=%s", r.Method, r.URL.Path)
				writeErr(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			if status != 0 {
				log.Printf("[nectere/error] exec_auth_rejected method=%s path=%s status=%d", r.Method, r.URL.Path, status)
				writeErr(w, status, msg)
				return
			}
			r = execReq
		}
		start, rec := time.Now(), &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)
		if dur := time.Since(start); dur > slowRPCLatencyThreshold && r.URL.Path != "/api/events" && !strings.HasSuffix(r.URL.Path, "/wakes") {
			log.Printf("[nectere/rpc] slow_http method=%s path=%s status=%d duration_ms=%d", r.Method, r.URL.Path, rec.status, dur.Milliseconds())
		}
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	totalRuns, active := 0, 0
	if s.cfg.Manager != nil {
		runs := s.cfg.Manager.ListRuns()
		totalRuns = len(runs)
		for _, run := range runs {
			if run.Status == engine.RunStatusRunning {
				active++
			}
		}
	}
	lsOK, modelCount := false, 0
	if s.cfg.LS != nil {
		if sp, ok := s.cfg.LS.(interface{ CachedModelStatus() (int, bool) }); ok {
			modelCount, lsOK = sp.CachedModelStatus()
		} else {
			ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
			defer cancel()
			if models, err := s.cfg.LS.GetModels(ctx); err == nil {
				lsOK, modelCount = true, len(models)
			}
		}
	}
	var swarmCounts swarm.SwarmCounts
	var storeStats swarm.SwarmStoreStats
	if s.cfg.Swarms != nil {
		swarmCounts, storeStats = s.cfg.Swarms.SwarmCounts(), s.cfg.Swarms.AggregateStoreStats()
	}
	payload := map[string]any{
		"status": "ok", "uptime_seconds": int(time.Since(s.started).Seconds()),
		"ls_connected": lsOK, "model_count": modelCount, "active_runs": active, "total_runs": totalRuns,
		"active_swarms": swarmCounts.Active, "total_swarms": swarmCounts.Total,
		"active_sse_subscribers": s.events.ActiveCount(), "swarm_counts": swarmCounts, "store_stats": storeStats,
		"plugin_root": s.cfg.PluginRoot, "data_dir": s.cfg.DataDir,
	}
	if hint := modelprofile.Active().MeshDegradedHint; hint != "" {
		payload["mesh_degraded_hint"] = hint
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if s.cfg.LS == nil {
		writeErr(w, http.StatusServiceUnavailable, "language server client unavailable")
		return
	}
	var enriched []swarm.EnrichedModelInfo
	var err error
	if s.cfg.Swarms != nil {
		enriched, err = s.cfg.Swarms.EnrichedModels(r.Context())
	} else if models, mErr := s.cfg.LS.GetModels(r.Context()); mErr != nil {
		err = mErr
	} else {
		enriched = swarm.ModelMetadataForAPI(models, nil, swarm.DefaultCongestionLoader().Snapshot())
	}
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": enriched})
}

func (s *Server) registryAgents() []swarm.AgentDescriptor {
	if s.cfg.Swarms != nil {
		if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
			return reg.List()
		}
	}
	return nil
}

func (s *Server) handleAgents(w http.ResponseWriter, r *http.Request) {
	refresh := queryBool(r.URL.Query(), "refresh")
	if s.cfg.Swarms != nil {
		if refresh {
			if strings.TrimSpace(s.cfg.PluginRoot) != "" {
				_ = s.cfg.Swarms.LoadAgentRegistry(s.cfg.PluginRoot)
			} else if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
				_ = reg.Reload()
			}
		}
		if list := s.registryAgents(); len(list) > 0 {
			writeJSON(w, http.StatusOK, map[string]any{"agents": list})
			return
		}
	}
	var agentsDir string
	if strings.TrimSpace(s.cfg.PluginRoot) != "" {
		agentsDir = filepath.Join(s.cfg.PluginRoot, "agents")
	}
	var modTime time.Time
	var hasMod bool
	if agentsDir != "" {
		if fi, err := os.Stat(agentsDir); err == nil && fi.IsDir() {
			modTime, hasMod = fi.ModTime(), true
		}
	}
	if !refresh {
		s.agentsMu.RLock()
		hit := s.agentsCacheLoaded && s.agentsCacheDir == agentsDir && s.agentsCacheHasMod == hasMod && (!hasMod || s.agentsCacheMod.Equal(modTime))
		cached := s.agentsCache
		s.agentsMu.RUnlock()
		if hit {
			writeJSON(w, http.StatusOK, map[string]any{"agents": cached})
			return
		}
	}
	var agents []swarm.AgentDescriptor
	if agentsDir != "" {
		if reg, err := swarm.LoadAgentRegistry(agentsDir); err == nil {
			agents = reg.List()
		}
	}
	if len(agents) == 0 {
		agents = s.registryAgents()
	}
	agents = nonNilSlice(agents)
	s.agentsMu.Lock()
	s.agentsCacheDir, s.agentsCacheMod, s.agentsCacheHasMod, s.agentsCacheLoaded, s.agentsCache = agentsDir, modTime, hasMod, true, agents
	s.agentsMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"agents": agents})
}

func pipelineFileExt(e fs.DirEntry) (string, bool) {
	if e.IsDir() {
		return "", false
	}
	ext := strings.ToLower(filepath.Ext(e.Name()))
	return ext, ext == ".yaml" || ext == ".yml" || ext == ".json"
}

func (s *Server) pipelineSources() []struct{ dir, label string } {
	return []struct{ dir, label string }{
		{filepath.Join(s.cfg.PluginRoot, "pipelines"), "builtin"},
		{filepath.Join(s.cfg.DataDir, "pipelines"), "user"},
	}
}

func (s *Server) inlinePipelinePath(name string) string {
	return filepath.Join(s.cfg.PluginRoot, "pipelines", name)
}

func (s *Server) pipelinesDirSignature() string {
	var sb strings.Builder
	for _, src := range s.pipelineSources() {
		sb.WriteString(src.dir + "=")
		fi, err := os.Stat(src.dir)
		if err != nil {
			sb.WriteString("missing;")
			continue
		}
		sb.WriteString(strconv.FormatInt(fi.ModTime().UnixNano(), 10))
		if compFI, err := os.Stat(filepath.Join(src.dir, "components")); err == nil {
			fmt.Fprintf(&sb, "|comp:%d", compFI.ModTime().UnixNano())
		}
		if entries, err := os.ReadDir(src.dir); err == nil {
			for _, e := range entries {
				if _, ok := pipelineFileExt(e); ok {
					sb.WriteByte('|')
					sb.WriteString(e.Name())
					if info, ierr := e.Info(); ierr == nil {
						fmt.Fprintf(&sb, ":%d:%d", info.Size(), info.ModTime().UnixNano())
					}
				}
			}
		}
		sb.WriteByte(';')
	}
	return sb.String()
}

func (s *Server) listPipelineSummariesReadOnly() []PipelineSummary {
	return s.getPipelineSummaries(false)
}

func (s *Server) listPipelineSummaries() []PipelineSummary {
	return s.getPipelineSummaries(true)
}

func (s *Server) getPipelineSummaries(cloneOnHit bool) []PipelineSummary {
	now := time.Now()
	s.pipelinesMu.RLock()
	if s.pipelinesCached && !s.pipelinesCheckedAt.IsZero() && now.Sub(s.pipelinesCheckedAt) < pipelineSigCacheTTL {
		cached := s.pipelinesCache
		if cloneOnHit {
			cached = slices.Clone(cached)
		}
		s.pipelinesMu.RUnlock()
		return cached
	}
	s.pipelinesMu.RUnlock()

	sig := s.pipelinesDirSignature()
	s.pipelinesMu.RLock()
	if s.pipelinesCached && s.pipelinesSig == sig {
		cached := s.pipelinesCache
		if cloneOnHit {
			cached = slices.Clone(cached)
		}
		s.pipelinesMu.RUnlock()
		s.pipelinesMu.Lock()
		if s.pipelinesCached && s.pipelinesSig == sig {
			s.pipelinesCheckedAt = now
		}
		s.pipelinesMu.Unlock()
		return cached
	}
	startGen := s.pipelinesGen
	s.pipelinesMu.RUnlock()

	byID := make(map[string]PipelineSummary)
	for _, src := range s.pipelineSources() {
		entries, err := os.ReadDir(src.dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			ext, ok := pipelineFileExt(e)
			if !ok {
				continue
			}
			fullPath := filepath.Join(src.dir, e.Name())
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				continue
			}
			id := strings.TrimSuffix(e.Name(), ext)
			sum := PipelineSummary{ID: id, Name: id, Source: src.label, Path: fullPath, YAML: string(raw)}
			if plan, err := schema.ParseAndValidate(raw, fullPath); err != nil {
				sum.ParseError = err.Error()
			} else {
				sum.Name, sum.Description, sum.Plan = plan.Pipeline.Name, plan.Pipeline.Description, plan
			}
			byID[id] = sum
		}
	}
	out := make([]PipelineSummary, 0, len(byID))
	for _, v := range byID {
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b PipelineSummary) int { return cmp.Compare(a.ID, b.ID) })

	s.pipelinesMu.Lock()
	if s.pipelinesGen == startGen {
		s.pipelinesSig, s.pipelinesCache, s.pipelinesCached, s.pipelinesCheckedAt = sig, out, true, now
	}
	s.pipelinesMu.Unlock()
	if cloneOnHit {
		return slices.Clone(out)
	}
	return out
}

func (s *Server) handleValidatePipeline(w http.ResponseWriter, r *http.Request) {
	var req struct {
		YAML       string `json:"yaml"`
		SourcePath string `json:"source_path"`
	}
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	plan, err := schema.ParseAndValidate([]byte(req.YAML), firstNonEmpty(req.SourcePath, s.inlinePipelinePath("inline.yaml")))
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"valid": false, "error": err.Error()})
		return
	}
	warnings := slices.Clone(plan.Warnings)
	if s.cfg.LS != nil {
		for _, n := range plan.Pipeline.Nodes {
			if n.Model == "" {
				continue
			}
			res, mErr := s.cfg.LS.ResolveModel(r.Context(), n.Model)
			if mErr != nil {
				writeJSON(w, http.StatusOK, map[string]any{"valid": false, "error": fmt.Sprintf("node %q: %v", n.ID, mErr)})
				return
			}
			if res.Warning != "" {
				warnings = append(warnings, fmt.Sprintf("node %q: %s", n.ID, res.Warning))
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"valid": true, "plan": plan, "warnings": warnings})
}

func (s *Server) handleSavePipeline(w http.ResponseWriter, r *http.Request) {
	var req struct{ ID, YAML string }
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	id := sanitizeFileID(req.ID)
	if id == "" {
		writeErr(w, http.StatusBadRequest, "pipeline id is required")
		return
	}
	userDir := filepath.Join(s.cfg.DataDir, "pipelines")
	if err := os.MkdirAll(userDir, 0o700); err != nil {
		logIfDiskError("save_pipeline_mkdir", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	target := filepath.Join(userDir, id+".yaml")
	plan, err := schema.ParseAndValidate([]byte(req.YAML), s.inlinePipelinePath(id+".yaml"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.WriteFile(target, []byte(req.YAML), 0o600); err != nil {
		logIfDiskError("save_pipeline_write", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.pipelinesMu.Lock()
	s.pipelinesGen++
	s.pipelinesCached, s.pipelinesSig, s.pipelinesCheckedAt = false, "", time.Time{}
	s.pipelinesMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"saved": true, "id": id, "path": target, "plan": plan})
}

func (s *Server) handleStartRun(w http.ResponseWriter, r *http.Request) {
	var req startRunReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	var plan *schema.ValidatedPlan
	var err error
	switch {
	case strings.TrimSpace(req.YAML) != "":
		plan, err = schema.ParseAndValidate([]byte(req.YAML), s.inlinePipelinePath("inline.yaml"))
	case strings.TrimSpace(req.PipelinePath) != "":
		plan, err = schema.LoadFile(req.PipelinePath)
	case strings.TrimSpace(req.PipelineID) != "":
		for _, sum := range s.listPipelineSummariesReadOnly() {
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
		err = errors.New("provide one of pipeline_id, pipeline_path, or yaml")
	}
	if err == nil {
		if st, runErr := s.cfg.Manager.StartRun(r.Context(), plan, req.Inputs, req.WorkspaceURIs); runErr == nil {
			writeJSON(w, http.StatusAccepted, map[string]any{"run": st})
			return
		} else {
			err = runErr
		}
	}
	writeErr(w, http.StatusBadRequest, err.Error())
}

type swarmListSummary struct {
	swarm.SwarmSummary
	EffectiveTaskCount int      `json:"effective_task_count"`
	SkippedTasks       int      `json:"skipped_tasks"`
	ActiveTasks        int      `json:"active_tasks"`
	BlockedTasks       int      `json:"blocked_tasks"`
	FailedTasks        int      `json:"failed_tasks"`
	IssueCount         int      `json:"issue_count"`
	BlackboardCount    int      `json:"blackboard_count"`
	Archived           bool     `json:"archived"`
	Paused             bool     `json:"paused"`
	TaskBuckets        []string `json:"task_buckets,omitempty"`
}

func (s *Server) swarmBlackboardCount(m *swarm.Manager, swarmID string) int {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return 0
	}
	entries, err := m.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: swarmID})
	if err != nil {
		logIfDiskError("swarm_blackboard_count", err)
		return 0
	}
	return len(entries)
}

func extractBlackboardEntry(sc any) (*swarm.BlackboardEntry, bool) {
	switch v := sc.(type) {
	case *swarm.BlackboardEntry:
		if v != nil {
			return v, true
		}
	case swarm.BlackboardEntry:
		cp := v
		return &cp, true
	case map[string]any:
		if raw, ok := v["entry"]; ok {
			return extractBlackboardEntry(raw)
		}
	}
	return nil, false
}

func (s *Server) broadcastSwarmImmediate(swarmID string, snap *swarm.SwarmSnapshot, action string) {
	if s == nil || s.events == nil || swarmID == "" || s.events.ActiveCount() == 0 {
		return
	}
	var boardSeq uint64
	if snap != nil {
		boardSeq = snap.BoardSeq
	}
	s.events.publish(ssePendingKey{event: "swarm", target: swarmID, action: action}, sseEvent{
		Event:     "swarm",
		Target:    swarmID,
		Action:    action,
		BoardSeq:  boardSeq,
		Immediate: true,
	})
}

func (s *Server) finishTaskSurgeryResponse(m *swarm.Manager, swarmID string, task *swarm.TaskRecord, action string) map[string]any {
	updated, _ := m.GetSwarm(swarmID)
	ready, _ := m.ReadyTasks(swarmID)
	s.broadcastSwarmImmediate(swarmID, updated, action)
	return map[string]any{
		"task":            task,
		"swarm":           updated,
		"ready_tasks":     ready,
		"effective_stats": swarm.ComputeEffectiveTaskStats(updated),
		"orphan_hints":    nonNilSlice(swarm.DetectOrphanTaskHints(updated)),
	}
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, map[string]any{"swarms": []swarmListSummary{}})
		return
	}
	if queryBool(r.URL.Query(), "full") {
		writeJSON(w, http.StatusOK, map[string]any{"swarms": s.cfg.Swarms.ListSwarms()})
		return
	}
	raw := s.cfg.Swarms.ListSwarmSummaries()
	out := make([]swarmListSummary, 0, len(raw))
	for _, sum := range raw {
		item := swarmListSummary{
			SwarmSummary:       sum,
			EffectiveTaskCount: sum.EffectiveTaskCount,
			SkippedTasks:       sum.SkippedTasks,
			ActiveTasks:        sum.ActiveTasks,
			BlockedTasks:       sum.BlockedTasks,
			FailedTasks:        sum.FailedTasks,
			IssueCount:         sum.IssueCount,
			Archived:           sum.Archived,
			Paused:             sum.Paused,
			TaskBuckets:        sum.TaskBuckets,
		}
		if sum.Status == swarm.SwarmStatusActive && !item.Archived {
			item.BlackboardCount = s.swarmBlackboardCount(s.cfg.Swarms, sum.SwarmID)
		}
		out = append(out, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{"swarms": out})
}

func (s *Server) handleSwarmStats(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := r.PathValue("id")
	stats, err := swarms.SwarmStoreStats(id)
	if err != nil {
		logIfDiskError("swarm_store_stats", err)
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	resp := map[string]any{"swarm_id": id, "store_stats": stats}
	if disc, discErr := swarms.DiscoverSwarmGoal(id); discErr == nil {
		resp["discovery"] = disc
	} else {
		logIfDiskError("discover_swarm_goal", discErr)
		resp["discovery_error"] = discErr.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSwarmByConversation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusNotFound, "swarm manager unavailable")
		return
	}
	convID := r.PathValue("convId")
	snap, member, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok {
		writeErr(w, http.StatusNotFound, "no swarm linked to conversation")
		return
	}
	ready, _ := s.cfg.Swarms.ReadyTasks(snap.SwarmID)
	memberships := s.cfg.Swarms.MembershipsForConversation(convID)
	if len(memberships) == 0 {
		memberships = s.cfg.Swarms.AllMembershipsForConversation(convID)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"swarm":            snap,
		"member":           member,
		"ready_tasks":      ready,
		"memberships":      memberships,
		"effective_stats":  swarm.ComputeEffectiveTaskStats(snap),
		"orphan_hints":     nonNilSlice(swarm.DetectOrphanTaskHints(snap)),
		"blackboard_count": s.swarmBlackboardCount(s.cfg.Swarms, snap.SwarmID),
	})
}

func (s *Server) handleVerifyRun(w http.ResponseWriter, r *http.Request) {
	broker := s.buildBroker.Load()
	if broker == nil {
		writeErr(w, http.StatusServiceUnavailable, "build broker unavailable")
		return
	}
	if r.Body == nil {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	var req verifyRunReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	var direct buildbroker.RunRequest
	_ = json.Unmarshal(raw, &direct)

	if req.TimeoutSec < 0 || req.TimeoutSeconds < 0 || req.TimeoutMS < 0 || direct.Timeout < 0 {
		writeErr(w, http.StatusBadRequest, "timeout must be non-negative")
		return
	}
	var timeout time.Duration
	switch {
	case req.TimeoutSec > 0:
		timeout = time.Duration(req.TimeoutSec) * time.Second
	case req.TimeoutSeconds > 0:
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	case req.TimeoutMS > 0:
		timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	case direct.Timeout > 0:
		timeout = direct.Timeout
	}

	argv := req.Argv
	if len(argv) == 0 {
		argv = direct.Argv
	}
	env := req.Env
	if len(env) == 0 {
		env = direct.Env
	}

	if ec, ok := execContextFromRequest(r); ok && s.cfg.Swarms != nil && ec.Claims.ConversationID != "" {
		s.cfg.Swarms.RecordMCPActivity(ec.Claims.ConversationID)
	}

	runReq := buildbroker.RunRequest{
		WorkspaceDir:   firstNonEmpty(req.WorkspaceDir, direct.WorkspaceDir),
		WorkspaceKey:   firstNonEmpty(req.WorkspaceKey, direct.WorkspaceKey),
		BaseCommitSHA:  firstNonEmpty(req.BaseCommitSHA, direct.BaseCommitSHA),
		TreeSHA256:     firstNonEmpty(req.TreeSHA256, direct.TreeSHA256),
		PkgClosureHash: firstNonEmpty(req.PkgClosureHash, direct.PkgClosureHash),
		Argv:           argv,
		Env:            env,
		Timeout:        timeout,
		BypassCache:    req.ForceRefresh || req.BypassCache || direct.BypassCache,
	}
	res, err := broker.Run(r.Context(), runReq)
	if err != nil {
		writeErr(w, statusForBuildBrokerErr(err), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func statusForBuildBrokerErr(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, buildbroker.ErrBrokerClosed):
		return http.StatusServiceUnavailable
	case errors.Is(err, buildbroker.ErrInvalidCommand),
		errors.Is(err, buildbroker.ErrForbiddenFlag),
		errors.Is(err, buildbroker.ErrPathTraversal),
		errors.Is(err, buildbroker.ErrForbiddenEnv):
		return http.StatusBadRequest
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) resolveWorktreeManager() (*worktree.Manager, error) {
	if s == nil {
		return nil, errors.New("server unavailable")
	}
	s.wtMu.Lock()
	defer s.wtMu.Unlock()
	if s.worktrees != nil {
		return s.worktrees, nil
	}
	if s.cfg.Swarms != nil {
		if provider, ok := any(s.cfg.Swarms).(interface{ WorktreeManager() *worktree.Manager }); ok {
			if wm := provider.WorktreeManager(); wm != nil {
				return wm, nil
			}
		}
	}
	if s.ownedWorktrees != nil {
		return s.ownedWorktrees, nil
	}
	if s.cfg.Swarms == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	baseRoot := strings.TrimSpace(s.cfg.DataDir)
	if baseRoot == "" {
		return nil, errors.New("worktree manager unavailable")
	}
	wm := worktree.NewManager(filepath.Join(baseRoot, "worktrees"))
	s.ownedWorktrees = wm
	return wm, nil
}

func (s *Server) activeSwarmIDs() map[string]bool {
	active := make(map[string]bool)
	if s == nil || s.cfg.Swarms == nil {
		return active
	}
	for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
		if sum.Status == swarm.SwarmStatusActive && strings.TrimSpace(sum.SwarmID) != "" {
			active[sum.SwarmID] = true
		}
	}
	return active
}

func (s *Server) handleListWorktrees(w http.ResponseWriter, r *http.Request) {
	wm, err := s.resolveWorktreeManager()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	entries, err := wm.ListWorktrees(r.Context())
	if err != nil {
		logIfDiskError("list_worktrees", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	activeSet := s.activeSwarmIDs()
	activeIDs := make([]string, 0, len(activeSet))
	for id := range activeSet {
		activeIDs = append(activeIDs, id)
	}
	slices.Sort(activeIDs)
	out := nonNilSlice(entries)
	writeJSON(w, http.StatusOK, map[string]any{
		"worktrees":        out,
		"count":            len(out),
		"active_swarm_ids": activeIDs,
	})
}

func (s *Server) handlePruneWorktrees(w http.ResponseWriter, r *http.Request) {
	wm, err := s.resolveWorktreeManager()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	var req pruneWorktreesReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	if req.MaxAgeSeconds < 0 || req.MaxAgeHours < 0 || req.MaxAgeHours > 876000 {
		writeErr(w, http.StatusBadRequest, "max_age out of valid range")
		return
	}
	var maxAge time.Duration
	if raw := strings.TrimSpace(req.MaxAge); raw != "" {
		d, pErr := time.ParseDuration(raw)
		if pErr != nil || d < 0 {
			writeErr(w, http.StatusBadRequest, "invalid max_age duration")
			return
		}
		maxAge = d
	} else if req.MaxAgeSeconds > 0 {
		maxAge = time.Duration(req.MaxAgeSeconds) * time.Second
	} else if req.MaxAgeHours > 0 {
		maxAge = time.Duration(req.MaxAgeHours * float64(time.Hour))
	}
	res, err := wm.PruneOrphanWorktreesWithOptions(r.Context(), s.activeSwarmIDs(), maxAge, worktree.PruneOptions{
		DryRun: req.DryRun,
		Force:  req.Force,
	})
	if err != nil {
		logIfDiskError("prune_worktrees", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) querySwarmBoard(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
	q := r.URL.Query()
	since, _ := strconv.ParseUint(strings.TrimSpace(q.Get("since")), 10, 64)
	limit := 200
	if n, ok := parseOptPosInt(q.Get("limit")); ok {
		limit = n
	}
	tail, unreadFalse := queryBool(q, "tail"), false
	var kinds []string
	if k := strings.TrimSpace(q.Get("kind")); k != "" {
		kinds = []string{k}
	}
	return m.ReadBoardWithOptions(swarm.ReadBoardOptions{
		SwarmID: r.PathValue("id"), SinceSeq: since, SinceSeqExplicit: true,
		UnreadOnly: &unreadFalse, Tail: &tail,
		Author: q.Get("author"), TaskName: q.Get("task"), AccordGateID: q.Get("accord"),
		Channel: q.Get("channel"), ThreadID: q.Get("thread_id"), Intent: q.Get("intent"),
		Kinds: kinds, Format: "full", Limit: limit,
	})
}

func (s *Server) querySwarmBlackboard(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
	id, q := r.PathValue("id"), r.URL.Query()
	req := swarm.QueryBlackboardRequest{SwarmID: id, Kind: q.Get("kind"), Domain: q.Get("domain"), Status: q.Get("status"), FilePrefix: queryFirst(q, "file", "file_prefix")}
	req.SinceSeq, _ = strconv.ParseUint(strings.TrimSpace(q.Get("since_seq")), 10, 64)
	if n, ok := parseOptPosInt(q.Get("limit")); ok {
		req.Limit = n
	}
	if strings.TrimSpace(q.Get("include_ancestors")) != "" {
		b := queryBool(q, "include_ancestors")
		req.IncludeAncestors = &b
	}
	entries, err := m.QueryBlackboard(req)
	if err != nil {
		return nil, err
	}
	return map[string]any{"swarm_id": id, "entries": nonNilSlice(entries)}, nil
}

func (s *Server) handleMCPCall(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MCP == nil {
		writeErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	var req struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	if req.Name == mcp.DashboardLinkTool {
		writeJSON(w, http.StatusOK, s.dashboardLink(r, req.Arguments))
		return
	}
	boundArgs, bindErr := bindExecTokenToMCPArgs(r, req.Arguments)
	if bindErr != "" {
		writeErr(w, http.StatusForbidden, bindErr)
		return
	}
	start := time.Now()
	execCtx := r.Context()
	if s.isSidecarHeaderAuth(r) {
		execCtx = mcp.WithSidecarTokenAuth(execCtx)
		execCtx = mcp.WithBridgeSession(execCtx, r.Header.Get(mcp.HeaderBridgeSession))
	}
	res := s.cfg.MCP.Execute(execCtx, req.Name, boundArgs)
	dur := time.Since(start)
	if res.IsError {
		errMsg, kind := firstMCPText(res), "mcp_error"
		if isHMACRejectionText(errMsg) {
			kind = "hmac_rejected"
		} else if isDiskErrorText(errMsg) {
			kind = "disk_error"
		}
		log.Printf("[nectere/error] %s tool=%s duration_ms=%d error=%q", kind, req.Name, dur.Milliseconds(), errMsg)
	}
	if dur > slowRPCLatencyThreshold {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", req.Name, res.IsError, dur.Milliseconds())
	}
	if !res.IsError && s.events.ActiveCount() > 0 {
		if boundArgs["set_ui_prefs"] != nil {
			prefs := s.currentUIPrefs()
			if p, ok := res.Meta["ui_prefs"].(mcp.UIPrefs); ok {
				prefs = p
			} else if p, ok := res.Meta["ui_prefs"].(*mcp.UIPrefs); ok && p != nil {
				prefs = *p
			}
			s.events.PublishPrefs(prefs)
		}
		if mcp.NormalizeToolName(req.Name) == "nex_blackboard_put" {
			entry, hasEntry := extractBlackboardEntry(res.StructuredContent)
			swarmID := ""
			if hasEntry {
				swarmID = strings.TrimSpace(entry.SwarmID)
			}
			if swarmID == "" {
				swarmID, _ = boundArgs["swarm_id"].(string)
				swarmID = strings.TrimSpace(swarmID)
			}
			if swarmID != "" {
				var evEntry any
				if hasEntry {
					evEntry = entry
				}
				s.events.PublishBlackboard(swarmID, s.swarmBlackboardCount(s.cfg.Swarms, swarmID), evEntry)
			}
		}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListWorkspaces(w http.ResponseWriter, r *http.Request) {
	wsKey := queryFirst(r.URL.Query(), "ws", "ws_key")
	if s.cfg.Swarms == nil {
		if wsKey != "" {
			writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{}})
		return
	}
	if wsKey != "" {
		rep, err := s.cfg.Swarms.WorkspaceStatus(r.Context(), swarm.WorkspaceStatusRequest{WSKey: wsKey})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{rep}})
		return
	}
	workspaces, err := s.cfg.Swarms.ListActiveWorkspaces(r.Context())
	if err != nil {
		logIfDiskError("list_workspaces", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": nonNilSlice(workspaces)})
}

func (s *Server) handleWorkspaceEvents(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	var sinceSeq uint64
	if raw := queryFirst(q, "since_seq", "since"); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid since_seq")
			return
		}
		sinceSeq = n
	}
	var limit int
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, ok := parseOptPosInt(raw)
		if !ok {
			writeErr(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = n
	}
	res, err := swarms.WorkspaceRead(swarm.WorkspaceReadRequest{
		WSKey: queryFirst(q, "ws", "ws_key"), SinceSeq: sinceSeq,
		Kind: strings.TrimSpace(q.Get("kind")), Path: strings.TrimSpace(q.Get("path")),
		From: strings.TrimSpace(q.Get("from")), Limit: limit,
	})
	if err != nil {
		logIfDiskError("workspace_events", err)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	res.Events = nonNilSlice(res.Events)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleHookPostToolUse(w http.ResponseWriter, r *http.Request) {
	var req hookPostToolReq
	editedPath := ""
	if s.cfg.Swarms != nil && decodeJSON(r, &req) == nil && req.ToolCall != nil && strings.TrimSpace(req.Error) == "" {
		for _, key := range []string{"Path", "TargetFile", "file_path", "path"} {
			if v, ok := req.ToolCall.Args[key].(string); ok {
				if editedPath = strings.TrimSpace(v); editedPath != "" {
					break
				}
			}
		}
	}
	if editedPath == "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	adv, err := s.cfg.Swarms.RecordFileEdit(swarm.FileEditHookRequest{
		ConversationID: req.ConversationID, RootConversationID: req.RootConversationID,
		WorkspacePaths: req.WorkspacePaths, ToolName: req.ToolCall.Name, EditedPath: editedPath, StepIdx: req.StepIdx,
	})
	if err != nil || adv == nil || strings.TrimSpace(adv.AdvisoryText) == "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	combined := adv.AdvisoryText
	if strings.TrimSpace(req.Result) != "" {
		combined = strings.TrimRight(req.Result, "\r\n") + "\n\n" + adv.AdvisoryText
	}
	writeJSON(w, http.StatusOK, map[string]any{"overwriteResult": combined})
}

func (s *Server) handleHookCursorPreTool(w http.ResponseWriter, r *http.Request) {
	if !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "X-Sidecar-Token header required")
		return
	}
	if s.cfg.MCP == nil {
		writeErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	if r.Body == nil {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	var req hookCursorPreToolReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if strings.TrimSpace(req.ConversationID) == "" || activeconv.IsSyntheticConvID(req.ConversationID) {
		writeErr(w, http.StatusBadRequest, "conversation_id must be a non-empty non-synthetic conversation ID")
		return
	}
	ticket := mcp.CursorPreToolTicket{
		ConversationID:     req.ConversationID,
		RootConversationID: req.RootConversationID,
		ToolName:           req.ToolName,
		ArgsSHA256:         req.ArgsSHA256,
		AltArgsSHA256:      req.AltArgsSHA256,
		GenerationID:       req.GenerationID,
		ToolUseID:          req.ToolUseID,
		WorkspacePaths:     req.WorkspacePaths,
	}
	if err := s.cfg.MCP.RegisterCursorTicket(ticket); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"tool_name":          mcp.NormalizeCursorTicketToolName(req.ToolName),
		"expires_in_seconds": int(mcp.CursorTicketDefaultTTL / time.Second),
	})
}

func sanitizeWorkspaceLabel(raw string) string {
	s := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, strings.TrimSpace(raw))
	if len(s) > 48 {
		s = s[:48]
	}
	return firstNonEmpty(s, "ui")
}

func sanitizeFileID(s string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return -1
	}, strings.TrimSpace(s))
}

func decodeJSON(r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return err
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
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

func containsAnyFold(msg string, substrs ...string) bool {
	lo := strings.ToLower(msg)
	return slices.ContainsFunc(substrs, func(s string) bool { return strings.Contains(lo, s) })
}

func isHMACRejectionText(msg string) bool {
	return containsAnyFold(msg, "caller identity verification failed", "invalid caller identity signature",
		"unverified caller identity", "exec token verification failed", "exec token binding failed", "exec token scope mismatch")
}

func isDiskErrorText(msg string) bool {
	return containsAnyFold(msg, "no space left on device", "enospc", "disk quota exceeded", "read-only file system", "input/output error")
}

func logIfDiskError(op string, err error) {
	if op != "" && err != nil && (errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EIO) || isDiskErrorText(err.Error())) {
		log.Printf("[nectere/error] disk_error op=%s error=%q", op, err.Error())
	}
}

func statusForSwarmErr(err error, fallback int) int {
	if err == nil {
		return http.StatusOK
	}
	if containsAnyFold(err.Error(), "not found", "unknown swarm") {
		return http.StatusNotFound
	}
	return fallback
}
