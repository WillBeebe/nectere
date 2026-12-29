package server

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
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

	"github.com/WillBeebe/nectere/v2/fariui/surfaces/voicehud"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/policyopt"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasksteps"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

var slowRPCLatencyThreshold = 500 * time.Millisecond

// Config configures the Sidecar HTTP server.
type Config struct {
	PluginRoot, DataDir, Token, HMACKey, PreviousToken string
	PreviousTokenExpiresAt                             time.Time
	LS                                                 lsclient.API
	InteractiveWakes                                   *InteractiveWakeHub
	Manager                                            *engine.Manager
	Swarms                                             *swarm.Manager
	MCP                                                *mcp.Executor
	BuildBroker                                        *buildbroker.Broker
	Posta                                              PostaRuntime
	Worktrees                                          *worktree.Manager
	Jev                                                *decisions.ShadowRunner
	Events                                             *codevents.Store
	EventSink                                          *codevents.Sink
	Optimizer                                          *policyopt.Optimizer
	ComlinkReconnect                                   func() swarm.FederationLifecycleStatus
	ComlinkStatus                                      func() swarm.FederationLifecycleStatus
	SharedHistory                                      SharedHistoryProvider
	Supervisor                                         *Supervisor
	HostLabel                                          string
	HostKind                                           string
	ReviewPortAllowedPrincipals                        map[string][]string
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
	// authorityStateTracker is a nil-safe hook satisfied by optional BFT
	// authority cluster tracking (wired by t12's authority_routes.go).
	authorityStateTracker interface {
		removeSwarm(swarmID string)
	}
	hookSessionReq struct {
		ConversationID     string   `json:"conversationId"`
		RootConversationID string   `json:"rootConversationId"`
		WorkspacePaths     []string `json:"workspacePaths"`
		Host               string   `json:"host,omitempty"`
		HookEventName      string   `json:"hookEventName,omitempty"`
		EventSeq           string   `json:"eventSeq,omitempty"`
		LogicalTurnID      string   `json:"logicalTurnId,omitempty"`
		StepIdx            int      `json:"stepIdx,omitempty"`
	}
	hookPreInvReq struct {
		hookSessionReq
		InvocationNum int  `json:"invocationNum"`
		ContextOnly   bool `json:"contextOnly,omitempty"`
	}
	hookStopReq struct {
		ConversationID string `json:"conversationId"`
		Host           string `json:"host,omitempty"`
		HookEventName  string `json:"hookEventName,omitempty"`
		EventSeq       string `json:"eventSeq,omitempty"`
		LogicalTurnID  string `json:"logicalTurnId,omitempty"`
		StepIdx        int    `json:"stepIdx,omitempty"`
		FullyIdle      *bool  `json:"fullyIdle,omitempty"`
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
	startRunReq struct {
		PipelineID    string            `json:"pipeline_id"`
		PipelinePath  string            `json:"pipeline_path"`
		YAML          string            `json:"yaml"`
		Inputs        map[string]string `json:"inputs"`
		WorkspaceURIs []string          `json:"workspace_uris"`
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
		posta              *postaInbox
		graphPaintMu       sync.Mutex
		graphPaintCounts   map[string]graphPaintMetric
		cfg                Config
		recordings         *farirecord.Recorder
		recordMu           sync.Mutex
		recordGrants       sync.Map
		mux                *http.ServeMux
		started            time.Time
		events             *eventHub
		interactiveWakes   *InteractiveWakeHub
		snapshotCache      *swarmSnapshotCache
		stepActivity       *stepActivityCache
		swarmListCache     cachedSwarmList
		contextIndexCache  contextIndexCacheState
		contextIndexGen    atomic.Uint64
		contextDraftCache  *contextPlanDraftCache
		bbVersion          atomic.Uint64
		healthStatsMu      sync.Mutex
		healthStatsCached  bool
		healthStatsAt      time.Time
		healthStoreStats   swarm.SwarmStoreStats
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
		hookTurnsCtx       context.Context
		stopHookTurns      context.CancelFunc
		hookUIOnce         sync.Once
		hookUICache        *hookUICache
		prefsMu            sync.RWMutex
		memPrefs           mcp.UIPrefs
		hasMemPref         bool
		policyMu           sync.Mutex
		expMu              sync.Mutex
		memPolicyOv        *swarm.RuntimePolicyOverride
		buildBroker        atomic.Pointer[buildbroker.Broker]
		jevRunner          atomic.Pointer[decisions.ShadowRunner]
		sharedHistory      atomic.Pointer[sharedHistoryHolder]
		metricsHistory     atomic.Pointer[metricsHistoryHolder]
		impactRecorder     atomic.Pointer[impactHolder]
		graphsMu           sync.Mutex
		graphsScanMu       sync.Mutex
		graphsCache        map[graphsCacheKey]graphsCacheEntry
		graphsNow          func() time.Time
		wtMu               sync.Mutex
		worktrees          *worktree.Manager
		ownedWorktrees     *worktree.Manager
		authorityState     authorityStateTracker
		voiceMu            sync.Mutex
		voiceSessions      *voicegraph.SessionHub
		timingCalls        timingRegistry
		voiceAda           *voicegraph.AdaClient
		watchEffects       *watchEffectStore
	}
)

const (
	pipelineSigCacheTTL = 5 * time.Second
	healthStoreStatsTTL = 5 * time.Second
	maxJSONBodyBytes    = 4 << 20
)

// New constructs a Server wired to Config.
func New(cfg Config) *Server {
	if m := cfg.MCP; m != nil {
		m.DataDir, m.Token, m.HMACKey = cmp.Or(m.DataDir, cfg.DataDir), cmp.Or(m.Token, cfg.Token), cmp.Or(m.HMACKey, cfg.HMACKey)
		if m.PreviousToken == "" && cfg.PreviousToken != "" {
			m.PreviousToken, m.PreviousTokenExpiresAt = cfg.PreviousToken, cfg.PreviousTokenExpiresAt
		}
	}
	interactiveWakes := cfg.InteractiveWakes
	if interactiveWakes == nil {
		interactiveWakes = NewInteractiveWakeHub()
	}
	s := &Server{
		cfg: cfg, mux: http.NewServeMux(), started: time.Now().UTC(),
		events: newEventHub(), interactiveWakes: interactiveWakes,
		snapshotCache:     newSwarmSnapshotCache(defaultSwarmSnapshotCacheSize),
		stepActivity:      newStepActivityCache(),
		contextDraftCache: newContextPlanDraftCache(),
		staticAssets:      buildStaticAssets(),
		worktrees:         cfg.Worktrees, authorityState: newAuthorityClusterTracker(),
		watchEffects: newWatchEffectStore(cfg.DataDir, nil),
		posta:        openPostaInbox(cfg.DataDir, cfg.Posta),
	}
	if m := s.cfg.MCP; m != nil && m.ContextResolver == nil {
		m.ContextResolver = func(ctx context.Context, rawURI string) (mcp.ContextURIResolution, error) {
			content, title, mediaType, meta, err := s.resolveContextURI(ctx, rawURI)
			if err != nil {
				return mcp.ContextURIResolution{}, err
			}
			kind, _ := meta["kind"].(string)
			resolvedURI, _ := meta["uri"].(string)
			if resolvedURI == "" {
				resolvedURI = strings.TrimSpace(rawURI)
			}
			return mcp.ContextURIResolution{
				URI:       resolvedURI,
				Kind:      kind,
				Title:     title,
				MediaType: mediaType,
				Content:   content,
				Meta:      meta,
			}, nil
		}
	}
	s.hookTurnsCtx, s.stopHookTurns = context.WithCancel(context.Background())
	if cfg.BuildBroker != nil {
		s.buildBroker.Store(cfg.BuildBroker)
	}
	if cfg.Jev != nil {
		s.jevRunner.Store(cfg.Jev)
	}
	if cfg.SharedHistory != nil {
		s.sharedHistory.Store(&sharedHistoryHolder{provider: cfg.SharedHistory})
	}
	if cfg.DataDir != "" && cfg.Token != "" {
		s.recordings = farirecord.New(cfg.DataDir)
		s.recordings.SetPolicy(s.recordingAllowed)
	}
	if cfg.Swarms != nil {
		if s.recordings != nil {
			cfg.Swarms.SetFariRecorder(s.recordings)
		}
		cfg.Swarms.SetChangeListener(func(swarmID string, boardSeq uint64) {
			s.contextIndexGen.Add(1)
			s.snapshotCache.evictSwarmBefore(swarmID, boardSeq)
			s.invalidateSwarmListCacheCoalesced(swarmID, boardSeq)
			isMeta := strings.HasPrefix(swarmID, "_") || strings.HasPrefix(swarmID, "workspace:")
			if boardSeq <= 2 && !isMeta {
				s.events.PublishSwarmImmediate(swarmID, boardSeq)
			} else {
				s.events.PublishSwarm(swarmID, boardSeq)
			}
			if sh := s.getSharedHistory(); sh != nil && !isMeta {
				sh.NotifyLocalChange(swarmID)
			}
		})
		if cfg.PluginRoot != "" && cfg.Swarms.AgentRegistry() == nil {
			_ = cfg.Swarms.LoadAgentRegistry(cfg.PluginRoot)
		}
	}
	if cfg.Manager != nil {
		cfg.Manager.SetChangeListener(func(runID, status string) {
			s.contextIndexGen.Add(1)
			s.events.PublishRun(runID, status)
		})
	}
	s.routes()
	return s
}

// NotifyDecisionCard publishes a coalesced, read-only SSE refresh signal for
// AuxPane subscribers when a TurnLoop decision commits for swarmID. It never
// wakes agents, invokes models, or mutates swarm state.
func (s *Server) NotifyDecisionCard(swarmID string) {
	if s == nil || s.events == nil || swarmID == "" || s.events.ActiveCount() == 0 {
		return
	}
	var boardSeq uint64
	if s.cfg.Swarms != nil {
		if snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmID); ok && snap != nil {
			boardSeq = snap.BoardSeq
		}
	}
	s.events.publish(ssePendingKey{event: "swarm", target: swarmID, action: "decision_card"}, sseEvent{
		Event:    "swarm",
		Target:   swarmID,
		Action:   "decision_card",
		BoardSeq: boardSeq,
	})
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

// Close gracefully terminates all active SSE subscribers and rejects new streams.
func (s *Server) Close() {
	if s == nil {
		return
	}
	if s.stopHookTurns != nil {
		s.stopHookTurns()
	}
	s.timingCalls.close()
	s.closePosta()
	if s.events != nil {
		s.events.Close()
	}
	if s.recordings != nil {
		s.closeRecordings()
	}
	if s.interactiveWakes != nil {
		s.interactiveWakes.Close()
	}
	if s.snapshotCache != nil {
		s.snapshotCache.clear()
	}
	s.invalidateContextIndexCache()
	if s.contextDraftCache != nil {
		s.contextDraftCache.clear()
	}
	s.invalidateSwarmListCache()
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
		if req, handled := s.supervisorOuterGate(w, r); handled {
			return
		} else if req != nil {
			r = req
		}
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
		writeJSONCompressed(w, r, http.StatusOK, res, true)
	}
}

func swarmPostHandler[Req any](s *Server, needSnap, strictJSON bool, diskOp string, fn func(context.Context, *swarm.Manager, *swarm.SwarmSnapshot, *http.Request, Req) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if needSnap && s.cfg.Swarms != nil {
			if sid := r.PathValue("id"); sid != "" {
				if _, exists := s.cfg.Swarms.GetSwarmReadOnly(sid); !exists && s.rejectIfRemoteSwarm(w, r, sid) {
					return
				}
			}
		}
		swarms, snap, ok := s.swarmTarget(w, r, needSnap)
		if !ok {
			return
		}
		var req Req
		if err := decodeJSONWithWriter(w, r, &req); err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) || strictJSON {
				writeDecodeErr(w, err, "")
				return
			}
		}
		res, err := fn(r.Context(), swarms, snap, r, req)
		if err != nil {
			logIfDiskError(diskOp, err)
			writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
			return
		}
		writeJSONCompressed(w, r, http.StatusOK, res, false)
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
	// The plan contains the compiled view and transitions, never task data. Keep it
	// coupled to the binary even when JS and CSS are served from live assets.
	steps := buildStaticAsset([]byte(tasksteps.PlanJSON()), "application/json; charset=utf-8")
	s.mux.HandleFunc("GET /assets/fari/task-steps.v2.json", func(w http.ResponseWriter, r *http.Request) {
		serveCachedStaticAsset(w, r, steps)
	})
	voiceHUD := buildStaticAsset([]byte(voicehud.PlanJSON()), "application/json; charset=utf-8")
	s.mux.HandleFunc("GET /assets/fari/voice-hud.v2.json", func(w http.ResponseWriter, r *http.Request) {
		serveCachedStaticAsset(w, r, voiceHUD)
	})
	for _, st := range [][3]string{
		{"GET /", "assets/index.html", "text/html; charset=utf-8"},
		{"GET /voice", "assets/voice.html", "text/html; charset=utf-8"},
		{"GET /voice.js", "assets/voice.js", "application/javascript; charset=utf-8"},
		{"GET /app.js", "app.js", "application/javascript; charset=utf-8"},
		{"GET /app-core.js", "app-core.js", "application/javascript; charset=utf-8"},
		{"GET /app-fari.js", "app-fari.js", "application/javascript; charset=utf-8"},
		{"GET /app-backdrop.js", "app-backdrop.js", "application/javascript; charset=utf-8"},
		{"GET /app-celestial.js", "app-celestial.js", "application/javascript; charset=utf-8"},
		{"GET /app-workspace-graph.js", "app-workspace-graph.js", "application/javascript; charset=utf-8"},
		{"GET /app-panels.js", "app-panels.js", "application/javascript; charset=utf-8"},
		{"GET /app-playback.js", "app-playback.js", "application/javascript; charset=utf-8"},
		{"GET /app-audio.js", "app-audio.js", "application/javascript; charset=utf-8"},
		{"GET /app-example.js", "app-example.js", "application/javascript; charset=utf-8"},
		{"GET /shared-worker.js", "assets/shared-worker.js", "application/javascript; charset=utf-8"},
		{"GET /fari-audio-worklet.js", "assets/fari-audio-worklet.js", "application/javascript; charset=utf-8"},
		{"GET /styles.css", "assets/styles.css", "text/css; charset=utf-8"},
		{"GET /aurora.css", "assets/aurora.css", "text/css; charset=utf-8"},
		{"GET /question_inbox.css", "assets/question_inbox.css", "text/css; charset=utf-8"},
		{"GET /posta_invitations.css", "assets/posta_invitations.css", "text/css; charset=utf-8"},
		{"GET /preload.js", "assets/preload.js", "application/javascript; charset=utf-8"},
		{"GET /logo.svg", "assets/logo.svg", "image/svg+xml"},
	} {
		s.mux.HandleFunc(st[0], s.serveStatic(st[1], st[2]))
	}
	jsonOK := func(key string, fn func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{key: fn()}, true)
		}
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
		{"POST /api/comlink/reconnect", s.handleComlinkReconnect},
		{"GET /api/comlink/reconnect", s.handleComlinkReconnect}, // override catch-all "GET /" so non-POST returns 405 instead of 404
		{"GET /api/prefs", s.handleGetPrefs},
		{"POST /api/prefs", s.handleSavePrefs},
		{"GET /api/telemetry", s.handleTelemetry},
		{"GET /api/memoria/metrics", s.handleMemoriaMetrics},
		{"GET /api/memoria/impact", s.handleMemoriaImpact},
		{"GET /api/telemetry/graphs", s.handleTelemetryGraphs},
		{"GET /api/telemetry/graph-paint", s.handleGraphPaint},
		{"POST /api/telemetry/graph-paint", s.handleGraphPaint},
		{"GET /api/telemetry/jev", s.handleTelemetryJev},
		{"GET /api/telemetry/jev/experiments", s.handleTelemetryJevExperiments},
		{"GET /api/telemetry/jev/compaction", s.handleTelemetryJevCompaction},
		{"POST /api/telemetry/jev/replay", s.handleTelemetryJevReplay},
		{"GET /api/telemetry/jev/policy", s.handleTelemetryJevPolicyGet},
		{"POST /api/telemetry/jev/policy", s.handleTelemetryJevPolicyPost},
		{"GET /api/telemetry/jev/latent/probe", s.handleTelemetryJevLatentProbeGet},
		{"POST /api/telemetry/jev/latent/probe", s.handleTelemetryJevLatentProbePost},
		{"GET /api/telemetry/jev/latent/taint", s.handleTelemetryJevLatentTaint},
		{"GET /api/telemetry/experiments", s.handleTelemetryExperimentsList},
		{"POST /api/telemetry/experiments", s.handleTelemetryExperimentsUpsert},
		{"GET /api/telemetry/experiments/schedule", s.handleTelemetryExperimentScheduleGet},
		{"POST /api/telemetry/experiments/schedule/sync", s.handleTelemetryExperimentScheduleSync},
		{"GET /api/telemetry/experiments/schedule/history", s.handleTelemetryExperimentScheduleHistory},
		{"POST /api/telemetry/experiments/schedule/replay", s.handleTelemetryExperimentScheduleReplay},
		{"GET /api/telemetry/experiments/epochs", s.handleTelemetryExperimentEpochsList},
		{"POST /api/telemetry/experiments/epochs/bump", s.handleTelemetryExperimentEpochsBump},
		{"POST /api/telemetry/experiments/evaluate", s.handleTelemetryExperimentsEvaluate},
		{"GET /api/telemetry/experiments/bandit", s.handleTelemetryExperimentsBanditGet},
		{"POST /api/telemetry/experiments/bandit/retrain", s.handleTelemetryExperimentsBanditRetrain},
		{"GET /api/telemetry/experiments/{id}", s.handleTelemetryExperimentGet},
		{"POST /api/telemetry/experiments/{id}/pct", s.handleTelemetryExperimentSetPct},
		{"POST /api/telemetry/experiments/{id}/state", s.handleTelemetryExperimentSetState},
		{"GET /api/telemetry/quota/routing", s.handleTelemetryQuotaRouting},
		{"GET /api/telemetry/quota/overshoots", s.handleTelemetryQuotaOvershoots},
		{"GET /api/telemetry/quota/cycles", s.handleTelemetryQuotaCycles},
		{"GET /api/telemetry/quota/burn", s.handleTelemetryQuotaBurnList},
		{"POST /api/telemetry/quota/burn", s.handleTelemetryQuotaBurnPost},
		{"GET /api/telemetry/fari/candidates", s.handleTelemetryFariCandidates},
		{"GET /api/telemetry/events", s.handleTelemetryEventsList},
		{"GET /api/telemetry/events/verify", s.handleTelemetryEventsVerify},
		{"GET /api/telemetry/optimizer/status", s.handleTelemetryOptimizerStatus},
		{"POST /api/telemetry/optimizer/run", s.handleTelemetryOptimizerRun},
		{"GET /api/telemetry/tapers/history", s.handleTelemetryTapersHistory},
		{"POST /api/telemetry/tapers/rollback", s.handleTelemetryTapersRollback},
		{"GET /api/telemetry/guides/history", s.handleTelemetryGuidesHistory},
		{"POST /api/telemetry/guides/rollback", s.handleTelemetryGuidesRollback},
		{"GET /api/cogito-overlay/status", s.handleCogitoOverlayStatus},
		{"GET /api/cogito-overlay/history", s.handleCogitoOverlayHistory},
		{"POST /api/cogito-overlay/reload", s.handleCogitoOverlayReload},
		{"POST /api/cogito-overlay/rollback", s.handleCogitoOverlayRollback},
		{"GET /api/debug/memory", s.handleDebugMemory},
		{"GET /api/models", s.handleModels},
		{"GET /api/agents", s.handleAgents},
		{"GET /api/agents/inventory", s.handleAgentInventory},
		{"GET /api/swarms/{id}/routing", s.handleRouting},
		{"POST /api/swarms/{id}/routing/decline", func(w http.ResponseWriter, r *http.Request) {
			s.handleRouting(w, r)
			s.invalidateSwarmSnapshotCache(r.PathValue("id"))
		}},
		{"GET /api/pipelines", jsonOK("pipelines", func() any { return s.listPipelineSummariesReadOnly() })},
		{"POST /api/pipelines/validate", s.handleValidatePipeline},
		{"POST /api/pipelines/save", s.handleSavePipeline},
		{"GET /api/runs", jsonOK("runs", func() any { return s.cfg.Manager.ListRuns() })},
		{"GET /api/playback/runs", s.handlePlayback},
		{"GET /api/playback/runs/{id}", s.handlePlayback},
		{"POST /api/playback/recordings/{id}", s.handleRecording},
		{"POST /api/runs", s.handleStartRun},
		{"GET /api/runs/{id}", s.runHandler(http.StatusOK, func(_ context.Context, m *engine.Manager, id string) (*engine.RunState, int, error) {
			if st, ok := m.GetRun(id); ok {
				return st, http.StatusOK, nil
			}
			return nil, http.StatusNotFound, errors.New("run not found")
		})},
		{"GET /api/runs/{id}/usage", s.compressJSONResponse(s.handleRunUsage, true, false)},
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
		{"GET /api/swarms/{id}/outcome/patch", s.handleOutcomePatch},
		{"GET /api/conversations/{convId}/swarm", s.handleSwarmByConversation},
		{"GET /api/swarms/{id}", s.handleGetSwarm},
		{"GET /api/swarms/{id}/details", s.handleGetSwarmDetails},
		{"GET /api/swarms/{id}/accords/{gate}", s.handleGetSwarmAccord},
		{"GET /api/swarms/{id}/tasks/{task}", s.handleGetSwarmTask},
		{"GET /api/swarms/{id}/members/{name}", s.handleGetSwarmMember},
		{"GET /api/swarms/{id}/members/{name}/pin-replay", s.handleGetSwarmMemberPinReplay},
		{"GET /api/swarms/{id}/tree", s.handleGetSwarmTree},
		{"GET /api/swarms/{id}/usage", s.compressJSONResponse(s.handleSwarmUsage, true, false)},
		{"GET /api/swarms/{id}/stats", s.handleSwarmStats},
		{"GET /api/swarms/{id}/flight-recorder", s.handleFlightRecorder},
		{"GET /api/swarms/{id}/telemetry", s.handleSwarmTelemetry},
		{"GET /api/swarms/{id}/decision-cards", s.handleSwarmDecisionCards},
		{"GET /api/swarms/{id}/decision-cards/{decision_id}", s.handleSwarmDecisionCardDetail},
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
		{"GET /api/swarms/{id}/board", s.handleGetSwarmBoard},
		{"GET /api/swarms/{id}/blackboard", s.handleGetSwarmBlackboard},
		{"GET /api/swarms/{id}/schedules", s.handleSwarmSchedulesList},
		{"POST /api/swarms/{id}/schedules", s.handleSwarmSchedulesCreate},
		{"DELETE /api/swarms/{id}/schedules/{sched_id}", s.handleSwarmSchedulesDelete},
		{"POST /api/swarms/{id}/schedules/{sched_id}/fire", s.handleSwarmSchedulesFire},
		{"POST /api/swarms/{id}/verify", s.handleVerifySwarm},
		{"POST /api/swarms/{id}/fides/bind", s.handleFidesBinding},
		{"GET /api/swarms/{id}/authority/status", s.handleAuthorityStatus},
		{"POST /api/swarms/{id}/authority/proposal", s.handleAuthorityProposal},
		{"POST /api/swarms/{id}/authority/vote", s.handleAuthorityVote},
		{"POST /api/swarms/{id}/authority/view-change", s.handleAuthorityViewChange},
		{"POST /api/swarms/{id}/authority/checkpoint", s.handleAuthorityCheckpoint},
		{"POST /api/swarms/{id}/prune", swarmPostHandler(s, true, true, "prune_swarm", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req pruneSwarmReq) (any, error) {
			out, err := m.PruneChildSwarm(ctx, firstNonEmpty(req.CallerConvID, snap.CoordinatorConvID), snap.SwarmID, req.Reason, req.KeepPartial == nil || *req.KeepPartial)
			if err == nil && s.authorityState != nil {
				s.authorityState.removeSwarm(snap.SwarmID)
			}
			if err != nil {
				return nil, err
			}
			s.invalidateSwarmListCache()
			s.invalidateContextIndexCache()
			return swarmOutcomeResponse(m, out, r), nil
		})},
		{"POST /api/swarms/{id}/members/{name}/kill", swarmPostHandler(s, true, false, "", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req struct{ Force bool }) (any, error) {
			return m.KillMember(ctx, snap.SwarmID, snap.CoordinatorConvID, r.PathValue("name"), req.Force)
		})},
		{"POST /api/swarms/{id}/members/{name}/model", swarmPostHandler(s, true, true, "", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req struct{ Model string }) (any, error) {
			mem, err := m.SwitchModel(ctx, snap.SwarmID, snap.CoordinatorConvID, r.PathValue("name"), req.Model)
			return wrapField("member", mem, err)
		})},
		{"POST /api/swarms/{id}/finish", swarmPostHandler(s, true, false, "finish_swarm", func(ctx context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req finishSwarmReq) (any, error) {
			out, err := m.FinishSwarmWithForce(ctx, snap.SwarmID, snap.CoordinatorConvID, req.Status, req.KillMembers, true, req.Force)
			if err == nil && s.authorityState != nil {
				s.authorityState.removeSwarm(snap.SwarmID)
			}
			if err != nil {
				return nil, err
			}
			s.invalidateSwarmListCache()
			s.invalidateContextIndexCache()
			return swarmOutcomeResponse(m, out, r), nil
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
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, action, r), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/cancel", swarmPostHandler(s, true, true, "cancel_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req cancelTaskReq) (any, error) {
			task, err := m.CancelTask(swarm.CancelTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason, Cascade: req.Cascade,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_cancelled", r), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/hold", swarmPostHandler(s, true, true, "hold_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req holdTaskReq) (any, error) {
			task, err := m.HoldTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_held", r), nil
		})},
		{"POST /api/swarms/{id}/tasks/{name}/resume", swarmPostHandler(s, true, true, "resume_task", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req holdTaskReq) (any, error) {
			task, err := m.ResumeTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: snap.CoordinatorConvID, TaskName: r.PathValue("name"),
				Reason: req.Reason,
			})
			if err != nil {
				return nil, err
			}
			return s.finishTaskSurgeryResponse(m, snap.SwarmID, task, "task_resumed", r), nil
		})},
		{"GET /api/voice-demo/config", s.handleVoiceDemoConfig},
		{"POST /api/voice-demo/seed", s.handleVoiceDemoSeed},
		{"POST /api/swarms/{id}/dag/batch", s.handleDagBatch},
		{"POST /api/swarms/{id}/voice-frame", s.handleVoiceFrame},
		{"POST /api/swarms/{id}/voice-audio", s.handleVoiceAudio},
		{"POST /api/swarms/{id}/voice-timing", s.handleVoiceTiming},
		{"POST /api/swarms/{id}/archive", swarmPostHandler(s, true, true, "archive_swarm", func(_ context.Context, m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, req archiveSwarmReq) (any, error) {
			archived := req.Archived == nil || *req.Archived
			sum, err := m.SetSwarmArchived(snap.SwarmID, archived)
			if err != nil {
				return nil, err
			}
			s.invalidateSwarmSnapshotCache(snap.SwarmID)
			updated, _ := m.GetSwarmReadOnly(snap.SwarmID)
			s.broadcastSwarmImmediate(snap.SwarmID, updated, "swarm_archived")
			response := swarmOutcomeResponse(m, updated, r)
			response["summary"], response["archived"] = sum, sum.Archived
			return response, nil
		})},
		{"POST /api/verify/run", func(w http.ResponseWriter, r *http.Request) {
			s.handleVerifyRun(w, r)
			if ec, ok := execContextFromRequest(r); ok && ec.Claims.SwarmID != "" {
				s.invalidateSwarmSnapshotCache(ec.Claims.SwarmID)
			}
		}},
		{"GET /api/worktrees", s.handleListWorktrees},
		{"POST /api/worktrees/prune", s.handlePruneWorktrees},
		{"POST /api/swarms/{id}/attention/{eventId}", s.compressMutationJSON(s.handleAttention)},
		{"GET /api/inbox/questions", s.handleListInboxQuestions},
		{"GET /api/inbox/questions/{id}", s.handleGetInboxQuestion},
		{"POST /api/inbox/questions/{id}/answer", s.handleAnswerInboxQuestion},
		{"GET /api/continuity/handoffs", s.handleListContinuityHandoffs},
		{"POST /api/swarms/{id}/wait-for", s.handleRegisterWaitForSwarms},
		{"GET /api/mesh/saturation", s.handleMeshSaturation},
		{"GET /api/workspaces", s.compressJSONResponse(s.handleListWorkspaces, true, false)},
		{"GET /api/workspaces/graph", s.compressJSONResponse(s.handleWorkspaceGraph, true, false)},
		{"GET /api/workspaces/events", s.compressJSONResponse(s.handleWorkspaceEvents, true, false)},
		{"POST /api/workspaces/message", swarmPostHandler(s, false, true, "workspace_message", func(_ context.Context, m *swarm.Manager, _ *swarm.SwarmSnapshot, _ *http.Request, req wsMsgReq) (any, error) {
			return m.WorkspaceMessage(swarm.WorkspaceMessageRequest{
				WSKey: firstNonEmpty(req.WSKey, req.WS), WorkspaceURIs: req.WorkspaceURIs, FromLabel: sanitizeWorkspaceLabel(req.FromLabel),
				To: req.To, ToMember: req.ToMember, Intent: req.Intent, Paths: req.Paths, Text: req.Text,
				ThreadID: req.ThreadID, TTLHops: req.TTLHops, Silent: req.Silent, Wake: req.Wake,
				Branch: req.Branch, CommitSHA: req.CommitSHA, ArtifactRef: req.ArtifactRef,
			})
		})},
		{"GET /api/context/index", s.handleContextIndex},
		{"GET /api/context/plan-draft", s.handleContextPlanDrafts},
		{"GET /api/context/plan-draft/{id}", s.handleContextPlanDraftByID},
		{"GET /api/context/packages", s.handleContextPackagesList},
		{"GET /api/context/packages/{swarm_id}/{tier}", s.handleContextPackageDetail},
		{"POST /api/mcp/call", s.handleMCPCall},
		{"POST /api/hooks/session-start", s.handleHookSessionStart},
		{"POST /api/hooks/pre-invocation", s.handleHookPreInvocation},
		{"POST /api/hooks/post-tool-use", s.handleHookPostToolUse},
		{"POST /api/hooks/turn-event", s.handleHookTurnEvent},
		{"GET /api/sessions/{conv_id}/wakes", s.handleSessionWakesSSE},
		{"POST /api/sessions/{conv_id}/wakes/{id}/ack", s.handleSessionWakeAck},
		{"POST /api/hooks/cursor-pre-tool", s.handleHookCursorPreTool},
		{"POST /api/hooks/pre-tool-ticket", s.handleHookCursorPreTool},
		{"POST /api/hooks/stop", s.handleHookStop},
	} {
		s.mux.HandleFunc(rt.pat, s.auth(rt.fn))
	}
	s.RegisterDriverAndMCPRoutes(s.mux)
	s.registerWatchRoutes()
	s.registerPostaRoutes()
	s.registerReviewPortRoutes()
	s.registerOptionalPprofRoutes()
}

func injectStepsMap(steps []hookInjectedStep) map[string]any {
	if len(steps) == 0 {
		return nil
	}
	return map[string]any{"injectSteps": steps}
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

func writeDecodeErr(w http.ResponseWriter, err error, badMsg string) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeErr(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	writeErr(w, http.StatusBadRequest, firstNonEmpty(badMsg, err.Error()))
}

func (s *Server) decodeBody(w http.ResponseWriter, r *http.Request, dst any, badMsg string) bool {
	if err := decodeJSONWithWriter(w, r, dst); err != nil {
		writeDecodeErr(w, err, badMsg)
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
	return s.requireSwarmReadOnly(w, id)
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
		totalRuns, active = s.cfg.Manager.CountRuns()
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
		swarmCounts, storeStats = s.cfg.Swarms.SwarmCounts(), s.cachedAggregateStoreStats(s.cfg.Swarms)
	}
	payload := map[string]any{
		"status": "ok", "uptime_seconds": int(time.Since(s.started).Seconds()),
		"ls_connected": lsOK, "model_count": modelCount, "active_runs": active, "total_runs": totalRuns,
		"active_swarms": swarmCounts.Active, "total_swarms": swarmCounts.Total,
		"active_sse_subscribers": s.events.ActiveCount(), "swarm_counts": swarmCounts, "store_stats": storeStats,
		"plugin_root": s.cfg.PluginRoot, "data_dir": s.cfg.DataDir,
	}
	mode := os.Getenv("NECTERE_FARI_UI")
	if mode == "" {
		mode = "steps"
	}
	if mode == "steps" || mode == "compare" {
		payload["fari_ui"] = map[string]string{"mode": mode, "steps_sha256": tasksteps.FariContractSHA256}
	}
	if s.cfg.ComlinkStatus != nil {
		st := s.cfg.ComlinkStatus()
		payload["federation_configured"] = st.Configured
		payload["comlink_bridge_state"] = st.State
	}
	if host := s.localHostLabel(); host != "" {
		payload["host_label"] = host
	}
	if sh := s.getSharedHistory(); sh != nil {
		payload["history"] = sh.Status()
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleComlinkReconnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.cfg.ComlinkReconnect == nil {
		writeJSON(w, http.StatusOK, map[string]any{"triggered": false, "state": "unconfigured"})
		return
	}
	st := s.cfg.ComlinkReconnect()
	if !st.Configured {
		writeJSON(w, http.StatusOK, map[string]any{"triggered": false, "state": "unconfigured"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"triggered": true, "status": st})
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
	payload := map[string]any{"models": enriched}
	if aliases := swarm.ModelIconAliases(); len(aliases) > 0 {
		payload["icon_aliases"] = aliases
	}
	writeJSONCompressed(w, r, http.StatusOK, payload, true)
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
	if refresh {
		s.clearSwarmSnapshotCache()
	}
	if s.cfg.Swarms != nil {
		if refresh {
			if strings.TrimSpace(s.cfg.PluginRoot) != "" {
				_ = s.cfg.Swarms.LoadAgentRegistry(s.cfg.PluginRoot)
			} else if reg := s.cfg.Swarms.AgentRegistry(); reg != nil {
				_ = reg.Reload()
			}
		}
		if list := s.registryAgents(); len(list) > 0 {
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{"agents": list}, true)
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
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{"agents": cached}, true)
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
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"agents": agents}, true)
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

func (s *Server) cachedAggregateStoreStats(m *swarm.Manager) swarm.SwarmStoreStats {
	if s == nil || m == nil {
		return swarm.SwarmStoreStats{}
	}
	now := time.Now()
	s.healthStatsMu.Lock()
	if s.healthStatsCached && now.Sub(s.healthStatsAt) < healthStoreStatsTTL {
		st := s.healthStoreStats
		s.healthStatsMu.Unlock()
		return st
	}
	s.healthStatsMu.Unlock()

	st := m.AggregateStoreStats()
	s.healthStatsMu.Lock()
	s.healthStoreStats = st
	s.healthStatsAt = now
	s.healthStatsCached = true
	s.healthStatsMu.Unlock()
	return st
}

func decodeJSON(r *http.Request, dst any) error {
	return decodeJSONWithWriter(nil, r, dst)
}

func decodeJSONWithWriter(w http.ResponseWriter, r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return nil
	}
	reader := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	raw, err := io.ReadAll(reader)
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
